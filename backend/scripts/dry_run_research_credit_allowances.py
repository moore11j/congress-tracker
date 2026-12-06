"""Read-only account/ledger snapshot, simulate proposed grants only in SQLite RAM."""
from collections import Counter
import hashlib
import json
import time

from sqlalchemy import create_engine, select, inspect
from sqlalchemy.orm import Session
from app.models import UserAccount, AdminBillingOverrideAuditLog
from app.entitlements import effective_user_tier
from app.services.research_credit_live import live_configuration
from app.services.research_credits import CreditStore, CreditError, metadata, grants
from app.services.research_credit_allowances import grant_account_due


def main():
    cfg=live_configuration()
    source=create_engine(cfg.database_url,hide_parameters=True,
        connect_args={"connect_timeout":5,"options":"-cdefault_transaction_read_only=on -cstatement_timeout=5000"})
    shadow=create_engine("sqlite://")
    store=CreditStore(shadow);store.install_schema()
    now=int(time.time());counts=Counter();proposals=[]
    fields=("id","created_at","email_verified_at","deleted_at","is_suspended","manual_tier_override","access_expires_at")
    try:
        with Session(source) as session:
            session.connection(execution_options={"isolation_level":"REPEATABLE READ"})
            users=session.execute(select(UserAccount).order_by(UserAccount.id).limit(101)).scalars().all()
            if len(users)>100:raise CreditError("Account dry-run bound exceeded")
            accounts=[{**{key:getattr(u,key) for key in fields},"effective_tier":effective_user_tier(u)} for u in users]
            rows=session.execute(select(AdminBillingOverrideAuditLog).order_by(AdminBillingOverrideAuditLog.id).limit(1001)).scalars().all()
            if len(rows)>1000:raise CreditError("Administrative audit bound exceeded")
            audits=[{key:getattr(a,key) for key in ("id","admin_user_id","target_user_id","stripe_sync_status","requested_state_json")} for a in rows]
            existing=set(inspect(session.connection()).get_table_names())
            with shadow.begin() as target:
                for table in metadata.sorted_tables:
                    if table.name not in existing:
                        if table.name!="research_credit_allowances":raise CreditError("Missing deployed ledger table")
                        continue
                    records=[dict(r) for r in session.execute(select(table).limit(1001)).mappings()]
                    if len(records)>1000:raise CreditError("Ledger dry-run bound exceeded")
                    if records:target.execute(table.insert(),records)
        with shadow.connect() as conn:before=set(conn.execute(select(grants.c.source)).scalars())
        for a in accounts:
            try:result=grant_account_due(store,a,audits,now=now)
            except CreditError:result={"status":"reconciliation_required"}
            counts[result["status"]+":"+result.get("tier","")]+=1
            proposals.append(result)
        with shadow.connect() as conn:
            added=[dict(r) for r in conn.execute(select(grants)).mappings() if r["source"] not in before]
        repeat=0
        for a in accounts:
            try:repeat+=grant_account_due(store,a,audits,now=now)["status"]=="credited"
            except CreditError:pass
        assert repeat==0
        print(json.dumps({"mode":"dry_run_only","account_count":len(accounts),"audit_count":len(audits),
            "outcomes":dict(counts),"proposed_grants":len(added),"proposed_credits":sum(r["total"] for r in added),
            "repeat_additional_grants":repeat,"production_writes":0,
            "selection_sha256":hashlib.sha256(json.dumps(accounts,sort_keys=True,default=str).encode()).hexdigest()}))
    finally:
        source.dispose();shadow.dispose()


if __name__=="__main__":
    try:main()
    except Exception as exc:
        print(json.dumps({"status":"dry_run_failed","error_type":type(exc).__name__,"production_writes":0}))
        raise SystemExit(1) from None
