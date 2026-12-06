"""Read-only production inputs; proposals and repeat proof exist only in SQLite RAM."""
import copy
from collections import Counter
import hashlib
import json
import time

from sqlalchemy import create_engine, select, text
from sqlalchemy.pool import NullPool
from app.services.research_credits import CreditStore, CreditError, metadata, grants
from app.services.research_credit_live import LiveStripe, live_configuration
from app.services.research_credit_subscriptions import object_id, process_subscription_event


class ReadOnlyCachedStripe:
    livemode = True
    def __init__(self, stripe):
        self.stripe = stripe
        self.contracts = stripe.contracts
        self.products = stripe.products
        self.cache = {}

    def request(self, method, path, data=None, **kwargs):
        if method != "GET" or data or kwargs:
            raise CreditError("Initialization dry run permits only cached resource reads")
        if path not in self.cache:
            self.cache[path] = copy.deepcopy(self.stripe.request("GET", path))
        return copy.deepcopy(self.cache[path])


def simulate(shadow, stripe, bindings, *, now):
    if shadow.engine.dialect.name != "sqlite" or shadow.engine.url.database not in (None, "", ":memory:"):
        raise CreditError("Dry-run ledger must be SQLite memory")
    if len(bindings) > 100:
        raise CreditError("Dry run limited to 100 verified bindings")
    cached = ReadOnlyCachedStripe(stripe)
    counts, failures, events = Counter(), Counter(), []
    with shadow.engine.connect() as c:
        prior = {r[0] for r in c.execute(select(grants.c.source))}
    for binding in bindings:
        try:
            sub_id = object_id(binding["stripe_subscription_id"], "sub")
            customer = object_id(binding["stripe_customer_id"], "cus")
            sub = cached.request("GET", "subscriptions/" + sub_id)
            if sub.get("customer") != customer or sub.get("id") != sub_id or sub.get("livemode") is not True:
                raise CreditError("Subscription ownership or mode mismatch")
            if sub.get("status") != "active":
                counts["non_active"] += 1
                continue
            invoice = object_id(sub.get("latest_invoice"), "in")
            event = {"livemode":True, "type":"invoice.paid", "created":now, "data":{"object":{"id":invoice}}}
            resolver = lambda found, customer=customer, owner=str(binding["id"]): owner if found == customer else None
            result = process_subscription_event(shadow, cached, event, resolver, now=now)
            counts[result["status"]] += 1
            events.append((event, resolver))
        except CreditError as exc:
            # CreditError messages contain only controlled contract failures, not API responses.
            failures[str(exc)] += 1
    with shadow.engine.connect() as c:
        additions = [dict(r) for r in c.execute(select(grants)).mappings() if r["source"] not in prior]
    repeat_added = 0
    for event, resolver in events:
        repeat_added += process_subscription_event(shadow, cached, event, resolver, now=now)["status"] == "credited"
    assert repeat_added == 0
    digest = hashlib.sha256(json.dumps(sorted((str(b["id"]), b["stripe_customer_id"], b["stripe_subscription_id"]) for b in bindings)).encode()).hexdigest()
    return {"mode":"dry_run_only", "binding_count":len(bindings), "selection_sha256":digest,
            "outcomes":dict(counts), "holds":dict(failures), "proposed_grants":len(additions),
            "proposed_credits":sum(r["total"] for r in additions), "repeat_additional_grants":repeat_added,
            "stripe_resource_reads":len(cached.cache), "production_writes":0}


def main():
    config = live_configuration()
    source = create_engine(config.database_url, poolclass=NullPool, hide_parameters=True,
        connect_args={"connect_timeout":5,"options":"-cdefault_transaction_read_only=on -cstatement_timeout=5000"})
    engine = create_engine("sqlite://")
    shadow = CreditStore(engine); shadow.install_schema()
    now = int(time.time())
    try:
        with source.connect().execution_options(isolation_level="REPEATABLE READ") as c:
            bindings = [dict(r) for r in c.execute(text("SELECT id,stripe_customer_id,stripe_subscription_id FROM user_accounts WHERE email_verified_at IS NOT NULL AND deleted_at IS NULL AND is_suspended=false AND stripe_customer_id IS NOT NULL AND stripe_subscription_id IS NOT NULL ORDER BY id LIMIT 101")).mappings()]
            if len(bindings)>100:
                raise CreditError("Initialization scope exceeds reviewed bound")
            with engine.begin() as target:
                for table in metadata.sorted_tables:
                    rows = [dict(r) for r in c.execute(select(table).limit(1001)).mappings()]
                    if len(rows)>1000:
                        raise CreditError("Existing ledger exceeds bounded dry-run snapshot")
                    if rows: target.execute(table.insert(),rows)
        print(json.dumps(simulate(shadow, LiveStripe(config), bindings, now=now), sort_keys=True))
    finally:
        source.dispose(); engine.dispose()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(json.dumps({"status":"dry_run_failed", "error_type":type(exc).__name__, "production_writes":0}))
        raise SystemExit(1) from None
