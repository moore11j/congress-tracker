"""Drop existing claims from the new plan, never from their owning queue."""
import json
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.orm import Session
from app.services import direct_13f_queue as queue
from app.services.direct_13f_priors import _saved_source
from app.services.direct_13f_revision_guard import verify
from bundle import load
from checks import issues
from common import local,save,require,OUT
from peers import snapshot,claims
from project import publish,deliver
from qualified_inputs import population


def retained(db,inv):
    plans = sorted({q[0] for q in inv["queue"]})
    slots = queue.slots
    rows = db.execute(select(slots).where(slots.c.plan.in_(plans)).order_by(slots.c.plan,slots.c.ordinal))
    require([list(r) for r in rows]==inv["queue"],"Prior queue changed")


def main():
    engine = local(shadow=True)
    inv = snapshot()
    owners = claims(inv)
    prior,accepted,lookup = load(Path("/lab/qualified.sha256").read_text().strip())
    _,_,selected,_ = population()
    identities = {i:(h,m,p) for i,h,m,p,_ in inv["peers"]}
    excluded = {}
    rows = {}
    for row in accepted:
        i = row["doc"]
        require(identities[i]==(row["source"],row["metadata"],None),"No longer a first visit")
        if i in owners:
            excluded[i] = owners[i]
        else:
            rows[i] = row
    require(len(rows)==2140 and len(excluded)==12 and not set(rows).intersection(owners),"Plan overlap")
    output = dict(overlap=excluded,retained=len(owners),new=len(rows),positions=sum(
        len(r["positions"]) for r in accepted if r["doc"] in excluded))
    print("Routed claims",output["new"],len(excluded),output["positions"])
    def verify_claims(db,snap):
        retained(db,inv)
        decisions = {}
        for i in excluded:
            _,_,parsed,_ = _saved_source(db,db.get(queue.Doc,i))
            period = parsed["metadata"]["report_period"]
            decisions[i] = dict(peer_count=len(snap.groups[period]),issues=issues(parsed,snap.groups[period]))
        verify(db,snap.token)
        save("claims.json",dict(output,decisions=decisions))
    targets = {i:keys for i,keys in selected.items() if i in rows}
    if (OUT/"review.json").exists():
        review = json.loads((OUT/"review.json").read_bytes())
        checks = json.loads((OUT/"keys.json").read_bytes())
    else:
        review,checks = publish(engine,rows,targets,lookup,peers=len(identities),
                                extra=excluded,on_snapshot=verify_claims)
    with Session(engine) as db:
        retained(db,inv)
        deliver(db,review,rows,targets,checks,initial_events=48797)


if __name__=="__main__":
    main()
