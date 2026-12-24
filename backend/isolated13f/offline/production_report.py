"""Verify both saved packets and the two offline PG17 runs without a database."""
import gzip
import hashlib
import json
from pathlib import Path
import sys


HERE=Path(__file__).resolve().parent


def check(ok,why):
    if not ok:
        raise ValueError(why)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read(path,digest=None):
    body=path.read_bytes()
    check(digest is None or sha(body)==digest,"Changed evidence "+path.name)
    return json.loads(body)


def packet(folder,pin):
    root=(HERE/pin).read_text().strip()
    proof=read(folder/"qualified.json",root)
    files={k:read(folder/(k+".json"),v) for k,v in proof["files"].items()}
    groups=files["cohorts"]
    for key,members in groups.items():
        check(sha(json.dumps(members,separators=(",",":")).encode())==key,"Peer proof mismatch")
    docs={}
    for n,page in enumerate(proof["pages"]):
        with gzip.open(folder/f"qualified-{n:04d}.gz") as stream:
            raw=stream.read(4000001)
        check(len(raw)==page["size"]<=4000000 and sha(raw)==page["hash"] and
              raw.count(b"\n")==page["rows"],"Page completeness")
        for line in raw.splitlines():
            row=json.loads(line)
            i=row["doc"]
            check(i not in docs and row["status"]=="published" and row["created"],"Duplicate or held")
            f=row["filing"]
            identity=(f["cik"].lstrip("0"),f["report_year"],f["report_quarter"])
            docs[i]=(row["source"],row["metadata"],row["state"],len(row["positions"]),
                     row["accession"],identity,row["report_sha256"])
    check(sum(v[3] for v in docs.values())==proof["counts"]["positions"],"Position loss")
    return root,proof,files,docs


def verify(base):
    src=base/"w1-prodqual-refresh"
    dst=base/"w1-prodqual-guarded"
    inv=read(base/"w1-prodqual-live1.json","24dc95cb90846cd0dfba9f727fa611222c94394f5b0dc34c31e7aa5f00c27f3e")
    can=read(base/"w1-prodqual-canonical.json","557626c05b90dfae545d24f36afb1b9710a25fa38a0628b2172737ac6e18e108")
    final=read(base/"w1-prodqual-final.json","27a47cae21308e357f8f1d5fc28cbd113fa5c3304b76b9a9afb10048cf43d8d6")
    check(final["readonly"] and all(final[k]==inv[k] for k in ("source","peers","queue","indexes","triggers","image"))
          and final["proofs"]==[q[5] for q in inv["queue"] if q[5]] and len(final["proofs"])==65,
          "Live capture changed or prior receipt digests missing")
    peers=read(src/"peers.json")
    check(peers==read(dst/"peers.json") and
          [peers[k] for k in ("common","added","removed","changed")]==[16675,175,0,0],"Peer delta")
    key=sha(json.dumps([p[:3] for p in inv["peers"]],separators=(",",":")).encode())
    check(key==peers["inventory"] and inv["readonly"] and
          inv["source"]==["sec_edgar","2026-10-07",1],"Unverified census")
    check(len(inv["indexes"])==6 and all(all(r[1:4]) for r in inv["indexes"]) and
          len(inv["triggers"])==3 and all(r[1]=="A" for r in inv["triggers"]),"Missing guard")
    oldroot,_,previous,old=packet(base/"w1-qualified-source23","qualified.sha256")
    root,proof,files,new=packet(src,"refreshed.sha256")
    check(key==proof["inventory"] and list(new)==proof["accepted"]==files["review"]["ids"],"Unsealed plan")
    claims=read(src/"claims.json")
    owners={i:[plan,n,r] for plan,n,i,h,m,r,p in inv["queue"]}
    overlap=set(old)&set(owners)
    check(can["active"]==[q[:5] for q in inv["queue"] if not q[5]] and
          len(owners)==len(inv["queue"])==105 and len(can["active"])==40,"Ownership drift")
    check(len(old)==2152 and len(new)==2140 and len(overlap)==12 and
          [i for i in old if i not in owners]==list(new) and
          claims["overlap"]=={str(i):owners[i] for i in overlap} and
          set(claims["decisions"])==set(claims["overlap"]) and
          all(not owners[i][2] and not claims["decisions"][str(i)]["issues"] for i in overlap),"Claim drift")
    check(sum(old[i][3] for i in overlap)==claims["positions"]==905,"Overlap size")
    source={i:(h,m,r) for i,h,m,r,_ in inv["peers"]}
    check(all(source[i]==(*values[:2],None) for i,values in old.items()),"First visit drift")
    check(all(old[i][:-1]==v[:-1] for i,v in new.items()),"Canonical state drift")
    ids={a for c,y,q,a in can["filings"]}
    quarters={(c.lstrip("0"),y,q) for c,y,q,a in can["filings"]}
    for v in old.values():
        check(v[4] not in ids and v[5] not in quarters,"Duplicate canonical target")
        ids.add(v[4])
        quarters.add(v[5])
    mapped={r["doc"] for r in previous["candidates"] if r["created"] and r["qualified"]}
    check(len(mapped&overlap)==5 and len(mapped)==387 and
          mapped-overlap=={r["doc"] for r in files["candidates"] if r["qualified"] and r["bound"]}
          and all(k["resolved"]==k["proposed"] for k in files["keys"]),"Identity drift")
    return dict(captured=inv["at"],rechecked=final["at"],matching_receipt_proofs=65,canonical_at=can["at"],eligible=sum(r[3] is None for r in inv["peers"]),
                peers=peers,canonical_compared=len(can["filings"]),conflicts=0,prior=oldroot,root=root,
                original_slots=105,pending_preserved=40,excluded=12,excluded_positions=905,excluded_mapped=5,
                transferred=len(new),positions=proof["counts"]["positions"],mapped=len(files["candidates"]),
                keys=len(set(k["key"] for k in files["keys"])),refreshed_reports=sum(
                old[i][-1]!=v[-1] for i,v in new.items()),plan=proof["review"])


def complete(base):
    report=verify(base)
    dest=base/"w1-prodqual-guarded"
    evidence={k:read(dest/(k+".json")) for k in ("complete","writer","rollback","ownership","faults")}
    end=evidence["complete"]
    r=evidence["rollback"]
    check(end["root"]==report["root"] and end["plan"]==report["plan"] and end["retained_queue"]==105
          and end["pending"]==end["production_changes"]==0,"Wrong destination")
    d=end["delta"]
    check(d["institutional_filings"]==d["direct_feed_publications"]==2140 and
          d["institutional_positions"]==180439 and all(d[k]==0 for k in ("events","monitoring_alerts",
          "email_deliveries","institutional_position_changes","institutional_activity_events")),"Side effects")
    check(end["mixed_replay"]==end["inline_replay"] and end["mixed_replay"]["per_version"]>=5,
          "Reader coverage missing")
    check(r["mixed"]==dict(inline=100,compact=2040,total=2140) and
          r["final"]==dict(inline=2140,compact=0,total=2140) and r["converted"]==2040
          and r["interrupted_atomic"] and r["scoped_read_verified"] and r["cleanup_deferred_for_reader"] and r["reopened_at"]==r["resumed_conversions"]+8
          and r["measured_conversions"]+r["resumed_conversions"]==2040
          and r["second_conversion"]==0 and r["invalid_links_rejected"]==4 and r["competing_writer_rejected"],
          "Incomplete rollback")
    check(all(evidence["ownership"].values()) and all(evidence["faults"].values()),"Missing failure test")
    w=evidence["writer"]
    check(w["transactions"]["samples"]==w["listener_commits"]==2140 and w["requested_yields"]==2138
          and w["clock_calls"]>=2140,"Missing guarded commits")
    for phase in ("writer","rollback"):
        part=evidence[phase]
        check(part["blocked"]==0 and all(part["traffic"][k]["samples"]>0 for k in ("feed","ticker","holder")),
              "Concurrent reads blocked")
    hook=read(base/"w1-prodqual-retire"/"hook.json")
    check(hook["committed"]==100 and hook["requested_yields"]==99 and hook["rollback_points"]==2
          and hook["retired"] and hook["restored"]==90 and hook["scoped_reads"]==2 and hook["compact_proof"]["recovered"]==90 and hook["clock_calls"]>0,"Guard regression")
    return dict(snapshot=report,offline=evidence,synthetic_guard_test=hook,
                production_approved=False,production_writes=0)


if __name__=="__main__":
    print(json.dumps(complete(Path(sys.argv[1])),indent=2,sort_keys=True))
