"""Offline only. Emit data, never issue a live permit or a launch manifest."""
from pathlib import Path
import gzip
import json
import sys
from production_report import verify, sha, check, read


def build(base):
    report=verify(base)
    current=read(base/"w1-integration-inventory.json","15fb46c9c5ea1d88703e7685488a3265a37f7678ecb3966737a002de230bc095")
    previous=read(base/"w1-prodqual-final.json","27a47cae21308e357f8f1d5fc28cbd113fa5c3304b76b9a9afb10048cf43d8d6")
    check(current["readonly"] and not current["canonical"] and all(current[k]==previous[k]
          for k in ("peers","queue","source","indexes","triggers")),"Run new reconciliation")
    src=base/"w1-prodqual-refresh"
    q=read(src/"qualified.json",report["root"])
    with gzip.open(src/"qualified-0000.gz") as f:
        page=f.read(4000001)
    check(sha(page)==q["pages"][0]["hash"],"Packet changed")
    rows=[json.loads(line) for line in page.splitlines()[:5]]
    groups=read(src/"cohorts.json",q["files"]["cohorts"])
    refs=base/"combined-reference-2953-sources-nov29"
    index=read(refs/"manifest.json",q["refs"])["records"]
    sources={}
    ids=[r["doc"] for r in rows]
    check(ids==[34226,34230,35263,35279,35357] and len(current["canary"])==5,"Scope changed")
    for row,(i,size,day,h,revision,token,parser) in zip(rows,current["canary"],strict=True):
        check(revision and token and [i,day,h]==[row["doc"],row["date"],row["source"]],"Source drift")
        md=json.loads(row["filing"]["raw_metadata_json"])["_walnut_direct_13f"]
        for ref in md.get("reference_evidence",[]):
            k=ref["cusip"]+":"+ref["report_period"]
            entry=index[k]
            check(entry["identity"]==ref and entry["path"]==k.replace(":","_")+".json.gz","Invalid reference")
            body=(refs/entry["path"]).read_bytes()
            check(sha(body)==entry["compressed_sha256"],"Reference drift")
            plain=gzip.decompress(body)
            check(sha(plain)==entry["content_hash"],"Reference bytes changed")
            sources[k]=json.loads(plain)
    return dict(version=1,root=report["root"],inventory=q["inventory"],rows=rows,
                groups={r["cohort"]:groups[r["cohort"]] for r in rows},references=sources,
                queue=sha(json.dumps(current["queue"],separators=(",",":")).encode()),
                targets=[r[:3] for r in current["canary"]])


if __name__=="__main__":
    data=build(Path(sys.argv[1]))
    raw=json.dumps(data,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
    dst=Path(sys.argv[2])
    with dst.open("xb") as f:
        f.write(raw)
    print(sha(raw),len(raw),data["targets"],list(data["references"]))
