"""Read-only sizing and config assembly. No network, authorization or worker start."""
import base64
from datetime import datetime, timezone
import hashlib
import json
import math
import re

PIN="370e4584b439c111f62833b7fc27a9bfd8a8bb96c17e173312a7f304d633ac96"
PARSER="75be6f9582dde44590f126222adc69dd1150a066d5cd5662526d6d166104ca8a"
STAGING_RUNTIME="87399534834cd065091fb549935a05fd8b74f0aaf8d4ddc2082be957018da83b"
GIB=1<<30


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def capacity(rec,writer,restore):
    """Charge the full measured write and conversion WAL to free space simultaneously."""
    require(rec["issues"]==[] and rec["backups"][0]["status"]=="DONE" and rec["latest_wal_object_present"]
            and rec["backup_runtime_sha256"]==STAGING_RUNTIME and rec["wal"]["archiving"]=="on"
            and rec["wal"]["full_page_writes"]=="on","Recovery monitor not clear")
    free=rec["available_bytes"]
    total=rec["total_bytes"]
    reserve=512*1024**2
    require(0<=rec["staging_bytes"]<=reserve and 0<free<total,"Invalid backup staging evidence")
    required=sum(max(0,x[key]) for x in (writer,restore) for key in ("wal","db_bytes"))
    require(required>0,"No measurements")
    headroom=free-reserve-required
    used=(total-free+required)/total
    return dict(free_bytes=free,backup_reserve=reserve,measured_growth_and_wal=required,
                remaining_bytes=headroom,persistent_fraction=used,
                fits=headroom>=5*GIB and used<.70,backup_in_progress=bool(rec["wal"]["active_base_backups"]))


def attach(spec,ticket,packet,now,rate):
    """Bind the output of the existing supervisor after its independent admission.
    This function cannot create a ticket, confer approval or contact Fly.
    """
    require(hashlib.sha256(packet).hexdigest()==PIN,"Packet drift")
    return _attach(spec,ticket,packet,now,rate,json.loads(packet),PIN,"trial",5,"json")


def attach_hundred(spec,ticket,packet,now,rate):
    """Only the reviewed continuation packet. No authorization or machine creation."""
    from transfer_wire import WIRE, COUNT, unpack
    return _attach(spec,ticket,packet,now,rate,unpack(packet),WIRE,"continuation",COUNT,"xz")


def _attach(spec,ticket,packet,now,rate,data,digest,phase,count,suffix):
    require(ticket["groups"]==[data["targets"]] and not ticket["pending"] and not ticket["prepared"]
            and re.fullmatch("w1-four-20-"+phase+"-[a-f0-9]{16}",ticket["run"])
            and ticket["start"]<=now<ticket["start"]+120 and 300<ticket["end"]-now
            and ticket["end"]-ticket["start"]<=600,"Invalid first-visit scope or freshness")
    require(math.isfinite(rate) and rate>0 and (ticket["end"]-ticket["start"]+180)*rate/3600<=.012,
            "Rate outside proposed ceiling")
    obj=json.loads(json.dumps(spec))
    c=obj["config"]
    require(obj["name"]=="walnut-"+ticket["run"] and obj["skip_launch"] is True and obj["region"]=="yyz"
            and c["guest"]==dict(cpu_kind="performance",cpus=1,memory_mb=2048)
            and c["auto_destroy"] is True and c["restart"]=={"policy":"no"}
            and not c["services"] and not c["mounts"] and not c.get("schedule")
            and len(c["files"])==1 and len(c["processes"])==1,"Invalid isolation")
    p=c["processes"][0]
    require(p["entrypoint"]==["python"] and p["ignore_app_secrets"] is True
            and p["secrets"]==[dict(env_var="DATABASE_URL",name="DATABASE_URL")]
            and p["cmd"]==["/app/worker.py","--run-id",ticket["run"],"--deadline",
                datetime.fromtimestamp(ticket["end"],timezone.utc).isoformat(),"--expected-parser",PARSER,
                "--source-wait-seconds","900","--max-batches","1","--limit",str(count)],"Wrong command")
    original=c["files"][0]
    raw=base64.b64decode(original["raw_value"],validate=True)
    prior=hashlib.sha256(raw).hexdigest()
    env=c["env"]
    require(original["guest_path"]=="/tmp/walnut-queue.json" and prior==env["WALNUT_MANIFEST_SHA"]==
            c["metadata"]["walnut_worker_sha256"] and c["metadata"]["walnut_run_id"]==ticket["run"]
            and env["WALNUT_13F_CHANGE_GUARD"]=="1" and env["FMP_PROVIDER_DISABLED"]=="1"
            and env["COMBINED_SCHEDULER_ENABLED"]=="false","Missing isolation guard")
    manifest=json.loads(raw)
    require(manifest=={k:ticket[k] for k in ("run","start","end","pending","prepared","groups")},
            "Unrecognized manifest")
    manifest["transfer_sha256"]=digest
    payload=json.dumps(manifest,separators=(",",":")).encode()
    env["WALNUT_13F_TRANSFER_SHA"]=digest
    env["WALNUT_MANIFEST_SHA"]=c["metadata"]["walnut_worker_sha256"]=hashlib.sha256(payload).hexdigest()
    original["raw_value"]=base64.b64encode(payload).decode()
    c["files"].append(dict(guest_path="/tmp/walnut-transfer."+suffix,raw_value=base64.b64encode(packet).decode()))
    require(len(json.dumps(obj).encode()) < 1_000_000,"Machine request too large")
    return obj
