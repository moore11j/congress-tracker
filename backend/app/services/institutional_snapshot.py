"""Feature-gated 13F additions. PostgreSQL is authoritative for receipts and existing quarters."""
from contextlib import closing
from dataclasses import dataclass
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import threading
from types import SimpleNamespace
from datetime import date

from sqlalchemy import select, text
from app.services import institutional_supplement as extra
from app.models import InstitutionalFiling, InstitutionalHolder
from app.services import institutional_activity as native
from app.services.direct_feed_store import dumps
from app.services.direct_feed_worker import DirectFeedPublication
from app.services.feed_source_control import FeedSourceControl

VERSION = "84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0"
SOURCES = "a83b6f3ce1cfe472eaefd093b70d2da4fbeb395ede0ca533213733349a52fd88"
STATUS = "snapshot_holdings"
BOUNDARY = "2026-10-07"
CANARY = (977, 1062, 1941, 2545, 3769)

# Resolve publication eligibility before the metadata digest comparison. Otherwise
# PostgreSQL estimates a single match and scans the queue per visible receipt.
_ALL_RECEIPTS = """
    with eligible as materialized (
        select p.document_id, p.source_hash, p.metadata_hash, p.report_json
        from direct_feed_publications p
        where p.status='snapshot_holdings' and p.source_generation=1
          and p.publish_since='2026-10-07'
          and exists (select 1 from feed_source_controls s
                      where s.feed='sec_13f' and s.provider='sec_edgar'
                        and s.generation=1 and s.publish_since='2026-10-07')
          and not exists (select 1 from direct_13f_queue q where q.document_id=p.document_id)
    )
    select p.document_id,p.source_hash,p.metadata_hash,p.report_json,d.source_key,d.source_url
    from eligible p join direct_feed_documents d on d.id=p.document_id
    where d.feed='sec_13f' and d.status='parsed' and d.content_hash=p.source_hash
      and encode(sha256(convert_to(d.metadata_json,'UTF8')),'hex')=p.metadata_hash
"""


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def file_id(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@dataclass(frozen=True)
class Filing:
    doc: int
    cik: str
    accession: str
    day: str
    period: str
    year: int
    quarter: int
    url: str
    source: str
    count: int
    name: str
    metadata: str
    artifact: str = VERSION

    @lru_cache(maxsize=11000)
    def report(self):
        return dumps(dict(status=STATUS, artifact=self.artifact, document=self.doc, accession=self.accession,
                          cik=self.cik, period=self.period, positions=self.count, holdings_only=True,
                          derived_state="historical_no_alerts" if self.day<BOUNDARY else "activity_not_evaluated",
                          inserted_positions=0, inserted_filings=0, feed_events=0, email_deliveries=0))

    def payload(self):
        return dict(id=-self.doc,cik=self.cik,accession_number=self.accession,filing_date=self.day,
                    report_year=self.year,report_quarter=self.quarter,report_period_end=self.period,
                    filing_url=self.url,form_type="13F-HR",is_amendment=False,superseded_by=None,
                    canonical=False,processed_at=None,holdings_count=self.count,status="processed",
                    origin=STATUS)


class Catalog:
    def __init__(self, folder):
        folder=Path(folder).resolve(strict=True)
        self.file=folder/(VERSION+".sqlite")
        manifest=folder/"sources.json"
        require(not self.file.is_symlink() and not manifest.is_symlink(),"Indirect snapshot path")
        self.identity=file_id(self.file)
        with self.file.open("rb") as f:
            require(hashlib.file_digest(f,"sha256").hexdigest()==VERSION,"Untrusted holdings artifact")
        raw=manifest.read_bytes()
        require(hashlib.sha256(raw).hexdigest()==SOURCES,"Untrusted source index")
        self.sources={i:(h,m) for i,h,m in json.loads(raw)}
        self.docs={}
        self.names={}
        self.managers={}
        with self.connect() as db:
            self.excluded={cik:(day,period) for cik,day,period in db.execute(
                "select cik,max(day),max(period) from audit where status<>'holdings' group by cik")}
            for row in db.execute("""select f.id,f.cik,f.accession_number,f.filing_date,f.report_period_end,
                    f.report_year,f.report_quarter,f.filing_url,a.source_hash,a.positions,f.raw_metadata_json
                    from institutional_filings f join audit a on a.doc=f.id and a.accession=f.accession_number
                    where a.reserved=0 and a.status='holdings' and f.form_type='13F-HR' and f.is_amendment=0"""):
                meta=json.loads(row[-1])
                item=Filing(*row[:-1],meta["name"],self.sources[row[0]][1])
                require(self.sources[item.doc][0]==item.source and item.count>0,"Unbound filing")
                self.docs[item.doc]=item
                self.names[item.doc]=native.institution_display_name(item.name)
                self.managers.setdefault(item.cik,[]).append(item.doc)
        require(len(self.docs)==10263 and sum(f.count for f in self.docs.values())==1507264,
                "Wrong holdings scope")
        require(all(self.docs[i].day<BOUNDARY for i in CANARY),"Current document in historical pilot")

        self.added = set()
        if (folder / (extra.VERSION + ".sqlite")).exists():
            extra.load(self, folder, Filing, native, file_id)

        self.expanded_docs = frozenset()
        path = folder / (extra.EXPANSION + ".sqlite")
        if path.exists():
            extra.load_expansion(self, path, Filing, native, file_id)

    def intact(self):
        if self.expanded_docs and self.expansion.extra_identity != file_id(self.expansion.extra):
            return False
        return self.identity == file_id(self.file) and (not self.added or self.extra_identity == file_id(self.extra))

    def connect(self):
        require(file_id(self.file)==self.identity,"Snapshot changed during service")
        db=sqlite3.connect(self.file.as_uri()+"?mode=ro&immutable=1",uri=True)
        db.row_factory=sqlite3.Row
        db.execute("pragma trusted_schema=off")
        db.execute("pragma query_only=on")
        return closing(db)

    def active(self, db, cik=None, *, subset=None):
        ids=list(self.managers.get(cik,())) if cik else subset
        if ids is not None and not ids:
            return []
        # A receipt is necessary but insufficient: both the source and its destination
        # must still match. Ordinary publications always own their manager-quarter.
        sql="""select p.document_id,p.source_hash,p.metadata_hash,p.report_json,d.source_key,d.source_url
            from direct_feed_publications p join direct_feed_documents d on d.id=p.document_id
            join feed_source_controls s on s.feed=d.feed and s.provider='sec_edgar'
            where d.feed='sec_13f' and d.status='parsed' and p.status='snapshot_holdings'
            and encode(sha256(convert_to(d.metadata_json,'UTF8')),'hex')=p.metadata_hash
            and d.content_hash=p.source_hash and p.source_generation=s.generation and s.generation=1
            and p.publish_since='2026-10-07' and s.publish_since='2026-10-07'
            and not exists(select 1 from direct_13f_queue q where q.document_id=p.document_id)"""
        if ids:
            sql+=" and p.document_id=any(:docs)"
        else:
            sql = _ALL_RECEIPTS
        rows=db.execute(text(sql),dict(docs=ids) if ids else {}).all()
        if not rows:
            return []
        stmt=select(InstitutionalFiling.cik,InstitutionalFiling.report_year,InstitutionalFiling.report_quarter,
                    InstitutionalFiling.accession_number)
        if ids:
            from sqlalchemy import func, or_
            managers={self.docs[i].cik.lstrip("0") for i in ids}
            stmt=stmt.where(or_(func.ltrim(InstitutionalFiling.cik,"0").in_(managers),
                                InstitutionalFiling.accession_number.in_([self.docs[i].accession for i in ids])))
        base=db.execute(stmt).all()
        occupied={(c.lstrip("0"),y,q) for c,y,q,a in base}
        accessions={a for c,y,q,a in base}
        visible=[]
        for doc,source,metadata,report,acc,url in rows:
            f=self.docs.get(doc)
            if f and (source,metadata,report,acc,url)==(f.source,f.metadata,f.report(),f.accession,f.url):
                if (f.cik.lstrip("0"),f.year,f.quarter) not in occupied and acc not in accessions:
                    visible.append(f)
        return visible

    def later_excluded(self, filing):
        day,period=self.excluded.get(filing.cik,("",""))
        return (day or "")>filing.day or (period or "")>filing.period

    def positions(self,f,offset,limit):
        if f.doc in getattr(self, 'expanded_docs', ()):
            return extra.positions(self.expansion, f, offset, limit, file_id)
        if f.doc in self.added:
            return extra.positions(self,f,offset,limit,file_id)
        with self.connect() as conn:
            result=[]
            for row in conn.execute("""select * from institutional_positions where filing_id=?
                    order by value_usd desc,id limit ? offset ?""",(f.doc,limit,offset)):
                pos=SimpleNamespace(**dict(row))
                pos.id=-pos.id
                pos.filing_date=date.fromisoformat(f.day)
                result.append(native.position_payload(pos))
            return result


@lru_cache(maxsize=1)
def load(folder):
    return Catalog(folder)


_load_lock = threading.Lock()


def enabled():
    folder=os.environ.get("WALNUT_13F_HOLDINGS_DIR")
    if not folder:
        return None
    try:
        # lru_cache alone permits simultaneous misses to read all three files.
        with _load_lock:
            cat=load(folder)
        if cat.intact():
            return cat
    except (ValueError,OSError,sqlite3.Error):
        pass
    # Existing customer holdings must remain accessible if the mount disappears.
    import logging
    logging.getLogger(__name__).error("Institutional additions unavailable: package validation failed")
    return None


def page_result(items,page,limit):
    return dict(items=items[:limit],page=page,limit=limit,has_next=len(items)>limit)


def profile(db,cik):
    cat=enabled()
    normal=native.normalize_cik(cik)
    active=cat.active(db,normal) if cat and normal else []
    if not active:
        return native.holder_profile(db,cik)
    f=max(active,key=lambda r:r.period)
    holder=db.get(InstitutionalHolder,normal)
    if holder and (holder.latest_report_year or 0,holder.latest_report_quarter or 0)>=(f.year,f.quarter):
        return native.holder_profile(db,cik)
    data=native.holder_payload(holder) if holder else dict(cik=normal,holder_name=cat.names[f.doc],
        holder_type=None,is_passive_like=False,quality_score=None)
    if f.doc in cat.added or f.doc in getattr(cat, 'expanded_docs', ()):
        layer = cat.expansion if f.doc in getattr(cat, 'expanded_docs', ()) else cat
        with extra.connect(layer,file_id) as conn:
            value,n=conn.execute("select sum(value_usd),count(*) from positions where filing_id=?",(f.doc,)).fetchone()
    else:
        with cat.connect() as conn:
            value,n=conn.execute("select sum(value_usd),count(*) from institutional_positions where filing_id=?",(f.doc,)).fetchone()
    require(n==f.count,"Incorrect snapshot total")
    later=cat.later_excluded(f) or any(
        cat.docs[i].period>f.period for i in cat.managers[f.cik] if cat.docs[i] not in active)
    label="SEC 13F · Holdings only"
    if later:
        label+=" · Later filing excluded"
    data.update(latest_report_year=f.year,latest_report_quarter=f.quarter,latest_filing_date=f.day,
        total_reported_value=round(value,2),total_reported_value_usd=round(value,2),holdings_count=n,
        source_label=label,newer_excluded=later,availability_status="ok",locked=False,
        top_holdings=cat.positions(f,0,10),origin=STATUS,activity_included=False)
    return data


def positions(db,cik,*,year,quarter,page,limit):
    cat=enabled()
    normal=native.normalize_cik(cik)
    active=cat.active(db,normal) if cat and normal else []
    selected={(f.year,f.quarter):f for f in active if (not year or f.year==year) and (not quarter or f.quarter==quarter)}
    if not selected:
        return native.positions_for_holder(db,cik,year=year,quarter=quarter,page=page,limit=limit)
    counts={k:r.count for k,r in selected.items()}
    if not (year and quarter):
        from app.models import InstitutionalPosition as P
        from sqlalchemy import func
        stmt=select(P.report_year,P.report_quarter,func.count()).join(InstitutionalFiling,
             P.filing_id==InstitutionalFiling.id).where(P.cik==normal,InstitutionalFiling.superseded_by.is_(None))
        for y,q,n in db.execute(stmt.group_by(P.report_year,P.report_quarter)):
            if (not year or year==y) and (not quarter or quarter==q):
                counts[y,q]=n
                selected.pop((y,q),None)
    offset=page*limit
    items=[]
    for (y,q),count in sorted(counts.items(),reverse=True):
        if offset>=count:
            offset-=count
            continue
        need=min(limit+1-len(items),count-offset)
        if (y,q) in selected:
            items.extend(cat.positions(selected[y,q],offset,need))
        else:
            while need:
                chunk=native.positions_for_holder(db,normal,year=y,quarter=q,page=offset//200,limit=200)["items"]
                part=chunk[offset%200:offset%200+need]
                require(part,"Native page changed")
                items.extend(part)
                need-=len(part)
                offset+=len(part)
        offset=0
        if len(items)>limit:
            break
    return page_result(items,page,limit)


def filings(db,cik,*,page,limit):
    cat=enabled()
    normal=native.normalize_cik(cik)
    additions=cat.active(db,normal) if cat and normal else []
    if not additions:
        return native.filings_for_holder(db,cik,page=page,limit=limit)
    rows=[f.payload() for f in additions]
    for n in range(10):
        part=native.filings_for_holder(db,normal,page=n,limit=200)
        rows.extend(part["items"])
        if not part["has_next"]:
            break
    else:
        raise ValueError("Unexpected filing history size")
    rows.sort(key=lambda r:(r["filing_date"] or "",r["id"]),reverse=True)
    return page_result(rows[page*limit:page*limit+limit+1],page,limit)


def directory(db,*,q,sort,direction,page,limit):
    cat=enabled()
    # Receipt IDs are only hints for sorting. Validate the full reports, source
    # identities and canonical precedence for every manager before returning it.
    ids=db.scalars(text("select document_id from direct_feed_publications "
                        "where status='snapshot_holdings'")).all() if cat else []
    if not ids:
        return native.list_institutional_holders(db,q=q,sort=sort,direction=direction,page=page,limit=limit)
    base={h.cik:native.holder_payload(h) for h in db.scalars(select(InstitutionalHolder))}
    needle=(q or "").strip().casefold()
    field="latest_filing_date" if sort=="latest_filing_date" else "holder_name"
    possible=[]

    def candidate(row, doc):
        if needle in (row["holder_name"] or "").casefold() or needle in row["cik"]:
            possible.append((row, doc))

    for row in base.values():
        candidate(row,None)
    for i in ids:
        f=cat.docs.get(i)
        if not f:
            continue
        row=base.get(f.cik)
        if row and (row["latest_report_year"] or 0,row["latest_report_quarter"] or 0)>=(f.year,f.quarter):
            continue
        item=dict(row) if row else dict(cik=f.cik,holder_name=cat.names[i],holder_type=None,
                                        is_passive_like=False,quality_score=None)
        item.update(latest_filing_date=f.day,latest_report_year=f.year,latest_report_quarter=f.quarter)
        candidate(item,i)
    possible.sort(key=lambda pair:(pair[0][field] or "",pair[0]["cik"]),reverse=direction!="asc")
    selected={}
    found=[]
    offset=page*limit
    for start in range(0,len(possible),160):
        batch=possible[start:start+160]
        missing={r["cik"] for r,i in batch}-selected.keys()
        selected.update(dict.fromkeys(missing))
        check=[i for cik in missing for i in cat.managers.get(cik,())]
        for f in sorted(cat.active(db,subset=check),key=lambda f:f.period):
            row=base.get(f.cik)
            if not row or (row["latest_report_year"] or 0,row["latest_report_quarter"] or 0)<(f.year,f.quarter):
                selected[f.cik]=f.doc
        found.extend(row for row,doc in batch if selected[row["cik"]]==doc)
        if len(found)>offset+limit:
            break
    return page_result(found[offset:offset+limit+1],page,limit)
