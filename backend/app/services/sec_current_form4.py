"""Bounded EDGAR current-filings discovery with official issuer and accession links."""
from datetime import date, datetime, timedelta
from hashlib import sha256
import os
import re
from xml.etree import ElementTree
from zoneinfo import ZoneInfo

from sqlalchemy import and_, cast, func
from sqlalchemy.dialects.postgresql import JSONB

from app.clients.direct_sources import DirectSourceError

URL = "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type=4&owner=include&count=100&output=atom"
SEC_ID = "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent"
NS = "{http://www.w3.org/2005/Atom}"
NY = ZoneInfo("America/New_York")
ACCESSION = r"\d{10}-\d{2}-\d{6}"
ROUTE = "sec_current_atom"
ARCHIVE = re.compile(r"https://www\.sec\.gov/Archives/edgar/data/([1-9]\d{0,9})/(\d{18})/("+ACCESSION+r")-index\.html?")


def enabled():
    return os.getenv("DIRECT_SEC_FORM4_INTRADAY_ENABLED", "").strip().lower() == "true"


def current_observation(raw, now):
    if len(raw)>1_000_000 or re.search(rb"<!\s*(DOCTYPE|ENTITY)\b", raw, re.I):
        raise DirectSourceError("Current filings feed exceeds its bounds")
    try:
        root=ElementTree.fromstring(raw)
    except (ValueError, ElementTree.ParseError) as error:
        raise DirectSourceError("Current filings feed is not valid Atom") from error
    if root.tag!=NS+"feed" or root.findtext(NS+"id")!=SEC_ID:
        raise DirectSourceError("Current filings feed identity changed")
    try:
        feed_updated=datetime.fromisoformat(root.findtext(NS+"updated",""))
    except ValueError as error:
        raise DirectSourceError("Current filings feed timestamp is invalid") from error
    if not feed_updated.tzinfo or not now-timedelta(minutes=45)<=feed_updated<=now+timedelta(minutes=1):
        raise DirectSourceError("Current filings feed timestamp is stale or in the future")
    entries=root.findall(NS+"entry")
    if len(entries)>200:
        raise DirectSourceError("Current filings entry count exceeds its bound")
    rows={}
    digest=sha256(raw).hexdigest()
    today=now.astimezone(NY).date()
    for entry in entries:
        category=entry.find(NS+"category")
        title=entry.findtext(NS+"title", "")
        if category is None or category.get("term") not in {"4","4/A"} or not title.endswith("(Issuer)"):
            continue
        form=category.get("term")
        identity=re.fullmatch(re.escape(form)+r" - (.{1,250}) \((\d{10})\) \(Issuer\)",title)
        summary=entry.findtext(NS+"summary","")
        fields=re.search(r"Filed:</b>\s*(\d{4}-\d\d-\d\d)\s*<b>AccNo:</b>\s*("+ACCESSION+r")\b",summary)
        link=next((node.get("href","") for node in entry.findall(NS+"link") if node.get("rel")=="alternate"),"")
        archive=ARCHIVE.fullmatch(link)
        if not identity or not fields or not archive:
            raise DirectSourceError("Current Form 4 issuer, original URL or filing date is unverified")
        filed,accession=fields.groups()
        cik,compact,link_accession=archive.groups()
        if (cik.zfill(10)!=identity[2] or accession!=link_accession or compact!=accession.replace("-","")
                or entry.findtext(NS+"id")!="urn:tag:sec.gov,2008:accession-number="+accession):
            raise DirectSourceError("Current Form 4 issuer and accession differ")
        try:
            filing_date=date.fromisoformat(filed)
            disseminated=datetime.fromisoformat(entry.findtext(NS+"updated",""))
        except ValueError as error:
            raise DirectSourceError("Current Form 4 filing timestamp is invalid") from error
        if (not disseminated.tzinfo or disseminated>now+timedelta(minutes=1) or filing_date>today
                or disseminated.astimezone(NY).date()<filing_date):
            raise DirectSourceError("Current Form 4 filing timestamp is inconsistent")
        if filing_date<today-timedelta(days=3):
            continue
        row=dict(key=accession,cik=identity[2],name=identity[1],form=form,filing_date=filed,
            url=link[:link.rfind("-index.")]+".txt", discovery_route=ROUTE,
            discovered_feed_sha256=digest, disseminated_at=disseminated.isoformat())
        if accession in rows and rows[accession]!=row:
            raise DirectSourceError("Current Form 4 issuer metadata is ambiguous")
        rows[accession]=row
    counts=sum(row["filing_date"]==today.isoformat() for row in rows.values())
    receipt=dict(feed_updated=feed_updated.isoformat(),latest_disseminated_at=max(
        (row["disseminated_at"] for row in rows.values()),default=None),
        issuer_accessions=len(rows),current_day_accessions=counts,entries=len(entries),feed_sha256=digest,
        status="possibly_truncated" if len(entries)>=100 else "observed" if counts else "no_same_day_entries",
        coverage_verified=False)
    return list(rows.values()), receipt


def parse_current_filings(raw, now):
    return current_observation(raw,now)[0]


def current_candidates(model, dialect, today):
    def metadata(key):
        return (cast(model.metadata_json,JSONB)[key].astext if dialect=="postgresql"
                else func.json_extract(model.metadata_json,"$."+key))
    return and_(metadata("discovery_route")==ROUTE,metadata("filing_date")==today)


def prioritize(db, query, condition, model, order, limit):
    current=list(db.scalars(query.where(condition).order_by(*order).limit(max(1,limit//2))))
    remaining=query.where(model.id.not_in(current)) if current else query
    return current+list(db.scalars(remaining.order_by(*order).limit(limit-len(current))))


def eligible(metadata, now):
    if metadata.get("discovery_route")!=ROUTE or not re.fullmatch(r"[a-f0-9]{64}",metadata.get("discovered_feed_sha256","")):
        return False
    try:
        disseminated=datetime.fromisoformat(metadata.get("disseminated_at",""))
        return bool(disseminated.tzinfo and disseminated<=now and
                    disseminated.astimezone(NY).date().isoformat()==metadata["filing_date"])
    except (KeyError,TypeError,ValueError):
        return False
