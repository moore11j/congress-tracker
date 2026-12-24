"""Independent replay of the frozen c789f37e queue regression benchmark."""
from datetime import date
import json
import hashlib
from sqlalchemy import insert
from sqlalchemy.orm import Session
from app.models import InstitutionalPosition
from app.db import Base
from app.services import direct_13f_queue as queue, direct_13f_preparation as prep
from app.services.direct_13f_change_guard import provision
from app.services.direct_feed_store import DirectFeedDocument as Doc, DirectFeedRevision as Revision
from app.services.feed_source_control import select_feed_source
from common import local, save, require, BOUNDARY
import drain

# Copied without changes from tests/test_direct_13f_{publication,queue}.py
CIK = '0001092903'


def document(*, quarter=3, serial=1, rows=None, confidential=False, amendment=False, filed=None):
    period = '09-30-2026' if quarter == 3 else '06-30-2026'
    filed = filed or ('2026-10-06' if quarter == 3 else '2026-08-06')
    accession = f'0001096906-26-{serial:06}'
    form = '13F-HR/A' if amendment else '13F-HR'
    rows = rows or [('000361105', 10_000_000, 100_000_000, '')]
    body = ''.join(f'''<infoTable><nameOfIssuer>Example</nameOfIssuer><titleOfClass>COM</titleOfClass>
        <cusip>{cusip}</cusip><value>{value}</value><shrsOrPrnAmt><sshPrnamt>{shares}</sshPrnamt>
        <sshPrnamtType>SH</sshPrnamtType></shrsOrPrnAmt>{f'<putCall>{option}</putCall>' if option else ''}</infoTable>'''
        for cusip, shares, value, option in rows)
    raw = f'''<SEC-HEADER>ACCESSION NUMBER: {accession}
FILED AS OF DATE: {filed.replace('-', '')}</SEC-HEADER>
<DOCUMENT><FILENAME>primary.xml
<XML><edgarSubmission><headerData><submissionType>{form}</submissionType><filerInfo><filer><credentials>
<cik>{CIK}</cik></credentials></filer></filerInfo></headerData><formData><coverPage>
<reportCalendarOrQuarter>{period}</reportCalendarOrQuarter></coverPage><summaryPage>
<tableEntryTotal>{len(rows)}</tableEntryTotal><tableValueTotal>{sum(r[2] for r in rows)}</tableValueTotal>
<isConfidentialOmitted>{str(confidential).lower()}</isConfidentialOmitted></summaryPage></formData></edgarSubmission></XML></DOCUMENT>
<DOCUMENT><FILENAME>holdings.xml
<XML><informationTable>{body}</informationTable></XML></DOCUMENT>'''.encode()
    return {'feed': 'sec_13f', 'raw': raw, 'content_hash': hashlib.sha256(raw).hexdigest(),
        'metadata': {'key': accession, 'cik': CIK, 'name': 'Example Manager', 'form': form, 'filing_date': filed,
                     'url': f'https://www.sec.gov/Archives/edgar/data/{int(CIK)}/{accession}.txt'}}


def original(i, count):
    # Group by quarter to exercise a mixed historical inventory.
    period = (i - 1) * 12 // count if count >= 1000 else 0
    year = 2023 + period // 4
    month = (period % 4 + 1) * 3
    day = 31 if month in (3, 12) else 30
    filed = date(year + int(month == 12), month % 12 + 1, 24).isoformat()
    cik = f"{5000000+i:010d}"
    rows = [("000361105", 100, 1000 if i % 10 else 1000000, "")]
    if i % 10:
        rows += [("000361106", 10, 100, ""), ("000361106", 20, 200, "")]
        if i % 7 == 0:
            rows.append(("037833100", 10, 100, ""))
        if i % 100 == 1:
            rows.extend((str(100000000+j), 100, 1000, "") for j in range(505))
    d = document(serial=i, quarter=2, filed=filed, rows=rows)
    raw = d["raw"].replace(CIK.encode(), cik.encode()).replace(
        b"06-30-2026", f"{month:02}-{day:02}-{year}".encode())
    meta = d["metadata"]
    meta.update(cik=cik, url=f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{meta['key']}.txt")
    digest = hashlib.sha256(raw).hexdigest()
    return (dict(id=i, feed="sec_13f", source_key=meta["key"], source_url=meta["url"],
                 metadata_json=json.dumps(meta), content_hash=digest, status="parsed"),
            dict(id=i, document_id=i, content_hash=digest, source_text="", source_bytes=raw, parsed_json="{}"))



def main():
    engine = local()
    Base.metadata.create_all(engine)
    prep.ensure_prepared_13f_schema(engine)
    queue.queue_metadata.create_all(engine)
    with engine.begin() as c:
        provision(c)
    ids = list(range(1,5001))
    with Session(engine) as db:
        select_feed_source(db, feed="sec_13f", provider="sec_edgar", publish_since=date.fromisoformat(BOUNDARY),
                           expected_generation=0, reason="Offline parity")
        for i,(cusip,symbol) in enumerate([("000361105","AAA"),("000361106","BBB")]):
            db.add(InstitutionalPosition(filing_id=990001+i, cik="0000000999", cusip=cusip,
                normalized_symbol=symbol, symbol=symbol, shares=1, value_usd=10, report_year=2022,
                report_quarter=4, filing_date=date(2023,2,1)))
        db.commit()
        for first in range(1,5001,200):
            docs, revs = zip(*(original(i,5000) for i in range(first,first+200)))
            db.execute(insert(Doc), list(docs))
            db.execute(insert(Revision), list(revs))
            db.commit()
        while True:
            step = prep.advance_preparation(db)
            db.commit()
            if step["status"] == "sweep_complete":
                break
        plan = queue.enqueue(db, ids=ids, identifier_documents=[], use_staged_references=False,
                             check=lambda phase: True)
        save("plan.json", dict(plan=plan, ids=ids, peers=len(ids)))
    result = drain.run(engine, synthetic=True)
    require(result["decisions_sha256"]=="dc89ceb85b13d22a9e114d73f0251e07e19276eb91fb324f40f626cd6601b0bf"
            and result["positions"]==34893 and result["counts"]==dict(published=3814,waiting=686,held=500),
            "Original publisher decision drift")
    print("Full synthetic decision parity verified")


if __name__ == "__main__":
    main()
