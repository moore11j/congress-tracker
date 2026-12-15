"""Bounded, resumable direct collection. All output goes to isolated staging."""
from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta, timezone

from sqlalchemy import case, or_, select

from app.clients.direct_sources import (
    DirectSourceError, HouseScanReviewRequired, Sec13FCoverMismatch, validated_ownership_xml, parse_house_index, parse_house_pdf,
    parse_issuer_material, parse_sec_index, parse_senate_html, parse_13f_submission,
)
from app.services.direct_feed_store import (
    DirectFeedDocument, DirectFeedRun, discover, dumps, record_document,
    reconcile_congress, reconcile_insider, reconcile_institutional, utcnow,
)
from app.services.official_congress import parse_house_disclosure, parse_senate_disclosure
from app.services.sec_form4 import parse_form4_xml
from app.utils.symbols import canonical_symbol
from app.services.sec_index_calendar import confirmed_closure, window_receipt
from app.services import sec_current_form4


SOURCES = ("sec_directory", "sec_company", "sec_facts", "sec_form4", "sec_13f", "house_ptr", "senate_ptr", "issuer_earnings")
DIRECTORY_URL = "https://www.sec.gov/files/company_tickers.json"


def validate_directory(data):
    if not isinstance(data, dict) or not data:
        raise DirectSourceError("SEC ticker directory is empty or malformed")
    rows, symbols = [], set()
    for item in data.values():
        symbol = canonical_symbol(item.get("ticker"))
        cik = str(item.get("cik_str") or "")
        if not symbol or not cik.isdigit() or not item.get("title"):
            raise DirectSourceError("SEC directory contains an invalid company identity")
        if symbol in symbols:
            raise DirectSourceError("SEC directory has an ambiguous symbol mapping")
        symbols.add(symbol)
        rows.append({"symbol": symbol, "cik": cik.zfill(10), "name": item["title"]})
    return rows


def _store_form4_discovery(db, metadata, *, intraday=False):
    existing=db.scalar(select(DirectFeedDocument).where(
        DirectFeedDocument.feed=="sec_form4",DirectFeedDocument.source_key==metadata["key"]))
    if existing is None:
        discover(db,"sec_form4",metadata)
        return True
    saved=json.loads(existing.metadata_json)
    if saved.get("discovery_route")==sec_current_form4.ROUTE:
        # One accession can appear under several reporting-owner CIKs in the daily index.
        # The Atom issuer URL was checked and any original is checksum-bound.
        identity=("filing_date","form","cik") if intraday else ("filing_date","form")
        if any(saved[key]!=metadata[key] for key in identity):
            raise DirectSourceError("Nightly index and staged Form 4 disagree on filing date or form")
        return False
    if not intraday:
        discover(db,"sec_form4",metadata)
        return True
    return False


def discover_sources(db, client, *, sources, start, end, symbols, issuer_registry, senate_reports, senate_client=None,
                     senate_window=None, sec_intraday=False, sec_receipt=None):
    counts, errors = {}, []
    directory = None
    if any(source in sources for source in ("sec_directory", "sec_company", "sec_facts")):
        try:
            raw = client.get(DIRECTORY_URL)
            directory = validate_directory(json.loads(raw))
            document = discover(db, "sec_directory", {"key": "us-listed", "url": DIRECTORY_URL})
            record_document(db, document, raw, raw.decode(), {"companies": directory})
            counts["sec_directory"] = len(directory)
            db.commit()
        except Exception as exc:
            db.rollback()
            errors.append({"feed": "sec_directory", "error": str(exc)[:500]})
    if directory is not None:
        lookup = {item["symbol"]: item for item in directory}
        for symbol in symbols:
            item = lookup.get(canonical_symbol(symbol))
            if not item:
                errors.append({"feed": "sec_company", "error": f"Symbol absent from SEC directory: {symbol}"})
                continue
            for feed, path in (("sec_company", "submissions/CIK{cik}.json"), ("sec_facts", "api/xbrl/companyfacts/CIK{cik}.json")):
                if feed in sources:
                    discover(db, feed, {**item, "key": item["cik"], "url": "https://data.sec.gov/" + path.format(**item)})
                    counts[feed] = counts.get(feed, 0) + 1
        db.commit()
    sec_forms = {}
    if "sec_form4" in sources:
        sec_forms.update({"4": "sec_form4", "4/A": "sec_form4"})
    if "sec_13f" in sources:
        sec_forms.update({"13F-HR": "sec_13f", "13F-HR/A": "sec_13f"})
    if sec_forms:
        current = start
        while current <= end:
            if current.weekday() < 5 and not confirmed_closure(current):
                quarter = (current.month - 1) // 3 + 1
                url = f"https://www.sec.gov/Archives/edgar/daily-index/{current.year}/QTR{quarter}/master.{current:%Y%m%d}.idx"
                try:
                    rows = parse_sec_index(client.get(url), forms=tuple(sec_forms), index_date=current)
                    day_counts = {}
                    for row in rows:
                        feed = sec_forms[row["form"]]
                        if feed=="sec_form4":
                            _store_form4_discovery(db,row)
                        else:
                            discover(db, feed, row)
                        day_counts[feed] = day_counts.get(feed, 0) + 1
                    db.commit()
                    for feed, count in day_counts.items():
                        counts[feed] = counts.get(feed, 0) + count
                except Exception as exc:
                    db.rollback()
                    for feed in sorted(set(sec_forms.values())):
                        errors.append({"feed": feed, "date": str(current), "error": str(exc)[:500]})
            current += timedelta(days=1)
    if sec_intraday and "sec_form4" in sources:
        try:
            rows, receipt=sec_current_form4.current_observation(client.get(sec_current_form4.URL),datetime.now(timezone.utc))
            if sec_receipt is not None:
                sec_receipt.update(receipt)
            added=sum(_store_form4_discovery(db,row,intraday=True) for row in rows)
            db.commit()
            counts["sec_form4"]=counts.get("sec_form4",0)+added
        except (DirectSourceError, ValueError) as exc:
            db.rollback()
            errors.append({"feed":"sec_form4","route":sec_current_form4.ROUTE,"error":str(exc)[:500]})
            if sec_receipt is not None:
                sec_receipt.update(status="unverified",coverage_verified=False)
    if "house_ptr" in sources:
        for year in range(start.year, end.year + 1):
            url = f"https://disclosures-clerk.house.gov/public_disc/financial-pdfs/{year}FD.zip"
            try:
                rows = parse_house_index(client.get(url), year)
                for row in rows:
                    if start <= date.fromisoformat(row["filing_date"]) <= end:
                        discover(db, "house_ptr", row)
                        counts["house_ptr"] = counts.get("house_ptr", 0) + 1
                db.commit()
            except Exception as exc:
                db.rollback()
                errors.append({"feed": "house_ptr", "error": str(exc)[:500]})
    if "senate_ptr" in sources:
        # Reviewed URLs remain retryable, but are not discovery completeness.
        for item in senate_reports:
            discover(db, "senate_ptr", item)
            counts["senate_ptr"] = counts.get("senate_ptr", 0) + 1
        db.commit()
        try:
            if senate_client is None:
                raise DirectSourceError('Senate session collector is not configured; reviewed URLs are not coverage')
            rows = senate_client.discover(
                start=date.fromisoformat(senate_window["start"]) if senate_window else start,
                end=date.fromisoformat(senate_window["end"]) if senate_window else end)
            for row in rows:
                discover(db, 'senate_ptr', row)
            db.commit()
            counts['senate_ptr'] = len(rows)
        except Exception as exc:
            db.rollback()
            errors.append({'feed': 'senate_ptr', 'error': str(exc)[:500]})
    if "issuer_earnings" in sources:
        for company in issuer_registry:
            for item in company.get("documents", []):
                metadata = {**item, "symbol": company["symbol"], "company_website": company["company_website"], "investor_website": company["investor_website"]}
                # Identity is company + type + fiscal period, not provider/URL.
                metadata["key"] = f"{company['symbol']}:{item['document_type']}:{item['fiscal_year']}:Q{item['fiscal_quarter']}"
                discover(db, "issuer_earnings", metadata)
                counts["issuer_earnings"] = counts.get("issuer_earnings", 0) + 1
        db.commit()
    return counts, errors


def parse_document(feed, raw, metadata):
    reasons = []
    if feed == "sec_13f":
        source_text, parsed = parse_13f_submission(raw, metadata)
        if parsed["metadata"]["is_amendment"]:
            reasons.append("13F amendment requires the existing original/supplement reconciliation")
        if parsed["metadata"]["confidential_omitted"]:
            reasons.append("13F confidential holdings omitted; absence cannot establish an exit")
        return source_text, parsed, reasons
    if feed == "sec_form4":
        source_text = validated_ownership_xml(raw, metadata)
        parsed = parse_form4_xml(source_text, accession_number=metadata["key"], source_url=metadata["url"], filing_date=date.fromisoformat(metadata["filing_date"]))
        filing = parsed["filing"]
        if metadata["form"] == "4/A" or filing.get("document_type") == "4/A":
            reasons.append("Amendment requires reconciliation with original filing")
        if filing["reporting_owner_count"] != 1:
            reasons.append("Joint ownership attribution requires review")
        if not parsed["transactions"]:
            reasons.append("No transaction rows; holding-only or unsupported filing")
        for item in parsed["transactions"]:
            if not item["transaction_date"] or not item["ticker_normalized"] or item["shares"] is None:
                reasons.append("Transaction identity incomplete")
                break
            if item["transaction_date"] > item["filing_date"]:
                reasons.append("Transaction date is after disclosure date")
                break
        return source_text, parsed, reasons
    if feed in {"house_ptr", "senate_ptr"}:
        source_text, report = (parse_house_pdf if feed == "house_ptr" else parse_senate_html)(raw, metadata)
        transactions = (parse_house_disclosure if feed == "house_ptr" else parse_senate_disclosure)(report)
        if feed == 'house_ptr' and report.get('scan_review'):
            for item, source_row in zip(transactions, report['transactions'], strict=True):
                mapping = source_row['reviewed_security_mapping']
                item['ticker_normalized'] = mapping['ticker']
                item['symbol_resolution_status'] = 'reviewed_sec_listing'
                # No ticker was printed on this form. Preserve ticker_raw=None
                # and retain the listing evidence in source_report.
        if feed == 'house_ptr' and report.get('preparation_review'):
            # Candidate asset names must not acquire tickers via the ordinary
            # known-issuer fallback. Only economic fields have been reviewed.
            from app.clients.house_ptr_preparation import HOLD
            reasons.append(HOLD)
            for item in transactions:
                item['ticker_normalized'] = None
                item['symbol_resolution_status'] = 'scan_security_review_required'
                item['asset_type_normalized'] = 'unresolved'
        if report.get("amendment_flag"):
            reasons.append("Congress amendment requires original filing reconciliation")
        for item in transactions:
            if not item["disclosure_date"] or not item["transaction_date"] or item["amount_low"] is None or not item["transaction_type_normalized"]:
                reasons.append("Congress transaction fields incomplete")
                break
            if item["transaction_date"] > item["disclosure_date"]:
                reasons.append("Transaction date is after disclosure date")
                break
            if item["asset_type_normalized"] == "stock" and not item["ticker_normalized"]:
                reasons.append("Unresolved stock symbol")
            if item["asset_type_normalized"] == "unresolved" and not report.get("preparation_review"):
                reasons.append("Unresolved asset classification")
        hashes = [item['normalized_hash'] for item in transactions]
        if len(set(hashes)) != len(hashes):
            reasons.append('Congress source row identity is repeated')
        return source_text, {"metadata": metadata, "transactions": transactions, "source_report": report}, reasons
    if feed in {"sec_company", "sec_facts"}:
        parsed = json.loads(raw)
        if str(parsed.get("cik", "")).zfill(10) != metadata["cik"]:
            raise DirectSourceError("SEC response CIK does not match request")
        if feed == "sec_company":
            parsed = {key: parsed.get(key) for key in ("cik", "name", "tickers", "exchanges", "sic", "sicDescription", "website", "investorWebsite", "fiscalYearEnd")}
            # SIC remains SIC; it is not represented as a vendor's sector taxonomy.
            if not parsed.get("name") or not parsed.get("tickers"):
                reasons.append("SEC company identity incomplete")
        elif not parsed.get("facts", {}).get("us-gaap"):
            reasons.append("No US GAAP company facts; taxonomy coverage requires review")
        return raw.decode(), parsed, reasons
    if feed == "issuer_earnings":
        source_text, parsed = parse_issuer_material(raw, metadata)
        return source_text, parsed, reasons
    raise DirectSourceError(f"Unsupported direct source: {feed}")


def _issuer_static_keys(registry):
    return [f"{company['symbol']}:{item['document_type']}:{item['fiscal_year']}:Q{item['fiscal_quarter']}"
            for company in registry for item in company.get("documents", [])]


def _issuer_static_due(db, registry, *, recheck_hours):
    """Reserve existing reviewed coverage a turn even during discovery backlog."""
    keys = _issuer_static_keys(registry)
    if not keys:
        return False
    checked = dict(db.execute(select(DirectFeedDocument.source_key, DirectFeedDocument.checked_at).where(
        DirectFeedDocument.feed == 'issuer_earnings', DirectFeedDocument.source_key.in_(keys))).all())
    cutoff = utcnow() - timedelta(hours=max(24, recheck_hours))
    for key in keys:
        stamp = checked.get(key)
        if stamp is None:
            return True
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=cutoff.tzinfo)
        if stamp <= cutoff:
            return True
    return False


def collect_direct_feeds(db, client, *, sources=SOURCES, start, end, symbols=(), issuer_registry=(), senate_reports=(), senate_client=None, limit=25, recheck_hours=24, retry_failed=False, recover_senate_window=False, sec_intraday=False):
    if not 1 <= limit <= 200 or not 1 <= recheck_hours <= 720 or end < start or (end - start).days > 93:
        raise ValueError("Invalid direct feed collection bounds")
    if not set(sources).issubset(SOURCES):
        raise ValueError("Unknown direct source")
    senate_window = None
    if recover_senate_window and "senate_ptr" in sources:
        from app.services.senate_discovery_recovery import plan_window
        senate_window = plan_window(db, start=start, end=end, now=utcnow())
    run = DirectFeedRun(report_json=dumps({"sources": sources, "start": start, "end": end, "symbols": symbols}))
    db.add(run)
    db.commit()
    run_id = run.id
    discovery_receipt = {'attempted': 0, 'processed': 0, 'errors': []}
    if 'issuer_earnings' in sources and os.getenv('ISSUER_TRANSCRIPT_DISCOVERY_ENABLED', '0') == '1':
        from app.services.issuer_discovery import collect_discovery
        # Discovery and reviewed pages share the same request allowance. Keep
        # one due reviewed page eligible while a large discovery queue drains;
        # failure/cooldown still stops the remaining work and daily retry bounds
        # remain unchanged. Unused discovery capacity is available below.
        reserved = int(_issuer_static_due(db, issuer_registry, recheck_hours=recheck_hours))
        discovery_receipt = collect_discovery(db, client, issuer_registry,
            limit=limit-reserved, recheck_hours=recheck_hours)
        discovery_receipt['reserved_static_requests'] = reserved
    sec_receipt={}
    if sec_intraday and hasattr(client,"sec_retry_after_until"):
        prior=list(db.scalars(select(DirectFeedRun.report_json).where(
            DirectFeedRun.report_json.contains('"sec_retry_after_until"')).order_by(DirectFeedRun.id.desc()).limit(16)))
        pauses=[datetime.fromisoformat(entry["sec_retry_after_until"]) for raw in prior
                if (entry:=json.loads(raw)).get("sec_retry_after_until")]
        if pauses:
            client.sec_retry_after_until=max(pauses)
    discovered, errors = discover_sources(db, client, sources=sources, start=start, end=end, symbols=symbols,
                                          issuer_registry=issuer_registry, senate_reports=senate_reports, senate_client=senate_client, senate_window=senate_window,
                                          sec_intraday=sec_intraday,sec_receipt=sec_receipt)
    errors.extend(discovery_receipt['errors'])
    senate_discovery_errors = [error for error in errors if error.get("feed") == "senate_ptr"]
    processed = discovery_receipt['processed']
    results = {'parsed': processed} if processed else {}
    cutoff = utcnow() - timedelta(hours=recheck_hours)
    failed_cutoff = utcnow() - timedelta(hours=1)
    # A per-feed budget prevents one large SEC day starving Congress or earnings.
    for feed in sources:
        if feed == "sec_directory":
            continue
        if feed == "senate_ptr" and any(str(error.get("error", "")).startswith((
                "Source transport failed", "Source HTTP 403:", "Source HTTP 429:"))
                for error in senate_discovery_errors):
            # Discovery already established the source is unavailable this run.
            # Preserve staged originals and retry on the next scheduled run.
            continue
        eligible = or_(DirectFeedDocument.status == "pending", DirectFeedDocument.checked_at.is_(None), DirectFeedDocument.checked_at < cutoff,
                       (DirectFeedDocument.status == 'failed') & (DirectFeedDocument.checked_at <= failed_cutoff),
                       DirectFeedDocument.status == "failed" if retry_failed else False)
        scope = DirectFeedDocument.feed == feed
        if feed == "issuer_earnings":
            feed_limit = 0 if discovery_receipt.get('stop_reason') else max(0, limit-discovery_receipt['attempted'])
            # The approved issuer bound includes failed pages and explicit retries.
            # Removed registry entries must not remain fetchable from old staging.
            reviewed_keys = _issuer_static_keys(issuer_registry)
            scope = scope & DirectFeedDocument.source_key.in_(reviewed_keys)
            issuer_cutoff = utcnow() - timedelta(hours=max(24, recheck_hours))
            eligible = or_(DirectFeedDocument.checked_at.is_(None), DirectFeedDocument.checked_at <= issuer_cutoff)
        else:
            feed_limit = limit
        if feed.startswith("sec_") and (resume:=getattr(client,"sec_retry_after_until",None)) and resume>datetime.now(timezone.utc):
            continue
        query=select(DirectFeedDocument.id).where(scope,eligible)
        order=[case((DirectFeedDocument.status=="pending",0),(DirectFeedDocument.status=="failed",1),else_=2),
               DirectFeedDocument.checked_at.asc().nullsfirst(),DirectFeedDocument.id.asc()]
        if feed=="sec_form4" and sec_intraday:
            allow_current=sec_current_form4.current_candidates(DirectFeedDocument,db.get_bind().dialect.name,
                datetime.now(timezone.utc).astimezone(sec_current_form4.NY).date().isoformat())
            ids=sec_current_form4.prioritize(db,query,allow_current,DirectFeedDocument,order,feed_limit)
        else:
            ids=list(db.scalars(query.order_by(*order).limit(feed_limit)))
        for document_id in ids:
            document = db.get(DirectFeedDocument, document_id)
            document.attempts += 1
            metadata = json.loads(document.metadata_json)
            source_url = document.source_url
            if feed == 'issuer_earnings':
                document.checked_at, document.status = utcnow(), 'pending'
            # Persist one attempt and release the connection before source I/O.
            # The detached advisory collector lock still serializes collectors.
            # Other feeds retain their prior status until a complete result exists.
            db.commit()
            try:
                raw = (senate_client if feed == 'senate_ptr' and senate_client else client).get(source_url)
                try:
                    text, parsed, reasons = parse_document(feed, raw, metadata)
                except HouseScanReviewRequired as exc:
                    if feed != 'house_ptr':
                        raise
                    # Retain the exact unreadable original for review. No rows
                    # are inferred; ordinary quarantine rechecks still apply.
                    error = f"{type(exc).__name__}: {exc}"
                    record_document(db, document, raw, '',
                        {'metadata': metadata, 'transactions': [],
                         'validation': {'status': 'held',
                            'reason_code': 'house_scan_review_required',
                            'page_count': exc.page_count}}, reasons=[error])
                    db.commit()
                    errors.append({'feed': feed, 'key': document.source_key, 'error': error})
                    processed += 1
                    results['quarantined'] = results.get('quarantined', 0) + 1
                    continue
                except Sec13FCoverMismatch as exc:
                    if feed != 'sec_13f':
                        raise
                    # Keep rejected originals for review; no holdings become
                    # publishable and normal quarantine recheck bounds apply.
                    error = f"{type(exc).__name__}: {exc}"
                    record_document(db, document, raw, raw.decode('utf-8'),
                        {'metadata': metadata, 'positions': [],
                         'validation': {'status': 'held', 'reason': str(exc), **exc.details}},
                        reasons=[error])
                    db.commit()
                    errors.append({'feed': feed, 'key': document.source_key, 'error': error})
                    processed += 1
                    results['quarantined'] = results.get('quarantined', 0) + 1
                    continue
                record_document(db, document, raw, text, parsed, reasons=reasons)
                if feed == "sec_form4":
                    document.reconciliation_json = dumps(reconcile_insider(db, parsed))
                elif feed == "sec_13f":
                    document.reconciliation_json = dumps(reconcile_institutional(db, parsed))
                elif feed in {"house_ptr", "senate_ptr"}:
                    if parsed.get('source_report', {}).get('preparation_review'):
                        document.reconciliation_json = dumps({'status': 'held',
                            'reason': 'Economic transcription awaits description and security review'})
                    else:
                        document.reconciliation_json = dumps(reconcile_congress(db, parsed))
                reconciliation = json.loads(document.reconciliation_json or "{}")
                if (feed == 'sec_form4' and not reasons and
                        (reconciliation.get('ambiguous') or reconciliation.get('existing_only_ids'))):
                    from app.services.sec_form4_recollection import reconcile_published_original
                    verified = reconcile_published_original(db, document, raw, parsed)
                    if verified is not None:
                        reconciliation = verified
                        document.reconciliation_json = dumps(verified)
                if reconciliation.get("ambiguous") or reconciliation.get("existing_only_ids"):
                    document.status = "quarantined"
                    document.error = "; ".join(filter(None, [document.error,
                        "Existing records differ from source; canonical reconciliation required"]))
                processed += 1
                results[document.status] = results.get(document.status, 0) + 1
                db.commit()
            except Exception as exc:
                db.rollback()
                document = db.get(DirectFeedDocument, document_id)
                document.status = "failed"
                document.checked_at = utcnow()
                document.error = f"{type(exc).__name__}: {exc}"[:1000]
                # Retain a prior successful revision for diagnosis, but never
                # report failed refreshes as fresh or erase missing coverage.
                errors.append({"feed": feed, "key": document.source_key, "error": document.error})
                db.commit()
                # A denied/cooling/unreachable source must not trigger hundreds
                # of identical failing requests in one scheduled run.
                if isinstance(exc, DirectSourceError) and str(exc).startswith((
                        'Source transport failed', 'Source cooldown', 'Source HTTP 403:', 'Source HTTP 429:')):
                    break
    unresolved_sources = list(sources)
    if 'issuer_earnings' in sources and os.getenv('ISSUER_TRANSCRIPT_DISCOVERY_ENABLED', '0') == '1':
        unresolved_sources.extend(['issuer_earnings_index', 'issuer_earnings_event'])
    unresolved = list(db.scalars(select(DirectFeedDocument).where(
        DirectFeedDocument.feed.in_(unresolved_sources),
        DirectFeedDocument.status.in_(("pending", "failed", "quarantined")),
    )))
    report = {"sources": sources, "window": {"start": start, "end": end}, "symbols": symbols,
              "issuer_discovery": discovery_receipt,
              "discovered": discovered, "processed": processed, "results": results,
              "pending_documents": sum(row.status == "pending" for row in unresolved),
              "unresolved_documents": len(unresolved), "errors": errors, "public_writes": 0,
              "cutover_ready": False, "fmp_disabled": False}
    if sec_intraday:
        report["sec_current_discovery"]=sec_receipt
        if (resumes:=getattr(client,"sec_retry_after_until",None)) and resumes>datetime.now(timezone.utc):
            report["sec_retry_after_until"]=resumes.isoformat()
    if {'sec_form4', 'sec_13f'} & set(sources):
        report['sec_index_calendar'] = window_receipt(start, end)
    if senate_client is not None:
        report['senate_discovery'] = senate_client.search_receipt
    if senate_window is not None:
        from app.services.senate_discovery_recovery import finish_window
        report['senate_recovery'] = finish_window(db, plan=senate_window,
            receipt=report.get('senate_discovery'), errors=senate_discovery_errors,
            run_id=run_id, now=utcnow())
    run = db.get(DirectFeedRun, run_id)
    run.status = "partial" if errors or unresolved or (senate_window is not None and not report["senate_recovery"]["caught_up"]) else "collected"
    run.finished_at = utcnow()
    run.report_json = dumps(report)
    db.commit()
    return {"run_id": run_id, "status": run.status, **report}
