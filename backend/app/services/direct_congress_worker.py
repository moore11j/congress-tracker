"""Atomic official Congress publication with complete filing row bindings."""
from datetime import date, datetime, timezone
import hashlib
import json
import re
from zoneinfo import ZoneInfo

from pypdf.errors import PdfReadError
from sqlalchemy import case, func, select, or_

from app.clients.direct_sources import DirectSourceError
from app.models import Event, Filing, Member, Security, Transaction
from app.services.direct_feed_store import DirectFeedDocument, DirectFeedRevision, dumps
from app.services.direct_feed_worker import DirectFeedPublication
from app.services.direct_feed_collection import parse_document
from app.services.direct_congress_reconciliation import document_identity, resolve_direct_member, reconcile_direct_congress, _key
from app.services.direct_congress_repair import CongressRowBinding, filing_state, _record, _event_matches
from app.services.feed_source_control import writer_transaction, DIRECT_PROVIDERS
from app.services.feed_pnl_enrichment import enqueue_feed_pnl_enrichment_for_event
from app.services.feed_cache_epoch import bump_feed_events_epoch
from app.backfill_events_from_trades import _congress_event_from_transaction


def _hash(value):
    return hashlib.sha256(dumps(value).encode()).hexdigest()


def _source_common_stock_proof(feed, row, security):
    """Resolve two legacy issuer labels only with an explicit original stock row.

    A symbol-level option label can describe an older transaction, while REIT
    describes the issuer. Neither changes a verified common-stock row into an
    option. Fund/ETF and unknown conflicts stay held; the shared Security row
    and previously recorded transactions/events are never changed here.
    """
    if (feed != 'house_ptr' or (security.asset_class or '').strip().lower() not in {'stock option', 'reit'}
            or row.get('asset_type_raw') != 'stock' or row.get('asset_type_normalized') != 'stock'
            or row.get('amendment_flag') or row.get('ticker_normalized') != security.symbol):
        return None
    from app.services.official_congress import CONGRESS_ROW_PARSER_VERSION
    if row.get('parser_version') != CONGRESS_ROW_PARSER_VERSION:
        return None
    names = [str(row.get(key) or '').strip() for key in ('issuer_name_raw', 'security_name_raw')]
    if not names[0] or (names[1] and names[0] != names[1]):
        return None
    match = re.fullmatch(r'(.+?)\s*[-,]?\s+Common Stock\s+\(' + re.escape(security.symbol) + r'\)', names[0], re.I)
    name_key = lambda value: ''.join(re.findall(r'[a-z0-9]+', value.casefold()))
    if not match or not name_key(security.name) or name_key(match[1]) != name_key(security.name):
        return None
    return {'basis': 'official_house_common_stock_v1', 'source_line_ref': row['source_line_ref'],
            'source_asset_type': row['asset_type_raw'], 'security_asset_class': security.asset_class}


class MalformedCongressDocument(ValueError):
    """The staged filing cannot be identified or its original cannot be verified."""


class CongressMemberIdentityConflict(ValueError):
    def __init__(self, reviewed, stored):
        super().__init__('Existing member chamber/state conflicts with disclosed identity')
        self.identity = {'bioguide_id': reviewed['bioguide_id'],
                         'disclosed_chamber': reviewed['chamber'], 'disclosed_state': reviewed['state'],
                         'stored_chamber': stored.chamber, 'stored_state': stored.state}


def _context(db, url, member):
    state = filing_state(db, url)
    stored = db.scalar(select(Member).where(Member.bioguide_id == member['bioguide_id']))
    if stored and (stored.chamber != member['chamber'] or stored.state != member['state']):
        raise CongressMemberIdentityConflict(member, stored)
    if stored:
        rows = list(db.scalars(select(Event).where(Event.member_bioguide_id == stored.bioguide_id).order_by(Event.id).limit(20001)))
        trades = list(db.scalars(select(Transaction).where(Transaction.member_id == stored.id).order_by(Transaction.id).limit(20001)))
        if len(rows) > 20000 or len(trades) > 20000:
            raise ValueError('Member population exceeds bounded Congress publication scope')
        state['events'] = list({e['id']: e for e in state['events'] + [_record(r) for r in rows]}.values())
        state['member_trades'] = [_record(r) for r in trades]
        state['member_securities'] = {r.id: _record(r) for r in db.scalars(select(Security).where(Security.id.in_({t.security_id for t in trades if t.security_id})))}
    return state, stored


def _canonical_hash(db, url, *, include_bindings=True):
    state = filing_state(db, url)
    # Outcomes and mutable ranking/enrichment fields do not define identity.
    state.pop('outcomes')
    event_fields = ('id', 'event_type', 'ts', 'event_date', 'symbol', 'member_bioguide_id', 'chamber',
                    'source_provider', 'source_filing_id', 'source_document_url', 'trade_type',
                    'transaction_type', 'amount_min', 'amount_max', 'payload_json')
    state['events'] = [{k: row[k] for k in event_fields} for row in state['events']]
    if include_bindings:
        state['bindings'] = [_record(r) for r in db.scalars(select(CongressRowBinding).where(
            CongressRowBinding.source_url == url).order_by(CongressRowBinding.source_line_ref))]
    return _hash(state)


def _existing_treasury_bill_matches(event, row, member, transaction_id, filing_id):
    """Adopt an already classified Treasury event, never project it as equity."""
    from app.services.event_availability import available_event_date
    payload=json.loads(event.get('payload_json') or '{}')
    if (row['asset_type_normalized']!='treasury_bill' or row['ticker_normalized']
            or event.get('event_type')!='congress_treasury_trade' or event.get('symbol')
            or event.get('member_bioguide_id')!=member['bioguide_id'] or event.get('chamber')!=member['chamber']
            or payload.get('transaction_id')!=transaction_id or payload.get('filing_id')!=filing_id
            or payload.get('security_id') is not None or payload.get('symbol') or payload.get('ticker')
            or payload.get('asset_class')!='treasury' or payload.get('instrument_type')!='treasury_bill'
            or (payload.get('member') or {}).get('bioguide_id')!=member['bioguide_id']
            or (payload.get('member') or {}).get('chamber')!=member['chamber']
            or document_identity(payload.get('document_url'))!=document_identity(row['document_url'])
            or (event.get('source_document_url') and document_identity(event['source_document_url'])!=document_identity(row['document_url']))):
        return False
    source_key=_key(day=row['transaction_date'],owner=row['owner_normalized'],action=row['transaction_type_normalized'],
        lower=row['amount_low'],upper=row['amount_high'],symbol=None,description=row['issuer_name_raw'] or row['security_name_raw'])
    event_key=_key(day=payload.get('trade_date'),owner=payload.get('owner_type'),
        action=event.get('trade_type') or event.get('transaction_type'),lower=event.get('amount_min'),
        upper=event.get('amount_max'),symbol=None,description=payload.get('security_description'))
    day=str(row['disclosure_date'])[:10]
    available=available_event_date(payload,date.fromisoformat(day))
    return (source_key==event_key and available is not None
        and str(event.get('ts'))[:10]==available.isoformat() and str(event.get('event_date'))[:10]==day
        and payload.get('filing_date')==day and payload.get('report_date')==day)


def _project(db, document, metadata, raw, directory, boundary):
    try:
        _, parsed, reasons = parse_document(document.feed, raw, metadata)
    except (DirectSourceError, PdfReadError) as error:
        return {'status': 'held', 'reason': 'Verified original could not be parsed',
                'code': 'source_parse_failed', 'parser_error': type(error).__name__}
    if reasons:
        return {'status': 'held', 'reasons': reasons}
    member_result = resolve_direct_member(metadata, document.feed.split('_')[0], directory)
    if member_result['status'] != 'resolved':
        return member_result
    member = member_result['member']
    day = date.fromisoformat(metadata['filing_date'])
    if day < boundary or day >= datetime.now(timezone.utc).astimezone(ZoneInfo('America/New_York')).date():
        return {'status': 'held', 'reason': 'Filing falls outside completed publication days'}
    if document.feed == 'senate_ptr':
        from app.services.senate_backup_publication import verify_original_recovery
        recovery_hold = verify_original_recovery(db, document, raw)
        if recovery_hold is not None:
            return recovery_hold
    rows = parsed['transactions']
    if any(r['amendment_flag'] or r['asset_type_normalized'] in {'unresolved', 'option', 'etf', 'etn'}
           or r['transaction_type_normalized'] not in {'purchase', 'sale'}
           or (r['asset_type_normalized'] == 'stock' and not r['ticker_normalized'])
           or (r['asset_type_normalized'] != 'stock' and r['ticker_normalized']) for r in rows):
        return {'status': 'held', 'reason': 'Instrument/action/amendment needs explicit publication handling'}
    try:
        state, stored = _context(db, metadata['url'], member)
    except CongressMemberIdentityConflict as error:
        return {'status': 'held', 'reason': str(error), 'code': 'member_identity_conflict', 'identity': error.identity}
    plan = reconcile_direct_congress(parsed, member, **{k: state[k] for k in ('filings', 'transactions', 'events', 'members', 'securities')})
    if plan['status'] == 'held':
        return plan
    existing_bindings = list(db.scalars(select(CongressRowBinding).where(CongressRowBinding.source_url == metadata['url'])))
    if existing_bindings:
        matches = {r['source_line_ref']: r for r in plan['matched']}
        normalized = {r['source_line_ref']: r['normalized_hash'] for r in rows}
        if plan['status'] != 'existing' or len(existing_bindings) != len(rows) or any(
                b.source_line_ref not in matches or b.source_hash != document.content_hash
                or b.normalized_hash != normalized[b.source_line_ref]
                or b.transaction_id != matches[b.source_line_ref]['transaction_id']
                or ([b.event_id] if b.event_id else []) != matches[b.source_line_ref]['event_ids'] for b in existing_bindings):
            return {'status': 'held', 'reason': 'Prior repair bindings conflict with source/canonical population'}
    if plan['status'] == 'new':
        # Catch unprojected provider transactions too, including legacy URLs
        # that were missing or different. Do not guess cross-filing identity.
        source_keys = {_key(day=r['transaction_date'], owner=r['owner_normalized'], action=r['transaction_type_normalized'],
            lower=r['amount_low'], upper=r['amount_high'], symbol=r['ticker_normalized'], description=r['issuer_name_raw'] or r['security_name_raw']) for r in rows}
        for trade in state.get('member_trades', []):
            security = state.get('member_securities', {}).get(trade['security_id'], {})
            key = _key(day=trade['trade_date'], owner=trade['owner_type'], action=trade['transaction_type'],
                lower=trade['amount_range_min'], upper=trade['amount_range_max'], symbol=security.get('symbol'), description=trade['description'] or security.get('name'))
            if key in source_keys:
                return {'status': 'held', 'reason': 'Source economics overlap another legacy transaction; verify filing identity'}
    matched = {r['source_line_ref']: r for r in plan['matched']}
    event_by_id = {e['id']: e for e in state['events']}
    securities = {}
    classification_proofs = {}
    for row in rows:
        if row['asset_type_normalized'] == 'stock':
            if plan['status'] == 'existing':
                match = matched[row['source_line_ref']]
                if len(match['event_ids']) != 1 or not _event_matches(event_by_id[match['event_ids'][0]], row, member,
                        match['transaction_id'], plan['filing_ids'][0], correct_disclosure=True):
                    return {'status': 'held', 'reason': 'Existing public event conflicts with verified source row'}
            security = db.scalar(select(Security).where(Security.symbol == row['ticker_normalized']))
            if security and (security.asset_class or '').lower() not in {'stock', 'stocks', 'equity'}:
                proof = _source_common_stock_proof(document.feed, row, security)
                if proof is None:
                    return {'status': 'held', 'reason': 'Existing security classification conflicts'}
                classification_proofs[row['source_line_ref']] = proof
            securities[row['ticker_normalized']] = security
        elif plan['status'] == 'existing' and matched[row['source_line_ref']]['event_ids']:
            match=matched[row['source_line_ref']]
            if len(match['event_ids'])!=1 or not _existing_treasury_bill_matches(
                    event_by_id[match['event_ids'][0]],row,member,match['transaction_id'],plan['filing_ids'][0]):
                return {'status': 'held', 'reason': 'Existing non-stock event requires explicit reconciliation'}
    event_ids, transaction_ids = [], []
    if plan['status'] == 'new':
        if stored is None:
            stored = Member(**{k: member[k] for k in ('bioguide_id', 'first_name', 'last_name', 'chamber', 'party', 'state')})
            db.add(stored); db.flush()
        filing = Filing(member_id=stored.id, source=DIRECT_PROVIDERS[document.feed], filing_date=day,
                        document_url=metadata['url'], document_hash=document.content_hash)
        db.add(filing); db.flush()
    for row in rows:
        event_id = None
        if plan['status'] == 'new':
            security = securities.get(row['ticker_normalized'])
            if row['asset_type_normalized'] == 'stock' and security is None:
                security = Security(symbol=row['ticker_normalized'], name=row['issuer_name_raw'] or row['security_name_raw'] or row['ticker_normalized'], asset_class='stock')
                db.add(security); db.flush()
                securities[row['ticker_normalized']] = security
            tx = Transaction(filing_id=filing.id, member_id=stored.id, security_id=security.id if security else None,
                owner_type=row['owner_normalized'], transaction_type=row['transaction_type_normalized'],
                trade_date=date.fromisoformat(str(row['transaction_date'])[:10]), report_date=day,
                amount_range_min=row['amount_low'], amount_range_max=row['amount_high'],
                description=row['issuer_name_raw'] or row['security_name_raw'])
            db.add(tx); db.flush()
            transaction_id = tx.id
            if security:
                event = _congress_event_from_transaction(tx, filing, stored, security)
                event.source_provider = DIRECT_PROVIDERS[document.feed]
                event.source_filing_id = row['normalized_hash']
                event.source_document_url = metadata['url']
                event.parser_version = row['parser_version']
                event.provider_priority = 10
                payload = json.loads(event.payload_json)
                payload.update(source_line_ref=row['source_line_ref'], normalized_hash=row['normalized_hash'],
                    source_sha256=document.content_hash, source_transaction_type=row['transaction_type_raw'],
                    source_asset_type=row['asset_type_raw'])
                if row['source_line_ref'] in classification_proofs:
                    payload['source_security_classification'] = classification_proofs[row['source_line_ref']]
                # A newly published direct record was not available to Walnut
                # at its older transaction/filing date. Retain the official
                # event_date, but index its arrival and execution availability.
                published_at = datetime.now(timezone.utc)
                event.ts = published_at
                payload['source_availability'] = {
                    'date': published_at.date().isoformat(), 'basis': 'direct_publication',
                    'observed_at': published_at.isoformat(),
                    'source_discovered_at': document.first_seen_at.isoformat(),
                }
                event.payload_json = dumps(payload)
                db.add(event); db.flush()
                enqueue_feed_pnl_enrichment_for_event(db, event, source='direct_congress', reason='event_insert', use_current_session=True)
                event_id = event.id
        else:
            match = matched[row['source_line_ref']]
            transaction_id = match['transaction_id']
            event_id = match['event_ids'][0] if match['event_ids'] else None
        if not existing_bindings:
            db.add(CongressRowBinding(source_url=metadata['url'], source_line_ref=row['source_line_ref'],
                source_hash=document.content_hash, normalized_hash=row['normalized_hash'], transaction_id=transaction_id, event_id=event_id))
        transaction_ids.append(transaction_id)
        if event_id is not None:
            event_ids.append(event_id)
    db.flush()
    if plan['status'] == 'new' and event_ids:
        bump_feed_events_epoch(reason='direct_congress', db=db)
    return {'status': 'published' if plan['status'] == 'new' else 'existing', 'event_ids': sorted(event_ids),
            'transaction_ids': sorted(transaction_ids), 'inserted_events': len(event_ids) if plan['status'] == 'new' else 0,
            'inserted_transactions': len(rows) if plan['status'] == 'new' else 0,
            'non_stock_rows': sum(r['asset_type_normalized'] != 'stock' for r in rows)}


def publish_document(db, document_id, *, directory):
    if db.new or db.dirty or db.deleted:
        raise ValueError('Publisher session has unrelated pending changes')
    # Lookup only establishes which lock to acquire; identity is re-read under
    # the lock. Source control remains the authority, never document status.
    feed = db.scalar(select(DirectFeedDocument.feed).where(DirectFeedDocument.id == document_id))
    if feed not in {'house_ptr', 'senate_ptr'}:
        raise MalformedCongressDocument('No supported Congress source document')
    with writer_transaction(db, feed, DIRECT_PROVIDERS[feed]) as control:
        document = db.scalar(select(DirectFeedDocument).where(DirectFeedDocument.id == document_id).with_for_update().execution_options(populate_existing=True))
        if document is None or document.feed != feed:
            raise MalformedCongressDocument('Staged feed changed')
        try:
            metadata = json.loads(document.metadata_json)
        except (ValueError, TypeError) as error:
            raise MalformedCongressDocument('Staged Congress metadata is unreadable') from error
        if (not isinstance(metadata, dict) or
                any(not isinstance(metadata.get(key), str) or not metadata[key] for key in
                    ('url', 'filing_id', 'key', 'filing_date'))):
            raise MalformedCongressDocument('Staged Congress metadata lacks its source identity')
        if any(metadata.get(key) is not None and not isinstance(metadata[key], str) for key in
               ('member_name', 'district', 'filer_type')):
            raise MalformedCongressDocument('Staged Congress member metadata has invalid field types')
        try:
            date.fromisoformat(metadata['filing_date'])
        except ValueError as error:
            raise MalformedCongressDocument('Staged Congress filing date is invalid') from error
        identity = document_identity(metadata['url'])
        if not identity or identity[0] != feed.split('_')[0] or identity[-1] != metadata['filing_id'] or metadata['url'] != document.source_url or metadata['key'] != document.source_key:
            raise MalformedCongressDocument('Staged Congress source identity differs')
        metadata_hash = _hash(metadata)
        revision = db.scalar(select(DirectFeedRevision).where(DirectFeedRevision.document_id == document.id, DirectFeedRevision.content_hash == document.content_hash))
        if revision is None or revision.source_bytes is None or hashlib.sha256(revision.source_bytes).hexdigest() != document.content_hash:
            raise MalformedCongressDocument('Captured source bytes missing or changed')
        receipt = db.scalar(select(DirectFeedPublication).where(DirectFeedPublication.document_id == document.id))
        if receipt:
            if receipt.source_hash != document.content_hash or receipt.metadata_hash != metadata_hash or receipt.publish_since != control.publish_since.isoformat():
                return {'status': 'held', 'reason': 'Source changed after publication attempt'}
            if receipt.status in {'published', 'existing'}:
                prior = json.loads(receipt.report_json)
                if document.status != 'parsed' or prior['canonical_sha256'] != _canonical_hash(db, metadata['url']):
                    return {'status': 'held', 'reason': 'Published source/canonical state changed'}
                return {'status': 'existing', 'inserted_events': 0, 'inserted_transactions': 0, 'email_deliveries': 0}
        result = ({'status': 'held', 'reason': 'Staged source is not parsed'} if document.status != 'parsed'
                  else _project(db, document, metadata, revision.source_bytes, directory, control.publish_since))
        report = {**result, 'email_deliveries': 0, 'directory_sha256': _hash(directory)}
        if result['status'] in {'published', 'existing'}:
            report['canonical_sha256'] = _canonical_hash(db, metadata['url'])
        if receipt is None:
            receipt = DirectFeedPublication(document_id=document.id); db.add(receipt)
        receipt.source_hash, receipt.metadata_hash = document.content_hash, metadata_hash
        receipt.source_generation, receipt.publish_since = control.generation, control.publish_since.isoformat()
        receipt.status, receipt.report_json, receipt.updated_at = result['status'], dumps(report), datetime.now(timezone.utc)
        db.flush()
        return report


def publish_batch(db, *, feed, directory, limit=100, retry_held=False, document_ids=None):
    if feed not in {'house_ptr', 'senate_ptr'} or not 1 <= limit <= 200:
        raise ValueError('Select a Congress feed and limit between 1 and 200')
    if document_ids is not None and (feed != 'house_ptr' or retry_held or not 1 <= len(document_ids) <= min(limit, 9)
            or any(type(identifier) is not int or identifier <= 0 for identifier in document_ids)
            or len(set(document_ids)) != len(document_ids)):
        raise ValueError('Select one to nine distinct House documents without held retries')
    if db.new or db.dirty or db.deleted:
        raise ValueError('Publisher session has unrelated pending changes')
    from app.services.feed_source_control import require_selected_source
    require_selected_source(db, feed, DIRECT_PROVIDERS[feed])
    query = select(DirectFeedDocument.id).outerjoin(DirectFeedPublication,
        DirectFeedPublication.document_id == DirectFeedDocument.id).where(
        DirectFeedDocument.feed == feed, DirectFeedDocument.status == 'parsed')
    query = query.where(or_(DirectFeedPublication.id.is_(None), DirectFeedPublication.status == 'held')
        if retry_held else DirectFeedPublication.id.is_(None))
    if document_ids is not None:
        query = query.where(DirectFeedDocument.id.in_(document_ids))
    ordering = [DirectFeedDocument.id]
    if retry_held:
        # New filings have never been attempted. Rotate retained holds by last attempt.
        ordering = [case((DirectFeedPublication.id.is_(None), 0), else_=1),
                    func.coalesce(DirectFeedPublication.updated_at, DirectFeedDocument.first_seen_at),
                    DirectFeedDocument.id]
    ids = list(db.scalars(query.order_by(*ordering).limit(limit)))
    db.rollback()
    results = []
    for identifier in ids:
        try:
            result = publish_document(db, identifier, directory=directory)
        except MalformedCongressDocument as error:
            db.rollback()
            # Do not create a publication receipt for unverified identity or bytes.
            result = {'status': 'held', 'reason': str(error), 'code': 'unverified_staged_document'}
        results.append({'document_id': identifier, **result})
    skipped = sorted(set(document_ids or ()) - {row['document_id'] for row in results})
    return {'status': 'partial' if skipped or any(r['status'] == 'held' for r in results) else 'ok',
            'unselected_document_ids': skipped, 'processed': len(results), 'inserted_events': sum(r.get('inserted_events', 0) for r in results),
            'results': results, 'email_deliveries': 0}
