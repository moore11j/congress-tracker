"""Frozen offline peer inventory. Only for the pinned value_consistency_issues algorithm.

Read and verify every prepared record once. Partition by period, index by security,
retain ordered provenance including rejected peers. No changes to the website API.
"""
from collections import Counter, defaultdict
from dataclasses import dataclass
from decimal import Decimal, getcontext
from functools import lru_cache
import json
from statistics import median
from types import MappingProxyType

from app.services import direct_13f_evidence as evidence
from app.services.direct_13f_preparation import prepared_records
from app.services.direct_13f_revision_guard import capture, verify
from app.services.direct_13f_change_guard import PageGuard
from app.services.direct_feed_worker import _source_url
from app.services import direct_13f_queue as queue
from common import require


def context_key():
    c = getcontext()
    return (c.prec, c.rounding, c.Emin, c.Emax, c.clamp, frozenset(c.traps.items()))


def bounds(entries, day):
    # The stock check excludes the target CIK and managers with amendments.
    # Deleting any single manager leaves the median between the medians obtained
    # by deleting the largest and smallest singleton. Keep both extremes inclusive.
    by_manager = {}
    for meta, price in entries:
        if meta["filing_date"] <= day:
            cik = meta["cik"]
            by_manager[cik] = price if cik not in by_manager else None
    prices = sorted(p for p in by_manager.values() if p is not None)
    if len(prices) < 2:
        return None
    return median(prices[:-1]), median(prices[1:])


@dataclass(frozen=True)
class Indexed(evidence.VerifiedPeerCohort):
    index: object = None
    envelope: object = None
    context: tuple = ()

    def __iter__(self):
        return iter(self.records)

    def values_for(self, parsed):
        yield from self.candidates(parsed, True)

    def candidates(self, parsed, prune):
        meta = parsed["metadata"]
        require(self.period == meta["report_period"] and context_key() == self.context, "Peer scope drift")
        prices = evidence._equity_prices(evidence._equity_totals(parsed["positions"]))
        for cusip, price in prices.items():
            if prune:
                limits = self.envelope(cusip, meta["filing_date"])
                if limits is None:
                    continue
                low, high = limits
                # A strict interior interval cannot yield a 100x discrepancy.
                # Near either threshold feed ALL matching observations to the
                # original check, including amendments, dates and the target.
                if low / price > Decimal(".01") and high / price < 100:
                    continue
            for other, value in self.index.get(cusip, ()):
                yield other, (), {cusip: value}


def cohort(period, headers, index):
    frozen = MappingProxyType({key: tuple(rows) for key, rows in index.items()})
    @lru_cache(maxsize=150000)
    def envelope(cusip, day):
        return bounds(frozen.get(cusip, ()), day)
    return Indexed(tuple(headers), period, None, 0, index=frozen, envelope=envelope, context=context_key())


def build(records, targets):
    headings, periods = [], {}
    indices = defaultdict(lambda: defaultdict(list))
    for rec in records:
        doc_meta = json.loads(rec.metadata_json)
        _source_url(doc_meta)
        period = None
        if rec.compact is not None:
            raw_meta, reasons, totals = rec.compact
            meta = json.loads(raw_meta)
            period = meta["report_period"]
            if not json.loads(reasons):
                frozen = MappingProxyType(meta)
                for cusip, price in evidence._equity_prices(totals).items():
                    indices[period][cusip].append((frozen, price))
        if rec.content_hash in targets:
            require(period is not None and rec.content_hash not in periods, "Ambiguous target period")
            periods[rec.content_hash] = period
        headings.append((period, MappingProxyType(dict(feed="sec_13f", content_hash=rec.content_hash,
                                                    metadata=MappingProxyType(doc_meta)))))
    require(set(periods) == targets, "Missing verified target")
    groups = {}
    for p in set(periods.values()):
        groups[p] = cohort(p, (h for period,h in headings if period is None or period == p), indices.pop(p, {}))
    return periods, groups, len(headings)


class Snapshot:
    def __init__(self, db, ids, expected):
        self.token = capture(db)
        targets = {t[1] for t in queue._targets(db, ids)}
        require(len(targets) == len(ids), "Duplicate target")
        self.periods, self.groups, count = build(prepared_records(db), targets)
        verify(db, self.token)
        require(count == expected == self.token["documents"], "Peer count drift")
        self.evidence = {p: evidence.Prepared13FEvidence.build_for_cohort([], g) for p,g in self.groups.items()}
        print("Verified peers", count, {p:len(g) for p,g in self.groups.items()})

    def drain(self, db, plan, limit, after):
        require(not db.in_transaction() and 1 <= limit <= 5000, "Invalid drain session")
        pending, done = queue._resume(db, plan, [], False, lambda stage: True)
        db.rollback()
        guard = PageGuard(db, self.token)
        counts = Counter()
        for item in pending[:limit]:
            p = self.periods[item.target[1]]
            result = queue.publish_13f_document(db, item.document_id, identifier_documents=[],
                comparison_documents=self.groups[p], prepared_evidence=self.evidence[p],
                reference_documents=[], verify_prepared=guard, queue_item=item)
            counts[result["status"]] += 1
            after(item.document_id, result["status"])
        return dict(previous=done, processed=counts.total(), remaining=len(pending)-counts.total(), counts=dict(counts))
