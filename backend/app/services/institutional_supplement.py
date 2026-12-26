"""Pinned, separate holdings overlay. Existing receipts keep their original digest."""
import hashlib
import sqlite3
from types import SimpleNamespace
from contextlib import closing

EXPANSION = "a346365f8fd3e1535aa7d82a879c7e1abfd7af96bdcef6ee14bf3ea216db3b65"
VERSION = "20ed19be8f17c25167ab85e4f66072cd1676171698c19466eb2ba64056fd8eec"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def load(cat, folder, Filing, native, file_id):
    cat.extra = folder / (VERSION + ".sqlite")
    require(not cat.extra.is_symlink(), "Indirect supplement")
    cat.extra_identity = file_id(cat.extra)
    with cat.extra.open("rb") as stream:
        require(hashlib.file_digest(stream, "sha256").hexdigest() == VERSION, "Supplement hash")
    cat.added = set()
    with connect(cat, file_id) as conn:
        cat.excluded = {c: (day, period) for c, day, period in conn.execute("select * from exclusions")}
        for row in conn.execute("select * from filings"):
            f = Filing(*tuple(row)[:-1], artifact=VERSION)
            require(f.doc not in cat.docs and cat.sources[f.doc] == (f.source, f.metadata), "Source mismatch")
            cat.docs[f.doc] = f
            cat.added.add(f.doc)
            cat.names[f.doc] = native.institution_display_name(f.name)
            cat.managers.setdefault(f.cik, []).append(f.doc)
    require(len(cat.added) == 173 and sum(cat.docs[i].count for i in cat.added) == 15166, "Supplement scope")


def connect(cat, file_id):
    require(file_id(cat.extra) == cat.extra_identity, "Supplement changed")
    conn = sqlite3.connect(cat.extra.as_uri() + "?mode=ro&immutable=1", uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("pragma trusted_schema=off")
    conn.execute("pragma query_only=on")
    return closing(conn)


def positions(cat, f, offset, limit, file_id):
    with connect(cat, file_id) as conn:
        items = []
        for r in conn.execute("select * from positions where filing_id=? order by value_usd desc,id limit ? offset ?",
                              (f.doc, limit, offset)):
            # Keep class and units visible even to older clients that render only the issuer and shares.
            name = r["issuer_name"] + " · " + r["security_class"]
            if r["principal"] is not None:
                name += f" · Principal {r['principal']:,}"
            elif r["put_call"]:
                name += f" · {r['put_call']} {r['option_quantity']:,}"
            items.append(dict(id=-r["id"], cik=f.cik, symbol=r["normalized_symbol"], cusip=r["cusip"],
                              issuer_name=name, reported_issuer=r["issuer_name"], security_class=r["security_class"],
                              shares=r["shares"], principal=r["principal"], option_quantity=r["option_quantity"],
                              put_call=r["put_call"], value_usd=r["value_usd"], portfolio_weight=round(r["portfolio_weight"], 6),
                              ownership_pct=None, report_year=f.year, report_quarter=f.quarter, filing_date=f.day,
                              source_line=r["seq"], quantity_unit=r["unit"]))
        return items


def load_expansion(cat, path, Filing, native, file_id):
    """Attach the third, independently pinned package without changing older receipts."""
    require(not path.is_symlink() and cat.added, "Missing prior supplement or indirect expansion")
    layer = SimpleNamespace(extra=path, extra_identity=file_id(path))
    with path.open("rb") as stream:
        require(hashlib.file_digest(stream, "sha256").hexdigest() == EXPANSION, "Expansion hash")
    occupied = {(f.cik.lstrip("0"), f.year, f.quarter) for f in cat.docs.values()}
    prior = {f.accession for f in cat.docs.values()}
    staged = {}
    with connect(layer, file_id) as conn:
        for row in conn.execute("select * from filings"):
            f = Filing(*tuple(row)[:-1], artifact=EXPANSION)
            key = (f.cik.lstrip("0"), f.year, f.quarter)
            require(f.doc not in cat.docs and f.doc not in staged and key not in occupied
                    and f.accession not in prior, "Expansion collision")
            require(cat.sources.get(f.doc) == (f.source, f.metadata) and f.count > 0
                    and (f.year, f.quarter, f.period) == (2026, 3, "2026-09-30"), "Expansion source")
            occupied.add(key)
            prior.add(f.accession)
            staged[f.doc] = (f, native.institution_display_name(f.name))
    require(len(staged) == 1670 and sum(f.count for f, _ in staged.values()) == 1686127,
            "Expansion scope")
    cat.expansion = layer
    cat.expanded_docs = frozenset(staged)
    for i, (f, name) in staged.items():
        cat.docs[i] = f
        cat.names[i] = name
        cat.managers.setdefault(f.cik, []).append(i)
