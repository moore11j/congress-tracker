"""First-party watchlist research. No external tracking, new tasks or additional sends."""
import hashlib
import os
import re
import secrets
from datetime import datetime, timedelta, timezone
from html import escape

from sqlalchemy import select, update
from app.models import EmailDelivery, WatchlistResearchLink, UserAccount

SYMBOL = re.compile(r"[A-Z][A-Z0-9]{0,8}(?:[.-][A-Z0-9]{1,3})?")
WINDOW = timedelta(hours=24)
MAX_ITEMS = 8


def enabled():
    return os.getenv("WALNUT_WATCHLIST_RESEARCH") == "1"


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def is_stock(candidate):
    return (candidate.watchlist_id is not None and candidate.context.get("_watchlist_origin") != "other"
            and candidate.ticker not in {"UNKNOWN", "NONE", "NAN", "N/A", "NULL", "SYMBOL", "NOTAVAILABLE"}
            and SYMBOL.fullmatch(candidate.ticker) is not None)


def research_context(items, base):
    """Input pairs have already passed the sweep's eligibility and duplicate checks."""
    first = items[0][0]
    context = dict(first.context)
    links = []
    for candidate, key in items:
        assert is_stock(candidate) and candidate.user.id == first.user.id
        assert candidate.template_key == first.template_key
        token = secrets.token_urlsafe(24)
        symbol = candidate.ticker
        price = bool(candidate.context.get("price_session_identity"))
        label = f"Why is {symbol} moving?" if price else f"Research {symbol}"
        panel = {"insider": "insiders", "congress": "congress", "government_contract": "contracts"}.get(candidate.trigger, "events")
        url = f"{base.rstrip('/')}/ticker/{symbol}#{panel}~{token}"
        links.append(dict(symbol=symbol, key=key, url=url, label=label, token_hash=digest(token),
                          summary=str(candidate.context.get("why_notable") or candidate.event_type)[:650]))
    if context.get("price_session_identity"):
        symbols = ", ".join(x["symbol"] for x in links)
        context["alert_title"] = f"Watchlist moves · {symbols}" if len(links)>1 else f"{first.ticker} · {context['monitored_through']}"
        context["alert_intro"] = (f"{len(links)} price alerts arrived together. Start with {first.ticker} and review each stock below."
                                  if len(links)>1 else f"{first.ticker} crossed your price threshold. Check company releases and filings for context.")
    context["alert_url"] = links[0]["url"]
    context["_research_links"] = links
    return context


def decorate(rendered, links):
    """Keep the configured sender, primary evidence, footer and unsubscribe controls."""
    if not links:
        return rendered
    primary = links[0]
    if len(links) > 1:
        rendered["subject"] = f"Watchlist moves · {len(links)} alerts · " + ", ".join(x["symbol"] for x in links)
    for field in ("body_html", "body_text"):
        body = rendered.get(field)
        if not body:
            continue
        html = field == "body_html"
        # Only replace the button for this specific URL. Keep unrelated template text intact.
        if html:
            pattern = r'(<a\b[^>]*href=["\x27]' + re.escape(escape(primary["url"])) + r'["\x27][^>]*>).*?(</a>)'
            body, found = re.subn(pattern, lambda m: m[1]+escape(primary["label"])+m[2],body,count=1,flags=re.I|re.S)
        else:
            found = primary["url"] in body
            body = re.sub(r"(?:Review (?:signal|activity|monitoring)[:\s]*)?"+re.escape(primary["url"]),
                          lambda _: primary["label"]+" "+primary["url"],body,count=1)
        extra = links[1:] if found else links
        if extra:
            if html:
                rows = "".join(f'<p><strong>{escape(x["symbol"])}</strong> &middot; {escape(x["summary"])}'
                               f'<br><a href="{escape(x["url"])}">{escape(x["label"])}</a></p>' for x in extra)
                block = '<div style="padding:16px;color:#152536;background:#f3faf8">'+rows+'</div>'
                # Insert below the primary action, inside its existing cell where possible.
                end = body.find("</a>", body.find(primary["url"])) if found else -1
                pos = end+4 if end >= 0 else body.lower().rfind("</body>")
                # Walnut's standard button lives in its own compact table.
                if end >= 0:
                    close = re.match(r"\s*</td>\s*</tr>\s*</table>",body[pos:],re.I)
                    if close:
                        pos += close.end()
            else:
                block = "\n\n" + "\n\n".join(x["symbol"]+" · "+x["summary"]+"\n"+x["label"]+" "+x["url"] for x in extra)+"\n\n"
                pos = body.index(primary["url"])+len(primary["url"]) if found else -1
            body = body[:pos]+block+body[pos:] if pos >= 0 else body+block
        rendered[field] = body
    return rendered


def reserve(db, delivery, links):
    if not links:
        return
    db.flush()
    for link in links:
        db.add(WatchlistResearchLink(
            delivery_id=delivery.id, token_hash=link["token_hash"],
            member_hash=digest(link["key"]), symbol=link["symbol"],
        ))


def record(db, token, symbol, stage, panel, user, now):
    """A known token confers no access. Never attribute another account's activity."""
    L = WatchlistResearchLink
    match = db.execute(select(L, EmailDelivery).join(EmailDelivery, L.delivery_id == EmailDelivery.id)
        .where(L.token_hash == digest(token), L.symbol == symbol, EmailDelivery.status == "sent",
               EmailDelivery.category == "alerts", EmailDelivery.sent_at > now-WINDOW,
               EmailDelivery.sent_at <= now)).first()
    if not match:
        return
    row, delivery = match
    if user and (user.id != delivery.user_id or user.is_suspended or user.deleted_at or user.role == "admin"):
        return
    if stage == "landing":
        fields = {}
        if not row.landed_at:
            fields["landed_at"] = now
        if user and not row.returned_at:
            fields["returned_at"] = now
        if fields:
            from sqlalchemy import func
            db.execute(update(L).where(L.id == row.id).values(**{
                k: func.coalesce(getattr(L,k),v) for k,v in fields.items()
            }))
    elif stage == "research" and user and row.returned_at and panel in {"financials","events","ownership","chart","signals","insiders","contracts","congress","macro"}:
        db.execute(update(L).where(L.id == row.id, L.researched_at.is_(None)).values(
            researched_at=now, panel=panel))
    db.commit()


def ingest_click_history(db, details, checked_at):
    """Import a trusted, complete Postmark details record offline. No network or public ingestion route."""
    from urllib.parse import urlsplit
    from app.services.email_digests import _frontend_base_url

    if not details.get("MessageID") or details.get("TrackLinks") != "HtmlAndText":
        return False
    events = details.get("MessageEvents")
    if not isinstance(events,list) or not any(e.get("Type")=="Delivered" for e in events):
        return False
    L = WatchlistResearchLink
    rows = db.execute(select(L,EmailDelivery.sent_at).join(EmailDelivery,L.delivery_id==EmailDelivery.id)
        .where(EmailDelivery.provider_message_id==details["MessageID"],EmailDelivery.provider=="postmark",
               EmailDelivery.category=="alerts",EmailDelivery.status=="sent")).all()
    if not rows or len({r.delivery_id for r,_ in rows})!=1:
        return False
    base = urlsplit(_frontend_base_url())
    clicks = {}
    for event in events:
        if event.get("Type")!="LinkClicked":
            continue
        url = urlsplit((event.get("Details") or {}).get("Link") or "")
        if (url.scheme,url.netloc)!=(base.scheme,base.netloc) or not url.path.startswith("/ticker/"):
            continue
        # Some exports omit the fragment. Only use an unambiguous stock match.
        matches = [r for r,_ in rows if url.path=="/ticker/"+r.symbol and
                   (not url.fragment or digest(url.fragment.split("~")[-1])==r.token_hash)]
        if len(matches)!=1:
            return False
        when = datetime.fromisoformat(event["ReceivedAt"].replace("Z","+00:00"))
        if not when.tzinfo or when>checked_at:
            return False
        row=matches[0]
        clicks[row.id]=min(when,clicks.get(row.id,when))
    for row,sent in rows:
        sent=sent if sent.tzinfo else sent.replace(tzinfo=timezone.utc)
        if checked_at<sent:
            return False
        when=clicks.get(row.id)
        if when and sent<=when<sent+WINDOW and not row.clicked_at:
            row.clicked_at=when
        prev=row.click_checked_at
        if not prev or checked_at>prev.replace(tzinfo=timezone.utc):
            row.click_checked_at=checked_at
    db.commit()
    return True


def report(db, now, days=28):
    """One denominator per sent message, with a separate per-stock count."""
    if not now.tzinfo:
        now = now.replace(tzinfo=timezone.utc)
    L = WatchlistResearchLink
    rows = db.execute(select(L,EmailDelivery.user_id,EmailDelivery.sent_at)
        .join(EmailDelivery,L.delivery_id==EmailDelivery.id)
        .join(UserAccount,EmailDelivery.user_id==UserAccount.id)
        .where(EmailDelivery.status=="sent",EmailDelivery.category=="alerts",
               EmailDelivery.sent_at>=now-timedelta(days=days),EmailDelivery.sent_at<=now,
               UserAccount.role!="admin",UserAccount.deleted_at.is_(None),UserAccount.is_suspended.is_(False))).all()
    def summarize(entries):
        result = {"messages":len({r.delivery_id for r,_,_ in entries}),"links":len(entries),
                  "recipients":len({uid for _,uid,_ in entries})}
        checked = {r.delivery_id for r,_,sent in entries if r.click_checked_at and r.click_checked_at >= sent + WINDOW}
        result["click_history_complete"] = len(checked)
        click_ids = {r.delivery_id for r,_,_ in entries if r.clicked_at}
        result["provider_clicks"] = len(click_ids) if click_ids or (checked and len(checked)==result["messages"]) else None
        for field in ("landed_at","returned_at","researched_at"):
            reached = [(r.delivery_id,uid) for r,uid,_ in entries if getattr(r,field)]
            result[field[:-3]] = len({i for i,_ in reached})
            if field!="landed_at":
                result[field[:-3]+"_recipients"] = len({u for _,u in reached})
        return result
    mature = [x for x in rows if (x[2] if x[2].tzinfo else x[2].replace(tzinfo=timezone.utc)) <= now-WINDOW]
    return {"window_hours":24,"days":days,"all":summarize(rows),"mature":summarize(mature),
            "pending_messages":len({r.delivery_id for r,_,_ in rows})-len({r.delivery_id for r,_,_ in mature})}
