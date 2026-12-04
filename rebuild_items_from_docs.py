#!/usr/bin/env python3
"""
Fill agenda items the page scrape lost, using each item's own document.

The scrape has dropped items two ways:
  - 2013-2021: whole consent calendars (#1-#5 sub-items) were never saved.
  - 2022 on: consent sub-items were saved with a blank item number, so 1A, 3A, 4A ... collided on
    (meeting, '', 'A') and only one survived.
item_downloads still lists every item document by number (the agenda's own inventory), so for each
document with no matching agenda item we take the item's wording from the Minutes ("Authorized the
...") or, failing that, the "REQUESTED ACTION" in the PDF, and then either
  1. give a blank-numbered item its number (same letter, matching text), or
  2. add the item, with source = 'minutes' or 'document'.

  python3 rebuild_items_from_docs.py --fetch [--since 2013-01-01]   # download + cache text only
  python3 rebuild_items_from_docs.py --apply [--since ...] [--dry-run]
  python3 rebuild_items_from_docs.py --recent                        # both, last 120 days (cron)
"""
import os
import re
import sqlite3
import sys
import time
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).parent
DB_PATH = Path(os.environ.get("EC_DB") or HERE / "executive_council.db")
CACHE = HERE / "cache" / "itemdocs"

STOP = set("""authorize authorized amount effective approval upon through funds fund federal general other
department division bureau office state hampshire with from that this which shall have total contract
agreement amend amendment enter into increase price limitation date""".split())


def words(t):
    return set(re.findall(r"[a-z]{4,}", (t or "").lower())) - STOP


def sim(a, b):
    wa, wb = words(a), words(b)
    return len(wa & wb) / min(len(wa), len(wb)) if wa and wb else 0.0


def num(n):
    return (n or "").lstrip("0") or (n or "")


def cache_path(meeting_date, item_number, sub):
    return CACHE / meeting_date / f"{num(item_number)}{sub or ''}.txt"


def requested_from(flat):
    """Text under the letter's REQUESTED ACTION heading (tolerates OCR slips like 'REQUKSTED')."""
    m = re.search(r"REQ\w{2,6}TED\s+AC\w{3,5}S?:?\s*(.+?)(?:\s+EXP\w{3,9}TION\b|\s+Explanation\b|\s+FISCAL IMPACT|"
                  r"\s+Respectfully|\s+BACKGROUND\b)", flat)
    return m.group(1).strip() if m else ""


def extract(pdf_bytes):
    """(requested_action, department, first_page_text) from an item document."""
    import io
    import pdfplumber
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        pages = [(p.extract_text() or "") for p in pdf.pages[:3]]
    text = "\n".join(pages)
    flat = re.sub(r"\s+", " ", text)
    req = requested_from(flat)
    dept = ""
    for line in pages[0].splitlines()[:15]:
        L = line.strip()
        if re.match(r"^(?:STATE OF NEW HAMPSHIRE|NEW HAMPSHIRE)$", L, re.I):
            continue
        if re.search(r"\b(DEPARTMENT|OFFICE|COMMISSION|DIVISION|BUREAU|AUTHORITY|TREASURY|BOARD|COUNCIL|"
                     r"LIBRARY|POLICE|GUARD|ATTORNEY GENERAL|SECRETARY OF STATE|LOTTERY|HOSPITAL)\b", L.upper()) \
                and len(L) < 90 and L.upper() == L:
            dept = L.title()
            break
    return req, dept, flat[:3000]


def todo(conn, since):
    """Documents with no agenda item at the same (number, letter)."""
    return conn.execute("""
        SELECT d.meeting_id, m.meeting_date, d.item_number, COALESCE(d.sub_item, ''), d.download_url
        FROM item_downloads d JOIN meetings m ON m.id = d.meeting_id
        WHERE m.meeting_date >= ? AND d.download_url IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM agenda_items a WHERE a.meeting_id = d.meeting_id
                          AND ltrim(a.item_number,'0') = ltrim(d.item_number,'0')
                          AND COALESCE(a.sub_item,'') = COALESCE(d.sub_item,''))
        ORDER BY m.meeting_date, CAST(d.item_number AS INTEGER), d.sub_item""", (since,)).fetchall()


def fetch(conn, since):
    from curl_cffi import requests
    s = requests.Session(impersonate="chrome120")
    if os.environ.get("SOS_PROXY"):
        s.proxies = {"http": os.environ["SOS_PROXY"], "https": os.environ["SOS_PROXY"]}
    rows = todo(conn, since)
    if os.environ.get("DOC_HOST"):  # e.g. media.sos.nh.gov when the older host is refusing
        rows = [r for r in rows if f"//{os.environ['DOC_HOST']}/" in (r[4] or "")]
    got = skip = fail = 0
    for i, (mid, d, n, sub, url) in enumerate(rows, 1):
        dst = cache_path(d, n, sub)
        if dst.exists():
            skip += 1
            continue
        dst.parent.mkdir(parents=True, exist_ok=True)
        for attempt in range(3):
            try:
                r = s.get(url, timeout=90)
                if r.status_code == 200 and r.content[:4] == b"%PDF":
                    req, dept, first = extract(r.content)
                    dst.write_text(f"DEPT: {dept}\nREQ: {req}\n---\n{first}")
                    got += 1
                    break
                if r.status_code == 429 and attempt < 2:
                    time.sleep(15 * (attempt + 1))
                    continue
                fail += 1
                print(f"  {d} #{n}{sub}: HTTP {r.status_code}", flush=True)
                break
            except Exception as e:
                if attempt == 2:
                    fail += 1
                    print(f"  {d} #{n}{sub}: {e}", flush=True)
                time.sleep(5)
        time.sleep(0.4)
        if i % 100 == 0:
            print(f"  {i}/{len(rows)} fetched {got}, cached {skip}, failed {fail}", flush=True)
    print(f"fetch: {got} new, {skip} already cached, {fail} failed, {len(rows)} documents", flush=True)


def read_cache(d, n, sub):
    p = cache_path(d, n, sub)
    if not p.exists():
        return None
    t = p.read_text()
    dept = re.search(r"^DEPT: (.*)$", t, re.M).group(1).strip()
    req = re.search(r"^REQ: (.*)$", t, re.M).group(1).strip()
    first = t.split("\n---\n", 1)[1] if "\n---\n" in t else ""
    return {"department": dept, "requested": req or requested_from(first), "first": first}


def description(t):
    """Agenda-style text for an item rebuilt from its document."""
    d = t["requested"]
    if not d:  # nomination letters and the like: take the letter's opening after the salutation
        m = re.search(r"(?:Honorable (?:Executive )?Council|Concord,? (?:NH|New Hampshire) 0330\d)\s*(?:Dear [^:,]+[:,])?\s*(.{40,600}?\.)\s", t["first"])
        d = m.group(1) if m else ""
    d = re.sub(r"\s+", " ", d).strip()
    d = re.sub(r"^For consideration to be placed on the consent calendar\.\s*", "", d, flags=re.I)
    return d[:2000]


TABLED_PREFIX = re.compile(r"^(?:\[Removed from consent\]\s*)?TABLED\s*[-\u2013\u2014:]?.*?\bvoted to table (?:the request (?:of [^,]+?,? )?(?:to )?)?", re.I)


NUM_RE = re.compile(r"\$?\d[\d,]*(?:\.\d+)?")


HISTORY_RE = re.compile(r"\s+(?:On [A-Z][a-z]+ \d{1,2},? \d{4}:|Download\b|For additional publicly-available)")


def item_text(t):
    """The item's own wording, without the tabling history and links a later listing appends."""
    return HISTORY_RE.split(TABLED_PREFIX.sub("", re.sub(r"\s+", " ", t or "")), 1)[0]


def same_item_score(a, b):
    """0..1; high only when two descriptions are the same item: word overlap (Jaccard) and identical
    dollar amounts and numbers (dates, item numbers)."""
    a, b = item_text(a), item_text(b)
    na = {x.strip(",.$") for x in NUM_RE.findall(a or "")}
    nb = {x.strip(",.$") for x in NUM_RE.findall(b or "")}
    if na != nb:
        return 0.0
    # names and months are capitalized: two items with the same boilerplate differ there
    ca = set(re.findall(r"\b[A-Z][a-z]{2,}\b", a or "")); cb = set(re.findall(r"\b[A-Z][a-z]{2,}\b", b or ""))
    if (ca - cb) and (cb - ca) and len(ca ^ cb) > 1:  # each names someone/something the other doesn't
        return 0.0
    wa = set(re.findall(r"[a-z]{3,}", (a or "").lower())); wb = set(re.findall(r"[a-z]{3,}", (b or "").lower()))
    return len(wa & wb) / len(wa | wb) if wa and wb else 0.0


def carryovers(conn, since):
    """Agenda rows that are an earlier meeting's tabled item listed again under its old number.
    Returns [(row_id, earlier_item_id, meeting_date, number, sim)]."""
    out = []
    rows = conn.execute("""SELECT a.id, a.meeting_id, m.meeting_date, a.item_number, COALESCE(a.sub_item,''), a.description
                           FROM agenda_items a JOIN meetings m ON m.id = a.meeting_id
                           WHERE m.meeting_date >= ? AND COALESCE(a.item_number,'') <> ''""", (since,)).fetchall()
    for rid, mid, d, n, sub, desc in rows:
        text = TABLED_PREFIX.sub("", re.sub(r"\s+", " ", desc or ""))
        if len(words(text)) < 8:
            continue
        best = None
        for eid, edesc in conn.execute("""SELECT b.id, b.description FROM agenda_items b JOIN meetings mb ON mb.id = b.meeting_id
                                          WHERE mb.meeting_date < ? AND mb.meeting_date >= date(?, '-400 days')
                                            AND ltrim(b.item_number,'0') = ltrim(?,'0') AND COALESCE(b.sub_item,'') = ?""",
                                       (d, d, n, sub)).fetchall():
            sc = same_item_score(text, TABLED_PREFIX.sub("", edesc or ""))
            if sc >= 0.85 and (best is None or sc > best[1]):
                best = (eid, sc)
        if best:
            out.append((rid, best[0], d, n + sub, round(best[1], 2)))
    # "TABLED - ... voted to table Item #61" with no description left to compare: it is a carry-over when
    # this meeting's Minutes decide #61 as an item tabled at an earlier meeting that has its own #61.
    have = {r[0] for r in out}
    for rid, mid, d, n, sub, eid in conn.execute("""
            SELECT a.id, a.meeting_id, m.meeting_date, a.item_number, COALESCE(a.sub_item,''), b.id
            FROM agenda_items a JOIN meetings m ON m.id = a.meeting_id
            JOIN council_actions ca ON ca.meeting_id = a.meeting_id AND ca.action_type = 'vote'
                 AND ltrim(ca.item_number,'0') = ltrim(a.item_number,'0') AND COALESCE(ca.sub_item,'') = COALESCE(a.sub_item,'')
                 AND ca.tabled_at IS NOT NULL AND ca.tabled_at < m.meeting_date
            JOIN meetings me ON me.meeting_date = ca.tabled_at
            JOIN agenda_items b ON b.meeting_id = me.id AND ltrim(b.item_number,'0') = ltrim(a.item_number,'0')
                 AND COALESCE(b.sub_item,'') = COALESCE(a.sub_item,'')
            WHERE m.meeting_date >= ? AND upper(ltrim(a.description)) LIKE 'TABLED%'
              AND upper(ltrim(b.description)) NOT LIKE 'TABLED%'""", (since,)).fetchall():
        if rid not in have:
            have.add(rid)
            out.append((rid, eid, d, n + sub, 1.0))
    return out


def is_relisting(conn, meeting_id, n, sub, text):
    """True if `text` is an earlier meeting's same-numbered item (a tabled item listed or decided
    again): such an item must not be added at this meeting."""
    text = TABLED_PREFIX.sub("", re.sub(r"\s+", " ", text or ""))
    if len(words(text)) < 8:
        return False
    for (edesc,) in conn.execute("""SELECT b.description FROM agenda_items b JOIN meetings mb ON mb.id = b.meeting_id
                                    JOIN meetings m ON m.id = ?
                                    WHERE mb.meeting_date < m.meeting_date AND mb.meeting_date >= date(m.meeting_date, '-400 days')
                                      AND ltrim(b.item_number,'0') = ltrim(?,'0') AND COALESCE(b.sub_item,'') = ?""",
                                 (meeting_id, n, sub or "")).fetchall():
        if same_item_score(text, TABLED_PREFIX.sub("", edesc or "")) >= 0.85:
            return True
    return False


def drop_carryovers(conn, since, dry=False):
    conn.execute("CREATE TABLE IF NOT EXISTS item_redirects (old_id INTEGER PRIMARY KEY, new_id INTEGER, reason TEXT)")
    found = carryovers(conn, since)
    parent = {rid: eid for rid, eid, *_ in found}

    def root(i):  # tabled more than once: point at the original listing
        seen = set()
        while i in parent and i not in seen:
            seen.add(i); i = parent[i]
        return i
    if not dry:
        for rid, eid, d, n, sc in found:
            conn.execute("INSERT OR REPLACE INTO item_redirects VALUES (?,?, 'tabled item listed again')", (rid, root(eid)))
            conn.execute("DELETE FROM agenda_items WHERE id = ?", (rid,))
        conn.commit()
    print(f"carryovers: {len(found)} tabled items listed again under a later meeting removed (links redirect)", flush=True)
    return found


MINUTES_LEAD = re.compile(r"^(?:\[Removed from consent\]\s*)?(Authorized|Approved|Accepted|Pursuant|Confirmed|Nominated)\b")


def minutes_text(conn, mid, n, sub):
    """The Minutes' wording for this item ("Authorized the ..."), turned back into agenda wording."""
    rows = conn.execute("""SELECT description, raw_text, department FROM council_actions
                           WHERE meeting_id = ? AND action_type = 'vote' AND tabled_at IS NULL
                           AND ltrim(item_number,'0') = ? AND COALESCE(sub_item,'') = ?""",
                        (mid, num(n), sub)).fetchall()
    for desc, raw, dept in rows:
        t = agenda_wording(raw or desc)
        if t:
            return t, dept
    return None, None


def agenda_wording(text):
    """'Authorized the Bureau ...' or '... on motion of X, seconded by Y, authorized to ...' -> 'Authorize ...'."""
    t = re.sub(r"\s+", " ", text or "").strip()
    t = re.sub(r"^\[Removed from consent\]\s*", "", t)
    t = re.sub(r"^(?:TABLED|FAILED|DENIED|WITHDRAWN|VOTED DOWN)\s*[-\u2013\u2014:]\s*", "", t)
    if not MINUTES_LEAD.match(t):
        m = re.search(r"\b(authorized|approved|accepted)\b\s*,?\s*(.{30,})", t)
        if not m:
            return None
        t = m.group(1).capitalize() + " " + m.group(2)
    t = re.sub(r"^Authorized\b", "Authorize", t)
    t = re.sub(r"^Approved\b", "Approve", t)
    t = re.sub(r"^Accepted\b", "Accept", t)
    # "Authorize, with Councilor X voting no and Councilor Y recusing himself, the Division ..." -> "Authorize the Division ..."
    t = re.sub(r"^(Authorize|Approve|Accept),?\s+(?:and\s+)?with\s+Councilors?\s+[^,]*?(?:voting no|voted no|recusing (?:himself|herself)|recused|abstaining)"
               r"(?:,?\s+and\s+(?:with\s+)?Councilors?\s+[^,]*?(?:voting no|voted no|recusing (?:himself|herself)|recused|abstaining))*,\s*", r"\1 ", t)
    t = re.split(r"\s+(?:On [A-Z][a-z]+ \d{1,2}, \d{4}:|Following discussion|The Governor and Council on motion)", t)[0]
    return t[:2000]


def apply(conn, since, dry=False):
    import scraper as S  # field extractors used by the page scraper
    cols = {r[1] for r in conn.execute("PRAGMA table_info(agenda_items)")}
    if "source" not in cols and not dry:
        conn.execute("ALTER TABLE agenda_items ADD COLUMN source TEXT")
    acols = {r[1] for r in conn.execute("PRAGMA table_info(council_actions)")}
    if "tabled_at" not in acols:
        raise SystemExit("council_actions.tabled_at missing: run parse_minutes.py first")
    renumbered = added = notext = 0
    sources = {"minutes": 0, "document": 0}
    by_meeting = {}
    for mid, d, n, sub, url in todo(conn, since):
        by_meeting.setdefault((mid, d), []).append((n, sub, url))
    for (mid, d), docs in by_meeting.items():
        blanks = conn.execute("""SELECT id, sub_item, description FROM agenda_items
                                 WHERE meeting_id = ? AND COALESCE(item_number,'') = ''""", (mid,)).fetchall()
        cand = {}
        for n, sub, url in docs:
            doc = read_cache(d, n, sub)
            mtext, mdept = minutes_text(conn, mid, n, sub)
            dtext = description(doc) if doc else ""
            cand[(n, sub)] = {"minutes": mtext, "doc": dtext, "dept": (doc or {}).get("department") or mdept,
                              "url": url, "match": " ".join(x for x in (mtext, dtext, (doc or {}).get("first", "")[:800]) if x)}
        # 1. blank-numbered items: best text match among candidates with the same letter
        pairs = sorted(((sim(bdesc, c["match"]), bid, key) for bid, bsub, bdesc in blanks
                        for key, c in cand.items() if c["match"] and key[1] == (bsub or "")), reverse=True)
        used_b, used_d = set(), set()
        for score, bid, key in pairs:
            if score < 0.35 or bid in used_b or key in used_d:
                continue
            used_b.add(bid); used_d.add(key); renumbered += 1
            if not dry:
                conn.execute("UPDATE agenda_items SET item_number = ? WHERE id = ?", (num(key[0]), bid))
        # 1b. a letter left with exactly one blank item and one candidate: they are the same item
        for bid, bsub, bdesc in blanks:
            if bid in used_b:
                continue
            left = [k for k in cand if k[1] == (bsub or "") and k not in used_d]
            if len(left) == 1 and sum(1 for b in blanks if b[0] not in used_b and (b[1] or "") == (bsub or "")) == 1:
                used_b.add(bid); used_d.add(left[0]); renumbered += 1
                if not dry:
                    conn.execute("UPDATE agenda_items SET item_number = ? WHERE id = ?", (num(left[0][0]), bid))
        # 2. agenda documents still without an item: add them, worded from the Minutes or the document
        for (n, sub), c in cand.items():
            if (n, sub) in used_d:
                continue
            desc, src = (c["minutes"], "minutes") if c["minutes"] else (c["doc"], "document")
            if not desc:
                notext += 1
                continue
            if is_relisting(conn, mid, n, sub, desc):
                continue  # an earlier meeting's tabled item, decided or listed again here
            amount, amount_text = S.extract_amount(desc)
            vendor, vcity, vstate = S.extract_vendor(desc)
            start, end = S.extract_dates(desc)
            consent = 1 if sub and int(re.sub(r"\D", "", n) or 99) <= 5 else 0
            section = "Consent calendar" if consent else ""
            added += 1; sources[src] += 1
            if not dry:
                conn.execute("""INSERT OR IGNORE INTO agenda_items
                    (meeting_id, item_number, sub_item, section, department, description, amount, amount_text,
                     vendor, vendor_city, vendor_state, funding_source, effective_date_start, effective_date_end,
                     item_type, is_consent_calendar, is_tabled, is_late_item, download_url, raw_text, source)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,0,?,?,?)""",
                    (mid, num(n), sub or None, section, c["dept"] or None, desc, amount, amount_text,
                     vendor, vcity, vstate, S.extract_funding_source(desc), start, end,
                     S.classify_item(desc, section), consent, c["url"], desc, src))
        if not dry:
            conn.execute("""UPDATE meetings SET item_count = (SELECT COUNT(*) FROM agenda_items WHERE meeting_id = ?)
                            WHERE id = ?""", (mid, mid))
    # 3. items the Minutes record but the agenda scrape never saw: late items ("#A", "#B" ...), and
    #    whole stretches of agendas the early scrape missed (2012). The Minutes are the record of
    #    every item acted on; skip decisions on items tabled at an earlier meeting and NOT USED slots.
    late_added = 0
    for mid, n, sub, dept, raw, desc in conn.execute("""
            SELECT ca.meeting_id, ca.item_number, ca.sub_item, ca.department, ca.raw_text, ca.description
            FROM council_actions ca JOIN meetings m ON m.id = ca.meeting_id
            WHERE m.meeting_date >= ? AND ca.action_type = 'vote' AND ca.tabled_at IS NULL
              AND ca.outcome IN ('approved','denied','tabled','withdrawn')
              AND COALESCE(ca.item_number,'') <> ''
              AND NOT EXISTS (SELECT 1 FROM agenda_items a WHERE a.meeting_id = ca.meeting_id
                              AND ltrim(a.item_number,'0') = ltrim(ca.item_number,'0')
                              AND COALESCE(a.sub_item,'') = COALESCE(ca.sub_item,''))
            ORDER BY ca.id""", (since,)).fetchall():
        text = agenda_wording(raw or desc)
        if not text:
            continue
        is_late = 1 if re.fullmatch(r"[A-Z]", n or "") else 0
        if conn.execute("""SELECT 1 FROM agenda_items WHERE meeting_id = ? AND ltrim(item_number,'0') = ltrim(?,'0')
                           AND COALESCE(sub_item,'') = COALESCE(?,'')""", (mid, n, sub)).fetchone():
            continue  # two minutes entries for one number: the first one made the item
        existing = conn.execute("""SELECT id, item_number, sub_item, description FROM agenda_items
                                   WHERE meeting_id = ?""", (mid,)).fetchall()
        blank = [e for e in existing if not (e[1] or "") and (e[2] or "") == (sub or "")
                 and same_item_score(text, e[3]) >= 0.75]
        if blank:  # a blank-numbered item with no document to pair it: the Minutes give its number
            if not dry:
                conn.execute("UPDATE agenda_items SET item_number = ? WHERE id = ?", (num(n), blank[0][0]))
            renumbered += 1
            continue
        if any(same_item_score(text, e[3]) >= 0.9 for e in existing):
            continue  # already on the agenda under another number (agenda 4F = minutes 4G)
        if is_relisting(conn, mid, n, sub, text):
            continue  # an earlier meeting's tabled item, decided again here
        amount, amount_text = S.extract_amount(text)
        vendor, vcity, vstate = S.extract_vendor(text)
        start, end = S.extract_dates(text)
        late_added += 1
        if not dry:
            conn.execute("""INSERT OR IGNORE INTO agenda_items
                (meeting_id, item_number, sub_item, section, department, description, amount, amount_text,
                 vendor, vendor_city, vendor_state, funding_source, effective_date_start, effective_date_end,
                 item_type, is_consent_calendar, is_tabled, is_late_item, raw_text, source)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?,?,'minutes')""",
                (mid, num(n), sub, "Late items" if is_late else ("Consent calendar" if sub and num(n) in ("1", "2", "3", "4", "5") else ""),
                 dept, text, amount, amount_text, vendor, vcity, vstate,
                 S.extract_funding_source(text), start, end,
                 S.classify_item(text, "Late items" if is_late else ""),
                 1 if sub and num(n) in ("1", "2", "3", "4", "5") else 0, is_late, text))
            conn.execute("""UPDATE meetings SET item_count = (SELECT COUNT(*) FROM agenda_items WHERE meeting_id = ?)
                            WHERE id = ?""", (mid, mid))
    print(f"apply: {late_added} items added from the Minutes (late items and agenda stretches the scrape missed)", flush=True)
    if not dry:
        conn.commit()
    print(f"apply: {renumbered} blank item numbers restored, {added} items added "
          f"({sources['minutes']} worded from the Minutes, {sources['document']} from the item document), "
          f"{notext} agenda documents with no text available yet", flush=True)


def main():
    args = sys.argv[1:]
    since = args[args.index("--since") + 1] if "--since" in args else "2012-01-01"
    if "--recent" in args:
        since = (date.today() - timedelta(days=120)).isoformat()
    conn = sqlite3.connect(DB_PATH, timeout=60)
    if "--fetch" in args or "--recent" in args:
        fetch(conn, since)
    if "--apply" in args or "--recent" in args:
        drop_carryovers(conn, since, dry="--dry-run" in args)
        apply(conn, since, dry="--dry-run" in args)
        drop_carryovers(conn, since, dry="--dry-run" in args)  # items added above can complete a chain
    conn.close()


if __name__ == "__main__":
    main()
