#!/usr/bin/env python3
"""
NH Executive Council Database — Public Web App
Flask app serving 14+ years of G&C meeting data.
"""

import sqlite3
import os
import secrets
from datetime import datetime, timedelta
from functools import wraps
from flask import Flask, render_template, request, jsonify, abort, Response, session, redirect, url_for, flash
from werkzeug.security import generate_password_hash, check_password_hash
import csv
import io

app = Flask(__name__)

# Session cookie hardening.
#   SECURE   - never send the session cookie over an unencrypted connection.
#              Flask's default is False, which means one plain http:// request,
#              made before the redirect to https, leaks the cookie to anyone on
#              the network path. Whoever copies it is logged in as that user.
#   HTTPONLY - JavaScript cannot read it, so injected script cannot steal it.
#   SAMESITE - not sent when another site triggers a request here, which stops a
#              malicious page acting as a logged-in user.
app.config['SESSION_COOKIE_SECURE'] = True
app.config['SESSION_COOKIE_HTTPONLY'] = True
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'

app.secret_key = os.environ.get('SECRET_KEY', secrets.token_hex(32))
DB_PATH = os.path.join(os.path.dirname(__file__), "executive_council.db")

try:  # schema columns used by /api/votes; created here so a fresh deploy works before the next vote rebuild
    from build_vote_records import ensure_vote_columns
    _c = sqlite3.connect(DB_PATH, timeout=30); ensure_vote_columns(_c); _c.close()
except Exception as _e:  # never block startup on this
    print(f"ensure_vote_columns: {_e}")
R2_BASE = "https://pub-53c5014580f5456185d5efde8511a616.r2.dev"

# SQL expression to normalize vendor names (strip comma before Inc/LLC/LLP/Corp/Co./Ltd)
# Use with .format(col='ai.vendor') or .format(col='vendor')
VENDOR_NORM_SQL = ("REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE("
                   "{col}, ', Inc', ' Inc'), ', LLC', ' LLC'), ', LLP', ' LLP'),"
                   " ', Corp', ' Corp'), ', Co.', ' Co.'), ', Ltd', ' Ltd')")


def normalize_vendor(name):
    """Python-side vendor name normalization matching VENDOR_NORM_SQL."""
    if not name:
        return name
    for suffix in [', Inc', ', LLC', ', LLP', ', Corp', ', Co.', ', Ltd']:
        name = name.replace(suffix, suffix.replace(',', ''))
    return name


import re

# Known councilor name corrections
_NAME_FIXES = {
    'Volinky': 'Volinsky',
    'Steven': 'Stevens',
}

def normalize_dissent_names(raw):
    """Parse raw dissenting_votes string into a clean, deduplicated list of last names."""
    if not raw:
        return []
    names = []
    for part in raw.split(','):
        part = part.strip()
        if not part:
            continue
        # Remove prefixes
        part = re.sub(r'^Councilors?\s+', '', part)
        # Remove suffixes like "abstaining", "recused", "recusing himself", "originally", "all"
        part = re.sub(r'\s+(abstain(ing|ed)?|recused?\s*(himself)?|recusing\s+himself|originally|all|seconded by .*)$', '', part, flags=re.IGNORECASE)
        part = part.strip()
        if not part:
            continue
        # Apply known fixes
        part = _NAME_FIXES.get(part, part)
        if part and part not in names:
            names.append(part)
    return names


# Department name normalization (fixes typos, &/AND variants, prefix inconsistencies)
_DEPT_FIXES = {
    'DEPARTMENT OF AGRICULTURAL, MARKETS & FOOD': 'DEPARTMENT OF AGRICULTURE, MARKETS & FOOD',
    'DEPARTMENT OF MILITARY AFFAIRS AND VETERAN SERVICES': 'DEPARTMENT OF MILITARY AFFAIRS AND VETERANS SERVICES',
    'NEW HAMPSHIRE DEPARTMENT OF BUSINESS AND ECONOMIC AFFAIRS': 'DEPARTMENT OF BUSINESS AND ECONOMIC AFFAIRS',
    'NEW HAMPSHIRE DEPARTMENT OF STATE': 'DEPARTMENT OF STATE',
    'FISH AND GAME DEPARTMENT': 'NEW HAMPSHIRE FISH AND GAME DEPARTMENT',
    'NEW HAMPSHIRE FISH AND GAME COMMISSION': 'NEW HAMPSHIRE FISH AND GAME DEPARTMENT',
}

def normalize_dept(name):
    """Normalize department name — fix typos and variants."""
    if not name:
        return name
    fixed = _DEPT_FIXES.get(name, name)
    # Normalize & to AND for consistency
    fixed = fixed.replace(' & ', ' AND ')
    return fixed


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


# ─── TEMPLATE FILTERS ───

@app.template_filter('clean_dissenters')
def clean_dissenters_filter(value):
    """Template filter to display clean dissenter names."""
    names = normalize_dissent_names(value)
    return ', '.join(names) if names else value or ''


@app.template_filter('norm_dept')
def norm_dept_filter(value):
    """Template filter to normalize department names."""
    return normalize_dept(value)


_SMALL = {"of", "and", "for", "the", "to", "in", "on", "a", "an", "at", "by"}
_KEEP = {"NH", "II", "III", "IV", "DHHS", "DOT", "DES", "DOC", "DAS", "UNH", "USNH", "CCSNH", "PUC", "DMV", "IT", "NHES", "OPLC"}


@app.template_filter('dept')
def dept_filter(value):
    """'DEPARTMENT OF HEALTH AND HUMAN SERVICES' -> 'Department of Health and Human Services'."""
    v = normalize_dept(value)
    if not v:
        return ""
    words = []
    for i, w in enumerate(v.split()):
        core = w.strip(",.()")
        if core.upper() in _KEEP:
            words.append(w.upper())
        elif i and core.lower() in _SMALL:
            words.append(w.lower())
        else:
            words.append("-".join(p[:1].upper() + p[1:].lower() for p in w.split("-")))
    return " ".join(words)


_LEAD = re.compile(r"^(?:FAILED\s*-\s*|TABLED\s*-\s*)?(?:authoriz(?:e|ed)|request(?:ed)? permission|approve[ds]?)\s+(?:,?\s*pursuant to [^,]+,\s*)?(?:the\s+[A-Z][\w ,&'()./-]*?\s+to\s+|to\s+)?", re.I)


@app.template_filter('item_title')
def item_title_filter(value, length=110):
    """A short headline from an agenda description: drop the 'Authorize the X to' boilerplate."""
    if not value:
        return ""
    t = re.sub(r"^\(?\d+[.)]\s+", "", value.strip())
    t = _LEAD.sub("", t, count=1).strip()
    t = t[:1].upper() + t[1:]
    if len(t) > length:
        cut = t.rfind(" ", 0, length)
        t = t[:cut if cut > 40 else length].rstrip(" ,;") + "\u2026"
    return t


@app.template_filter('currency')
def currency_filter(value):
    if value is None:
        return ""
    try:
        v = float(value)
        if v >= 1_000_000_000:
            return f"${v/1_000_000_000:,.2f}B"
        if v >= 1_000_000:
            return f"${v/1_000_000:,.1f}M"
        return f"${v:,.0f}"
    except (ValueError, TypeError):
        return ""


@app.template_filter('short_date')
def short_date_filter(value):
    if not value:
        return ""
    try:
        dt = datetime.strptime(value, '%Y-%m-%d')
        return dt.strftime('%b %-d, %Y')
    except ValueError:
        return value


@app.template_filter('compact_date')
def compact_date_filter(value):
    if not value:
        return ""
    try:
        dt = datetime.strptime(value, '%Y-%m-%d')
        return dt.strftime('%m/%d/%y')
    except ValueError:
        return value


# ─── SEO / AI CRAWLER ROUTES ───

@app.route('/robots.txt')
def robots_txt():
    content = """User-agent: *
Allow: /
Disallow: /account
Disallow: /login
Disallow: /register
Disallow: /api/

Sitemap: https://executivecouncilnh.com/sitemap.xml
"""
    return Response(content, mimetype='text/plain')


@app.route('/llms.txt')
def llms_txt():
    content = """# Granite State G&C Tracker
> executivecouncilnh.com

Searchable database of New Hampshire Executive Council meetings, contracts, votes, and appointments from 2012 to present.

## Key Pages
- /meetings - Browse all Executive Council meetings by date
- /items - Browse agenda items (contracts, appointments, settlements)
- /councilors - Current and past Executive Councilors with vote records
- /vendors - State vendors and contractors with contract history
- /departments - State departments and agencies with spending data
- /nominations - Personnel appointments and confirmations
- /contested - Non-unanimous votes and contested items
- /search - Full-text search across all meetings and agenda items
- /data - RSS feed builder and JSON API (/api/items) with filters for vendor, department, amount, dates
- /api/votes - JSON of each councilor's recorded vote by meeting date and item number, with changed_since for syncing
- /mcp - Claude connector (MCP, no login): search items, meetings, councilor votes, split votes, vendors, read-only SQL
- /download/executive_council.db.gz - the full SQLite database, rebuilt nightly

## Data
- 14+ years of meeting data (2012-2026)
- Thousands of agenda items with amounts, votes, and supporting documents
- Individual councilor vote records on every item
- Vendor contract history and spending totals
- Department-level spending analysis

## About
The Granite State G&C Tracker is a public resource for transparency in New Hampshire state government. The Executive Council approves state contracts, confirms appointments, and oversees executive spending.
"""
    return Response(content, mimetype='text/plain')


@app.route('/sitemap.xml')
def sitemap_xml():
    base = "https://executivecouncilnh.com"
    urls = []
    for path in ('/', '/meetings', '/items', '/councilors', '/vendors',
                 '/departments', '/nominations', '/contested', '/search', '/data'):
        urls.append((f"{base}{path}", None, '1.0' if path == '/' else '0.7'))
    try:
        db = get_db()
        for row in db.execute("SELECT id FROM councilors").fetchall():
            urls.append((f"{base}/councilor/{row[0]}", None, '0.6'))
        for row in db.execute(
                "SELECT id, meeting_date FROM meetings ORDER BY meeting_date DESC LIMIT 2000").fetchall():
            lastmod = (row[1] or '')[:10] or None
            urls.append((f"{base}/meeting/{row[0]}", lastmod, '0.6'))
    except Exception as e:
        app.logger.error(f"sitemap generation error: {e}")
    xml = ['<?xml version="1.0" encoding="UTF-8"?>',
           '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">']
    for loc, lastmod, prio in urls:
        entry = f'  <url><loc>{loc}</loc>'
        if lastmod:
            entry += f'<lastmod>{lastmod}</lastmod>'
        entry += f'<priority>{prio}</priority></url>'
        xml.append(entry)
    xml.append('</urlset>')
    return Response('\n'.join(xml), mimetype='application/xml')


# ─── ROUTES ───


# ─── Shared helpers for the redesigned pages ───

CURRENT_TERM_START = "2025-01-08"


def vote_map(db, action_ids):
    """{action_id: [{'name','last','district','vote'}...]} ordered by district, for vote squares."""
    action_ids = [a for a in action_ids if a]
    if not action_ids:
        return {}
    out = {}
    q = ",".join("?" * len(action_ids))
    for r in db.execute(f"""SELECT action_id, councilor_name, district, vote FROM councilor_vote_records
                            WHERE action_id IN ({q}) ORDER BY action_id, district""", action_ids):
        out.setdefault(r["action_id"], []).append({
            "name": r["councilor_name"], "last": r["councilor_name"].split(" ", 1)[-1],
            "district": r["district"], "vote": r["vote"]})
    return out


def action_for_item(db, item):
    """The recorded council vote for an agenda item. Handles zero-padded item numbers ("06" vs "6"),
    block votes on lettered sub-items, and duplicate numbers (picks by description similarity)."""
    action, _block = _best_action(item, _meeting_vote_actions(db, item["meeting_id"]))
    return action


def term_tallies(db, since=CURRENT_TERM_START):
    """Per sitting councilor: yes/no/abstain counts and lone dissents since `since`."""
    rows = db.execute("""
        SELECT c.id, c.name, c.district, c.party,
               SUM(cvr.vote='yes') yes, SUM(cvr.vote='no') no, SUM(cvr.vote='abstain') abstain,
               COUNT(cvr.id) total
        FROM councilors c LEFT JOIN councilor_vote_records cvr
             ON cvr.councilor_id = c.id AND cvr.meeting_date >= ?
        WHERE c.end_date IS NULL GROUP BY c.id ORDER BY c.district""", (since,)).fetchall()
    lone = dict(db.execute("""
        SELECT cvr.councilor_id, COUNT(*) FROM councilor_vote_records cvr
        WHERE cvr.meeting_date >= ? AND cvr.vote = 'no' AND cvr.action_id IN (
            SELECT action_id FROM councilor_vote_records WHERE meeting_date >= ?
            GROUP BY action_id HAVING SUM(vote='no') = 1)
        GROUP BY cvr.councilor_id""", (since, since)).fetchall())
    result = []
    for r in rows:
        d = dict(r)
        d["lone"] = lone.get(r["id"], 0)
        d["no_pct"] = (100.0 * (d["no"] or 0) / d["total"]) if d["total"] else 0
        result.append(d)
    return result


def agreement_matrix(db, since=CURRENT_TERM_START):
    """Share of split votes on which each pair of sitting councilors voted the same way."""
    council = db.execute("SELECT id, name FROM councilors WHERE end_date IS NULL ORDER BY district").fetchall()
    ids = [c["id"] for c in council]
    votes = {}
    for r in db.execute("""
        SELECT action_id, councilor_id, vote FROM councilor_vote_records
        WHERE meeting_date >= ? AND action_id IN (
            SELECT action_id FROM councilor_vote_records WHERE meeting_date >= ?
            GROUP BY action_id HAVING SUM(vote<>'yes') > 0)""", (since, since)):
        votes.setdefault(r["action_id"], {})[r["councilor_id"]] = r["vote"]
    n_split = len(votes)
    grid = {}
    for a in ids:
        for b in ids:
            both = [v for v in votes.values() if a in v and b in v]
            same = sum(1 for v in both if v[a] == v[b])
            grid[(a, b)] = (100.0 * same / len(both)) if both else None
    return council, grid, n_split

@app.route('/')
def index():
    db = get_db()
    stats = {
        'meetings': db.execute("SELECT COUNT(*) FROM meetings").fetchone()[0],
        'agenda_items': db.execute("SELECT COUNT(*) FROM agenda_items").fetchone()[0],
        'vote_records': db.execute("SELECT COUNT(*) FROM councilor_vote_records").fetchone()[0],
        'pdfs': db.execute("SELECT COUNT(*) FROM item_downloads").fetchone()[0],
        'first_year': db.execute("SELECT MIN(SUBSTR(meeting_date,1,4)) FROM meetings").fetchone()[0],
    }

    latest = db.execute("""
        SELECT m.id, m.meeting_date,
               (SELECT COUNT(*) FROM agenda_items WHERE meeting_id = m.id) item_count,
               (SELECT SUM(amount) FROM agenda_items WHERE meeting_id = m.id AND amount > 0) total_value,
               (SELECT COUNT(*) FROM agenda_items WHERE meeting_id = m.id AND is_late_item = 1) late,
               (SELECT COUNT(*) FROM agenda_items WHERE meeting_id = m.id AND LOWER(description) LIKE '%sole source%') sole,
               (SELECT COUNT(*) FROM council_actions WHERE meeting_id = m.id AND action_type = 'vote') votes
        FROM meetings m ORDER BY m.meeting_date DESC LIMIT 1""").fetchone()

    late_ok = _flag_trust(db, latest['id'])[0] if latest else True
    latest_items = db.execute("""
        SELECT id, item_number, sub_item, department, vendor, description, amount, item_type,
               is_late_item, is_tabled
        FROM agenda_items WHERE meeting_id = ? AND amount > 0
        ORDER BY amount DESC LIMIT 7""", (latest['id'],)).fetchall() if latest else []

    tallies = term_tallies(db)

    split = db.execute("""
        SELECT ca.id action_id, ca.description, ca.outcome, ca.item_number, ca.meeting_id, m.meeting_date,
               (SELECT a2.id FROM agenda_items a2 WHERE a2.meeting_id = ca.meeting_id
                  AND a2.item_number = ca.item_number AND COALESCE(a2.sub_item,'') = COALESCE(ca.sub_item,'')) item_id,
               (SELECT a2.amount FROM agenda_items a2 WHERE a2.meeting_id = ca.meeting_id
                  AND a2.item_number = ca.item_number AND COALESCE(a2.sub_item,'') = COALESCE(ca.sub_item,'')) amount,
               (SELECT a2.vendor FROM agenda_items a2 WHERE a2.meeting_id = ca.meeting_id
                  AND a2.item_number = ca.item_number AND COALESCE(a2.sub_item,'') = COALESCE(ca.sub_item,'')) vendor
        FROM council_actions ca JOIN meetings m ON m.id = ca.meeting_id
        WHERE ca.action_type = 'vote' AND ca.dissenting_votes IS NOT NULL AND ca.dissenting_votes <> ''
        ORDER BY m.meeting_date DESC, CAST(ca.item_number AS INTEGER) LIMIT 6""").fetchall()
    split_votes = vote_map(db, [r['action_id'] for r in split])

    recent = db.execute("""
        SELECT m.id, m.meeting_date,
               (SELECT COUNT(*) FROM agenda_items WHERE meeting_id = m.id) item_count,
               (SELECT COUNT(*) FROM council_actions WHERE meeting_id = m.id AND action_type = 'vote') votes,
               (SELECT COUNT(*) FROM council_actions WHERE meeting_id = m.id AND action_type = 'vote'
                  AND dissenting_votes IS NOT NULL AND dissenting_votes <> '') contested
        FROM meetings m ORDER BY m.meeting_date DESC LIMIT 6 OFFSET 1""").fetchall()

    yearly = db.execute("""
        SELECT SUBSTR(m.meeting_date,1,4) year, COUNT(*) items, SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) spending
        FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        GROUP BY 1 ORDER BY 1""").fetchall()
    ymax = max((y['spending'] or 0) for y in yearly) if yearly else 1

    db.close()
    return render_template('index.html', stats=stats, latest=latest, latest_items=latest_items,
                           tallies=tallies, split=split, split_votes=split_votes, recent=recent,
                           yearly=yearly, ymax=ymax, late_ok=late_ok)


# ─── Meeting / item pages: matching votes to agenda items ───
# council_actions.item_number is sometimes zero-padded ("06"), consent-calendar sub-items
# (1A, 1B) are voted as one block under item 1, and items taken off the table at a later
# meeting are recorded under their ORIGINAL item number at the later meeting. So we match
# on the unpadded number and, when there is more than one candidate, on description wording.

_MATCH_STOP = set("""authorize authorized authorizes department enter into with amount effective upon
governor council approval through funds federal general other contract agreement amend amendment
existing from that this their which shall have hampshire state services division bureau office""".split())


def _match_words(text):
    return set(re.findall(r"[a-z]{4,}", (text or "").lower())) - _MATCH_STOP


def _match_sim(a, b):
    """Word-overlap score 0..1 between two descriptions; None when either side is empty."""
    wa, wb = _match_words(a), _match_words(b)
    if not wa or not wb:
        return None
    return len(wa & wb) / min(len(wa), len(wb))


def _num(n):
    return (n or "").lstrip("0") or (n or "")


def _outcome(action):
    """Effective outcome: 'denied' rows whose text starts 'TABLED' are tablings."""
    if not action:
        return None
    o = action["outcome"]
    if o == "denied" and (action["description"] or "").lstrip().upper().startswith("TABLED"):
        return "tabled"
    return o


def _best_action(item, actions):
    """Pick the vote action for one agenda item from a meeting's vote actions.
    Returns (action, is_block_vote) or (None, False)."""
    num, sub = _num(item["item_number"]), item["sub_item"] or ""
    home = item["meeting_id"]
    exact = [a for a in actions if _num(a["item_number"]) == num and (a["sub_item"] or "") == sub]
    if exact:
        scored = [(_match_sim(item["description"], a["description"]), a) for a in exact]
        # a later meeting's decision on this (tabled) item must clearly be about it
        ok = [(s, a) for s, a in scored if (s is not None and s >= 0.3) or (s is None and a["meeting_id"] == home)]
        own = [a for _, a in scored if a["meeting_id"] == home]
        if not ok and len(own) == 1 and (num, sub) not in getattr(actions, "dup_nums", {(num, sub)}):
            ok = [(None, own[0])]  # the only vote on this number at this meeting: same item, however it's worded
        if not ok:
            return None, False
        later = [(s, a) for s, a in ok if a["meeting_id"] != home]
        if later:  # the most recent decision is the item's final outcome
            return max(later, key=lambda t: (t[1]["meeting_date"], t[0] or 0))[1], False
        return max(ok, key=lambda t: -1 if t[0] is None else t[0])[1], False
    if sub:
        block = [a for a in actions if _num(a["item_number"]) == num and not (a["sub_item"] or "")]
        if block:
            return block[0], True
    return None, False


def _meeting_vote_actions(db, meeting_id):
    """Vote actions for a meeting's items: its own, plus later meetings' decisions on items tabled
    here (council_actions.tabled_at = this meeting's date)."""
    rows = _ActionList(db.execute("""SELECT * FROM council_actions WHERE action_type = 'vote' AND (meeting_id = ?
                           OR tabled_at = (SELECT meeting_date FROM meetings WHERE id = ?))
                         ORDER BY meeting_date, id""", (meeting_id, meeting_id)).fetchall())
    # agenda numbers used by more than one item here: a lone vote can't be assumed to be either's
    seen, dup = set(), set()
    for r in db.execute("SELECT item_number, sub_item FROM agenda_items WHERE meeting_id = ?", (meeting_id,)):
        k = (_num(r[0]), r[1] or "")
        (dup if k in seen else seen).add(k)
    rows.dup_nums = dup
    return rows


class _ActionList(list):
    """A meeting's vote actions, plus .dup_nums (agenda numbers that repeat at the meeting)."""
    dup_nums = frozenset()


def _agenda_order_sql(alias="ai"):
    return (f"CAST(CASE WHEN {alias}.item_number GLOB '[0-9]*' THEN {alias}.item_number ELSE '9999' END AS INTEGER), "
            f"{alias}.item_number, COALESCE({alias}.sub_item, '')")


# The scraper's late-item and consent-calendar flags are "sticky" on some agendas: once set,
# every later item on that agenda gets it (e.g. items 42-100 all "late"; whole 2012-14 agendas
# "consent"). Real late items are a handful and the consent calendar is a minority of items,
# so when a meeting has more than these shares flagged we treat the flag as unknown.
LATE_FLAG_MAX_SHARE = 0.3
CONSENT_FLAG_MAX_SHARE = 0.5


def _flag_trust(db, meeting_id):
    """(late_ok, consent_ok) for one meeting's agenda flags."""
    r = db.execute("""SELECT COUNT(*) n, SUM(is_late_item = 1) late, SUM(is_consent_calendar = 1) consent
                      FROM agenda_items WHERE meeting_id = ?""", (meeting_id,)).fetchone()
    n = r['n'] or 0
    if not n:
        return True, True
    return (r['late'] or 0) <= LATE_FLAG_MAX_SHARE * n, (r['consent'] or 0) <= CONSENT_FLAG_MAX_SHARE * n


@app.route('/meetings')
def meetings():
    db = get_db()
    years = [r[0] for r in db.execute(
        "SELECT DISTINCT SUBSTR(meeting_date, 1, 4) FROM meetings ORDER BY 1 DESC")]
    year = request.args.get('year', '').strip()
    if year not in years:
        year = ''

    rows = db.execute(f"""
        SELECT m.id, m.meeting_date, m.title,
               COALESCE(ai.n, 0) item_count, ai.total_value,
               CASE WHEN ai.late <= {LATE_FLAG_MAX_SHARE} * ai.n THEN ai.late END late,
               COALESCE(ai.sole, 0) sole, COALESCE(ca.votes, 0) votes, COALESCE(ca.split, 0) contested,
               COALESCE(md.has_minutes, 0) has_minutes
        FROM meetings m
        LEFT JOIN (SELECT meeting_id, COUNT(*) n, SUM(CASE WHEN amount > 0 THEN amount END) total_value,
                          SUM(is_late_item = 1) late, SUM(LOWER(description) LIKE '%sole source%') sole
                   FROM agenda_items GROUP BY meeting_id) ai ON ai.meeting_id = m.id
        LEFT JOIN (SELECT meeting_id, COUNT(*) votes,
                          SUM(COALESCE(dissenting_votes, '') <> '') split
                   FROM council_actions WHERE action_type = 'vote' GROUP BY meeting_id) ca ON ca.meeting_id = m.id
        LEFT JOIN (SELECT meeting_id, 1 has_minutes FROM meeting_downloads
                   WHERE doc_type = 'minutes' GROUP BY meeting_id) md ON md.meeting_id = m.id
        {"WHERE SUBSTR(m.meeting_date, 1, 4) = ?" if year else ""}
        ORDER BY m.meeting_date DESC""", [year] if year else []).fetchall()
    db.close()

    # Minutes (and so votes) post a few weeks after a meeting. Older meetings with no
    # votes are gaps in the record, not pending.
    pending_cutoff = (datetime.now() - timedelta(days=90)).strftime('%Y-%m-%d')
    groups = []
    for r in rows:
        y = r['meeting_date'][:4]
        if not groups or groups[-1]['year'] != y:
            groups.append({'year': y, 'meetings': [], 'items': 0, 'value': 0, 'split': 0})
        g = groups[-1]
        g['meetings'].append(r)
        g['items'] += r['item_count']
        g['value'] += r['total_value'] or 0
        g['split'] += r['contested']

    totals = {
        'meetings': len(rows),
        'items': sum(g['items'] for g in groups),
        'value': sum(g['value'] for g in groups),
        'split': sum(g['split'] for g in groups),
        'pending': sum(1 for r in rows if not r['votes'] and r['meeting_date'] >= pending_cutoff),
    }
    return render_template('meetings.html', groups=groups, years=years, current_year=year,
                           totals=totals, pending_cutoff=pending_cutoff)


@app.route('/meeting/<int:meeting_id>')
def meeting_detail(meeting_id):
    db = get_db()
    meeting = db.execute("SELECT * FROM meetings WHERE id = ?", (meeting_id,)).fetchone()
    if not meeting:
        abort(404)

    items = [dict(r) for r in db.execute(
        f"SELECT ai.* FROM agenda_items ai WHERE ai.meeting_id = ? ORDER BY {_agenda_order_sql()}",
        (meeting_id,))]
    actions = _meeting_vote_actions(db, meeting_id)
    late_ok, consent_ok = _flag_trust(db, meeting_id)
    for it in items:
        if not late_ok:
            it['is_late_item'] = 0
        if not consent_ok:
            it['is_consent_calendar'] = 0

    # Item documents, keyed by (unpadded number, sub-item)
    item_docs = {}
    for d in db.execute("SELECT item_number, sub_item, filename FROM item_downloads WHERE meeting_id = ?",
                        (meeting_id,)):
        item_docs.setdefault((_num(d['item_number']), d['sub_item'] or ''), d['filename'])

    used = set()
    for it in items:
        a, block = _best_action(it, actions)
        it['action_id'] = a['id'] if a else None
        it['outcome'] = _outcome(a)
        it['block_vote'] = block
        it['split'] = bool(a and (a['dissenting_votes'] or '').strip())
        it['pdf'] = (item_docs.get((_num(it['item_number']), it['sub_item'] or ''))
                     or item_docs.get((_num(it['item_number']), '')))
        if a:
            used.add(a['id'])

    # Votes recorded at this meeting that are not on this agenda: almost always items taken
    # off the table from an earlier meeting. Find the original agenda item when we can.
    carried = []
    for a in actions:
        if a['id'] in used or not (a['description'] or '').strip():
            continue
        orig = None
        if a['item_number']:
            best = 0.5
            for c in db.execute("""SELECT ai.id, ai.description, ai.vendor, ai.amount, ai.item_number, ai.sub_item,
                                          m.meeting_date
                                   FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
                                   WHERE LTRIM(ai.item_number, '0') = ? AND m.meeting_date < ?
                                     AND m.meeting_date >= DATE(?, '-730 days')
                                   ORDER BY m.meeting_date DESC""",
                                (_num(a['item_number']), meeting['meeting_date'], meeting['meeting_date'])):
                s = _match_sim(a['description'], c['description']) or 0
                if s > best:
                    best, orig = s, c
        carried.append({'action': a, 'outcome': _outcome(a), 'orig': orig,
                        'split': bool((a['dissenting_votes'] or '').strip())})

    votes = vote_map(db, [it['action_id'] for it in items] + [c['action']['id'] for c in carried])

    # Group in agenda order: consent calendar, then the regular agenda; within each,
    # a new heading whenever the department changes.
    def _sections(rows):
        out = []
        for it in rows:
            d = dept_filter(it['department']) or 'Other'
            if not out or out[-1]['dept'] != d:
                out.append({'dept': d, 'items': []})
            out[-1]['items'].append(it)
        return out
    consent = _sections([i for i in items if i['is_consent_calendar']])
    regular = _sections([i for i in items if not i['is_consent_calendar']])

    summary = {
        'items': len(items),
        'value': sum(i['amount'] for i in items if i['amount'] and i['amount'] > 0),
        'late': sum(1 for i in items if i['is_late_item']),
        'sole': sum(1 for i in items if 'sole source' in (i['description'] or '').lower()),
        'consent': sum(1 for i in items if i['is_consent_calendar']),
        'votes': len(actions),
        'split': sum(1 for a in actions if (a['dissenting_votes'] or '').strip()),
        'tabled': sum(1 for a in actions if _outcome(a) == 'tabled'),
        'failed': sum(1 for a in actions if _outcome(a) == 'denied'),
    }

    # Appointments and resignations recorded in the minutes
    other_actions = db.execute("""
        SELECT action_type, person_name, person_city, position_title, department, outcome
        FROM council_actions
        WHERE meeting_id = ? AND action_type IN ('nomination', 'confirmation', 'resignation')
        ORDER BY CASE action_type WHEN 'confirmation' THEN 1 WHEN 'nomination' THEN 2 ELSE 3 END, id
    """, (meeting_id,)).fetchall()

    docs = {d['doc_type']: d for d in db.execute(
        "SELECT * FROM meeting_downloads WHERE meeting_id = ?", (meeting_id,))}

    prev_meeting = db.execute(
        "SELECT id, meeting_date FROM meetings WHERE meeting_date < ? ORDER BY meeting_date DESC LIMIT 1",
        (meeting['meeting_date'],)).fetchone()
    next_meeting = db.execute(
        "SELECT id, meeting_date FROM meetings WHERE meeting_date > ? ORDER BY meeting_date ASC LIMIT 1",
        (meeting['meeting_date'],)).fetchone()
    db.close()

    pending = not actions and meeting['meeting_date'] >= (datetime.now() - timedelta(days=90)).strftime('%Y-%m-%d')
    sos_url = ("https://www.sos.nh.gov" + meeting['url']) if (meeting['url'] or '').startswith('/') else meeting['url']
    return render_template('meeting_detail.html', meeting=meeting, consent=consent, regular=regular,
                           carried=carried, votes=votes, summary=summary, other_actions=other_actions,
                           docs=docs, r2_base=R2_BASE, sos_url=sos_url, pending=pending,
                           prev_meeting=prev_meeting, next_meeting=next_meeting)


@app.route('/item/<int:item_id>')
def item_detail(item_id):
    db = get_db()
    item = db.execute("""
        SELECT ai.*, m.meeting_date, m.url AS meeting_url
        FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        WHERE ai.id = ?""", (item_id,)).fetchone()
    if not item:
        # a tabled item that a later agenda listed again was folded into its original listing
        try:
            r = db.execute("SELECT new_id FROM item_redirects WHERE old_id = ?", (item_id,)).fetchone()
        except sqlite3.OperationalError:
            r = None
        db.close()
        if r:
            return redirect(f"/item/{r[0]}", code=301)
        abort(404)
    item = dict(item)
    late_ok, consent_ok = _flag_trust(db, item['meeting_id'])
    if not late_ok:
        item['is_late_item'] = 0
    if not consent_ok:
        item['is_consent_calendar'] = 0
    mdate = item['meeting_date']

    def ballot(action_id):
        return db.execute("""
            SELECT cvr.councilor_id, cvr.councilor_name, cvr.vote, cvr.district, c.party
            FROM councilor_vote_records cvr LEFT JOIN councilors c ON c.id = cvr.councilor_id
            WHERE cvr.action_id = ? ORDER BY cvr.district""", (action_id,)).fetchall()

    # Every vote on this item: the one at its own meeting, then any later meeting where it
    # came back off the table (recorded there under its original item number).
    rounds = []
    all_acts = _meeting_vote_actions(db, item['meeting_id'])
    own_acts = _ActionList(a for a in all_acts if a['meeting_id'] == item['meeting_id'])
    own_acts.dup_nums = all_acts.dup_nums
    action, block = _best_action(item, own_acts)
    seen_ids = set()
    if action:
        seen_ids.add(action['id'])
        rounds.append({'action': action, 'outcome': _outcome(action), 'block': block,
                       'date': mdate, 'meeting_id': item['meeting_id'], 'ballot': ballot(action['id'])})
    num = _num(item['item_number'])
    linked = {a['id'] for a in all_acts if a['meeting_id'] != item['meeting_id']
              and _num(a['item_number']) == num and (a['sub_item'] or '') == (item['sub_item'] or '')}
    for a in db.execute("""
            SELECT ca.* FROM council_actions ca
            WHERE ca.action_type = 'vote' AND LTRIM(ca.item_number, '0') = ?
              AND ca.meeting_date > ? AND ca.meeting_date <= DATE(?, '+730 days')
            ORDER BY ca.meeting_date, ca.id""", (num, mdate, mdate)).fetchall():
        if a['id'] in seen_ids:
            continue
        s = _match_sim(item['description'], a['description']) or 0
        if s < 0.6 and a['id'] not in linked:  # the Minutes say it was tabled at this item's meeting
            continue
        seen_ids.add(a['id'])
        own = db.execute("""SELECT description FROM agenda_items WHERE meeting_id = ?
                            AND LTRIM(item_number, '0') = ? AND COALESCE(sub_item, '') = COALESCE(?, '')""",
                         (a['meeting_id'], num, a['sub_item'])).fetchall()
        if a['id'] not in linked and any((_match_sim(o['description'], a['description']) or 0) >= s for o in own):
            continue
        rounds.append({'action': a, 'outcome': _outcome(a), 'block': False,
                       'date': a['meeting_date'], 'meeting_id': a['meeting_id'], 'ballot': ballot(a['id'])})
    final = rounds[-1] if rounds else None

    # Source documents for this item (sub-item file, else the parent item's file)
    pdfs = db.execute("""
        SELECT * FROM item_downloads WHERE meeting_id = ? AND LTRIM(item_number, '0') = ?
          AND (COALESCE(sub_item, '') = COALESCE(?, '') OR COALESCE(sub_item, '') = '')
        ORDER BY COALESCE(sub_item, '') = COALESCE(?, '') DESC, sub_item""",
                      (item['meeting_id'], num, item['sub_item'], item['sub_item'])).fetchall()

    # Neighbours in agenda order
    order = db.execute(f"""SELECT ai.id, ai.item_number, ai.sub_item, ai.vendor, ai.description
                           FROM agenda_items ai WHERE ai.meeting_id = ? ORDER BY {_agenda_order_sql()}""",
                       (item['meeting_id'],)).fetchall()
    idx = next((i for i, r in enumerate(order) if r['id'] == item_id), 0)
    prev_item = order[idx - 1] if idx > 0 else None
    next_item = order[idx + 1] if idx + 1 < len(order) else None
    siblings = [r for r in order if r['item_number'] == item['item_number'] and r['id'] != item_id] \
        if item['sub_item'] else []

    # History with this vendor (same normalization as the vendors pages)
    vendor_norm = normalize_vendor(item['vendor']) if item['vendor'] else None
    history, vendor_total = [], None
    if vendor_norm:
        vnorm = VENDOR_NORM_SQL.format(col='ai.vendor')
        history = [dict(r) for r in db.execute(f"""
            SELECT ai.id, ai.meeting_id, ai.item_number, ai.sub_item, ai.description, ai.amount,
                   ai.item_type, ai.department, ai.is_late_item, ai.is_tabled, m.meeting_date
            FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
            WHERE {vnorm} = ? ORDER BY m.meeting_date DESC, {_agenda_order_sql()} LIMIT 40""", (vendor_norm,))]
        vendor_total = db.execute(f"""SELECT COUNT(*) n, SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) v
                                      FROM agenda_items ai WHERE {vnorm} = ?""", (vendor_norm,)).fetchone()
        mids = sorted({h['meeting_id'] for h in history})
        acts = {}
        if mids:
            q = ",".join("?" * len(mids))
            for a in db.execute(f"SELECT * FROM council_actions WHERE action_type = 'vote' AND meeting_id IN ({q})", mids):
                acts.setdefault(a['meeting_id'], []).append(a)
        for h in history:
            a, _ = _best_action(h, acts.get(h['meeting_id'], []))
            h['outcome'] = _outcome(a)
            h['split'] = bool(a and (a['dissenting_votes'] or '').strip())
            h['amendment'] = bool(re.search(r'\bamend', h['description'] or '', re.I))
        if len(history) <= 1:
            history = []

    db.close()
    sos_url = ("https://www.sos.nh.gov" + item['meeting_url']) if (item['meeting_url'] or '').startswith('/') else None
    return render_template('item_detail.html', item=item, rounds=rounds, final=final, pdfs=pdfs,
                           prev_item=prev_item, next_item=next_item, siblings=siblings,
                           history=history, vendor_norm=vendor_norm, vendor_total=vendor_total,
                           r2_base=R2_BASE, sos_url=sos_url,
                           pending=not rounds and mdate >= (datetime.now() - timedelta(days=90)).strftime('%Y-%m-%d'),
                           is_amendment=bool(re.search(r'\bamend', item['description'] or '', re.I)))


# ─── Councilor, split-vote and appointment pages ───

_pg_cache = {}


def _cached(key, fn, ttl=900):
    """Small in-process cache for slow, rarely-changing page data."""
    import time
    hit = _pg_cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = fn()
    _pg_cache[key] = (time.time(), val)
    return val


def _int_arg(name, default=1):
    try:
        return max(1, int(request.args.get(name, default)))
    except (TypeError, ValueError):
        return default


def _last_name(name):
    return (name or "").split(" ", 1)[-1]


# A denied row whose description starts "TABLED -" is a tabling, not a defeat.
# Same rule as _outcome(); LIKE is case-insensitive.
OUTCOME_SQL = "(CASE WHEN ca.outcome = 'denied' AND LTRIM(ca.description) LIKE 'TABLED%' THEN 'tabled' ELSE ca.outcome END)"

# The agenda item for a council action: exact sub-item match, else the first row for that item number,
# else the item number without zero padding ("090" -> "90"). When two vote actions in a meeting share an
# item number (a numbering error in the minutes), link neither, rather than risk the wrong item.
ACTION_ITEM_SQL = """CASE WHEN EXISTS (SELECT 1 FROM council_actions cx WHERE cx.meeting_id = ca.meeting_id
        AND cx.item_number = ca.item_number AND COALESCE(cx.sub_item,'') = COALESCE(ca.sub_item,'')
        AND cx.action_type = ca.action_type AND cx.id <> ca.id) THEN NULL ELSE COALESCE(
    (SELECT MIN(a2.id) FROM agenda_items a2 WHERE a2.meeting_id = ca.meeting_id
        AND a2.item_number = ca.item_number AND COALESCE(a2.sub_item,'') = COALESCE(ca.sub_item,'')),
    (SELECT MIN(a3.id) FROM agenda_items a3 WHERE a3.meeting_id = ca.meeting_id AND a3.item_number = ca.item_number),
    (SELECT MIN(a4.id) FROM agenda_items a4 WHERE a4.meeting_id = ca.meeting_id
        AND ltrim(a4.item_number, '0') = ltrim(ca.item_number, '0')
        AND COALESCE(a4.sub_item,'') = COALESCE(ca.sub_item,''))) END"""

# Misspellings of councilor last names seen in council_actions.motion_by / seconded_by
_MOTION_FIXES = {'Papas': 'Pappas', 'Wiezorek': 'Wieczorek', 'Volinisky': 'Volinsky', 'Warming': 'Warmington'}


def _term_spans(terms):
    """Merge back-to-back terms into served spans: [('2011', '2013'), ('2015', None)]."""
    spans = []
    for t in sorted(terms, key=lambda t: t["start_date"] or ""):
        s, e = t["start_date"], t["end_date"]
        if spans and spans[-1][1] and s and (datetime.strptime(s, "%Y-%m-%d") -
                                            datetime.strptime(spans[-1][1], "%Y-%m-%d")).days <= 30:
            spans[-1][1] = e
        else:
            spans.append([s, e])
    return [(s[:4] if s else "", e[:4] if e else None) for s, e in spans]


def _council_people(db):
    """Everyone who has sat on the council, grouped by name across terms, with career vote counts."""
    def build():
        counts = {r[0]: r[1:] for r in db.execute("""
            SELECT councilor_id, SUM(vote='yes'), SUM(vote='no'), SUM(vote='abstain'), COUNT(*)
            FROM councilor_vote_records GROUP BY councilor_id""")}
        lone = dict(db.execute("""
            SELECT councilor_id, COUNT(*) FROM councilor_vote_records WHERE vote = 'no' AND action_id IN (
                SELECT action_id FROM councilor_vote_records WHERE vote = 'no'
                GROUP BY action_id HAVING COUNT(*) = 1)
            GROUP BY councilor_id""").fetchall())
        people = {}
        for t in db.execute("SELECT * FROM councilors ORDER BY start_date"):
            p = people.setdefault(t["name"], {"name": t["name"], "terms": [], "ids": [],
                                              "yes": 0, "no": 0, "abstain": 0, "total": 0, "lone": 0})
            p["terms"].append(dict(t))
            p["ids"].append(t["id"])
            p["id"] = t["id"]                     # latest term's id
            p["party"], p["district"] = t["party"], t["district"]
            y, n, a, tot = counts.get(t["id"], (0, 0, 0, 0))
            p["yes"] += y or 0; p["no"] += n or 0; p["abstain"] += a or 0; p["total"] += tot or 0
            p["lone"] += lone.get(t["id"], 0)
        for p in people.values():
            p["current"] = any(t["end_date"] is None for t in p["terms"])
            p["first"] = p["terms"][0]["start_date"]
            p["last_end"] = max((t["end_date"] or "9999") for t in p["terms"])
            p["spans"] = _term_spans(p["terms"])
            p["districts"] = sorted({t["district"] for t in p["terms"] if t["district"]})
        return people
    return _cached("council_people", build)


@app.route('/councilors')
def councilors():
    db = get_db()

    def build():
        people = _council_people(db)
        tallies = term_tallies(db)
        for c in tallies:
            p = people.get(c["name"], {})
            c["career"] = p
            c["term_start"] = next((t["start_date"] for t in p.get("terms", []) if t["id"] == c["id"]), None)
        former = sorted([p for p in people.values() if not p["current"] and p["last_end"] >= "2012-01-01"],
                        key=lambda p: p["last_end"], reverse=True)
        council, grid, n_split = agreement_matrix(db)
        vals = [v for (a, b), v in grid.items() if a != b and v is not None]
        last_vote = db.execute("SELECT MAX(meeting_date) FROM councilor_vote_records").fetchone()[0]
        return dict(tallies=tallies, former=former, council=council, grid=grid, n_split=n_split,
                    grid_min=min(vals) if vals else 0, last_vote=last_vote)

    data = _cached("councilors_page", build)
    db.close()
    return render_template('councilors.html', term_start=CURRENT_TERM_START, **data)


def _councilor_no_votes(db, ids, year=None, limit=None, offset=0):
    ph = ",".join("?" * len(ids))
    where = f"cvr.councilor_id IN ({ph}) AND cvr.vote = 'no'"
    params = list(ids)
    if year:
        where += " AND substr(cvr.meeting_date,1,4) = ?"
        params.append(year)
    sql = f"""
        SELECT cvr.action_id, cvr.meeting_id, cvr.meeting_date, ca.item_number, ca.sub_item,
               {OUTCOME_SQL} AS outcome, ca.description AS action_desc, ca.motion_by, ca.seconded_by,
               ai.id AS item_id, ai.vendor, ai.amount, ai.department, ai.description AS item_desc,
               (SELECT COUNT(*) FROM councilor_vote_records c2
                 WHERE c2.action_id = cvr.action_id AND c2.vote = 'no') AS n_no
        FROM councilor_vote_records cvr
        JOIN council_actions ca ON ca.id = cvr.action_id
        LEFT JOIN agenda_items ai ON ai.id = {ACTION_ITEM_SQL}
        WHERE {where}
        ORDER BY cvr.meeting_date DESC, CAST(ca.item_number AS INTEGER), ca.sub_item"""
    if limit:
        sql += " LIMIT ? OFFSET ?"
        params += [limit, offset]
    return db.execute(sql, params).fetchall()


@app.route('/councilor/<int:councilor_id>')
def councilor_detail(councilor_id):
    db = get_db()
    councilor = db.execute("SELECT * FROM councilors WHERE id = ?", (councilor_id,)).fetchone()
    if not councilor:
        db.close()
        abort(404)
    person = _council_people(db)[councilor["name"]]
    ids = person["ids"]
    ph = ",".join("?" * len(ids))
    last = _last_name(person["name"])

    per_page = 50
    page = _int_arg("page")
    years = db.execute(f"""
        SELECT substr(meeting_date,1,4) AS y, SUM(vote='yes') AS yes, SUM(vote='no') AS no,
               SUM(vote='abstain') AS abstain, COUNT(*) AS total
        FROM councilor_vote_records WHERE councilor_id IN ({ph}) GROUP BY y ORDER BY y""", ids).fetchall()
    year_list = [r["y"] for r in years]
    year = request.args.get("year", "")
    if year not in year_list:
        year = ""

    # This-term tallies (current councilors only)
    term = None
    if person["current"]:
        term = next((t for t in term_tallies(db) if t["name"] == person["name"]), None)

    sel = next((r for r in years if r["y"] == year), None) if year else None
    no_total = sel["no"] if sel else person["no"]
    rows = _councilor_no_votes(db, ids, year or None, per_page, (page - 1) * per_page)
    vmap = vote_map(db, [r["action_id"] for r in rows])
    pages = max(1, (no_total + per_page - 1) // per_page)

    # Agreement with colleagues on split votes (any no or abstain), within the year filter
    yr_sql, yr_params = ("AND substr(me.meeting_date,1,4) = ?", [year]) if year else ("", [])
    agree = db.execute(f"""
        SELECT o.councilor_name AS name, MIN(o.councilor_id) AS oid,
               SUM(o.vote = me.vote) AS same, COUNT(*) AS n
        FROM councilor_vote_records me
        JOIN councilor_vote_records o ON o.action_id = me.action_id AND o.councilor_id <> me.councilor_id
        WHERE me.councilor_id IN ({ph}) {yr_sql}
          AND me.action_id IN (SELECT action_id FROM councilor_vote_records
                               GROUP BY action_id HAVING SUM(vote <> 'yes') > 0)
        GROUP BY o.councilor_name HAVING n >= 5
        ORDER BY 1.0 * SUM(o.vote = me.vote) / COUNT(*) DESC, n DESC""", ids + yr_params).fetchall()
    people = _council_people(db)
    agree = [dict(r, pct=100.0 * r["same"] / r["n"], id=people.get(r["name"], {}).get("id", r["oid"]),
                  party=people.get(r["name"], {}).get("party")) for r in agree]

    # Motions and seconds, matched on last name within this person's terms
    names = [last] + [k for k, v in _MOTION_FIXES.items() if v == last]
    nph = ",".join("?" * len(names))
    span_sql = " OR ".join("(meeting_date >= ? AND meeting_date < ?)" for _ in person["terms"])
    span_params = []
    for t in person["terms"]:
        span_params += [t["start_date"], t["end_date"] or "9999-12-31"]
    motions = db.execute(f"""
        SELECT SUM(motion_by IN ({nph})) AS moved, SUM(seconded_by IN ({nph})) AS seconded,
               SUM(motion_by IN ({nph}) AND meeting_date >= ?) AS moved_term,
               SUM(seconded_by IN ({nph}) AND meeting_date >= ?) AS seconded_term
        FROM council_actions WHERE action_type = 'vote' AND ({span_sql})""",
        names + names + names + [CURRENT_TERM_START] + names + [CURRENT_TERM_START] + span_params).fetchone()

    # Confirmations and other appointments this person voted against (from the minutes text)
    opposed = []
    for r in db.execute(f"""
            SELECT id, meeting_id, meeting_date, action_type, person_name, person_city, position_title,
                   dissenting_votes FROM council_actions
            WHERE action_type IN ('confirmation','nomination','resignation')
              AND COALESCE(dissenting_votes,'') <> '' AND ({span_sql})
            ORDER BY meeting_date DESC""", span_params):
        dn = normalize_dissent_names(r["dissenting_votes"])
        if last in dn or "ALL" in dn:
            opposed.append(dict(r, others=[n for n in dn if n != last]))

    db.close()
    return render_template('councilor_detail.html', councilor=councilor, person=person, term=term,
                           years=years, year=year, rows=rows, vote_map=vmap, page=page, pages=pages,
                           no_total=no_total, agree=agree, motions=motions, opposed=opposed,
                           term_start=CURRENT_TERM_START, last=last)


@app.route('/councilor/<int:councilor_id>/no-votes.csv')
def councilor_no_votes_csv(councilor_id):
    db = get_db()
    councilor = db.execute("SELECT * FROM councilors WHERE id = ?", (councilor_id,)).fetchone()
    if not councilor:
        db.close()
        abort(404)
    person = _council_people(db)[councilor["name"]]
    year = request.args.get("year", "")
    year = year if re.fullmatch(r"\d{4}", year) else None
    rows = _councilor_no_votes(db, person["ids"], year)
    vmap = vote_map(db, [r["action_id"] for r in rows])
    db.close()
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(["date", "item", "vendor", "department", "description", "amount", "outcome",
                "no_votes", "councilors_voting_no", "only_no_vote", "url"])
    for r in rows:
        nos = [v["name"] for v in vmap.get(r["action_id"], []) if v["vote"] == "no"]
        w.writerow([r["meeting_date"], f'{r["item_number"] or ""}{r["sub_item"] or ""}', r["vendor"] or "",
                    normalize_dept(r["department"]) or "", (r["item_desc"] or r["action_desc"] or "").strip(),
                    r["amount"] if r["amount"] is not None else "", r["outcome"] or "", r["n_no"],
                    "; ".join(nos), "yes" if r["n_no"] == 1 else "no",
                    f'https://executivecouncilnh.com/item/{r["item_id"]}' if r["item_id"]
                    else f'https://executivecouncilnh.com/meeting/{r["meeting_id"]}'])
    slug = re.sub(r"[^a-z0-9]+", "-", person["name"].lower()).strip("-")
    fname = f"{slug}-no-votes{'-' + year if year else ''}.csv"
    return Response(out.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename={fname}"})


# ─── Vendors, departments, item browser and search (redesign) ───

def _int_arg(name, default=1, lo=1):
    try:
        return max(lo, int(request.args.get(name, default)))
    except (TypeError, ValueError):
        return default


# One recorded vote per agenda item: the exact sub-item match first, else a vote on the whole
# item number; a split vote wins over a unanimous one. (SQLite cannot see `ai` in this subquery's
# ORDER BY, but the WHERE only admits the exact sub-item or a blank one, so "non-blank first" is
# the same thing.)
# Item numbers are sometimes zero-padded in council_actions ("06" vs "6"), so compare without leading zeros.
# Agenda numbers are never padded; actions pad to 2 or 3 digits. An IN list keeps the index usable.
_CA_MATCH = """ca2.meeting_id = ai.meeting_id AND ca2.action_type = 'vote'
      AND ca2.item_number IN (ai.item_number, '0' || ai.item_number, '00' || ai.item_number)
      AND (COALESCE(ca2.sub_item,'') = COALESCE(ai.sub_item,'') OR COALESCE(ca2.sub_item,'') = '')"""
ITEM_ACTION_JOIN = f"""LEFT JOIN council_actions ca ON ca.id = (
    SELECT ca2.id FROM council_actions ca2 WHERE {_CA_MATCH}
    ORDER BY (COALESCE(ca2.sub_item,'') <> '') DESC,
             (COALESCE(ca2.dissenting_votes,'') <> '') DESC, ca2.id LIMIT 1)"""
# Meetings where the late flag is stuck on (more than LATE_FLAG_MAX_SHARE of items flagged): ignore it there.
LATE_BAD_MEETINGS = f"""(SELECT meeting_id FROM agenda_items GROUP BY meeting_id
    HAVING SUM(is_late_item = 1) > {LATE_FLAG_MAX_SHARE} * COUNT(*))"""
ITEM_COLS = f"""ai.id, ai.meeting_id, ai.item_number, ai.sub_item, ai.department, ai.description, ai.amount,
    ai.vendor, ai.vendor_city, ai.vendor_state, ai.item_type, ai.is_tabled, ai.is_late_item,
    ai.is_consent_calendar, ai.download_url, m.meeting_date, ca.id AS action_id,
    CASE WHEN ai.meeting_id IN {LATE_BAD_MEETINGS} THEN 0 ELSE 1 END AS late_ok,
    CASE WHEN ai.meeting_id IN (SELECT meeting_id FROM agenda_items GROUP BY meeting_id
         HAVING SUM(is_consent_calendar = 1) > {CONSENT_FLAG_MAX_SHARE} * COUNT(*)) THEN 0 ELSE 1 END AS consent_ok,
    CASE WHEN ca.outcome = 'denied' AND UPPER(LTRIM(ca.description)) LIKE 'TABLED%' THEN 'tabled'
         ELSE ca.outcome END AS outcome,
    ca.dissenting_votes"""
ITEM_SPLIT_EXISTS = f"""EXISTS (SELECT 1 FROM council_actions ca2 WHERE {_CA_MATCH}
      AND COALESCE(ca2.dissenting_votes,'') <> '')"""
ITEM_TABLED_EXISTS = f"""(ai.is_tabled = 1 OR EXISTS (SELECT 1 FROM council_actions ca2 WHERE {_CA_MATCH}
      AND (ca2.outcome = 'tabled' OR UPPER(LTRIM(ca2.description)) LIKE 'TABLED%')))"""

_VENDOR_SUFFIX = re.compile(r"[,.]?\s+(inc|llc|llp|pllc|corp|corporation|co|ltd|lp|pc)\.?$", re.I)


def vendor_core(name):
    """'Gordon-Darby NHOST Services Inc.' -> 'Gordon-Darby NHOST Services' (for matching text)."""
    n = (name or "").strip()
    for _ in range(2):
        n = _VENDOR_SUFFIX.sub("", n).strip(" ,.")
    return n


def clean_place(city, state):
    """Vendor city/state, dropping parser debris like city 'Inc.' / state 'St'."""
    city = (city or "").strip()
    state = (state or "").strip()
    city = re.sub(r"^(?:inc|llc|corp|ltd)\.?\s+of\s+", "", city, flags=re.I)
    if (city.rstrip(".").lower() in ("inc", "llc", "corp", "ltd", "co", "lp") or len(city) < 2
            or len(city) > 30 or not city[:1].isupper()):
        city = ""
    if not re.fullmatch(r"[A-Z]{2}", state):
        state = ""
    return ", ".join(p for p in (city, state) if p)


def dept_variants(db, name):
    """Every raw department spelling that normalizes to `name`."""
    norm = normalize_dept(name)
    return [r[0] for r in db.execute(
        "SELECT DISTINCT department FROM agenda_items WHERE department IS NOT NULL AND department <> ''")
        if normalize_dept(r[0]) == norm]


def dept_options(db):
    """[(normalized name, item count)] for select boxes, alphabetical by display name."""
    counts = {}
    for d, n in db.execute("""SELECT department, COUNT(*) FROM agenda_items
                              WHERE department IS NOT NULL AND department <> '' GROUP BY department"""):
        k = normalize_dept(d)
        counts[k] = counts.get(k, 0) + n
    return sorted(counts.items(), key=lambda x: dept_filter(x[0]).lower())


def meeting_years(db):
    return [r[0] for r in db.execute(
        "SELECT DISTINCT SUBSTR(meeting_date,1,4) FROM meetings WHERE meeting_date IS NOT NULL ORDER BY 1 DESC")]


def year_series(rows, key='year'):
    """Fill gaps so a column chart shows every year between the first and last."""
    by = {r[key]: r for r in rows if r[key]}
    if not by:
        return []
    out = []
    for y in range(int(min(by)), int(max(by)) + 1):
        r = by.get(str(y))
        out.append({'year': str(y), 'items': r['items'] if r else 0, 'spending': (r['spending'] if r else 0) or 0})
    return out


@app.route('/vendors')
def vendors():
    db = get_db()
    page = _int_arg('page')
    search = request.args.get('q', '').strip()
    sort = request.args.get('sort', 'amount')
    yfrom = request.args.get('from', '').strip()
    yto = request.args.get('to', '').strip()
    per_page = 50

    vnorm = VENDOR_NORM_SQL.format(col='ai.vendor')
    where = ["ai.vendor IS NOT NULL", "ai.vendor <> ''"]
    params = []
    for w in search.split()[:8]:
        where.append("ai.vendor LIKE ?")
        params.append(f'%{w}%')
    if yfrom.isdigit():
        where.append("m.meeting_date >= ?")
        params.append(f"{yfrom}-01-01")
    if yto.isdigit():
        where.append("m.meeting_date <= ?")
        params.append(f"{yto}-12-31")
    where_sql = " AND ".join(where)

    sort_map = {
        'amount': 'total_amount IS NULL, total_amount DESC',
        'items': 'item_count DESC, total_amount DESC',
        'recent': 'last_seen DESC, total_amount DESC',
        'name': 'vendor COLLATE NOCASE',
    }
    if sort not in sort_map:
        sort = 'amount'

    vendors_list = [dict(r) for r in db.execute(f"""
        SELECT {vnorm} AS vendor, COUNT(*) AS item_count,
               SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) AS total_amount,
               MIN(m.meeting_date) AS first_seen, MAX(m.meeting_date) AS last_seen
        FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        WHERE {where_sql}
        GROUP BY 1 ORDER BY {sort_map[sort]}
        LIMIT ? OFFSET ?""", params + [per_page, (page - 1) * per_page])]

    total = db.execute(f"""SELECT COUNT(DISTINCT {vnorm}) FROM agenda_items ai
                           JOIN meetings m ON m.id = ai.meeting_id WHERE {where_sql}""", params).fetchone()[0]

    # Location from each vendor's most recent item that has one
    names = [v['vendor'] for v in vendors_list]
    places = {}
    if names:
        ph = ",".join("?" * len(names))
        for r in db.execute(f"""
            SELECT {vnorm} AS v, ai.vendor_city, ai.vendor_state, MAX(m.meeting_date)
            FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
            WHERE ai.vendor IS NOT NULL AND (ai.vendor_city IS NOT NULL OR ai.vendor_state IS NOT NULL)
              AND {vnorm} IN ({ph}) GROUP BY 1""", names):
            places[r['v']] = clean_place(r['vendor_city'], r['vendor_state'])
    for v in vendors_list:
        v['place'] = places.get(v['vendor'], '')

    years = meeting_years(db)
    db.close()
    pages = max(1, -(-total // per_page))
    return render_template('vendors.html', vendors=vendors_list, search=search,
                           page=page, pages=pages, total=total, per_page=per_page, sort=sort,
                           yfrom=yfrom, yto=yto, years=years)


@app.route('/vendor/<path:vendor_name>')
def vendor_detail(vendor_name):
    db = get_db()
    # Normalize the incoming name so "Pike Industries, Inc." and "Pike Industries Inc." both work
    normalized = normalize_vendor(vendor_name)
    vnorm = VENDOR_NORM_SQL.format(col='ai.vendor')
    items = db.execute(f"""
        SELECT {ITEM_COLS} FROM agenda_items ai
        JOIN meetings m ON m.id = ai.meeting_id
        {ITEM_ACTION_JOIN}
        WHERE ai.vendor IS NOT NULL AND {vnorm} = ?
        ORDER BY m.meeting_date DESC, CAST(ai.item_number AS INTEGER) DESC
    """, (normalized,)).fetchall()
    if not items:
        db.close()
        abort(404)

    total_value = sum(i['amount'] for i in items if i['amount'] and i['amount'] > 0)
    first_seen, last_seen = items[-1]['meeting_date'], items[0]['meeting_date']
    place = next((clean_place(i['vendor_city'], i['vendor_state']) for i in items
                  if clean_place(i['vendor_city'], i['vendor_state'])), '')

    depts, years, types = {}, {}, {}
    for i in items:
        if i['department']:
            d = depts.setdefault(normalize_dept(i['department']), {'name': normalize_dept(i['department']), 'count': 0, 'total': 0})
            d['count'] += 1
            d['total'] += i['amount'] if i['amount'] and i['amount'] > 0 else 0
        y = years.setdefault(i['meeting_date'][:4], {'year': i['meeting_date'][:4], 'items': 0, 'spending': 0})
        y['items'] += 1
        y['spending'] += i['amount'] if i['amount'] and i['amount'] > 0 else 0
        t = i['item_type'] or 'other'
        types[t] = types.get(t, 0) + 1
    depts = sorted(depts.values(), key=lambda d: (d['total'], d['count']), reverse=True)
    yearly = year_series(years.values())
    by_money = total_value > 0
    ymax = max((y['spending'] if by_money else y['items']) for y in yearly) or 1
    split_count = sum(1 for i in items if i['dissenting_votes'])
    votes = vote_map(db, [i['action_id'] for i in items])

    # Agenda text often names a vendor the parser did not tag (about half of items have no vendor).
    core = vendor_core(normalized)
    # Match the first two words as a phrase: "Pike Industries" (not "Turnpike ... Brox Industries"),
    # loose enough that "Gordon-Darby NHOST" still finds "Gordon-Darby NHOST Services, Inc."
    core = " ".join(core.split()[:2]).rstrip(",.")
    words = [core] if len(core) >= 4 else []
    mentions, mention_total = [], 0
    if words:
        mw = "ai.description LIKE ?"
        mp = [f"%{core}%"]
        not_tagged = f"(ai.vendor IS NULL OR {vnorm} <> ?)"
        mention_total = db.execute(f"SELECT COUNT(*) FROM agenda_items ai WHERE {mw} AND {not_tagged}",
                                   mp + [normalized]).fetchone()[0]
        mentions = db.execute(f"""
            SELECT ai.id, ai.meeting_id, ai.item_number, ai.sub_item, ai.department, ai.description,
                   ai.amount, ai.vendor, ai.item_type, ai.is_tabled, ai.is_late_item, m.meeting_date,
                   CASE WHEN ai.meeting_id IN {LATE_BAD_MEETINGS} THEN 0 ELSE 1 END AS late_ok
            FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
            WHERE {mw} AND {not_tagged}
            ORDER BY m.meeting_date DESC LIMIT 25""", mp + [normalized]).fetchall()

    db.close()
    return render_template('vendor_detail.html', vendor_name=normalized, items=items,
                           total_value=total_value, total=len(items), first_seen=first_seen,
                           last_seen=last_seen, place=place, depts=depts, yearly=yearly, ymax=ymax,
                           by_money=by_money, types=sorted(types.items(), key=lambda x: -x[1]),
                           split_count=split_count, votes=votes, core=core,
                           mentions=mentions, mention_total=mention_total)


def _csv_response(rows, filename):
    """rows: agenda item rows selected with ITEM_COLS."""
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(['meeting_date', 'item_number', 'sub_item', 'department', 'vendor', 'vendor_city',
                'vendor_state', 'amount', 'item_type', 'outcome', 'voted_no', 'late_item', 'tabled',
                'consent_calendar', 'description', 'item_url', 'source_document'])
    for r in rows:
        w.writerow([r['meeting_date'], r['item_number'], r['sub_item'] or '', dept_filter(r['department']),
                    r['vendor'] or '', r['vendor_city'] or '', r['vendor_state'] or '',
                    '' if r['amount'] is None else r['amount'], r['item_type'] or '', r['outcome'] or '',
                    ', '.join(normalize_dissent_names(r['dissenting_votes'])),
                    1 if r['is_late_item'] and r['late_ok'] else 0, 1 if r['is_tabled'] else 0,
                    1 if r['is_consent_calendar'] and r['consent_ok'] else 0, r['description'] or '',
                    f"{SITE_URL}/item/{r['id']}", r['download_url'] or ''])
    return Response(out.getvalue(), mimetype='text/csv',
                    headers={'Content-Disposition': f'attachment; filename="{filename}"'})


@app.route('/export/vendor/<path:vendor_name>')
def export_vendor_csv(vendor_name):
    db = get_db()
    normalized = normalize_vendor(vendor_name)
    vnorm = VENDOR_NORM_SQL.format(col='ai.vendor')
    rows = db.execute(f"""
        SELECT {ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        {ITEM_ACTION_JOIN}
        WHERE ai.vendor IS NOT NULL AND {vnorm} = ?
        ORDER BY m.meeting_date DESC, CAST(ai.item_number AS INTEGER) DESC""", (normalized,)).fetchall()
    db.close()
    if not rows:
        abort(404)
    slug = re.sub(r'[^A-Za-z0-9]+', '-', normalized).strip('-').lower()[:60] or 'vendor'
    return _csv_response(rows, f"gc-vendor-{slug}.csv")


@app.route('/departments')
def departments():
    db = get_db()
    search_q = request.args.get('q', '').strip()
    sort = request.args.get('sort', 'amount')
    raw_depts = db.execute("""
        SELECT ai.department, COUNT(*) as item_count,
               SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) as total_amount,
               COUNT(DISTINCT ai.meeting_id) as meetings,
               MIN(m.meeting_date) as first_seen, MAX(m.meeting_date) as last_seen
        FROM agenda_items ai
        JOIN meetings m ON m.id = ai.meeting_id
        WHERE ai.department IS NOT NULL AND ai.department != ''
        GROUP BY ai.department
    """).fetchall()
    # Merge variants under normalized names
    merged = {}
    for d in raw_depts:
        norm = normalize_dept(d['department'])
        if norm in merged:
            m = merged[norm]
            m['item_count'] += d['item_count']
            m['total_amount'] = (m['total_amount'] or 0) + (d['total_amount'] or 0)
            m['meetings'] += d['meetings']
            if d['first_seen'] and (not m['first_seen'] or d['first_seen'] < m['first_seen']):
                m['first_seen'] = d['first_seen']
            if d['last_seen'] and (not m['last_seen'] or d['last_seen'] > m['last_seen']):
                m['last_seen'] = d['last_seen']
        else:
            merged[norm] = {
                'department': norm,
                'item_count': d['item_count'],
                'total_amount': d['total_amount'] or 0,
                'meetings': d['meetings'],
                'first_seen': d['first_seen'],
                'last_seen': d['last_seen'],
            }
    sort_keys = {
        'amount': (lambda x: x['total_amount'] or 0, True),
        'items': (lambda x: x['item_count'], True),
        'recent': (lambda x: x['last_seen'] or '', True),
        'name': (lambda x: dept_filter(x['department']).lower(), False),
    }
    if sort not in sort_keys:
        sort = 'amount'
    key, rev = sort_keys[sort]
    depts = sorted(merged.values(), key=key, reverse=rev)
    if search_q:
        words = search_q.upper().split()
        depts = [d for d in depts if all(w in d['department'].upper() for w in words)]
    grand_total = sum(d['total_amount'] or 0 for d in depts)
    db.close()
    return render_template('departments.html', departments=depts, sort=sort,
                           search_q=search_q, total=len(depts), grand_total=grand_total)


@app.route('/department/<path:dept_name>')
def department_detail(dept_name):
    db = get_db()
    year = request.args.get('year', '').strip()
    if not (year.isdigit() and len(year) == 4):
        year = ''

    norm_name = normalize_dept(dept_name)
    matching_raw = dept_variants(db, norm_name)
    if not matching_raw:
        db.close()
        abort(404)
    ph = ','.join('?' * len(matching_raw))
    yf = " AND m.meeting_date >= ? AND m.meeting_date < ?" if year else ""
    yp = [f"{year}-01-01", f"{int(year) + 1}-01-01"] if year else []
    base = f"FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id WHERE ai.department IN ({ph})"

    stats = db.execute(f"""
        SELECT COUNT(*) items, SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) total_value,
               COUNT(DISTINCT CASE WHEN ai.vendor <> '' THEN {VENDOR_NORM_SQL.format(col='ai.vendor')} END) vendors,
               COUNT(DISTINCT ai.meeting_id) meetings, MIN(m.meeting_date) first_seen, MAX(m.meeting_date) last_seen,
               SUM(ai.description LIKE '%sole source%') sole, SUM(ai.is_late_item = 1) late
        {base}{yf}""", matching_raw + yp).fetchone()

    yearly = year_series(db.execute(f"""
        SELECT SUBSTR(m.meeting_date,1,4) year, COUNT(*) items,
               SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) spending
        {base} GROUP BY 1""", matching_raw).fetchall())
    ymax = max((y['spending'] for y in yearly), default=0) or 1

    vnorm = VENDOR_NORM_SQL.format(col='ai.vendor')
    top_vendors = db.execute(f"""
        SELECT {vnorm} AS vendor, COUNT(*) AS item_count,
               SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) AS total_amount, MAX(m.meeting_date) last_seen
        {base} AND ai.vendor IS NOT NULL AND ai.vendor <> ''{yf}
        GROUP BY 1 ORDER BY total_amount IS NULL, total_amount DESC LIMIT 12""", matching_raw + yp).fetchall()

    type_breakdown = db.execute(f"""
        SELECT COALESCE(ai.item_type,'other') item_type, COUNT(*) cnt,
               SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) total
        {base}{yf} GROUP BY 1 ORDER BY cnt DESC""", matching_raw + yp).fetchall()

    items = db.execute(f"""
        SELECT {ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        {ITEM_ACTION_JOIN}
        WHERE ai.department IN ({ph}){yf}
        ORDER BY m.meeting_date DESC, CAST(ai.item_number AS INTEGER) LIMIT 25""", matching_raw + yp).fetchall()

    split_total = db.execute(f"SELECT COUNT(*) {base}{yf} AND {ITEM_SPLIT_EXISTS}",
                             matching_raw + yp).fetchone()[0]
    split = db.execute(f"""
        SELECT {ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        {ITEM_ACTION_JOIN}
        WHERE ai.department IN ({ph}){yf} AND COALESCE(ca.dissenting_votes,'') <> ''
        ORDER BY m.meeting_date DESC LIMIT 12""", matching_raw + yp).fetchall()
    votes = vote_map(db, [r['action_id'] for r in list(items) + list(split)])

    db.close()
    return render_template('department_detail.html', dept_name=norm_name, year=year, stats=stats,
                           yearly=yearly, ymax=ymax, top_vendors=top_vendors,
                           type_breakdown=type_breakdown, items=items, split=split,
                           split_total=split_total, votes=votes)


def parse_amount(text):
    """'$1,250,000' / '250k' / '1.5m' -> float, else None."""
    t = (text or '').strip().lower().replace('$', '').replace(',', '')
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([kmb]?)", t)
    if not m:
        return None
    return float(m.group(1)) * {'': 1, 'k': 1e3, 'm': 1e6, 'b': 1e9}[m.group(2)]


ITEM_SORTS = {
    'date': "m.meeting_date DESC, CAST(ai.item_number AS INTEGER), ai.sub_item",
    'oldest': "m.meeting_date, CAST(ai.item_number AS INTEGER), ai.sub_item",
    'amount': "ai.amount IS NULL, ai.amount DESC, m.meeting_date DESC",
}


def item_browse_filters(db, args):
    """Filters shared by /items and /items.csv. Returns (where_sql, params, f)."""
    f = {k: args.get(k, '').strip() for k in ('q', 'year', 'dept', 'type', 'min', 'sort')}
    for k in ('sole', 'late', 'tabled', 'split'):
        f[k] = args.get(k) in ('1', 'on', 'true')
    if f['sort'] not in ITEM_SORTS:
        f['sort'] = 'date'
    where, params = ["1=1"], []
    # Word-split AND so "gordon darby" matches "Gordon-Darby"
    for w in f['q'].split()[:8]:
        where.append("(ai.description LIKE ? OR ai.vendor LIKE ? OR ai.department LIKE ?)")
        params += [f"%{w}%"] * 3
    if f['year'].isdigit() and len(f['year']) == 4:
        where.append("m.meeting_date >= ? AND m.meeting_date < ?")
        params += [f"{f['year']}-01-01", f"{int(f['year']) + 1}-01-01"]
    else:
        f['year'] = ''
    if f['type']:
        where.append("ai.item_type = ?")
        params.append(f['type'])
    if f['dept']:
        variants = dept_variants(db, f['dept']) or [f['dept']]
        where.append(f"ai.department IN ({','.join('?' * len(variants))})")
        params += variants
        f['dept'] = normalize_dept(f['dept'])
    min_amount = parse_amount(f['min'])
    if min_amount:
        where.append("ai.amount >= ?")
        params.append(min_amount)
    elif f['min']:
        f['min'] = ''
    if f['sole']:
        where.append("ai.description LIKE '%sole source%'")
    if f['late']:
        where.append(f"ai.is_late_item = 1 AND ai.meeting_id NOT IN {LATE_BAD_MEETINGS}")
    if f['tabled']:
        where.append(ITEM_TABLED_EXISTS)
    if f['split']:
        where.append(ITEM_SPLIT_EXISTS)
    return " AND ".join(where), params, f


@app.route('/items')
def items_browse():
    db = get_db()
    page = _int_arg('page')
    per_page = 50
    where, params, f = item_browse_filters(db, request.args)

    summary = db.execute(f"""
        SELECT COUNT(*) n, SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) value
        FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id WHERE {where}""", params).fetchone()
    total = summary['n']
    pages = max(1, -(-total // per_page))
    page = min(page, pages)

    items = db.execute(f"""
        SELECT {ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        {ITEM_ACTION_JOIN}
        WHERE {where}
        ORDER BY {ITEM_SORTS[f['sort']]}
        LIMIT ? OFFSET ?""", params + [per_page, (page - 1) * per_page]).fetchall()
    votes = vote_map(db, [i['action_id'] for i in items if i['dissenting_votes']])

    years = meeting_years(db)
    types = [r[0] for r in db.execute(
        "SELECT DISTINCT item_type FROM agenda_items WHERE item_type IS NOT NULL ORDER BY item_type")]
    depts = dept_options(db)
    db.close()

    active = any(f[k] for k in ('q', 'year', 'dept', 'type', 'min', 'sole', 'late', 'tabled', 'split'))
    return render_template('items.html', items=items, total=total, total_value=summary['value'] or 0,
                           page=page, pages=pages, per_page=per_page, f=f, active=active,
                           years=years, types=types, depts=depts, votes=votes,
                           csv_query=request.query_string.decode())


@app.route('/items.csv')
def items_csv():
    db = get_db()
    where, params, f = item_browse_filters(db, request.args)
    rows = db.execute(f"""
        SELECT {ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        {ITEM_ACTION_JOIN}
        WHERE {where}
        ORDER BY {ITEM_SORTS[f['sort']]} LIMIT 20000""", params).fetchall()
    db.close()
    return _csv_response(rows, f"gc-items-{datetime.now():%Y%m%d}.csv")


@app.template_filter('hl')
def highlight_filter(text, query, width=None):
    """Escape text and wrap each query word in <mark>. With width, trim to a window around the first hit."""
    from markupsafe import Markup, escape
    text = text or ''
    words = sorted({w for w in (query or '').split() if len(w) >= 2}, key=len, reverse=True)
    pat = re.compile('|'.join(re.escape(w) for w in words), re.I) if words else None
    if width and len(text) > width:
        hit = pat.search(text) if pat else None
        start = max(0, (hit.start() if hit else 0) - width // 3)
        if start:
            sp = text.find(' ', start)
            start = sp + 1 if 0 <= sp < start + 20 else start
        end = min(len(text), start + width)
        text = ('…' if start else '') + text[start:end].rstrip() + ('…' if end < len(text) else '')
    if not pat:
        return escape(text)
    out, last = [], 0
    for m in pat.finditer(text):
        out += [escape(text[last:m.start()]), Markup('<mark>'), escape(m.group(0)), Markup('</mark>')]
        last = m.end()
    out.append(escape(text[last:]))
    return Markup('').join(out)


@app.route('/search')
def search():
    db = get_db()
    q = request.args.get('q', '').strip()
    item_type = request.args.get('type', '')
    page = _int_arg('page')
    per_page = 30
    empty = dict(query=q, item_type=item_type, results=[], total=0, page=1, pages=1, per_page=per_page,
                 personnel=[], personnel_total=0, councilors=[], vendors=[], vendor_total=0,
                 departments=[], types=[])

    if len(q) < 2:
        db.close()
        return render_template('search.html', **empty)

    # Split query into words so "gordon darby" matches "Gordon-Darby"
    # and "chris ellms" matches "Christopher Ellms" (AND across words)
    words = q.split()[:8]
    where = " AND ".join("(ai.description LIKE ? OR ai.vendor LIKE ? OR ai.department LIKE ?)" for _ in words)
    params = [p for w in words for p in (f'%{w}%',) * 3]
    types = db.execute(f"""SELECT COALESCE(ai.item_type,'other') t, COUNT(*) n FROM agenda_items ai
                           WHERE {where} GROUP BY 1 ORDER BY n DESC""", params).fetchall()
    if item_type:
        where += " AND ai.item_type = ?"
        params.append(item_type)

    total = db.execute(f"SELECT COUNT(*) FROM agenda_items ai WHERE {where}", params).fetchone()[0]
    pages = max(1, -(-total // per_page))
    page = min(page, pages)
    results = db.execute(f"""
        SELECT {ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        {ITEM_ACTION_JOIN}
        WHERE {where}
        ORDER BY m.meeting_date DESC, CAST(ai.item_number AS INTEGER)
        LIMIT ? OFFSET ?""", params + [per_page, (page - 1) * per_page]).fetchall()

    ctx = dict(empty, results=results, total=total, page=page, pages=pages, types=types)

    if page == 1:
        # Councilors
        cw = " AND ".join("name LIKE ?" for _ in words)
        ctx['councilors'] = db.execute(f"""SELECT id, name, district, party, start_date, end_date
            FROM councilors WHERE {cw} ORDER BY end_date IS NOT NULL, start_date DESC""",
                                       [f'%{w}%' for w in words]).fetchall()

        # Appointments: same word-split logic over names and positions
        p_where = " AND ".join("(ca.person_name LIKE ? OR ca.position_title LIKE ? OR ca.description LIKE ?)"
                               for _ in words)
        p_params = [p for w in words for p in (f'%{w}%',) * 3]
        ctx['personnel'] = db.execute(f"""
            SELECT ca.id, ca.action_type, ca.person_name, ca.person_city, ca.position_title, ca.description,
                   ca.meeting_id, ca.item_number, m.meeting_date AS mdate,
                   (SELECT MIN(a2.id) FROM agenda_items a2
                    WHERE a2.meeting_id = ca.meeting_id AND a2.item_number = ca.item_number) AS item_id
            FROM council_actions ca JOIN meetings m ON m.id = ca.meeting_id
            WHERE ca.action_type IN ('confirmation', 'nomination', 'resignation') AND {p_where}
            ORDER BY m.meeting_date DESC LIMIT 8""", p_params).fetchall()
        ctx['personnel_total'] = db.execute(f"""
            SELECT COUNT(*) FROM council_actions ca
            WHERE ca.action_type IN ('confirmation', 'nomination', 'resignation') AND {p_where}""",
                                            p_params).fetchone()[0]

        # Vendors whose tagged name matches every word
        vnorm = VENDOR_NORM_SQL.format(col='ai.vendor')
        vw = " AND ".join("ai.vendor LIKE ?" for _ in words)
        vp = [f'%{w}%' for w in words]
        ctx['vendors'] = db.execute(f"""
            SELECT {vnorm} AS vendor, COUNT(*) AS item_count,
                   SUM(CASE WHEN ai.amount > 0 THEN ai.amount END) AS total_amount, MAX(m.meeting_date) last_seen
            FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
            WHERE ai.vendor IS NOT NULL AND {vw}
            GROUP BY 1 ORDER BY total_amount IS NULL, total_amount DESC LIMIT 8""", vp).fetchall()
        ctx['vendor_total'] = db.execute(f"SELECT COUNT(DISTINCT {vnorm}) FROM agenda_items ai WHERE ai.vendor IS NOT NULL AND {vw}",
                                         vp).fetchone()[0]

        # Departments (normalized names)
        up = [w.upper() for w in words]
        ctx['departments'] = [(d, n) for d, n in dept_options(db) if all(w in d.upper() for w in up)][:8]

    db.close()
    return render_template('search.html', **ctx)


def _contested_filters(db):
    """Parse /contested filters into (where, params, filters). Default period is the current term."""
    people = _council_people(db)
    period = request.args.get("period", "term")
    if not (period in ("term", "all") or re.fullmatch(r"\d{4}", period)):
        period = "term"
    councilor = request.args.get("councilor", "")
    if councilor not in people:
        # Older links passed a last name ("Wheeler"); map it to the full name when unambiguous
        last = _NAME_FIXES.get(councilor, councilor)
        match = [n for n in people if _last_name(n) == last]
        councilor = match[0] if len(match) == 1 else ""
    outcome = request.args.get("outcome", "")
    if outcome not in ("approved", "denied", "tabled", "withdrawn", "confirmed", "accepted", "nominated"):
        outcome = ""
    where = ["COALESCE(ca.dissenting_votes,'') <> ''"]
    params = []
    if period == "term":
        where.append("ca.meeting_date >= ?")
        params.append(CURRENT_TERM_START)
    elif period != "all":
        where.append("substr(ca.meeting_date,1,4) = ?")
        params.append(period)
    if councilor:
        p = people[councilor]
        last = _last_name(councilor)
        likes = [last] + [k for k, v in _NAME_FIXES.items() if v == last]
        span = " OR ".join("(ca.meeting_date >= ? AND ca.meeting_date < ?)" for _ in p["terms"])
        span_params = []
        for t in p["terms"]:
            span_params += [t["start_date"], t["end_date"] or "9999-12-31"]
        # Recorded vote where available; otherwise the minutes' list of no votes (or "ALL")
        where.append(f"""(EXISTS (SELECT 1 FROM councilor_vote_records v WHERE v.action_id = ca.id
                                  AND v.vote = 'no' AND v.councilor_name = ?)
                          OR (NOT EXISTS (SELECT 1 FROM councilor_vote_records v WHERE v.action_id = ca.id)
                              AND ({span})
                              AND ({' OR '.join('ca.dissenting_votes LIKE ?' for _ in likes)} OR ca.dissenting_votes = 'ALL')))""")
        params += [councilor] + span_params + [f"%{n}%" for n in likes]
    base_where, base_params = " AND ".join(where), list(params)
    if outcome:
        where.append(f"{OUTCOME_SQL} = ?")
        params.append(outcome)
    return (" AND ".join(where), params, base_where, base_params,
            dict(period=period, councilor=councilor, outcome=outcome))


_CONTESTED_SELECT = f"""
    SELECT ca.id, ca.meeting_id, ca.meeting_date, ca.action_type, ca.item_number, ca.sub_item,
           {OUTCOME_SQL} AS outcome, ca.description AS action_desc, ca.dissenting_votes,
           ca.person_name, ca.position_title, ca.motion_by, ca.seconded_by,
           ai.id AS item_id, ai.vendor, ai.amount, ai.department, ai.description AS item_desc
    FROM council_actions ca
    LEFT JOIN agenda_items ai ON ai.id = {ACTION_ITEM_SQL}"""


def _contested_no_names(row, vmap):
    """Councilors voting no: from the recorded vote where available, else the minutes text."""
    votes = vmap.get(row["id"])
    if votes:
        return [v["last"] for v in votes if v["vote"] == "no"]
    return normalize_dissent_names(row["dissenting_votes"])


@app.route('/contested')
def contested():
    db = get_db()
    per_page = 50
    page = _int_arg("page")
    where, params, base_where, base_params, f = _contested_filters(db)

    total = db.execute(f"SELECT COUNT(*) FROM council_actions ca WHERE {where}", params).fetchone()[0]
    rows = db.execute(f"""{_CONTESTED_SELECT} WHERE {where}
        ORDER BY ca.meeting_date DESC, CAST(ca.item_number AS INTEGER), ca.sub_item, ca.id
        LIMIT ? OFFSET ?""", params + [per_page, (page - 1) * per_page]).fetchall()
    vmap = vote_map(db, [r["id"] for r in rows])
    names = {r["id"]: _contested_no_names(r, vmap) for r in rows}

    # Counts by outcome for the selected period and councilor (ignores the outcome filter)
    oc = dict(db.execute(f"""SELECT {OUTCOME_SQL}, COUNT(*) FROM council_actions ca
                             WHERE {base_where} GROUP BY 1""", base_params).fetchall())
    lone = db.execute(f"""SELECT COUNT(*) FROM council_actions ca WHERE {base_where} AND ca.id IN (
                              SELECT action_id FROM councilor_vote_records WHERE vote = 'no'
                              GROUP BY action_id HAVING COUNT(*) = 1)""", base_params).fetchone()[0]

    def build_years():
        return [r[0] for r in db.execute("""SELECT DISTINCT substr(meeting_date,1,4) FROM council_actions
            WHERE COALESCE(dissenting_votes,'') <> '' ORDER BY 1 DESC""")]
    years = _cached("contested_years", build_years)
    people = _council_people(db)
    current = sorted([p for p in people.values() if p["current"]], key=lambda p: p["district"])
    former = sorted([p for p in people.values() if not p["current"] and p["last_end"] >= "2012-01-01"],
                    key=lambda p: _last_name(p["name"]))
    db.close()
    pages = max(1, (total + per_page - 1) // per_page)
    return render_template('contested.html', rows=rows, vote_map=vmap, names=names, total=total,
                           page=page, pages=pages, oc=oc, lone=lone, years=years,
                           current=current, former=former, term_start=CURRENT_TERM_START, **f)


@app.route('/contested.csv')
def contested_csv():
    db = get_db()
    where, params, _, _, f = _contested_filters(db)
    rows = db.execute(f"{_CONTESTED_SELECT} WHERE {where} ORDER BY ca.meeting_date DESC, ca.id", params).fetchall()
    vmap = vote_map(db, [r["id"] for r in rows])
    db.close()
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(["date", "type", "item", "vendor_or_person", "description", "amount", "outcome",
                "councilors_voting_no", "url"])
    for r in rows:
        w.writerow([r["meeting_date"], r["action_type"], f'{r["item_number"] or ""}{r["sub_item"] or ""}',
                    r["vendor"] or r["person_name"] or "",
                    (r["item_desc"] or r["position_title"] or r["action_desc"] or "").strip(),
                    r["amount"] if r["amount"] is not None else "", r["outcome"] or "",
                    "; ".join(_contested_no_names(r, vmap)),
                    f'https://executivecouncilnh.com/item/{r["item_id"]}' if r["item_id"]
                    else f'https://executivecouncilnh.com/meeting/{r["meeting_id"]}'])
    return Response(out.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename=split-votes-{f['period']}.csv"})


_SALARY_RE = re.compile(r"(?:Grade\s+([A-Z]{1,2}),\s*Step\s*(\d+)\s*)?\(?Salary\)?\s*:\s*(Per Diem:\s*)?(\$[\d,]+(?:\.\d\d)?)", re.I)


def _appointment_details(r):
    """Pull effective date, predecessor, term end and salary out of the minutes text."""
    text = " ".join(x for x in (r["effective_date"], r["salary"]) if x)
    d = {"effective": None, "succeeding": None, "reappointment": False, "term": r["term_end"], "salary": None, "grade": None}
    if text:
        m = re.match(r"\s*(.+?)(?=\s+(?:Succeeding|Reappointment|Term:|Grade|Salary|Vacancy|New position)\b|$)", text)
        if m:
            d["effective"] = m.group(1).strip().rstrip(",")
        m = re.search(r"Succeeding:\s*(.+?)(?=\s+Term:|\s+Grade|\s+\(?Salary|$)", text)
        if m:
            d["succeeding"] = m.group(1).strip()
        d["reappointment"] = "Reappointment" in text
        m = re.search(r"Term:\s*([A-Z][a-z]+\.? \d{1,2}, \d{4})", text)
        if m:
            d["term"] = m.group(1)
        m = _SALARY_RE.search(text)
        if m:
            d["salary"] = m.group(4) + (" per diem" if m.group(3) else "")
            if m.group(1):
                d["grade"] = f"Grade {m.group(1)}, step {m.group(2)}"
    title = r["position_title"] or ""
    m = re.match(r"(.*?)\s*\(([^()]*)\)\s*$", title)
    d["body"], d["seat"] = (m.group(1), m.group(2)) if m else (title, None)
    return d


@app.route('/nominations')
def nominations():
    db = get_db()
    per_page = 50
    page = _int_arg("page")
    action_type = request.args.get("type", "")
    if action_type not in ("nomination", "confirmation", "resignation"):
        action_type = ""
    year = request.args.get("year", "")
    year = year if re.fullmatch(r"\d{4}", year) else ""
    q = request.args.get("q", "").strip()[:100]
    split = request.args.get("split", "") == "1"

    where = ["ca.action_type = ?"] if action_type else ["ca.action_type IN ('nomination','confirmation')"]
    params = [action_type] if action_type else []
    if year:
        where.append("substr(ca.meeting_date,1,4) = ?")
        params.append(year)
    if q:
        where.append("(ca.person_name LIKE ? OR ca.position_title LIKE ? OR ca.person_city LIKE ?)")
        params += [f"%{q}%"] * 3
    if split:
        where.append("COALESCE(ca.dissenting_votes,'') <> ''")
    where = " AND ".join(where)

    total = db.execute(f"SELECT COUNT(*) FROM council_actions ca WHERE {where}", params).fetchone()[0]
    rows = db.execute(f"""SELECT ca.* FROM council_actions ca WHERE {where}
                          ORDER BY ca.meeting_date DESC, ca.id LIMIT ? OFFSET ?""",
                      params + [per_page, (page - 1) * per_page]).fetchall()
    rows = [dict(r, d=_appointment_details(r), dissent=normalize_dissent_names(r["dissenting_votes"])) for r in rows]

    # For each nomination on this page: the matching confirmation, if one is recorded later
    noms = [r for r in rows if r["action_type"] == "nomination"]
    if noms:
        ph = ",".join("?" * len(noms))
        confs = db.execute(f"""SELECT id, meeting_id, meeting_date, person_name, position_title, dissenting_votes
                               FROM council_actions WHERE action_type = 'confirmation'
                               AND person_name IN ({ph}) ORDER BY meeting_date""",
                           [r["person_name"] for r in noms]).fetchall()
        for r in noms:
            r["confirmed"] = next((c for c in confs if c["person_name"] == r["person_name"]
                                   and c["meeting_date"] > r["meeting_date"]
                                   and (c["position_title"] == r["position_title"]
                                        or (datetime.strptime(c["meeting_date"], "%Y-%m-%d") -
                                            datetime.strptime(r["meeting_date"], "%Y-%m-%d")).days <= 120)), None)

    def build_meta():
        counts = dict(db.execute("""SELECT action_type, COUNT(*) FROM council_actions
            WHERE action_type IN ('nomination','confirmation','resignation') GROUP BY 1""").fetchall())
        split_n = db.execute("""SELECT COUNT(*) FROM council_actions WHERE action_type = 'confirmation'
            AND COALESCE(dissenting_votes,'') <> ''""").fetchone()[0]
        years = [r[0] for r in db.execute("""SELECT DISTINCT substr(meeting_date,1,4) FROM council_actions
            WHERE action_type IN ('nomination','confirmation','resignation') ORDER BY 1 DESC""")]
        return dict(counts=counts, split_n=split_n, years=years)
    meta = _cached("nominations_meta", build_meta)
    db.close()
    pages = max(1, (total + per_page - 1) // per_page)
    return render_template('nominations.html', rows=rows, total=total, page=page, pages=pages,
                           action_type=action_type, year=year, q=q, split=split, **meta)


# ─── API + EXPORT ───

@app.route('/api/stats')
def api_stats():
    db = get_db()
    stats = {
        'meetings': db.execute("SELECT COUNT(*) FROM meetings").fetchone()[0],
        'agenda_items': db.execute("SELECT COUNT(*) FROM agenda_items").fetchone()[0],
        'vote_records': db.execute("SELECT COUNT(*) FROM councilor_vote_records").fetchone()[0],
        'total_spending': db.execute("SELECT SUM(amount) FROM agenda_items WHERE amount > 0").fetchone()[0],
    }
    db.close()
    return jsonify(stats)


@app.route('/export/meeting/<int:meeting_id>')
def export_meeting_csv(meeting_id):
    db = get_db()
    meeting = db.execute("SELECT meeting_date FROM meetings WHERE id = ?", (meeting_id,)).fetchone()
    if not meeting:
        abort(404)

    items = db.execute("""
        SELECT ai.item_number, ai.sub_item, ai.department, ai.description, ai.vendor,
               ai.amount, ai.item_type, ca.outcome, ca.dissenting_votes
        FROM agenda_items ai
        LEFT JOIN council_actions ca ON ca.id = (
            SELECT ca2.id FROM council_actions ca2
            WHERE ca2.meeting_id = ai.meeting_id AND ca2.item_number = ai.item_number
              AND ca2.action_type = 'vote'
              AND (ca2.sub_item IS NULL OR ca2.sub_item = '' OR ca2.sub_item = ai.sub_item)
            ORDER BY ca2.dissenting_votes IS NOT NULL DESC, ca2.id
            LIMIT 1
        )
        WHERE ai.meeting_id = ?
        ORDER BY CAST(CASE WHEN ai.item_number GLOB '[0-9]*' THEN ai.item_number ELSE '9999' END AS INTEGER),
                 ai.item_number, ai.sub_item
    """, (meeting_id,)).fetchall()

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(['Item', 'Department', 'Description', 'Vendor', 'Amount', 'Type', 'Outcome', 'Dissenting'])
    for item in items:
        writer.writerow([item['item_number'], item['department'], item['description'],
                         item['vendor'], item['amount'], item['item_type'],
                         item['outcome'], item['dissenting_votes']])

    db.close()
    return Response(
        output.getvalue(),
        mimetype='text/csv',
        headers={'Content-Disposition': f'attachment; filename=gc_{meeting["meeting_date"]}.csv'}
    )


_footer_cache = {}
_footer_cache_time = 0

@app.context_processor
def footer_stats():
    """Make basic counts available to all templates for the footer. Cached for 1 hour."""
    import time
    global _footer_cache, _footer_cache_time
    now = time.time()
    if _footer_cache and (now - _footer_cache_time) < 3600:
        return _footer_cache
    db = get_db()
    stats = {
        'footer_meetings': db.execute("SELECT COUNT(*) FROM meetings").fetchone()[0],
        'footer_docs': db.execute("SELECT COUNT(*) FROM item_downloads").fetchone()[0],
        'footer_votes': db.execute("SELECT COUNT(*) FROM councilor_vote_records").fetchone()[0],
    }
    years = db.execute("SELECT MIN(SUBSTR(meeting_date,1,4)), MAX(SUBSTR(meeting_date,1,4)) FROM meetings").fetchone()
    stats['footer_year_start'] = years[0]
    stats['footer_year_end'] = years[1]
    db.close()
    _footer_cache = stats
    _footer_cache_time = now
    return stats


# ─── AUTH TABLES ───

def init_auth_db():
    """Create user-related tables if they don't exist."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            email TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            is_active INTEGER DEFAULT 1,
            notify_new_meetings INTEGER DEFAULT 1,
            email_verified INTEGER DEFAULT 0,
            verify_token TEXT,
            reset_token TEXT,
            reset_token_expires TIMESTAMP,
            unsubscribe_token TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_login TIMESTAMP
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS notification_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER REFERENCES users(id),
            meeting_id INTEGER REFERENCES meetings(id),
            sent_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            status TEXT,
            error TEXT
        )
    """)
    # Add new columns to existing tables (safe if they already exist)
    for col, default in [
        ('email_verified', '0'), ('verify_token', 'NULL'),
        ('reset_token', 'NULL'), ('reset_token_expires', 'NULL'),
        ('unsubscribe_token', 'NULL'),
    ]:
        try:
            conn.execute(f"ALTER TABLE users ADD COLUMN {col} DEFAULT {default}")
        except sqlite3.OperationalError:
            pass
    conn.commit()
    conn.close()

init_auth_db()


def get_current_user():
    uid = session.get('user_id')
    if not uid:
        return None
    db = get_db()
    user = db.execute("SELECT * FROM users WHERE id = ? AND is_active = 1", (uid,)).fetchone()
    db.close()
    return user


def login_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not session.get('user_id'):
            return redirect(url_for('login', next=request.url))
        return f(*args, **kwargs)
    return wrapper


def _asset_version():
    import hashlib
    try:
        with open(os.path.join(os.path.dirname(__file__), 'static', 'site.css'), 'rb') as f:
            return hashlib.md5(f.read()).hexdigest()[:8]
    except OSError:
        return '1'


ASSET_V = _asset_version()


@app.context_processor
def inject_asset_version():
    return {'asset_v': ASSET_V}


@app.context_processor
def inject_user():
    return {'current_user': get_current_user()}


# ─── AUTH ROUTES ───

def _send_email(to, subject, html, text):
    """Send an email via SES. Returns True on success."""
    try:
        import boto3
        from email.mime.multipart import MIMEMultipart
        from email.mime.text import MIMEText
        ses = boto3.client('ses', region_name='us-east-1')
        sender = "Granite State G&C Tracker <alerts@executivecouncilnh.com>"
        msg = MIMEMultipart('alternative')
        msg['Subject'] = subject
        msg['From'] = sender
        msg['To'] = to
        msg.attach(MIMEText(text, 'plain'))
        msg.attach(MIMEText(html, 'html'))
        ses.send_raw_email(Source=sender, Destinations=[to], RawMessage={'Data': msg.as_string()})
        return True
    except Exception:
        return False

SITE_URL = "https://executivecouncilnh.com"

TURNSTILE_SITE_KEY = os.environ.get('TURNSTILE_SITE_KEY', '')
TURNSTILE_SECRET_KEY = os.environ.get('TURNSTILE_SECRET_KEY', '')


@app.context_processor
def inject_turnstile():
    return {'turnstile_site_key': TURNSTILE_SITE_KEY}


def turnstile_ok():
    """Verify the Cloudflare Turnstile token on forms that send email (signup, password reset).
    Bots were using /register to send our verification email to strangers (777 fake signups, Nov 2026)."""
    if not TURNSTILE_SECRET_KEY:
        return True
    import json, urllib.parse, urllib.request
    token = request.form.get('cf-turnstile-response', '')
    if not token:
        return False
    data = urllib.parse.urlencode({'secret': TURNSTILE_SECRET_KEY, 'response': token,
                                   'remoteip': request.headers.get('CF-Connecting-IP', request.remote_addr)}).encode()
    try:
        with urllib.request.urlopen('https://challenges.cloudflare.com/turnstile/v0/siteverify', data, timeout=10) as r:
            return bool(json.load(r).get('success'))
    except Exception:
        return False


@app.route('/register', methods=['GET', 'POST'])
def register():
    if session.get('user_id'):
        return redirect('/')
    error = None
    success = False
    if request.method == 'POST':
        email = request.form.get('email', '').strip().lower()
        password = request.form.get('password', '')
        confirm = request.form.get('confirm', '')
        if not turnstile_ok():
            error = 'Verification failed. Please try again.'
        elif not email or '@' not in email:
            error = 'Valid email required.'
        elif len(password) < 8:
            error = 'Password must be at least 8 characters.'
        elif password != confirm:
            error = 'Passwords do not match.'
        else:
            db = get_db()
            existing = db.execute("SELECT id FROM users WHERE email = ?", (email,)).fetchone()
            if existing:
                error = 'An account with that email already exists.'
            else:
                verify_token = secrets.token_urlsafe(32)
                unsub_token = secrets.token_urlsafe(32)
                db.execute(
                    "INSERT INTO users (email, password_hash, verify_token, unsubscribe_token, email_verified, notify_new_meetings) VALUES (?, ?, ?, ?, 0, 0)",
                    (email, generate_password_hash(password), verify_token, unsub_token)
                )
                db.commit()
                user = db.execute("SELECT id FROM users WHERE email = ?", (email,)).fetchone()
                session['user_id'] = user['id']
                # Send verification email
                verify_url = f"{SITE_URL}/verify/{verify_token}"
                _send_email(email, "Verify your email — Granite State G&C Tracker",
                    f'<p>Click to verify your email and enable notifications:</p><p><a href="{verify_url}" style="display:inline-block;padding:10px 24px;background:#2563eb;color:#fff;text-decoration:none;border-radius:6px;font-weight:600;">Verify Email</a></p><p style="font-size:12px;color:#94a3b8;">Or copy: {verify_url}</p>',
                    f"Verify your email: {verify_url}")
                db.close()
                return redirect('/account?verify=sent')
            db.close()
    return render_template('register.html', error=error)


@app.route('/login', methods=['GET', 'POST'])
def login():
    if session.get('user_id'):
        return redirect('/')
    error = None
    if request.method == 'POST':
        email = request.form.get('email', '').strip().lower()
        password = request.form.get('password', '')
        db = get_db()
        user = db.execute("SELECT * FROM users WHERE email = ? AND is_active = 1", (email,)).fetchone()
        if user and check_password_hash(user['password_hash'], password):
            session['user_id'] = user['id']
            db.execute("UPDATE users SET last_login = ? WHERE id = ?",
                       (datetime.now().isoformat(), user['id']))
            db.commit()
            db.close()
            next_url = request.args.get('next', '/')
            return redirect(next_url)
        error = 'Invalid email or password.'
        db.close()
    return render_template('login.html', error=error)


@app.route('/logout')
def logout():
    session.clear()
    return redirect('/')


@app.route('/account')
@login_required
def account():
    user = get_current_user()
    return render_template('account.html', user=user)


@app.route('/account/notifications', methods=['POST'])
@login_required
def update_notifications():
    notify = 1 if request.form.get('notify_new_meetings') else 0
    db = get_db()
    db.execute("UPDATE users SET notify_new_meetings = ? WHERE id = ?",
               (notify, session['user_id']))
    db.commit()
    db.close()
    return redirect(url_for('account'))


@app.route('/account/resend-verification', methods=['POST'])
@login_required
def resend_verification():
    db = get_db()
    user = db.execute("SELECT * FROM users WHERE id = ?", (session['user_id'],)).fetchone()
    if user and not user['email_verified']:
        token = user['verify_token'] or secrets.token_urlsafe(32)
        if not user['verify_token']:
            db.execute("UPDATE users SET verify_token = ? WHERE id = ?", (token, user['id']))
            db.commit()
        verify_url = f"{SITE_URL}/verify/{token}"
        _send_email(user['email'], "Verify your email — Granite State G&C Tracker",
            f'<p>Click to verify your email:</p><p><a href="{verify_url}" style="display:inline-block;padding:10px 24px;background:#2563eb;color:#fff;text-decoration:none;border-radius:6px;font-weight:600;">Verify Email</a></p><p style="font-size:12px;color:#94a3b8;">Or copy: {verify_url}</p>',
            f"Verify your email: {verify_url}")
    db.close()
    return redirect('/account?verify=sent')


@app.route('/verify/<token>')
def verify_email(token):
    db = get_db()
    user = db.execute("SELECT id FROM users WHERE verify_token = ?", (token,)).fetchone()
    if user:
        db.execute("UPDATE users SET email_verified = 1, verify_token = NULL, notify_new_meetings = 1 WHERE id = ?", (user['id'],))
        db.commit()
        session['user_id'] = user['id']
        db.close()
        return redirect('/account?verified=1')
    db.close()
    return render_template('message.html', title='Invalid Link', message='This verification link is invalid or has already been used.'), 400


@app.route('/forgot', methods=['GET', 'POST'])
def forgot_password():
    sent = False
    if request.method == 'POST':
        email = request.form.get('email', '').strip().lower()
        db = get_db()
        user = db.execute("SELECT id FROM users WHERE email = ? AND is_active = 1", (email,)).fetchone()
        if user and turnstile_ok():
            token = secrets.token_urlsafe(32)
            expires = (datetime.now().replace(microsecond=0) + timedelta(hours=1)).isoformat()
            db.execute("UPDATE users SET reset_token = ?, reset_token_expires = ? WHERE id = ?",
                       (token, expires, user['id']))
            db.commit()
            reset_url = f"{SITE_URL}/reset/{token}"
            _send_email(email, "Reset your password — Granite State G&C Tracker",
                f'<p>Click to reset your password (expires in 1 hour):</p><p><a href="{reset_url}" style="display:inline-block;padding:10px 24px;background:#2563eb;color:#fff;text-decoration:none;border-radius:6px;font-weight:600;">Reset Password</a></p><p style="font-size:12px;color:#94a3b8;">Or copy: {reset_url}</p><p style="font-size:12px;color:#94a3b8;">If you didn\'t request this, ignore this email.</p>',
                f"Reset your password (1 hour): {reset_url}\n\nIf you didn't request this, ignore this email.")
        db.close()
        sent = True  # Always show sent message (don't reveal if email exists)
    return render_template('forgot.html', sent=sent)


@app.route('/reset/<token>', methods=['GET', 'POST'])
def reset_password(token):
    db = get_db()
    user = db.execute("SELECT * FROM users WHERE reset_token = ? AND is_active = 1", (token,)).fetchone()
    if not user:
        db.close()
        return render_template('message.html', title='Invalid Link', message='This reset link is invalid or has already been used.'), 400
    # Check expiry
    if user['reset_token_expires']:
        try:
            expires = datetime.fromisoformat(user['reset_token_expires'])
            if datetime.now() > expires:
                db.close()
                return render_template('message.html', title='Link Expired', message='This reset link has expired. Please request a new one.'), 400
        except ValueError:
            pass
    error = None
    if request.method == 'POST':
        password = request.form.get('password', '')
        confirm = request.form.get('confirm', '')
        if len(password) < 8:
            error = 'Password must be at least 8 characters.'
        elif password != confirm:
            error = 'Passwords do not match.'
        else:
            db.execute("UPDATE users SET password_hash = ?, reset_token = NULL, reset_token_expires = NULL WHERE id = ?",
                       (generate_password_hash(password), user['id']))
            db.commit()
            session['user_id'] = user['id']
            db.close()
            return redirect('/account?reset=1')
    db.close()
    return render_template('reset.html', token=token, error=error)


@app.route('/unsubscribe/<token>')
def unsubscribe(token):
    db = get_db()
    user = db.execute("SELECT id, email FROM users WHERE unsubscribe_token = ?", (token,)).fetchone()
    if user:
        db.execute("UPDATE users SET notify_new_meetings = 0 WHERE id = ?", (user['id'],))
        db.commit()
        db.close()
        return render_template('message.html', title='Unsubscribed',
            message=f"You've been unsubscribed from email notifications. You can re-enable them anytime from your account settings.")
    db.close()
    return render_template('message.html', title='Invalid Link', message='This unsubscribe link is invalid.'), 400


# ─── RSS FEED ───
# Every agenda item as its own RSS entry, filterable by query params:
#   /feed.xml                           — all items, most recent first
#   /feed.xml?type=contract             — only contracts
#   /feed.xml?department=transportation — department name substring
#   /feed.xml?vendor=cives             — vendor name substring
#   /feed.xml?min_amount=1000000       — items >= $1M
#   /feed.xml?max_amount=5000000       — items <= $5M
#   /feed.xml?meeting=123              — specific meeting ID
#   /feed.xml?q=sole+source            — full-text search in description
#   /feed.xml?year=2026                — only items from meetings in that year
#   /feed.xml?from=2025-01-01&to=2025-12-31 — date range
#   /feed.xml?limit=50                 — number of items (default 100, max 500)
#   /feed.xml?consent=1                — only consent calendar items
#   /feed.xml?late=1                   — only late items
#   /feed.xml?tabled=1                 — only tabled items
# All params combine: /feed.xml?type=contract&min_amount=1000000&from=2025-06-01

def item_feed_filters(args, default_limit=100, max_limit=500):
    """Shared filters for /feed.xml and /api/items. Returns (where_sql, params, limit, meta)."""
    request_args = args
    where = ["1=1"]
    params = []

    item_type = request_args.get('type', '').strip()
    if item_type:
        where.append("ai.item_type = ?")
        params.append(item_type)

    department = request_args.get('department', '').strip()
    if department:
        where.append("ai.department LIKE ?")
        params.append(f"%{department}%")

    vendor = request_args.get('vendor', '').strip()
    if vendor:
        where.append("ai.vendor LIKE ?")
        params.append(f"%{vendor}%")

    min_amount = request_args.get('min_amount', '').strip()
    if min_amount and min_amount.isdigit():
        where.append("ai.amount >= ?")
        params.append(int(min_amount))

    max_amount = request_args.get('max_amount', '').strip()
    if max_amount and max_amount.isdigit():
        where.append("ai.amount <= ?")
        params.append(int(max_amount))

    meeting_id = request_args.get('meeting', '').strip()
    if meeting_id and meeting_id.isdigit():
        where.append("ai.meeting_id = ?")
        params.append(int(meeting_id))

    q = request_args.get('q', '').strip()
    if q:
        where.append("ai.description LIKE ?")
        params.append(f"%{q}%")

    year = request_args.get('year', '').strip()
    if year and year.isdigit():
        where.append("m.meeting_date LIKE ?")
        params.append(f"{year}%")

    # Date range: from=YYYY-MM-DD, to=YYYY-MM-DD
    date_from = request_args.get('from', '').strip()
    if date_from and len(date_from) >= 4:
        where.append("m.meeting_date >= ?")
        params.append(date_from)
    date_to = request_args.get('to', '').strip()
    if date_to and len(date_to) >= 4:
        where.append("m.meeting_date <= ?")
        params.append(date_to)

    if request_args.get('consent') == '1':
        where.append("ai.is_consent_calendar = 1")
    if request_args.get('late') == '1':
        where.append("ai.is_late_item = 1")
    if request_args.get('tabled') == '1':
        where.append("ai.is_tabled = 1")

    limit = min(int(request_args.get('limit')), max_limit) if request_args.get('limit', '').isdigit() else default_limit

    meta = dict(item_type=item_type, department=department, vendor=vendor, min_amount=min_amount,
                year=year, q=q, date_from=date_from, date_to=date_to)
    return " AND ".join(where), params, limit, meta


@app.route('/api/items')
def api_items():
    """JSON version of /feed.xml: same filters, up to 1,000 items, with recorded vote when there is one."""
    db = get_db()
    where_sql, params, limit, _ = item_feed_filters(request.args, default_limit=100, max_limit=1000)
    rows = db.execute(f"""
        SELECT ai.id, m.meeting_date, ai.meeting_id, ai.item_number, ai.sub_item, ai.department, ai.vendor,
               ai.vendor_city, ai.vendor_state, ai.amount, ai.item_type, ai.funding_source,
               ai.is_consent_calendar, ai.is_late_item, ai.is_tabled, ai.description,
               ca.outcome, ca.dissenting_votes
        FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
        LEFT JOIN council_actions ca ON ca.meeting_id = ai.meeting_id AND ca.item_number = ai.item_number
             AND COALESCE(ca.sub_item,'') = COALESCE(ai.sub_item,'') AND ca.action_type = 'vote'
        WHERE {where_sql}
        GROUP BY ai.id
        ORDER BY m.meeting_date DESC, CAST(ai.item_number AS INTEGER), ai.sub_item
        LIMIT ?""", params + [limit]).fetchall()
    db.close()
    items = []
    for r in rows:
        d = dict(r)
        d["url"] = f"{SITE_URL}/item/{r['id']}"
        d["department"] = dept_filter(r["department"])
        d["voted_no"] = normalize_dissent_names(r["dissenting_votes"]) if r["dissenting_votes"] else []
        d.pop("dissenting_votes")
        items.append(d)
    resp = jsonify({"count": len(items), "limit": limit, "filters": {k: v for k, v in request.args.items()},
                    "items": items})
    resp.headers["Access-Control-Allow-Origin"] = "*"
    return resp


def _votes_with_party(db, action_ids):
    """{action_id: [{'name','district','party','vote'}]} ordered by district."""
    action_ids = [a for a in set(action_ids) if a]
    out = {}
    for i in range(0, len(action_ids), 900):
        chunk = action_ids[i:i + 900]
        for r in db.execute(f"""SELECT v.action_id, v.councilor_name, v.district, c.party, v.vote
                                FROM councilor_vote_records v LEFT JOIN councilors c ON c.id = v.councilor_id
                                WHERE v.action_id IN ({",".join("?" * len(chunk))})
                                ORDER BY v.action_id, v.district""", chunk):
            out.setdefault(r["action_id"], []).append(
                {"name": r["councilor_name"], "district": r["district"], "party": r["party"], "vote": r["vote"]})
    return out


def vote_records_for_items(db, items, only_voted=False, desc_chars=None, used_actions=None):
    """One JSON-ready record per agenda item: item fields, outcome and each councilor's vote.
    `items` are agenda_items rows that also carry meeting_date and votes_updated_at."""
    acts_by_meeting, picked = {}, []
    for it in items:
        mid = it["meeting_id"]
        if mid not in acts_by_meeting:
            acts_by_meeting[mid] = _meeting_vote_actions(db, mid)
        action, block = _best_action(it, acts_by_meeting[mid])
        if only_voted and not action:
            continue
        picked.append((it, action, block))
    votes = _votes_with_party(db, [a["id"] for _, a, _ in picked if a])
    out = []
    if used_actions is not None:
        used_actions.update(a["id"] for _, a, _ in picked if a)
    for it, action, block in picked:
        desc = it["description"] or ""
        if desc_chars and len(desc) > desc_chars:
            desc = desc[:desc_chars].rsplit(" ", 1)[0] + " ..."
        rows = votes.get(action["id"], []) if action else []
        out.append({
            "meeting_date": it["meeting_date"],
            "item_number": _num(it["item_number"]),
            "sub_item": it["sub_item"] or None,
            "item_id": it["id"],
            "url": f"{SITE_URL}/item/{it['id']}",
            "department": dept_filter(it["department"]) if it["department"] else None,
            "vendor": it["vendor"],
            "vendor_city": it["vendor_city"],
            "amount": it["amount"],
            "item_type": it["item_type"],
            "consent_calendar": bool(it["is_consent_calendar"]),
            "description": desc,
            "outcome": _outcome(action) if action else None,
            "block_vote": bool(block) if action else None,
            "votes": rows or None,
            "voted_no": [r["name"] for r in rows if r["vote"] == "no"],
            "abstained": [r["name"] for r in rows if r["vote"] == "abstain"],
            "votes_updated_at": it["votes_updated_at"] if action else None,
            "decided_on": action["meeting_date"] if action else None,
            "source": "agenda",
            "item_text_from": it["item_source"] or "agenda",  # 'minutes'/'document' when the agenda scrape missed it
        })
    return out


def _decided_elsewhere(db, action):
    """True if this action decides an item from an earlier meeting (shown with that item instead)."""
    if not action["tabled_at"]:
        return False
    for it in db.execute("""SELECT ai.id, ai.meeting_id, ai.item_number, ai.sub_item, ai.description
                            FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
                            WHERE m.meeting_date = ?""", (action["tabled_at"],)).fetchall():
        if _num(it["item_number"]) == _num(action["item_number"]) and (it["sub_item"] or "") == (action["sub_item"] or ""):
            s = _match_sim(it["description"], action["description"])
            if s is not None and s >= 0.3:
                return True
    return False


def meeting_vote_records(db, meeting_id, only_voted=False, num=None, sub=None, desc_chars=None):
    """All records for one meeting: agenda items (with their vote) plus votes in the minutes that
    match no agenda item (late items the agenda scrape missed), marked source='minutes_only'."""
    rows = db.execute(f"""SELECT {_ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
                          WHERE ai.meeting_id = ? ORDER BY {_agenda_order_sql()}""", (meeting_id,)).fetchall()
    used = set()
    vote_records_for_items(db, rows, used_actions=used)  # which actions belong to an agenda item
    # an item decided at a later meeting: its own earlier tabling vote here is history, not another item
    acts_here = _meeting_vote_actions(db, meeting_id)
    later_ids = {a["id"] for a in acts_here if a["meeting_id"] != meeting_id and a["id"] in used}
    superseded_keys = {(_num(a["item_number"]), a["sub_item"] or "") for a in acts_here if a["id"] in later_ids}
    if num is not None:
        rows = [r for r in rows if _num(r["item_number"]) == _num(num)
                and (not sub or (r["sub_item"] or "").upper() == sub.upper())]
    out = vote_records_for_items(db, rows, only_voted=only_voted, desc_chars=desc_chars)
    m = db.execute("SELECT meeting_date, votes_updated_at FROM meetings WHERE id = ?", (meeting_id,)).fetchone()
    orphans = [a for a in acts_here if a["id"] not in used
               and a["meeting_id"] == meeting_id and not _decided_elsewhere(db, a)
               and (_num(a["item_number"]), a["sub_item"] or "") not in superseded_keys
               and a["outcome"] in ("approved", "denied", "tabled", "withdrawn")
               and (num is None or (_num(a["item_number"]) == _num(num)
                                    and (not sub or (a["sub_item"] or "").upper() == sub.upper())))]
    votes = _votes_with_party(db, [a["id"] for a in orphans])
    for a in orphans:
        rows_v = votes.get(a["id"], [])
        if not rows_v:
            continue
        desc = a["description"] or ""
        if desc_chars and len(desc) > desc_chars:
            desc = desc[:desc_chars].rsplit(" ", 1)[0] + " ..."
        out.append({
            "meeting_date": m["meeting_date"], "item_number": _num(a["item_number"]),
            "sub_item": a["sub_item"] or None, "item_id": None, "url": f"{SITE_URL}/meeting/{meeting_id}",
            "department": None, "vendor": None, "vendor_city": None, "amount": None, "item_type": None,
            "consent_calendar": None, "description": desc, "outcome": _outcome(a), "block_vote": False,
            "votes": rows_v, "voted_no": [r["name"] for r in rows_v if r["vote"] == "no"],
            "abstained": [r["name"] for r in rows_v if r["vote"] == "abstain"],
            "votes_updated_at": m["votes_updated_at"], "decided_on": a["meeting_date"], "source": "minutes_only",
            "item_text_from": "minutes",
        })
    return out


_ITEM_COLS = """ai.id, ai.meeting_id, ai.item_number, ai.sub_item, ai.department, ai.vendor, ai.vendor_city,
                ai.amount, ai.item_type, ai.is_consent_calendar, ai.description, ai.source AS item_source,
                m.meeting_date, m.votes_updated_at"""


@app.route('/api/votes')
def api_votes():
    """Recorded council votes, one record per agenda item.

    Look up one item:   /api/votes?date=2026-11-10&item=12   (add &sub=A for lettered sub-items)
    One meeting:        /api/votes?date=2026-11-10
    Nightly sync:       /api/votes?changed_since=2026-12-04T00:00:00Z   (pages by whole meetings; follow `next`)
    """
    db = get_db()
    date = (request.args.get("date") or "").strip()
    item = (request.args.get("item") or "").strip()
    sub = (request.args.get("sub") or "").strip().upper()
    since = (request.args.get("changed_since") or "").strip()
    err = None
    if not date and not since:
        err = "Give date=YYYY-MM-DD (optionally with item=), or changed_since=YYYY-MM-DD[THH:MM:SSZ]."
    elif date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        err = "date must be YYYY-MM-DD."
    elif since and not re.fullmatch(r"\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}(:\d{2})?Z?)?", since):
        err = "changed_since must be YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ (UTC)."
    if err:
        db.close()
        resp = jsonify({"error": err, "docs": f"{SITE_URL}/data#votes"})
        resp.status_code = 400
        resp.headers["Access-Control-Allow-Origin"] = "*"
        return resp

    body = {}
    if date:
        m = db.execute("SELECT id, votes_updated_at FROM meetings WHERE meeting_date = ?", (date,)).fetchone()
        records = meeting_vote_records(db, m["id"], num=item or None, sub=sub or None) if m else []
        body = {"date": date, "item": item or None, "sub": sub or None,
                "meeting_found": bool(m), "minutes_posted": bool(m and m["votes_updated_at"]),
                "count": len(records), "records": records}
    else:
        if "T" not in since:
            since += "T00:00:00Z"
        since = since if since.endswith("Z") else since + "Z"
        per = request.args.get("limit", "")
        per = max(1, min(int(per), 50)) if per.isdigit() else 10
        after = (request.args.get("after") or "").strip()  # cursor: "<votes_updated_at>|<meeting_date>"
        cur_ts, cur_d = (after.split("|", 1) + [""])[:2] if after else ("", "")
        meets = db.execute("""SELECT id, meeting_date, votes_updated_at FROM meetings
                              WHERE votes_updated_at > ?
                                AND (? = '' OR (votes_updated_at, meeting_date) > (?, ?))
                              ORDER BY votes_updated_at, meeting_date LIMIT ?""",
                           (since, cur_ts, cur_ts, cur_d, per + 1)).fetchall()
        more = len(meets) > per
        meets = meets[:per]
        records = []
        for mt in meets:
            records += meeting_vote_records(db, mt["id"], only_voted=True)
        body = {"changed_since": since, "meetings": [m["meeting_date"] for m in meets],
                "count": len(records), "records": records, "next": None}
        if more:
            last = meets[-1]
            from urllib.parse import urlencode
            body["next"] = f"{SITE_URL}/api/votes?" + urlencode(
                {"changed_since": since, "limit": per, "after": f"{last['votes_updated_at']}|{last['meeting_date']}"})
    db.close()
    body["note"] = ("Votes come from the official minutes. Each councilor is yes, no or abstain; "
                    "absences are not recorded. An amendment's amount is the new contract total. "
                    "source='minutes_only' marks a vote in the minutes whose agenda item we don't have "
                    "(no vendor or amount). item_text_from='minutes' or 'document' marks an agenda item the page "
                    "scrape missed, worded from the minutes or the item's own document. decided_on is the meeting "
                    "that decided the item, later than meeting_date when it was tabled first. A failed motion to "
                    "take a tabled item off the table is recorded as votes for or against keeping it tabled.")
    resp = jsonify(body)
    resp.headers["Access-Control-Allow-Origin"] = "*"
    return resp


@app.route('/data')
def data_page():
    db = get_db()
    depts = [r[0] for r in db.execute("""SELECT department FROM agenda_items WHERE department IS NOT NULL
                                         GROUP BY department HAVING COUNT(*) >= 50 ORDER BY department""")]
    years = [r[0] for r in db.execute("SELECT DISTINCT SUBSTR(meeting_date,1,4) FROM meetings ORDER BY 1 DESC")]
    db.close()
    return render_template('data.html', depts=depts, years=years)


@app.route('/feed.xml')
@app.route('/rss')
def rss_feed():
    from notifications import format_currency
    import xml.sax.saxutils as saxutils

    db = get_db()

    where_sql, params, limit, _f = item_feed_filters(request.args)
    item_type, department, vendor, min_amount = _f['item_type'], _f['department'], _f['vendor'], _f['min_amount']
    year, q, date_from, date_to = _f['year'], _f['q'], _f['date_from'], _f['date_to']

    rows = db.execute(f"""
        SELECT ai.id, ai.item_number, ai.sub_item, ai.description, ai.amount,
               ai.vendor, ai.vendor_city, ai.vendor_state, ai.department,
               ai.item_type, ai.funding_source, ai.is_consent_calendar,
               ai.is_tabled, ai.is_late_item, ai.meeting_id,
               ai.effective_date_start, ai.effective_date_end,
               m.meeting_date, m.title as meeting_title
        FROM agenda_items ai
        JOIN meetings m ON m.id = ai.meeting_id
        WHERE {where_sql}
        ORDER BY m.meeting_date DESC, ai.item_number ASC
        LIMIT ?
    """, params + [limit]).fetchall()

    # Build feed title from active filters
    filter_parts = []
    if item_type:
        filter_parts.append(item_type.title() + "s")
    if department:
        filter_parts.append(department.upper())
    if vendor:
        filter_parts.append(f"Vendor: {vendor}")
    if min_amount:
        filter_parts.append(f"≥{format_currency(int(min_amount))}")
    if year:
        filter_parts.append(year)
    if q:
        filter_parts.append(f'"{q}"')
    if date_from and date_to:
        filter_parts.append(f"{date_from} to {date_to}")
    elif date_from:
        filter_parts.append(f"from {date_from}")
    elif date_to:
        filter_parts.append(f"through {date_to}")
    feed_title = "Granite State G&amp;C Tracker"
    if filter_parts:
        feed_title += " — " + saxutils.escape(", ".join(filter_parts))

    # Build self link with current params
    qs = request.query_string.decode()
    self_url = f"{SITE_URL}/feed.xml{'?' + saxutils.escape(qs) if qs else ''}"

    items_xml = ""
    for r in rows:
        item_num = r['item_number'] or ''
        sub = r['sub_item'] or ''
        desc_raw = r['description'] or ''
        amount = r['amount']
        dept = (r['department'] or '').replace('DEPARTMENT OF ', '').replace('NEW HAMPSHIRE ', '').title()
        v = r['vendor'] or ''
        v_city = r['vendor_city'] or ''
        v_state = r['vendor_state'] or ''
        itype = (r['item_type'] or 'other').title()
        funding = r['funding_source'] or ''
        meeting_date = r['meeting_date'] or ''
        is_consent = r['is_consent_calendar']
        is_tabled = r['is_tabled']
        is_late = r['is_late_item']
        start_date = r['effective_date_start'] or ''
        end_date = r['effective_date_end'] or ''

        try:
            dt = datetime.strptime(meeting_date, '%Y-%m-%d')
            pub_date = dt.strftime('%a, %d %b %Y 07:00:00 -0500')
            date_display = dt.strftime('%B %-d, %Y')
        except ValueError:
            pub_date = ""
            date_display = meeting_date

        link = f"{SITE_URL}/meeting/{r['meeting_id']}#item-{item_num}{sub}"
        guid = f"{SITE_URL}/item/{r['id']}"

        # Title: amount + short description
        amt_str = format_currency(amount) if amount else ""
        desc_short = desc_raw[:120]
        if amt_str:
            title_text = saxutils.escape(f"#{item_num}{sub} {amt_str} — {desc_short}")
        else:
            title_text = saxutils.escape(f"#{item_num}{sub} {desc_short}")

        # Rich description
        meta = []
        meta.append(f"<strong>Meeting:</strong> {saxutils.escape(date_display)}")
        if dept:
            meta.append(f"<strong>Department:</strong> {saxutils.escape(dept)}")
        if v:
            vendor_full = v
            if v_city:
                vendor_full += f", {v_city}"
            if v_state:
                vendor_full += f", {v_state}"
            meta.append(f"<strong>Vendor:</strong> {saxutils.escape(vendor_full)}")
        if amount:
            meta.append(f"<strong>Amount:</strong> {saxutils.escape(format_currency(amount))}")
        meta.append(f"<strong>Type:</strong> {saxutils.escape(itype)}")
        if funding:
            meta.append(f"<strong>Funding:</strong> {saxutils.escape(funding)}")
        if start_date or end_date:
            period = f"{start_date}" + (f" through {end_date}" if end_date else "")
            meta.append(f"<strong>Period:</strong> {saxutils.escape(period)}")

        flags = []
        if is_consent:
            flags.append("Consent Calendar")
        if is_tabled:
            flags.append("Tabled")
        if is_late:
            flags.append("Late Item")
        if flags:
            meta.append(f"<strong>Flags:</strong> {', '.join(flags)}")

        description_html = "<br/>".join(meta)
        description_html += f"<br/><br/>{saxutils.escape(desc_raw)}"

        # Categories for filtering in RSS readers
        categories = f'    <category>{saxutils.escape(itype)}</category>\n'
        if dept:
            categories += f'      <category>{saxutils.escape(dept)}</category>\n'

        items_xml += f"""    <item>
      <title>{title_text}</title>
      <link>{link}</link>
      <guid isPermaLink="false">{guid}</guid>
      <pubDate>{pub_date}</pubDate>
      <description><![CDATA[{description_html}]]></description>
{categories}    </item>\n"""

    db.close()

    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom">
  <channel>
    <title>{feed_title}</title>
    <link>{SITE_URL}</link>
    <description>NH Governor &amp; Executive Council agenda items — contracts, grants, nominations, and more. Unofficial tracker.</description>
    <language>en-us</language>
    <atom:link href="{self_url}" rel="self" type="application/rss+xml"/>
    <docs>Filters: type, department, vendor, min_amount, max_amount, meeting, q, year, from, to, consent, late, tabled, limit</docs>
{items_xml}  </channel>
</rss>"""
    return Response(xml, mimetype='application/rss+xml')


@app.errorhandler(404)
def page_not_found(e):
    return render_template('404.html'), 404


# ─── Claude connector (MCP) and the public database download ───

from mcp_server import bp as mcp_bp  # noqa: E402
app.register_blueprint(mcp_bp)

PUBLIC_DB = os.path.join(os.path.dirname(__file__), "public", "executive_council_public.db.gz")


@app.route('/download/executive_council.db.gz')
def download_db():
    """Nightly copy of the database without subscriber tables (built by export_public_db.py)."""
    from flask import send_file
    if not os.path.exists(PUBLIC_DB):
        abort(404)
    return send_file(PUBLIC_DB, mimetype="application/gzip", as_attachment=True,
                     download_name="executive_council.db.gz", max_age=3600)


if __name__ == '__main__':
    app.run(debug=True, port=5050)
