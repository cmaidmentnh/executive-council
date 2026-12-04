"""
Claude connector (MCP server) for the G&C Tracker, served at /mcp.

Stateless Streamable HTTP: every POST carries one JSON-RPC message (or a batch) and gets a
plain JSON reply, no session and no SSE. No login: everything here is public record.
Add it in Claude under Settings > Connectors > Add custom connector, URL
https://executivecouncilnh.com/mcp

Tools read the same SQLite file as the site. query_sql opens it read-only and refuses the
tables that hold subscriber data.
"""
import json
import re
import sqlite3
import time

from flask import Blueprint, Response, jsonify, request

bp = Blueprint("mcp", __name__)

PROTOCOL_VERSIONS = ("2025-06-18", "2025-03-26", "2024-11-05")
PRIVATE_TABLES = {"users", "notification_log"}
SERVER_INFO = {"name": "nh-governor-council", "title": "NH Governor and Council Tracker", "version": "1.0.0"}

INSTRUCTIONS = """Records of every New Hampshire Governor and Executive Council meeting since 2012, from
the agendas and minutes the Secretary of State posts: agenda items (contracts, amendments, grants,
nominations), vendors, departments, dollar amounts, outcomes, and how each of the five councilors voted.

Things to know before answering:
- Votes come from the minutes, which post weeks after a meeting. Recent meetings may have no votes yet.
- Each councilor's vote is yes, no or abstain. Absences are not recorded (they are rare).
- An amendment's amount is the new total value of the contract, not the increase. Summing amounts
  across items double-counts contracts that were amended.
- About half of items have no parsed vendor; search the description too.
- Link to the item page (url field) so the user can check the source document.
Use search_items or get_meeting first; use query_sql for counts and comparisons the other tools can't do."""

SCHEMA_DOC = """Tables (SQLite):
meetings(id, meeting_date 'YYYY-MM-DD', title, url, item_count, votes_updated_at)
agenda_items(id, meeting_id, item_number TEXT (may be zero-padded '06'), sub_item ('A','B' or NULL), section,
  department, sub_department, description, amount REAL, vendor, vendor_city, vendor_state, funding_source,
  effective_date_start, effective_date_end, item_type ('contract','amendment','grant','nomination','lease',...),
  is_consent_calendar, is_tabled, is_late_item, business_record_url)
council_actions(id, meeting_id, meeting_date, action_type ('vote','nomination','confirmation','resignation',...),
  item_number, sub_item, outcome ('approved','denied','tabled','withdrawn','confirmed',...), motion_by, seconded_by,
  description, person_name, person_city, position_title, department, dissenting_votes (surnames, or 'ALL'), abstaining)
councilor_vote_records(id, action_id -> council_actions.id, meeting_id, meeting_date, item_number,
  councilor_id, councilor_name, district, vote ('yes','no','abstain'))
councilors(id, name, district, party, start_date, end_date (NULL = sitting))
Join items to votes on (meeting_id, item_number, COALESCE(sub_item,'')) after stripping leading zeros:
  ltrim(ai.item_number,'0') = ltrim(ca.item_number,'0').
outcome='denied' rows whose description starts 'TABLED' are tablings."""


def _A():
    import app as A  # lazy: app.py registers this blueprint
    return A


def _str(v, n=200):
    return (str(v).strip()[:n]) if v not in (None, "") else ""


# ─── tools ───

def t_search_items(args):
    A = _A()
    f = {"q": _str(args.get("query")), "vendor": _str(args.get("vendor")), "department": _str(args.get("department")),
         "type": _str(args.get("item_type")), "from": _str(args.get("date_from"), 10), "to": _str(args.get("date_to"), 10),
         "min_amount": str(int(args["min_amount"])) if args.get("min_amount") not in (None, "") else "",
         "max_amount": str(int(args["max_amount"])) if args.get("max_amount") not in (None, "") else "",
         "limit": str(int(args.get("limit") or 25))}
    where, params, limit, _ = A.item_feed_filters(f, default_limit=25, max_limit=100)
    db = A.get_db()
    total = db.execute(f"SELECT COUNT(*), SUM(ai.amount) FROM agenda_items ai JOIN meetings m ON m.id=ai.meeting_id "
                       f"WHERE {where}", params).fetchone()
    rows = db.execute(f"""SELECT {A._ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
                          WHERE {where} ORDER BY m.meeting_date DESC, {A._agenda_order_sql()} LIMIT ?""",
                      params + [limit]).fetchall()
    recs = A.vote_records_for_items(db, rows, desc_chars=500)
    db.close()
    for r in recs:
        r.pop("votes", None)
    return {"total_matches": total[0], "sum_of_amounts": total[1], "showing": len(recs),
            "note": "sum_of_amounts double-counts amended contracts", "items": recs}


def t_get_item(args):
    A = _A()
    db = A.get_db()
    if args.get("item_id"):
        rows = db.execute(f"SELECT {A._ITEM_COLS}, ai.funding_source, ai.business_record_url, ai.effective_date_start, "
                          f"ai.effective_date_end FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id "
                          f"WHERE ai.id = ?", (int(args["item_id"]),)).fetchall()
    else:
        date, num = _str(args.get("meeting_date"), 10), _str(args.get("item_number"), 10)
        if not (date and num):
            db.close()
            raise ValueError("Give item_id, or meeting_date and item_number.")
        sub = _str(args.get("sub_item"), 5).upper()
        rows = [r for r in db.execute(
            f"SELECT {A._ITEM_COLS}, ai.funding_source, ai.business_record_url, ai.effective_date_start, "
            f"ai.effective_date_end FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id "
            f"WHERE m.meeting_date = ?", (date,)).fetchall()
            if A._num(r["item_number"]) == A._num(num) and (not sub or (r["sub_item"] or "").upper() == sub)]
    recs = A.vote_records_for_items(db, rows)
    for r, row in zip(recs, rows):
        r.update(funding_source=row["funding_source"], effective_start=row["effective_date_start"],
                 effective_end=row["effective_date_end"], source_document=row["business_record_url"])
    if not args.get("item_id"):
        m = db.execute("SELECT id FROM meetings WHERE meeting_date = ?", (date,)).fetchone()
        if m:
            recs += [r for r in A.meeting_vote_records(db, m["id"], num=num, sub=sub or None)
                     if r["source"] == "minutes_only"]
    db.close()
    if not recs:
        return {"found": 0, "message": "No agenda item matches."}
    return {"found": len(recs), "items": recs}


def t_get_meeting(args):
    A = _A()
    date = _str(args.get("meeting_date"), 10)
    db = A.get_db()
    m = db.execute("SELECT id, meeting_date, title, url, votes_updated_at FROM meetings WHERE meeting_date = ?",
                   (date,)).fetchone()
    if not m:
        near = db.execute("""SELECT meeting_date FROM meetings ORDER BY ABS(julianday(meeting_date) - julianday(?))
                             LIMIT 3""", (date,)).fetchall()
        db.close()
        return {"found": False, "nearest_meetings": [r[0] for r in near]}
    recs = A.meeting_vote_records(db, m["id"], desc_chars=300)
    db.close()
    rows = [r for r in recs if r["source"] == "agenda"]
    split_only = bool(args.get("split_votes_only"))
    for r in recs:
        r.pop("votes", None)
    if split_only:
        recs = [r for r in recs if r["voted_no"] or r["abstained"]]
    return {"meeting_date": m["meeting_date"], "title": m["title"], "page": f"{A.SITE_URL}/meeting/{m['id']}",
            "sos_page": m["url"], "minutes_posted": bool(m["votes_updated_at"]),
            "item_count": len(rows), "total_amount": sum(r["amount"] or 0 for r in rows),
            "items": recs}


def t_list_meetings(args):
    A = _A()
    db = A.get_db()
    rows = db.execute("""SELECT m.id, m.meeting_date, m.title, COUNT(ai.id) items, SUM(ai.amount) amount,
                                m.votes_updated_at IS NOT NULL votes
                         FROM meetings m LEFT JOIN agenda_items ai ON ai.meeting_id = m.id
                         WHERE m.meeting_date >= ? AND m.meeting_date <= ?
                         GROUP BY m.id ORDER BY m.meeting_date DESC LIMIT 200""",
                      (_str(args.get("date_from"), 10) or "2012-01-01", _str(args.get("date_to"), 10) or "2999-12-31")).fetchall()
    db.close()
    return {"meetings": [{"meeting_date": r["meeting_date"], "title": r["title"], "items": r["items"],
                          "total_amount": r["amount"], "votes_recorded": bool(r["votes"]),
                          "page": f"{A.SITE_URL}/meeting/{r['id']}"} for r in rows]}


def t_list_councilors(args):
    A = _A()
    db = A.get_db()
    rows = db.execute("""SELECT c.id, c.name, c.district, c.party, c.start_date, c.end_date,
                                SUM(v.vote='yes') yes, SUM(v.vote='no') no, SUM(v.vote='abstain') abstain
                         FROM councilors c LEFT JOIN councilor_vote_records v ON v.councilor_id = c.id
                         WHERE ? OR c.end_date IS NULL GROUP BY c.id ORDER BY c.end_date IS NOT NULL, c.district,
                         c.start_date DESC""", (1 if args.get("include_former") else 0,)).fetchall()
    db.close()
    return {"councilors": [dict(r, sitting=r["end_date"] is None, page=f"{A.SITE_URL}/councilor/{r['id']}")
                           for r in rows]}


def _find_councilor(db, name):
    name = _str(name, 80)
    rows = db.execute("SELECT id, name, district, party, start_date, end_date FROM councilors "
                      "WHERE name LIKE ? ORDER BY end_date IS NOT NULL, start_date DESC", (f"%{name}%",)).fetchall()
    if not rows:
        raise ValueError(f"No councilor matches '{name}'. Call list_councilors with include_former=true.")
    return rows


def t_councilor_votes(args):
    A = _A()
    db = A.get_db()
    matches = _find_councilor(db, args.get("name"))
    if len(matches) > 1 and len({r["name"] for r in matches}) > 1:
        db.close()
        return {"ambiguous": [dict(r) for r in matches]}
    c = matches[0]
    dfrom, dto = _str(args.get("date_from"), 10) or "2012-01-01", _str(args.get("date_to"), 10) or "2999-12-31"
    which = args.get("vote") if args.get("vote") in ("no", "abstain", "yes") else "no"
    tally = db.execute("""SELECT SUM(vote='yes') yes, SUM(vote='no') no, SUM(vote='abstain') abstain, COUNT(*) total
                          FROM councilor_vote_records WHERE councilor_id = ? AND meeting_date BETWEEN ? AND ?""",
                       (c["id"], dfrom, dto)).fetchone()
    limit = max(1, min(int(args.get("limit") or 50), 300))
    acts = db.execute("""SELECT ca.id, ca.meeting_id, ca.meeting_date, ca.item_number, ca.sub_item, ca.outcome,
                                ca.description, ca.dissenting_votes
                         FROM councilor_vote_records v JOIN council_actions ca ON ca.id = v.action_id
                         WHERE v.councilor_id = ? AND v.vote = ? AND v.meeting_date BETWEEN ? AND ?
                         ORDER BY v.meeting_date DESC LIMIT ?""", (c["id"], which, dfrom, dto, limit)).fetchall()
    out = []
    for a in acts:
        item = db.execute("""SELECT id, vendor, department, amount, item_number, sub_item, description FROM agenda_items
                             WHERE meeting_id = ? AND ltrim(item_number,'0') = ltrim(?,'0')
                             AND COALESCE(sub_item,'') = COALESCE(?,'')""",
                          (a["meeting_id"], a["item_number"], a["sub_item"])).fetchall()
        it = item[0] if item else None
        if len(item) > 1:
            best = max(item, key=lambda r: A._match_sim(r["description"], a["description"]) or 0)
            it = best
        out.append({"meeting_date": a["meeting_date"], "item_number": A._num(a["item_number"]),
                    "sub_item": a["sub_item"], "outcome": A._outcome(a),
                    "others_voting_no": [n for n in A.normalize_dissent_names(a["dissenting_votes"])
                                         if n.lower() != c["name"].split(" ", 1)[-1].lower()],
                    "vendor": it["vendor"] if it else None,
                    "department": A.dept_filter(it["department"]) if it and it["department"] else None,
                    "amount": it["amount"] if it else None,
                    "description": ((it["description"] if it else None) or a["description"] or "")[:400],
                    "url": f"{A.SITE_URL}/item/{it['id']}" if it else None})
    db.close()
    return {"councilor": dict(c), "date_from": dfrom, "date_to": dto, "tally": dict(tally),
            f"{which}_votes_shown": len(out), "votes": out}


def t_split_votes(args):
    A = _A()
    db = A.get_db()
    dfrom, dto = _str(args.get("date_from"), 10) or "2025-01-01", _str(args.get("date_to"), 10) or "2999-12-31"
    limit = max(1, min(int(args.get("limit") or 50), 300))
    mids = db.execute("""SELECT DISTINCT meeting_id FROM council_actions WHERE action_type = 'vote'
                         AND meeting_date BETWEEN ? AND ?
                         AND COALESCE(dissenting_votes,'') || COALESCE(abstaining,'') <> ''
                         ORDER BY meeting_date DESC""", (dfrom, dto)).fetchall()
    recs = [r for (mid,) in mids for r in A.meeting_vote_records(db, mid, only_voted=True, desc_chars=300)
            if r["voted_no"] or r["abstained"]]
    db.close()
    who = _str(args.get("councilor"), 60).lower()
    if who:
        recs = [r for r in recs if any(who in n.lower() for n in r["voted_no"] + r["abstained"])]
    for r in recs:
        r.pop("votes", None)
    return {"date_from": dfrom, "date_to": dto, "total": len(recs), "showing": min(limit, len(recs)),
            "items": recs[:limit]}


def t_vendor_history(args):
    A = _A()
    name = _str(args.get("vendor"), 120)
    if len(name) < 3:
        raise ValueError("Give at least 3 characters of the vendor name.")
    db = A.get_db()
    names = db.execute("""SELECT vendor, COUNT(*) n, SUM(amount) amt FROM agenda_items WHERE vendor LIKE ?
                          GROUP BY vendor ORDER BY n DESC LIMIT 15""", (f"%{name}%",)).fetchall()
    years = db.execute("""SELECT substr(m.meeting_date,1,4) y, COUNT(*) n, SUM(ai.amount) amt
                          FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id WHERE ai.vendor LIKE ?
                          GROUP BY y ORDER BY y DESC""", (f"%{name}%",)).fetchall()
    depts = db.execute("""SELECT department, COUNT(*) n FROM agenda_items WHERE vendor LIKE ?
                          GROUP BY department ORDER BY n DESC LIMIT 10""", (f"%{name}%",)).fetchall()
    rows = db.execute(f"""SELECT {A._ITEM_COLS} FROM agenda_items ai JOIN meetings m ON m.id = ai.meeting_id
                          WHERE ai.vendor LIKE ? ORDER BY m.meeting_date DESC LIMIT ?""",
                      (f"%{name}%", max(1, min(int(args.get("limit") or 30), 100)))).fetchall()
    recs = A.vote_records_for_items(db, rows, desc_chars=300)
    db.close()
    for r in recs:
        r.pop("votes", None)
    return {"vendor_names_matched": [dict(r) for r in names],
            "by_year": [dict(r) for r in years], "departments": [dict(department=A.dept_filter(r["department"]) if r["department"] else None, items=r["n"]) for r in depts],
            "note": "Amounts double-count amended contracts. Items with no parsed vendor are missed; also try search_items with query=.",
            "recent_items": recs}


def _authorizer(action, arg1, arg2, dbname, source):
    if action == sqlite3.SQLITE_READ:
        return sqlite3.SQLITE_DENY if (arg1 or "").lower() in PRIVATE_TABLES else sqlite3.SQLITE_OK
    if action in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_FUNCTION, getattr(sqlite3, "SQLITE_RECURSIVE", 33)):
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def t_query_sql(args):
    A = _A()
    sql = (args.get("sql") or "").strip().rstrip(";")
    if not re.match(r"(?is)^\s*(select|with)\b", sql) or ";" in sql:
        raise ValueError("One SELECT (or WITH ... SELECT) statement only.")
    conn = sqlite3.connect(f"file:{A.DB_PATH}?mode=ro", uri=True, timeout=10)
    conn.row_factory = sqlite3.Row
    deadline = time.monotonic() + 8
    conn.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 20000)
    conn.set_authorizer(_authorizer)
    try:
        cur = conn.execute(sql)
        cols = [d[0] for d in cur.description or []]
        rows = cur.fetchmany(501)
    except sqlite3.Error as e:
        msg = str(e)
        if "interrupted" in msg:
            msg = "Query took longer than 8 seconds; add filters or a LIMIT."
        elif "not authorized" in msg or "prohibited" in msg:
            msg = "Not allowed: read-only SELECTs on the public tables only."
        raise ValueError(msg)
    finally:
        conn.close()
    return {"columns": cols, "row_count": min(len(rows), 500), "truncated": len(rows) > 500,
            "rows": [list(r) for r in rows[:500]]}


def _obj(props, required=()):
    return {"type": "object", "properties": props, "required": list(required), "additionalProperties": False}


S, I, N, B = {"type": "string"}, {"type": "integer"}, {"type": "number"}, {"type": "boolean"}
DATE = {"type": "string", "description": "YYYY-MM-DD"}
RO = {"readOnlyHint": True, "openWorldHint": False}

TOOLS = [
    ("search_items", t_search_items,
     "Search agenda items by words in the description, vendor, department, type, dollar range and date range. "
     "Returns newest first with outcome and who voted no.",
     _obj({"query": dict(S, description="Words in the item description, e.g. 'sole source'"),
           "vendor": dict(S, description="Vendor name contains"), "department": dict(S, description="Department contains"),
           "item_type": dict(S, description="contract, amendment, grant, nomination, lease, transfer, ..."),
           "min_amount": N, "max_amount": N, "date_from": DATE, "date_to": DATE,
           "limit": dict(I, description="Default 25, max 100")})),
    ("get_item", t_get_item,
     "One agenda item with full description, funding, source document link, outcome and each councilor's vote. "
     "Look up by item_id, or by meeting_date + item_number (+ sub_item).",
     _obj({"item_id": I, "meeting_date": DATE, "item_number": S, "sub_item": dict(S, description="Letter, e.g. A")})),
    ("get_meeting", t_get_meeting,
     "Every item on one meeting's agenda with outcomes and dissents. split_votes_only=true keeps only non-unanimous items.",
     _obj({"meeting_date": DATE, "split_votes_only": B}, ["meeting_date"])),
    ("list_meetings", t_list_meetings, "Meetings in a date range with item counts and totals (max 200).",
     _obj({"date_from": DATE, "date_to": DATE})),
    ("list_councilors", t_list_councilors,
     "Councilors with district, party, term dates and lifetime yes/no/abstain counts.",
     _obj({"include_former": dict(B, description="Include past councilors since 2012")})),
    ("councilor_votes", t_councilor_votes,
     "A councilor's vote tally in a date range and the items they voted no on (or abstain/yes), with vendor and amount.",
     _obj({"name": dict(S, description="Councilor name or surname"), "date_from": DATE, "date_to": DATE,
           "vote": {"type": "string", "enum": ["no", "abstain", "yes"]}, "limit": dict(I, description="Default 50, max 300")},
          ["name"])),
    ("split_votes", t_split_votes,
     "Non-unanimous votes (any no or abstain) in a date range, optionally only those a given councilor dissented on. "
     "Defaults to the current term (2025 on).",
     _obj({"date_from": DATE, "date_to": DATE, "councilor": S, "limit": I})),
    ("vendor_history", t_vendor_history,
     "A vendor's items over time: name variants, count and dollars by year, departments, recent items with outcomes.",
     _obj({"vendor": S, "limit": I}, ["vendor"])),
    ("query_sql", t_query_sql,
     "Run one read-only SQLite SELECT for counts and comparisons the other tools can't do. Max 500 rows, 8 seconds.\n"
     + SCHEMA_DOC, _obj({"sql": S}, ["sql"])),
]
TOOL_FN = {name: fn for name, fn, _, _ in TOOLS}


def _tool_list():
    return [{"name": n, "description": d, "inputSchema": s, "annotations": RO} for n, _, d, s in TOOLS]


def _handle(msg):
    """Return a JSON-RPC response dict, or None for notifications."""
    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or "method" not in msg:
        return {"jsonrpc": "2.0", "id": msg.get("id") if isinstance(msg, dict) else None,
                "error": {"code": -32600, "message": "Invalid request"}}
    mid, method, params = msg.get("id"), msg["method"], msg.get("params") or {}
    if "id" not in msg:
        return None

    def ok(result):
        return {"jsonrpc": "2.0", "id": mid, "result": result}

    if method == "initialize":
        want = params.get("protocolVersion")
        return ok({"protocolVersion": want if want in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0],
                   "capabilities": {"tools": {"listChanged": False}},
                   "serverInfo": SERVER_INFO, "instructions": INSTRUCTIONS})
    if method == "ping":
        return ok({})
    if method == "tools/list":
        return ok({"tools": _tool_list()})
    if method in ("resources/list", "prompts/list"):
        return ok({method.split("/")[0]: []})
    if method == "tools/call":
        fn = TOOL_FN.get(params.get("name"))
        if not fn:
            return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32602, "message": f"Unknown tool {params.get('name')}"}}
        try:
            data = fn(params.get("arguments") or {})
            return ok({"content": [{"type": "text", "text": json.dumps(data, default=str)}],
                       "structuredContent": data if isinstance(data, dict) else {"result": data}, "isError": False})
        except (ValueError, TypeError) as e:
            return ok({"content": [{"type": "text", "text": str(e)}], "isError": True})
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"Method not found: {method}"}}


@bp.route("/mcp", methods=["POST"])
def mcp_post():
    try:
        body = json.loads(request.get_data(as_text=True) or "null")
    except ValueError:
        return jsonify({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}), 400
    if isinstance(body, list):
        out = [r for r in (_handle(m) for m in body) if r is not None]
        return (jsonify(out), 200) if out else Response(status=202)
    r = _handle(body)
    return (jsonify(r), 200) if r is not None else Response(status=202)


@bp.route("/mcp", methods=["GET", "DELETE"])
def mcp_other():
    # No server-initiated stream and no sessions to end.
    return Response("Use POST. This is an MCP endpoint: add https://executivecouncilnh.com/mcp as a custom connector in Claude.\n",
                    status=405, headers={"Allow": "POST"}, mimetype="text/plain")
