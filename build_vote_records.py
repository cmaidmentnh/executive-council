#!/usr/bin/env python3
"""
Build councilor_vote_records (one row per councilor per recorded vote) from
council_actions, which parse_minutes.py fills from the Minutes PDFs.

Rule (matches the rows built for 2012 through 2026-02-11):
  - only action_type = 'vote' with outcome approved / denied / tabled / withdrawn
  - every councilor seated on the meeting date gets a row
  - 'no' if their surname is in dissenting_votes, 'abstain' if in abstaining,
    otherwise 'yes'; dissenting_votes = 'ALL' means every councilor voted no

Each meeting also gets votes_hash (a fingerprint of its outcomes and votes) and
votes_updated_at (UTC, ISO 8601), which moves only when the fingerprint changes.
/api/votes?changed_since= reads votes_updated_at.

Usage:
  python3 build_vote_records.py --from 2026-02-12        # rebuild those meetings
  python3 build_vote_records.py --check 2026-01-28       # compare against existing rows, write nothing
"""
import hashlib
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

DB_PATH = Path(__file__).parent / "executive_council.db"
OUTCOMES = ("approved", "denied", "tabled", "withdrawn")


def ensure_vote_columns(conn):
    """Add meetings.votes_hash / votes_updated_at if missing (safe to call on every start)."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(meetings)")}
    for col in ("votes_hash", "votes_updated_at"):
        if col not in cols:
            conn.execute(f"ALTER TABLE meetings ADD COLUMN {col} TEXT")
    conn.commit()


def meeting_fingerprint(c, meeting_id):
    """Hash of everything /api/votes returns for a meeting's votes, independent of row ids."""
    c.execute("""SELECT item_number, COALESCE(sub_item,''), outcome, COALESCE(description,''),
                        COALESCE(dissenting_votes,''), COALESCE(abstaining,'')
                 FROM council_actions WHERE meeting_id = ? AND action_type = 'vote'""", (meeting_id,))
    acts = sorted(map(repr, c.fetchall()))
    c.execute("""SELECT item_number, councilor_id, vote FROM councilor_vote_records WHERE meeting_id = ?""",
              (meeting_id,))
    votes = sorted(map(repr, c.fetchall()))
    return hashlib.sha1("\n".join(acts + ["--"] + votes).encode()).hexdigest()


def stamp_meeting(c, meeting_id, now=None):
    """Update votes_hash; move votes_updated_at only if the hash changed. Returns True if changed."""
    h = meeting_fingerprint(c, meeting_id)
    c.execute("SELECT votes_hash FROM meetings WHERE id = ?", (meeting_id,))
    if c.fetchone()[0] == h:
        return False
    now = now or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    c.execute("UPDATE meetings SET votes_hash = ?, votes_updated_at = ? WHERE id = ?", (h, now, meeting_id))
    return True


def surnames(field):
    if not field:
        return set()
    return {p.strip().split()[-1].lower() for p in field.replace(" and ", ",").split(",") if p.strip()}


def seated(c, date):
    c.execute("""SELECT id, name, district FROM councilors
                 WHERE start_date <= ? AND (end_date IS NULL OR end_date > ?)
                 ORDER BY district""", (date, date))
    return c.fetchall()


def build_for_meeting(c, meeting_id, date):
    council = seated(c, date)
    c.execute(f"""SELECT id, item_number, dissenting_votes, abstaining FROM council_actions
                  WHERE meeting_id = ? AND action_type = 'vote'
                  AND outcome IN ({','.join('?' * len(OUTCOMES))})""", (meeting_id, *OUTCOMES))
    rows = []
    for action_id, item, dissent, abstain in c.fetchall():
        no, ab = surnames(dissent), surnames(abstain)
        for cid, name, district in council:
            last = name.split()[-1].lower()
            vote = "no" if last in no or "all" in no else "abstain" if last in ab else "yes"
            rows.append((action_id, meeting_id, date, item, cid, name, district, vote))
    return rows, len(council)


def main():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    ensure_vote_columns(conn)
    c = conn.cursor()
    mode, arg = sys.argv[1], sys.argv[2]

    if mode == "--stamp-all":
        # one-time backfill: every meeting with recorded votes gets the given timestamp
        c.execute("SELECT DISTINCT meeting_id FROM councilor_vote_records")
        n = sum(stamp_meeting(c, mid, arg) for (mid,) in c.fetchall())
        conn.commit()
        print(f"stamped {n} meetings at {arg}")
        return

    if mode == "--check":
        c.execute("SELECT id FROM meetings WHERE meeting_date = ?", (arg,))
        mid = c.fetchone()[0]
        rows, _ = build_for_meeting(c, mid, arg)
        built = {(r[0], r[4], r[7]) for r in rows}
        c.execute("SELECT action_id, councilor_id, vote FROM councilor_vote_records WHERE meeting_id = ?", (mid,))
        have = set(c.fetchall())
        print(f"{arg}: built {len(built)}, existing {len(have)}, "
              f"only built {len(built - have)}, only existing {len(have - built)}")
        return

    c.execute("""SELECT DISTINCT m.id, m.meeting_date FROM meetings m
                 JOIN council_actions ca ON ca.meeting_id = m.id
                 WHERE m.meeting_date >= ? ORDER BY m.meeting_date""", (arg,))
    for mid, date in c.fetchall():
        rows, seats = build_for_meeting(c, mid, date)
        if seats != 5:
            print(f"  {date}: {seats} councilors seated, check the councilors table")
        c.execute("DELETE FROM councilor_vote_records WHERE meeting_id = ?", (mid,))
        c.executemany("""INSERT INTO councilor_vote_records
            (action_id, meeting_id, meeting_date, item_number, councilor_id, councilor_name, district, vote)
            VALUES (?,?,?,?,?,?,?,?)""", rows)
        changed = stamp_meeting(c, mid)
        print(f"  {date}: {len(rows)} vote records{' (changed)' if changed else ''}")
    conn.commit()
    conn.close()


if __name__ == "__main__":
    main()
