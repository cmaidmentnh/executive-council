#!/usr/bin/env python3
"""
Build councilor_vote_records (one row per councilor per recorded vote) from
council_actions, which parse_minutes.py fills from the Minutes PDFs.

Rule (matches the rows built for 2012 through 2026-02-11):
  - only action_type = 'vote' with outcome approved / denied / tabled / withdrawn
  - every councilor seated on the meeting date gets a row
  - 'no' if their surname is in dissenting_votes, 'abstain' if in abstaining,
    otherwise 'yes'; dissenting_votes = 'ALL' means every councilor voted no

Usage:
  python3 build_vote_records.py --from 2026-02-12        # rebuild those meetings
  python3 build_vote_records.py --check 2026-01-28       # compare against existing rows, write nothing
"""
import sqlite3
import sys
from pathlib import Path

DB_PATH = Path(__file__).parent / "executive_council.db"
OUTCOMES = ("approved", "denied", "tabled", "withdrawn")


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
    c = conn.cursor()
    mode, arg = sys.argv[1], sys.argv[2]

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
        print(f"  {date}: {len(rows)} vote records")
    conn.commit()
    conn.close()


if __name__ == "__main__":
    main()
