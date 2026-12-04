#!/usr/bin/env python3
"""
Write public/executive_council_public.db.gz: the full database minus the tables that hold
subscriber data (users, notification_log). Served at /download/executive_council.db.gz and
rebuilt after each scraper run.

  python3 export_public_db.py
"""
import gzip
import os
import shutil
import sqlite3
from pathlib import Path

HERE = Path(__file__).parent
SRC = HERE / "executive_council.db"
OUT_DIR = HERE / "public"
OUT = OUT_DIR / "executive_council_public.db.gz"
PRIVATE_TABLES = ("users", "notification_log")


def main():
    OUT_DIR.mkdir(exist_ok=True)
    tmp = OUT_DIR / "export.tmp.db"
    if tmp.exists():
        tmp.unlink()
    src = sqlite3.connect(SRC, timeout=60)
    dst = sqlite3.connect(tmp)
    src.backup(dst)  # consistent snapshot even while the site is reading
    src.close()
    for t in PRIVATE_TABLES:
        dst.execute(f"DROP TABLE IF EXISTS {t}")
    for t in ("item_downloads", "meeting_downloads"):  # local disk paths, not public data
        dst.execute(f"UPDATE {t} SET file_path = NULL")
    dst.commit()
    left = {r[0] for r in dst.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert not left & set(PRIVATE_TABLES), "private table survived"
    dst.execute("VACUUM")
    dst.close()
    gz_tmp = OUT.with_suffix(".tmp")
    with open(tmp, "rb") as f, gzip.open(gz_tmp, "wb", compresslevel=6) as g:
        shutil.copyfileobj(f, g, 1 << 20)
    os.replace(gz_tmp, OUT)
    tmp.unlink()
    print(f"{OUT} {OUT.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
