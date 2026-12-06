"""api-collector: paginated API collection with retries, backoff, checkpoint and SQLite/CSV output."""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
import time

import requests

RETRY_STATUS = {429, 500, 502, 503, 504}


def collect(session, url, params=None, page_param="_page", limit_param="_limit",
            page_size=50, max_pages=50, retries=3, backoff=0.5,
            sleep=time.sleep, start_page=1, logger=None):
    """Walk a paginated endpoint and return (records, pages_done, last_page)."""
    log = logger or (lambda message: None)
    records, page = [], start_page
    pages_done = 0

    while page <= max_pages:
        query = dict(params or {})
        query[page_param] = page
        query[limit_param] = page_size
        payload = _get_with_retries(session, url, query, retries, backoff, sleep, log)
        if payload is None:
            log("giving up on page %d" % page)
            break

        batch = payload if isinstance(payload, list) else payload.get("data", [])
        if not isinstance(batch, list):
            log("unexpected payload shape on page %d" % page)
            break

        records.extend(batch)
        pages_done += 1
        log("page %d -> %d records (total %d)" % (page, len(batch), len(records)))

        if len(batch) < page_size:
            break
        page += 1

    return records, pages_done, page


def _get_with_retries(session, url, query, retries, backoff, sleep, log):
    attempt = 0
    while attempt <= retries:
        try:
            response = session.get(url, params=query, timeout=30)
        except requests.RequestException as error:
            attempt += 1
            log("network error (%s), attempt %d" % (error, attempt))
            sleep(backoff * (2 ** (attempt - 1)))
            continue

        if response.status_code in RETRY_STATUS:
            wait = _retry_after(response, backoff, attempt)
            attempt += 1
            if attempt > retries:
                log("status %d after %d attempts, giving up" % (response.status_code, attempt))
                return None
            log("status %d, waiting %.1fs before retry" % (response.status_code, wait))
            sleep(wait)
            continue

        if response.status_code >= 400:
            log("status %d is not retryable" % response.status_code)
            return None

        try:
            return response.json()
        except ValueError:
            log("response was not valid JSON")
            return None
    return None


def _retry_after(response, backoff, attempt):
    header = response.headers.get("Retry-After") if getattr(response, "headers", None) else None
    if header:
        try:
            return float(header)
        except (TypeError, ValueError):
            pass
    return backoff * (2 ** attempt)


def save_sqlite(path, records, table="records", checkpoint_url=None, last_page=None):
    connection = sqlite3.connect(path)
    try:
        cursor = connection.cursor()
        cursor.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)")
        if records:
            columns = []
            for record in records:
                for key in record:
                    if key not in columns:
                        columns.append(key)
            safe = [c.replace('"', "") for c in columns]
            cursor.execute('CREATE TABLE IF NOT EXISTS "%s" (%s)' % (
                table, ", ".join('"%s" TEXT' % c for c in safe)))
            placeholders = ", ".join("?" for _ in safe)
            columns_sql = ", ".join('"%s"' % c for c in safe)
            for record in records:
                values = []
                for column in safe:
                    value = record.get(column)
                    values.append(json.dumps(value) if isinstance(value, (dict, list)) else value)
                cursor.execute('INSERT INTO "%s" (%s) VALUES (%s)' % (
                    table, columns_sql, placeholders), values)
        if checkpoint_url is not None and last_page is not None:
            cursor.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
                           ("checkpoint:" + checkpoint_url, str(last_page)))
        connection.commit()
    finally:
        connection.close()


def read_checkpoint(path, url):
    try:
        connection = sqlite3.connect(path)
        row = connection.execute("SELECT value FROM meta WHERE key = ?",
                                 ("checkpoint:" + url,)).fetchone()
        connection.close()
        return int(row[0]) if row else None
    except (sqlite3.Error, TypeError, ValueError):
        return None


def save_csv(path, records):
    if not records:
        return
    columns = []
    for record in records:
        for key in record:
            if key not in columns:
                columns.append(key)
    with open(path, "w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for record in records:
            writer.writerow({k: json.dumps(v) if isinstance(v, (dict, list)) else v
                             for k, v in record.items()})


class DemoResponse:
    def __init__(self, status_code, payload, headers=None):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}

    def json(self):
        return self._payload


class DemoTally:
    """Offline stand-in for a paginated endpoint: 3 pages, then an empty page."""

    def __init__(self):
        self.calls = 0

    def get(self, url, params=None, timeout=None):
        self.calls += 1
        page = int((params or {}).get("_page", 1))
        size = int((params or {}).get("_limit", 50))
        total = 130
        start = (page - 1) * size
        chunk = list(range(start + 1, min(start + size, total) + 1))
        return DemoResponse(200, [{"id": n, "title": "record %d" % n} for n in chunk])


def main(argv=None):
    parser = argparse.ArgumentParser(description="Collect paginated API data into SQLite/CSV.")
    parser.add_argument("--url")
    parser.add_argument("--out-sqlite", default="collected.db")
    parser.add_argument("--out-csv", default=None)
    parser.add_argument("--page-param", default="_page")
    parser.add_argument("--limit-param", default="_limit")
    parser.add_argument("--page-size", type=int, default=50)
    parser.add_argument("--max-pages", type=int, default=50)
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--demo", action="store_true", help="run offline with a fake endpoint")
    args = parser.parse_args(argv)

    if args.demo:
        session, url = DemoTally(), "demo://records"
    elif args.url:
        session, url = requests.Session(), args.url
    else:
        parser.error("use --url or --demo")

    start_page = 1
    if args.resume and not args.demo:
        checkpoint = read_checkpoint(args.out_sqlite, url)
        if checkpoint:
            start_page = checkpoint + 1
            print("resuming from page %d" % start_page)

    records, pages, last_page = collect(
        session, url, page_param=args.page_param, limit_param=args.limit_param,
        page_size=args.page_size, max_pages=args.max_pages, retries=args.retries,
        start_page=start_page, logger=lambda message: print("  " + message))

    save_sqlite(args.out_sqlite, records, checkpoint_url=url, last_page=last_page - 1)
    if args.out_csv:
        save_csv(args.out_csv, records)
    print("%d records from %d pages -> %s" % (len(records), pages, args.out_sqlite))
    return 0


if __name__ == "__main__":
    sys.exit(main())
