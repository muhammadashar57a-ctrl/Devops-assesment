"""Log ingestion service: load pipe-delimited log files into SQLite and serve a summary API."""
import argparse
import glob
import logging
import sqlite3
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from pathlib import Path

from flask import Flask, jsonify

logger = logging.getLogger('log_ingest')

MAX_WORKERS = 5
DB_TIMEOUT_SECONDS = 30
VALID_STATUSES = frozenset({'INFO', 'ERROR', 'TIMEOUT'})


def connect(db):
    """Open a new connection. sqlite3 connections must not be shared across threads."""
    return sqlite3.connect(db, timeout=DB_TIMEOUT_SECONDS)


def init_db(db):
    # `with conn` only commits/rolls back; `closing` actually releases the connection.
    with closing(connect(db)) as conn, conn:
        conn.execute('CREATE TABLE IF NOT EXISTS records (id TEXT, status TEXT, message TEXT)')


class MalformedRecord(ValueError):
    """A nonblank line that is not a valid `ID | STATUS | MESSAGE` record."""


def parse_line(line):
    """Parse one line into (id, status, message).

    Returns None for blank lines and raises MalformedRecord for anything invalid.
    A record must have exactly three `|`-separated fields (a `|` inside the
    message is therefore rejected); whitespace around each field is trimmed.
    """
    stripped = line.strip()
    if not stripped:
        return None
    parts = [part.strip() for part in stripped.split('|')]
    if len(parts) != 3:
        raise MalformedRecord(f'expected 3 fields, got {len(parts)}')
    record_id, status, message = parts
    if not record_id:
        raise MalformedRecord('empty ID')
    if status not in VALID_STATUSES:
        raise MalformedRecord(f'invalid status {status!r}')
    if not message:
        raise MalformedRecord('empty message')
    return record_id, status, message


def read_records(path):
    """Parse a whole file, logging and skipping malformed lines. Returns (records, malformed_count)."""
    records, malformed = [], 0
    # utf-8-sig tolerates a BOM written by Windows editors.
    with open(path, encoding='utf-8-sig') as file:
        for lineno, line in enumerate(file, start=1):
            try:
                record = parse_line(line)
            except MalformedRecord as exc:
                malformed += 1
                logger.warning('%s:%d: skipping malformed record (%s): %r', path, lineno, exc, line.rstrip('\r\n'))
                continue
            if record is not None:
                records.append(record)
    return records, malformed


def process_file(path, db):
    """Ingest one file using its own connection. Never raises: failures are logged and returned."""
    try:
        # Parse first (concurrently, outside any lock), then write in one short transaction.
        records, _malformed = read_records(path)
        with closing(connect(db)) as conn, conn:
            conn.executemany('INSERT INTO records VALUES (?, ?, ?)', records)
        return True
    except (OSError, UnicodeDecodeError, sqlite3.Error) as exc:
        logger.error('Failed to process %s: %s', path, exc)
        return False


def ingest(paths, db):
    init_db(db)
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        # Submit everything first so files run concurrently; one failure cannot stop the others.
        futures = {pool.submit(process_file, path, db): path for path in paths}
        results = {}
        for future in as_completed(futures):
            path = futures[future]
            try:
                results[path] = future.result()
            except Exception:  # defensive: process_file is not expected to raise
                logger.exception('Unexpected error processing %s', path)
                results[path] = False
    return results


def create_app(db):
    app = Flask(__name__)

    @app.get('/summary')
    def summary():
        return jsonify(total=0, info=0, errors=0, timeouts=0)  # TODO

    return app


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s [%(threadName)s] %(message)s')
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['ingest', 'serve'])
    parser.add_argument('--db', default='results.db')
    parser.add_argument('paths', nargs='*')
    args = parser.parse_intermixed_args()
    if args.command == 'ingest':
        paths = []
        for p in args.paths or ['logs']:
            if Path(p).is_dir():
                paths.extend(sorted(str(f) for f in Path(p).glob('*.log')))
            elif glob.has_magic(p):
                paths.extend(sorted(glob.glob(p)))
            else:
                paths.append(p)
        ingest(paths, args.db)
    else:
        init_db(args.db)
        create_app(args.db).run(host='127.0.0.1', port=8000)


if __name__ == '__main__':
    main()
