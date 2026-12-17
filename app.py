"""Log ingestion service: load pipe-delimited log files into SQLite and serve a summary API."""
import argparse
import glob
import logging
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from flask import Flask, jsonify

logger = logging.getLogger('log_ingest')

MAX_WORKERS = 5
DB_TIMEOUT_SECONDS = 30
VALID_STATUSES = frozenset({'INFO', 'ERROR', 'TIMEOUT'})


def connect(db):
    """Open a new connection. sqlite3 connections must not be shared across threads."""
    return sqlite3.connect(db, timeout=DB_TIMEOUT_SECONDS)


SCHEMA = """
CREATE TABLE IF NOT EXISTS records (
    id      TEXT PRIMARY KEY NOT NULL,
    status  TEXT NOT NULL CHECK (status IN ('INFO', 'ERROR', 'TIMEOUT')),
    message TEXT NOT NULL
)
"""


def _has_primary_key(conn):
    columns = conn.execute('PRAGMA table_info(records)').fetchall()
    return any(name == 'id' and pk for _cid, name, _type, _notnull, _default, pk in columns)


def init_db(db):
    """Create the schema, upgrading a table created by the original starter (which had no key)."""
    # `with conn` only commits/rolls back; `closing` actually releases the connection.
    with closing(connect(db)) as conn:
        # WAL lets the API read while an ingest is writing. Must run outside a transaction.
        conn.execute('PRAGMA journal_mode=WAL')
        with conn:
            table_exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'records'").fetchone()
            if table_exists and not _has_primary_key(conn):
                logger.warning('Upgrading legacy records table in %s (adding primary key on id)', db)
                conn.execute('ALTER TABLE records RENAME TO records_legacy')
                conn.execute(SCHEMA)
                # OR IGNORE drops duplicate and invalid legacy rows (PK, NOT NULL and CHECK violations).
                conn.execute("""
                    INSERT OR IGNORE INTO records (id, status, message)
                    SELECT trim(id), trim(status), trim(message) FROM records_legacy
                    WHERE trim(id) <> '' AND trim(message) <> ''
                """)
                conn.execute('DROP TABLE records_legacy')
            else:
                conn.execute(SCHEMA)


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


@dataclass
class FileResult:
    path: str
    inserted: int = 0
    duplicates: int = 0
    malformed: int = 0
    error: Optional[str] = None

    @property
    def ok(self):
        return self.error is None


def process_file(path, db):
    """Ingest one file using its own connection. Never raises: failures are logged and returned.

    Each file is written in a single transaction, so a file is stored completely or not at all.
    """
    result = FileResult(str(path))
    try:
        # Parse first (concurrently, outside any lock), then write in one short transaction.
        records, result.malformed = read_records(path)
        with closing(connect(db)) as conn, conn:
            # The primary key makes INSERT OR IGNORE atomic deduplication: safe across threads,
            # processes and reruns against the same database.
            cursor = conn.executemany(
                'INSERT OR IGNORE INTO records (id, status, message) VALUES (?, ?, ?)', records)
            result.inserted = max(cursor.rowcount, 0)
            result.duplicates = len(records) - result.inserted
    except (OSError, UnicodeDecodeError, sqlite3.Error) as exc:
        result.inserted = result.duplicates = 0
        result.error = f'{type(exc).__name__}: {exc}'
        logger.error('Failed to process %s: %s', path, result.error)
    return result


def ingest(paths, db, max_workers=MAX_WORKERS):
    """Ingest files concurrently (at most MAX_WORKERS threads). Returns FileResults in input order."""
    init_db(db)
    paths = [str(p) for p in paths]
    results = {}
    with ThreadPoolExecutor(max_workers=max(1, min(max_workers, MAX_WORKERS))) as pool:
        # Submit everything first so files run concurrently; one failure cannot stop the others.
        futures = {pool.submit(process_file, path, db): path for path in paths}
        for future in as_completed(futures):
            path = futures[future]
            try:
                results[path] = future.result()
            except Exception as exc:  # defensive: process_file is not expected to raise
                logger.exception('Unexpected error processing %s', path)
                results[path] = FileResult(path, error=f'{type(exc).__name__}: {exc}')
    return [results[path] for path in paths]


SUMMARY_SQL = """
SELECT COUNT(*),
       COALESCE(SUM(status = 'INFO'), 0),
       COALESCE(SUM(status = 'ERROR'), 0),
       COALESCE(SUM(status = 'TIMEOUT'), 0)
FROM records
"""


def get_summary(db):
    """Counts of unique stored records. Uses a fresh connection, so it is safe per request thread."""
    with closing(connect(db)) as conn:
        conn.execute('PRAGMA query_only = ON')
        total, info, errors, timeouts = conn.execute(SUMMARY_SQL).fetchone()
    return {'total': int(total), 'info': int(info), 'errors': int(errors), 'timeouts': int(timeouts)}


def create_app(db):
    app = Flask(__name__)
    app.config['DB_PATH'] = str(db)

    @app.get('/summary')
    def summary():
        try:
            return jsonify(get_summary(app.config['DB_PATH']))
        except sqlite3.Error as exc:
            logger.error('Summary query failed for %s: %s', app.config['DB_PATH'], exc)
            return jsonify(error='database unavailable'), 503

    return app


def expand_paths(args):
    """Expand directories (*.log inside) and glob patterns, which Windows shells do not expand.

    Plain paths are passed through even if missing, so they are reported as failures.
    Duplicates are removed, preserving order.
    """
    paths = []
    for arg in args:
        if Path(arg).is_dir():
            matches = sorted(str(f) for f in Path(arg).glob('*.log'))
            if not matches:
                logger.warning('No *.log files in directory %s', arg)
            paths.extend(matches)
        elif glob.has_magic(arg):
            matches = sorted(glob.glob(arg))
            if not matches:
                logger.warning('Pattern %s matched no files', arg)
            paths.extend(matches)
        else:
            paths.append(arg)
    return list(dict.fromkeys(paths))


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s [%(threadName)s] %(message)s')
    parser = argparse.ArgumentParser(description='Ingest pipe-delimited log files into SQLite and serve a summary.')
    parser.add_argument('command', choices=['ingest', 'serve'])
    parser.add_argument('--db', default='results.db', help='SQLite database path (default: results.db)')
    parser.add_argument('--host', default='127.0.0.1', help='serve: bind address (default: 127.0.0.1)')
    parser.add_argument('--port', type=int, default=8000, help='serve: port (default: 8000)')
    parser.add_argument('paths', nargs='*', help='ingest: files, directories or glob patterns (default: logs)')
    args = parser.parse_intermixed_args(argv)

    if args.command == 'serve':
        init_db(args.db)
        create_app(args.db).run(host=args.host, port=args.port)
        return 0

    paths = expand_paths(args.paths or ['logs'])
    if not paths:
        logger.error('No log files to ingest')
        return 1
    results = ingest(paths, args.db)
    failed = [r for r in results if not r.ok]
    logger.info('Ingest complete: %d file(s), %d failed; %d inserted, %d duplicate(s) skipped, %d malformed skipped',
                len(results), len(failed), sum(r.inserted for r in results),
                sum(r.duplicates for r in results), sum(r.malformed for r in results))
    for r in failed:
        logger.error('  failed: %s (%s)', r.path, r.error)
    # Non-zero exit when any file failed, so scripts/CI notice partial ingestion.
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
