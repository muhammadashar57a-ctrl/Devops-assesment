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


def connect(db):
    """Open a new connection. sqlite3 connections must not be shared across threads."""
    return sqlite3.connect(db, timeout=DB_TIMEOUT_SECONDS)


def init_db(db):
    # `with conn` only commits/rolls back; `closing` actually releases the connection.
    with closing(connect(db)) as conn, conn:
        conn.execute('CREATE TABLE IF NOT EXISTS records (id TEXT, status TEXT, message TEXT)')


def parse_line(line):
    record_id, status, message = line.strip().split('|')
    return record_id, status, message


def process_file(path, db):
    """Ingest one file using its own connection. Never raises: failures are logged and returned."""
    try:
        with closing(connect(db)) as conn, conn:
            with open(path, encoding='utf-8') as file:
                for line in file:
                    record = parse_line(line)
                    conn.execute('INSERT INTO records VALUES (?, ?, ?)', record)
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
