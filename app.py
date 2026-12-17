"""Recruitment starter: intentional defects; synthetic data only."""
import argparse
import glob
import logging
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from flask import Flask, jsonify

logging.basicConfig(level=logging.INFO)


def init_db(db):
    with sqlite3.connect(db) as conn:
        conn.execute('CREATE TABLE IF NOT EXISTS records (id TEXT, status TEXT, message TEXT)')


def parse_line(line):
    record_id, status, message = line.strip().split('|')
    return record_id, status, message


def process_file(path, conn):
    with open(path, encoding='utf-8') as file:
        for line in file:
            record = parse_line(line)
            conn.execute('INSERT INTO records VALUES (?, ?, ?)', record)
    conn.commit()


def ingest(paths, db):
    init_db(db)
    with sqlite3.connect(db) as conn:
        with ThreadPoolExecutor(max_workers=5) as pool:
            for path in paths:
                pool.submit(process_file, path, conn).result()


def create_app(db):
    app = Flask(__name__)

    @app.get('/summary')
    def summary():
        return jsonify(total=0, info=0, errors=0, timeouts=0)  # TODO

    return app


def main():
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
