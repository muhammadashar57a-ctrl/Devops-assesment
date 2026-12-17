"""Tests for the log ingestion service. Run with: python -m pytest"""
import sqlite3
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

import app

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_LOGS = sorted((REPO_ROOT / 'logs').glob('*.log'))


def write(path, text):
    path.write_text(text, encoding='utf-8')
    return path


def rows(db):
    with sqlite3.connect(db) as conn:
        return sorted(conn.execute('SELECT id, status, message FROM records').fetchall())


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / 'test.db')


# --- parsing -----------------------------------------------------------------

@pytest.mark.parametrize('line, expected', [
    ('001 | INFO | Hello', ('001', 'INFO', 'Hello')),
    ('  002|ERROR|  spaced message  \n', ('002', 'ERROR', 'spaced message')),
    ('003 | TIMEOUT | x\r\n', ('003', 'TIMEOUT', 'x')),
])
def test_parse_line_valid(line, expected):
    assert app.parse_line(line) == expected


@pytest.mark.parametrize('line', ['', '   ', '\n', '\t\r\n'])
def test_parse_line_blank_is_ignored(line):
    assert app.parse_line(line) is None


@pytest.mark.parametrize('line', [
    'BROKEN_RECORD',                 # no separators
    '001 | INFO',                    # too few fields
    '001 | INFO | a | b',            # too many fields
    ' | INFO | no id',               # empty id
    '001 | INFO |   ',               # empty message
    '001 |  | no status',            # empty status
    '999 | UNKNOWN | bad status',    # unknown status
    '001 | info | lowercase status', # statuses are case-sensitive
])
def test_parse_line_malformed(line):
    with pytest.raises(app.MalformedRecord):
        app.parse_line(line)


# --- ingestion ---------------------------------------------------------------

def test_malformed_records_are_skipped_and_logged_without_stopping_the_file(tmp_path, db, caplog):
    log = write(tmp_path / 'mixed.log', '\n'.join([
        '001 | INFO | first',
        'BROKEN_RECORD',
        '',
        '999 | UNKNOWN | bad status',
        ' | ERROR | missing id',
        '002 | ERROR | after the bad lines',
        '003 | TIMEOUT | last',
    ]))

    [result] = app.ingest([log], db)

    assert result.ok
    assert (result.inserted, result.malformed) == (3, 3)
    assert rows(db) == [('001', 'INFO', 'first'), ('002', 'ERROR', 'after the bad lines'),
                        ('003', 'TIMEOUT', 'last')]
    warnings = [r.getMessage() for r in caplog.records if r.levelname == 'WARNING']
    assert any('mixed.log:2' in w and 'BROKEN_RECORD' in w for w in warnings)
    assert any('mixed.log:4' in w and 'UNKNOWN' in w for w in warnings)


def test_missing_file_does_not_stop_other_files(tmp_path, db):
    first = write(tmp_path / 'a.log', '001 | INFO | a\n')
    second = write(tmp_path / 'b.log', '002 | ERROR | b\n')
    missing = tmp_path / 'does_not_exist.log'

    results = app.ingest([first, missing, second], db)

    assert [r.ok for r in results] == [True, False, True]
    assert 'FileNotFoundError' in results[1].error
    assert [r[0] for r in rows(db)] == ['001', '002']


def test_undecodable_file_fails_alone_and_writes_nothing_partial(tmp_path, db):
    good = write(tmp_path / 'good.log', '001 | INFO | ok\n')
    bad = tmp_path / 'bad.log'
    bad.write_bytes(b'002 | INFO | fine\n003 | INFO | \xff\xfe broken utf-8\n')

    good_result, bad_result = app.ingest([good, bad], db)

    assert good_result.ok
    assert not bad_result.ok and 'UnicodeDecodeError' in bad_result.error
    assert [r[0] for r in rows(db)] == ['001']


def test_rerun_and_restart_do_not_duplicate_and_data_persists(tmp_path, db):
    log = write(tmp_path / 'a.log', '001 | INFO | a\n002 | ERROR | b\n001 | INFO | a\n')

    [first] = app.ingest([log], db)
    assert (first.inserted, first.duplicates) == (2, 1)

    # A second, independent run against the same file simulates a program restart.
    [second] = app.ingest([log], db)
    assert (second.inserted, second.duplicates) == (0, 3)
    assert rows(db) == [('001', 'INFO', 'a'), ('002', 'ERROR', 'b')]


def test_concurrent_ingestion_of_repeated_ids_stores_each_id_once(tmp_path, db, monkeypatch):
    # 20 files that all contain the same 50 IDs, ingested through the thread pool.
    content = ''.join(f'{i:03} | INFO | message {i}\n' for i in range(50))
    paths = [write(tmp_path / f'dup_{n:02}.log', content) for n in range(20)]

    threads_used = set()
    active = 0
    peak = 0
    lock = threading.Lock()
    original = app.process_file

    def tracking_process_file(path, database):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
            threads_used.add(threading.get_ident())
        try:
            return original(path, database)
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(app, 'process_file', tracking_process_file)
    results = app.ingest(paths, db)

    assert all(r.ok for r in results)
    assert sum(r.inserted for r in results) == 50
    assert sum(r.duplicates for r in results) == 50 * 19
    assert len(rows(db)) == 50
    assert len(threads_used) <= app.MAX_WORKERS and peak <= app.MAX_WORKERS


def test_concurrent_processes_against_same_database(tmp_path, db):
    """Several separate program runs at once must still not duplicate rows."""
    log_dir = tmp_path / 'logs'
    log_dir.mkdir()
    for n in range(5):
        write(log_dir / f'f{n}.log', ''.join(f'{i:03} | ERROR | m{i}\n' for i in range(100)))

    cmd = [sys.executable, str(REPO_ROOT / 'app.py'), 'ingest', '--db', db, str(log_dir)]
    app.init_db(db)  # avoid racing on first-time schema creation (see README limitations)
    procs = [subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) for _ in range(4)]
    for proc in procs:
        _, stderr = proc.communicate(timeout=60)
        assert proc.returncode == 0, stderr.decode(errors='replace')

    assert len(rows(db)) == 100


def test_legacy_starter_table_is_upgraded(db):
    with sqlite3.connect(db) as conn:
        conn.execute('CREATE TABLE records (id TEXT, status TEXT, message TEXT)')
        conn.executemany('INSERT INTO records VALUES (?, ?, ?)', [
            ('001', ' INFO ', ' a '), ('001', 'INFO', 'a'), ('002', 'BOGUS', 'x'), ('', 'INFO', 'no id')])

    app.init_db(db)

    assert rows(db) == [('001', 'INFO', 'a')]
    with pytest.raises(sqlite3.IntegrityError):
        with sqlite3.connect(db) as conn:
            conn.execute("INSERT INTO records VALUES ('001', 'INFO', 'a')")


# --- API -----------------------------------------------------------------------

def test_summary_returns_zero_counts_for_empty_database(db):
    app.init_db(db)
    response = app.create_app(db).test_client().get('/summary')

    assert response.status_code == 200
    assert response.get_json() == {'total': 0, 'info': 0, 'errors': 0, 'timeouts': 0}


def test_summary_reads_the_chosen_database(tmp_path):
    db_a, db_b = str(tmp_path / 'a.db'), str(tmp_path / 'b.db')
    app.ingest([write(tmp_path / 'a.log', '1 | INFO | x\n2 | ERROR | y\n3 | TIMEOUT | z\n4 | INFO | w\n')], db_a)
    app.init_db(db_b)

    body_a = app.create_app(db_a).test_client().get('/summary').get_json()
    body_b = app.create_app(db_b).test_client().get('/summary').get_json()

    assert body_a == {'total': 4, 'info': 2, 'errors': 1, 'timeouts': 1}
    assert all(type(v) is int for v in body_a.values())
    assert body_b['total'] == 0


def test_summary_is_safe_under_concurrent_requests(db):
    app.ingest(SAMPLE_LOGS, db)
    client_app = app.create_app(db)

    def fetch(_):
        return client_app.test_client().get('/summary').get_json()

    with ThreadPoolExecutor(max_workers=8) as pool:
        bodies = list(pool.map(fetch, range(40)))
    assert all(b == bodies[0] for b in bodies)


# --- end to end with the supplied sample logs ----------------------------------

def test_sample_logs_end_to_end_including_rerun(db):
    assert len(SAMPLE_LOGS) == 10
    client = app.create_app(db).test_client()

    for _ in range(2):
        assert app.main(['ingest', '--db', db, str(REPO_ROOT / 'logs')]) == 0
        assert client.get('/summary').get_json() == {'total': 50, 'info': 30, 'errors': 10, 'timeouts': 10}


def test_cli_exits_non_zero_when_a_file_fails_but_still_ingests_others(tmp_path, db):
    good = write(tmp_path / 'good.log', '001 | INFO | ok\n')

    exit_code = app.main(['ingest', '--db', db, str(good), str(tmp_path / 'missing.log')])

    assert exit_code == 1
    assert [r[0] for r in rows(db)] == ['001']


def test_expand_paths_handles_directories_globs_and_duplicates(tmp_path):
    a = write(tmp_path / 'a.log', '')
    b = write(tmp_path / 'b.log', '')
    write(tmp_path / 'ignored.txt', '')

    expanded = app.expand_paths([str(tmp_path), str(tmp_path / '*.log'), str(tmp_path / 'missing.log')])

    assert expanded == [str(a), str(b), str(tmp_path / 'missing.log')]
