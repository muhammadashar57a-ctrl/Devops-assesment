# Log Processing Service

A small Python service that reads pipe-delimited log files, stores the valid records in SQLite and reports a summary over HTTP. This is my repaired and completed version of the starter application. The original brief is kept in [ASSIGNMENT.md](ASSIGNMENT.md).

## Running it

You need Python 3.10 or newer.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt
```

Ingest the logs, then start the API:

```bash
python app.py ingest --db results.db logs
python app.py serve --db results.db
```

Then open http://127.0.0.1:8000/summary. With the supplied logs it returns:

```json
{"errors": 10, "info": 30, "timeouts": 10, "total": 50}
```

Running `ingest` again gives the same numbers.

You can pass a directory (as above), individual files, or a glob such as `logs/*.log`. Globs are expanded by the app itself, so they also work in Windows shells.

To run the tests:

```bash
python -m pytest
```

### Command changes

The suggested commands work as before. I added a few things:

- `ingest` prints a one-line summary at the end: files processed, rows inserted, duplicates skipped and malformed lines skipped. It lists every file that failed and why.
- `ingest` exits with code 1 if any file failed, so a script can tell the run was incomplete. The other files are still processed.
- `serve` accepts `--host` and `--port`. The defaults are unchanged (`127.0.0.1:8000`).

## What I fixed

**Threading.** The starter shared one SQLite connection across all worker threads. Python's sqlite3 module doesn't allow that, so every worker failed and nothing was ever saved. It also waited on each task straight after submitting it, so the files ran one at a time and the first error stopped the run. Now each file gets its own connection. All files are submitted up front, and a failure in one file doesn't affect the others.

**Error handling.** A missing or unreadable file used to crash the program. Now it is logged, reported in the summary, and the remaining files carry on.

**Parsing.** A malformed line such as `BROKEN_RECORD` raised an exception that aborted the whole file. Fields also kept their surrounding spaces, so the status was stored as `" INFO "`. Each line is now trimmed and checked:
- it has exactly three fields;
- the ID and message are not empty;
- the status is `INFO`, `ERROR` or `TIMEOUT`.

Bad lines are logged with the file name and line number, then skipped. Blank lines are ignored.

**Duplicates.** The table had no key, so repeated IDs and reruns kept adding rows. The sample data produced 59 rows for 50 IDs. `id` is now the primary key and inserts use `INSERT OR IGNORE`. SQLite enforces this itself, so it holds when threads run in parallel, when separate processes run at once, and when the program is run again on the same database.

**Connections.** `with sqlite3.connect(...)` commits but never closes the connection. Connections are now closed properly.

**`/summary`.** I implemented it as a single query over the chosen database. It returns integer counts, and zeros when the database is empty. Each request uses its own read-only connection.

A few smaller improvements:
- **WAL mode**, so the API can read while an ingest is running.
- **A 30-second busy timeout**, so writers wait their turn instead of failing.
- **One transaction per file**, so a file is either stored completely or not at all.
- **BOM tolerance**, for files saved by Windows editors.
- **Automatic schema upgrade** if `results.db` was created by the original starter.

## Decisions worth mentioning

- **Pipes in messages.** A record must have exactly three fields, so a message that itself contains `|` is treated as malformed.
- **Status case.** Status values are case-sensitive, so `info` is rejected.
- **Repeated IDs.** When an ID appears more than once, the first copy is kept. The brief puts conflicting duplicates out of scope, so the app doesn't compare their content.

## Tests

The tests are in [tests/test_app.py](tests/test_app.py). They cover:

- malformed input: processing continues past bad lines, and each bad line is logged;
- missing and unreadable files: the other files still load, and nothing is half-written;
- duplicates: across reruns, within the thread pool (also checking that no more than five workers run), and across several processes writing to a new database at once;
- the API: zero counts on an empty database, correct integer counts, reading the database chosen with `--db`, and concurrent requests;
- the supplied logs from start to finish, including a second run;
- exit codes and path handling.

## Known limitations

- **Memory.** Each file is read fully into memory before it is written. That's fine for normal log files. Very large files would need batched writes, at the cost of the all-or-nothing guarantee.
- **One writer at a time.** SQLite allows a single writer, so writes are serialised. For heavier load I would move to PostgreSQL and keep the same insert-or-ignore approach.
- **Development server.** `serve` uses Flask's development server. In production it should run behind a proper WSGI server such as gunicorn or waitress. There is no authentication.
- **Wrong `--db` path.** Pointing `serve` at a wrong `--db` path creates an empty database, so the API reports zeros rather than an error.
- **Conflicting duplicates.** These are not detected or reported.

## Working time

Approximately: _fill in_.
