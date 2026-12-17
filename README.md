# Technical Assessment — Senior Full-Stack & DevOps Engineer

Task: Repair and improve a Python log-processing application.
Expected working time: 90 minutes; stop after 120 minutes and submit your progress. Submission deadline: within 24 hours of receiving this assignment.

The supplied application processes synthetic logs from several systems. It contains intentional bugs and an unfinished API. Make it reliable. Use any Windows, macOS or Linux laptop with Python 3.10+. No Apple hardware, Xcode, company systems or paid software is required.

## Requirements
1. Process all ten supplied log files concurrently (maximum five worker threads). A missing/unreadable file must not stop other files from being processed.
2. Each nonblank record has three fields separated by `|`: ID, status and message. Trim whitespace. ID must be nonempty, status must be INFO, ERROR or TIMEOUT, and message must be nonempty. A malformed record must be skipped and logged; continue processing the file.
3. Save valid records in SQLite. IDs are globally unique. Repeated identical IDs must not create duplicate rows, including concurrent ingestion and rerunning the program with the same database. The supplied repeated IDs have identical content; conflicting duplicates are outside scope.
4. Fix database/threading and error-handling defects in the starter code. Keep persistent results after restarting the program.
5. Complete GET /summary, returning JSON with integer fields total, info, errors, timeouts (counts of unique stored records). Return zero counts for an empty database. The API should read the chosen database.
6. Add at least three automated tests, including malformed input, duplicate ingestion/restart and missing file handling (these may be combined with additional tests).

## Run and submit
Install dependencies with `python -m pip install -r requirements.txt`. Suggested commands: `python app.py ingest --db results.db logs/*.log` (on Windows shells without glob expansion, pass explicit paths or use `logs`); `python app.py serve --db results.db`; visit http://127.0.0.1:8000/summary. The starter supports directory arguments. You may change implementation but document any changed commands.

Submit source code, tests, short README with run instructions and known limitations, and Git history (private repository access or ZIP containing .git). Do not submit credentials, virtual environments or unrelated files. Record approximate working time. Partial solutions are accepted; prioritize reliability over optional features.
