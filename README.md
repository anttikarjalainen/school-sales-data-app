# Sales data lab

A small local web application for exploring the teacher-provided sales transaction dataset in SQLite (SQL) and MongoDB (NoSQL). It provides a shared search, per-database search, record editing, and automatic bidirectional replication.

## What is included

- 18,045 records imported from `Sales_transactions_2022_2025.csv`, with column types taken from `sales_data_dictionary (4).csv`.
- Initial storage split: 6,015 records in SQLite only, 6,015 in MongoDB only, and 6,015 in both. Each database starts with 12,030 records.
- Search all records, records stored in a selected database, database-exclusive records, or records shared by both databases.
- An editor that writes to the selected source database.
- A background replication worker that copies edited records between both stores.
- A short walkthrough script in [`video-script.md`](video-script.md).

The interface shows each record's actual storage locations even when a database filter is selected, and the summary shows the current SQL-only / Mongo-only / shared split. All 18,045 CSV rows are preserved, including repeated transaction IDs, using a separate internal row key. Empty numeric fields remain empty rather than being changed to zero. Records edited through the application join the replicated set. Until edited, the initial SQL-only and Mongo-only records stay in their original database. The shared records are eligible for synchronization from the start.

## Run locally (Windows Command Prompt)

Prerequisites: Python 3.10+ and MongoDB Community Server running locally as a Windows service.

```cmd
py -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\python.exe app.py
```

Open <http://127.0.0.1:8000>. MongoDB must be available at `mongodb://127.0.0.1:27017`.
Run these commands from the project folder. Create the virtual environment and install dependencies once; later, start the app with `.venv\Scripts\python.exe app.py`.

Optional configuration:

| Variable | Default | Purpose |
| --- | --- | --- |
| `MONGODB_URI` | `mongodb://127.0.0.1:27017` | MongoDB connection string |
| `MONGODB_DATABASE` | `sales_demo` | MongoDB database name |
| `SQLITE_PATH` | `instance/records.sqlite3` | SQLite database file |
| `PORT` | `8000` | Local web server port |
| `SYNC_INTERVAL_SECONDS` | `1` | Replication polling interval |

The databases persist between runs. Before the first run with the transaction CSV, stop the app, delete `instance\records.sqlite3`, and drop only the `records` collection inside `sales_demo` using Compass. This removes the old sample data and database schema; it does not delete other MongoDB databases. Start the app again to import the CSV.

## Replication protocol

1. With replication enabled, the editor's source selector simulates whether an edit originates in SQLite or MongoDB. With replication paused, the source is auto-selected from the record's current location and the selector is disabled.
2. The app validates the changed values, increments the record version, and writes a server-side UTC timestamp and source label.
3. The background worker polls both stores. Replication-enabled records are compared using `updated_at`; the later timestamp wins. Version number and source name make equal timestamps deterministic.
4. The winning record is upserted into both stores. Repeated polls are idempotent, and the activity panel shows copies made by the worker.
5. The UI toggle pauses or resumes the worker. While paused, app edits stay in their selected database; after resuming, pending records are reconciled using the same last-write-wins rule. The toggle state is stored in SQLite and persists across app restarts.

The application serializes local edits and sync passes. Last-write-wins is intended for this single local demo service, not as a substitute for distributed conflict handling across independently clocked production servers.

## Test

```powershell
.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The test suite checks the imported CSV row count, the exact 1/3 partition, and conflict ordering without requiring a running MongoDB server.

## Share the work

The transaction CSV is not included in this repository. To run the app, place `Sales_transactions_2022_2025.csv` and `sales_data_dictionary (4).csv` in the project folder; the app imports them at startup. For peer review, link the recorded walkthrough here or submit it alongside the repository link.

## Acknowledgment

This project was created with help from GitHub Copilot.
