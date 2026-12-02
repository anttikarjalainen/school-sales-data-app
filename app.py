import csv
import json
import math
import os
import re
import sqlite3
import threading
import time
import traceback
from datetime import date, datetime, time as datetime_time, timezone
from decimal import Decimal, InvalidOperation
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from pymongo import MongoClient


ROOT = Path(__file__).resolve().parent
DICTIONARY_PATH = ROOT / "sales_data_dictionary (4).csv"
TRANSACTION_DATA_PATH = ROOT / "Sales_transactions_2022_2025.csv"
WEB_ROOT = ROOT / "web"
DATABASE_PATH = Path(os.environ.get("SQLITE_PATH", ROOT / "instance" / "records.sqlite3"))
MONGODB_URI = os.environ.get("MONGODB_URI", "mongodb://127.0.0.1:27017")
MONGODB_DATABASE = os.environ.get("MONGODB_DATABASE", "sales_demo")
SYNC_INTERVAL_SECONDS = float(os.environ.get("SYNC_INTERVAL_SECONDS", "1"))
PAGE_SIZE = 50
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def load_dictionary(path=DICTIONARY_PATH):
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        rows = list(csv.DictReader(file))
    if not rows or "Column_Name" not in rows[0] or "Data_Type" not in rows[0]:
        raise ValueError("The CSV must contain Column_Name and Data_Type columns.")
    for row in rows:
        if not IDENTIFIER.fullmatch(row["Column_Name"]):
            raise ValueError("Invalid column name in the data dictionary.")
    if "Transaction_ID" not in {row["Column_Name"] for row in rows}:
        raise ValueError("The data dictionary must define Transaction_ID.")
    return rows


def parse_csv_value(value, row_number, column_name, data_type):
    kind = data_type.strip().lower()
    text = (value or "").strip()
    if not text:
        return None if kind in ("integer", "int", "decimal", "float", "real", "numeric") else ""
    try:
        if kind in ("integer", "int"):
            number = Decimal(text)
            if not number.is_finite() or number != number.to_integral_value():
                raise ValueError()
            return int(number)
        if kind in ("decimal", "float", "real", "numeric"):
            number = float(Decimal(text))
            if not math.isfinite(number):
                raise ValueError()
            return number
        if kind == "date":
            date.fromisoformat(text)
        elif kind == "time":
            datetime_time.fromisoformat(text)
        return text
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(
            "Invalid {} value in row {} for {}.".format(data_type, row_number, column_name)
        )


def load_transaction_records(dictionary_rows, path=TRANSACTION_DATA_PATH):
    field_types = {row["Column_Name"]: row["Data_Type"] for row in dictionary_rows}
    records = []
    with path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        expected = set(field_types)
        actual = set(reader.fieldnames or [])
        if expected != actual:
            missing = sorted(expected - actual)
            extra = sorted(actual - expected)
            raise ValueError(
                "Transaction CSV columns do not match the data dictionary. Missing: {}; unexpected: {}.".format(
                    ", ".join(missing) or "none", ", ".join(extra) or "none"
                )
            )
        for row_number, row in enumerate(reader, start=1):
            if None in row:
                raise ValueError("Unexpected extra values in transaction CSV row {}.".format(row_number))
            record = {
                field: parse_csv_value(row[field], row_number, field, field_types[field])
                for field in field_types
            }
            if not record["Transaction_ID"]:
                raise ValueError("Missing Transaction_ID in transaction CSV row {}.".format(row_number))
            record["_record_key"] = "csv-row-{:05d}".format(row_number)
            records.append(record)
    if not records:
        raise ValueError("The transaction CSV contains no data rows.")
    return records


def split_initial_records(records):
    partitions = {"sqlite": [], "mongodb": [], "both": []}
    for index, record in enumerate(records):
        partitions[("sqlite", "mongodb", "both")[index % 3]].append(record)
    return partitions


def winner_key(record):
    return (
        record.get("updated_at", ""),
        int(record.get("_version", 0)),
        record.get("modified_by", ""),
    )


def choose_winner(*records):
    available = [record for record in records if record is not None]
    return max(available, key=winner_key) if available else None


def sqlite_type(data_type):
    normalized = data_type.strip().lower()
    if normalized in ("integer", "int"):
        return "INTEGER"
    if normalized in ("decimal", "float", "real", "numeric"):
        return "REAL"
    return "TEXT"


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class SQLiteStore:
    def __init__(self, path, dictionary_rows):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.connection = sqlite3.connect(str(path), check_same_thread=False)
        self.connection.row_factory = sqlite3.Row
        columns = ", ".join(
            '"{}" {}'.format(row["Column_Name"], sqlite_type(row["Data_Type"]))
            for row in dictionary_rows
        )
        self.connection.execute(
            "CREATE TABLE IF NOT EXISTS records ("
            + columns
            + ', "_record_key" TEXT NOT NULL, "_version" INTEGER NOT NULL, "updated_at" TEXT NOT NULL,'
            + ' "modified_by" TEXT NOT NULL, "replication_enabled" INTEGER NOT NULL,'
            + ' "_sync_pending" INTEGER NOT NULL, PRIMARY KEY ("_record_key"))'
        )
        self.connection.execute(
            "CREATE TABLE IF NOT EXISTS sync_events ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, record_key TEXT NOT NULL, transaction_id TEXT NOT NULL,"
            "direction TEXT NOT NULL, occurred_at TEXT NOT NULL)"
        )
        self.connection.execute(
            "CREATE TABLE IF NOT EXISTS app_settings ("
            "key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        self.connection.execute(
            "INSERT OR IGNORE INTO app_settings (key, value) VALUES ('replication_enabled', '1')"
        )
        self.connection.commit()
        record_columns = {
            row["name"] for row in self.connection.execute("PRAGMA table_info(records)").fetchall()
        }
        event_columns = {
            row["name"] for row in self.connection.execute("PRAGMA table_info(sync_events)").fetchall()
        }
        if "_record_key" not in record_columns or "record_key" not in event_columns:
            self.connection.close()
            raise RuntimeError(
                "The SQLite file uses the old schema. Stop the app and delete instance\\records.sqlite3 "
                "before importing the transaction CSV."
            )
        self.field_names = [row["Column_Name"] for row in dictionary_rows]

    def is_replication_enabled(self):
        with self.lock:
            row = self.connection.execute(
                "SELECT value FROM app_settings WHERE key = 'replication_enabled'"
            ).fetchone()
        return row is not None and row["value"] == "1"

    def set_replication_enabled(self, enabled):
        with self.lock:
            self.connection.execute(
                "INSERT INTO app_settings (key, value) VALUES ('replication_enabled', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                ("1" if enabled else "0",),
            )
            self.connection.commit()

    def all_records(self):
        with self.lock:
            rows = self.connection.execute("SELECT * FROM records").fetchall()
        records = []
        for row in rows:
            record = dict(row)
            record["replication_enabled"] = bool(record["replication_enabled"])
            record["_sync_pending"] = bool(record["_sync_pending"])
            records.append(record)
        return records

    def upsert(self, record):
        self.upsert_many([record])

    def upsert_many(self, records):
        records = list(records)
        if not records:
            return
        fields = self.field_names + [
            "_record_key", "_version", "updated_at", "modified_by", "replication_enabled", "_sync_pending"
        ]
        columns = ", ".join('"{}"'.format(name) for name in fields)
        placeholders = ", ".join("?" for _ in fields)
        updates = ", ".join('"{}" = excluded."{}"'.format(name, name) for name in fields if name != "_record_key")
        with self.lock:
            self.connection.executemany(
                'INSERT INTO records ({}) VALUES ({}) ON CONFLICT("_record_key") DO UPDATE SET {}'.format(
                    columns, placeholders, updates
                ),
                (
                    [record.get(name) for name in fields]
                    for record in records
                ),
            )
            self.connection.commit()

    def count(self):
        with self.lock:
            return self.connection.execute("SELECT COUNT(*) FROM records").fetchone()[0]

    def record_sync(self, record_key, transaction_id, direction):
        with self.lock:
            self.connection.execute(
                "INSERT INTO sync_events (record_key, transaction_id, direction, occurred_at) VALUES (?, ?, ?, ?)",
                (record_key, transaction_id, direction, utc_now()),
            )
            self.connection.commit()

    def record_keys(self):
        with self.lock:
            rows = self.connection.execute('SELECT "_record_key" FROM records').fetchall()
        return [row["_record_key"] for row in rows]

    def pending_records(self):
        with self.lock:
            rows = self.connection.execute('SELECT * FROM records WHERE "_sync_pending" = 1').fetchall()
        records = []
        for row in rows:
            record = dict(row)
            record["replication_enabled"] = bool(record["replication_enabled"])
            record["_sync_pending"] = bool(record["_sync_pending"])
            records.append(record)
        return records

    def latest_sync_events(self, limit=8):
        with self.lock:
            rows = self.connection.execute(
                "SELECT record_key, transaction_id, direction, occurred_at FROM sync_events ORDER BY id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(row) for row in rows]

    def close(self):
        with self.lock:
            self.connection.close()


class MongoStore:
    def __init__(self, uri, database_name, dictionary_rows):
        self.client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        self.client.admin.command("ping")
        self.collection = self.client[database_name]["records"]
        self.field_names = [row["Column_Name"] for row in dictionary_rows]
        self.collection.create_index("Customer_Name")
        self.collection.create_index("Order_Date")

    def all_records(self):
        records = []
        for document in self.collection.find({}, {"_id": 0}):
            records.append(document)
        return records

    def upsert(self, record):
        document = self.to_document(record)
        self.collection.replace_one({"_id": document["_id"]}, document, upsert=True)

    @staticmethod
    def to_document(record):
        document = dict(record)
        document["_id"] = document["_record_key"]
        return document

    def upsert_many(self, records):
        documents = [self.to_document(record) for record in records]
        if documents:
            self.collection.insert_many(documents, ordered=True)

    def record_keys(self):
        return [document["_id"] for document in self.collection.find({}, {"_id": 1})]

    def pending_records(self):
        return list(self.collection.find({"_sync_pending": True}, {"_id": 0}))

    def count(self):
        return self.collection.count_documents({})

    def close(self):
        self.client.close()


class SalesApplication:
    def __init__(self, dictionary_rows, sqlite_store, mongo_store):
        self.dictionary_rows = dictionary_rows
        self.field_names = [row["Column_Name"] for row in dictionary_rows]
        self.field_types = {row["Column_Name"]: row["Data_Type"] for row in dictionary_rows}
        self.sqlite = sqlite_store
        self.mongodb = mongo_store
        self.sync_lock = threading.RLock()

    @classmethod
    def connect(cls):
        dictionary_rows = load_dictionary()
        sqlite_store = SQLiteStore(DATABASE_PATH, dictionary_rows)
        try:
            mongo_store = MongoStore(MONGODB_URI, MONGODB_DATABASE, dictionary_rows)
        except Exception:
            sqlite_store.close()
            raise
        application = cls(dictionary_rows, sqlite_store, mongo_store)
        application.seed_if_empty()
        return application

    def seed_if_empty(self):
        records = load_transaction_records(self.dictionary_rows)
        partitions = split_initial_records(records)
        expected_sqlite = len(partitions["sqlite"]) + len(partitions["both"])
        expected_mongodb = len(partitions["mongodb"]) + len(partitions["both"])
        sqlite_count = self.sqlite.count()
        mongodb_count = self.mongodb.count()

        if sqlite_count == 0 and mongodb_count == 0:
            timestamp = utc_now()
            sqlite_records = [
                self.with_metadata(record, timestamp, False) for record in partitions["sqlite"]
            ] + [
                self.with_metadata(record, timestamp, True) for record in partitions["both"]
            ]
            mongodb_records = [
                self.with_metadata(record, timestamp, False) for record in partitions["mongodb"]
            ] + [
                self.with_metadata(record, timestamp, True) for record in partitions["both"]
            ]
            self.sqlite.upsert_many(sqlite_records)
            self.mongodb.upsert_many(mongodb_records)
        elif sqlite_count < expected_sqlite or mongodb_count < expected_mongodb:
            raise RuntimeError(
                "Existing databases do not contain the transaction CSV dataset. Stop the app, "
                "clear the SQLite file and the MongoDB sales_demo.records collection, then restart."
            )

    @staticmethod
    def with_metadata(record, timestamp, replication_enabled):
        result = dict(record)
        result.update(
            {
                "_version": 1,
                "updated_at": timestamp,
                "modified_by": "seed",
                "replication_enabled": replication_enabled,
                "_sync_pending": False,
            }
        )
        return result

    def raw_records(self):
        return self.sqlite.all_records(), self.mongodb.all_records()

    def locations(self, sqlite_records, mongo_records):
        sqlite_by_id = {record["_record_key"]: record for record in sqlite_records}
        mongo_by_id = {record["_record_key"]: record for record in mongo_records}
        result = {}
        for record_key in sqlite_by_id.keys() | mongo_by_id.keys():
            result[record_key] = (
                sqlite_by_id.get(record_key),
                mongo_by_id.get(record_key),
            )
        return result

    def search(self, query, scope):
        sqlite_records, mongo_records = self.raw_records()
        pairs = self.locations(sqlite_records, mongo_records)
        found = []
        term = query.strip().casefold()
        for record_key, (sqlite_record, mongo_record) in pairs.items():
            available = []
            if sqlite_record is not None:
                available.append(("sqlite", sqlite_record))
            if mongo_record is not None:
                available.append(("mongodb", mongo_record))
            has_sqlite = sqlite_record is not None
            has_mongodb = mongo_record is not None
            if scope == "sqlite_only" and not (has_sqlite and not has_mongodb):
                continue
            if scope == "mongodb_only" and not (has_mongodb and not has_sqlite):
                continue
            if scope == "both" and not (has_sqlite and has_mongodb):
                continue

            candidates = []
            if scope in ("all", "sqlite", "sqlite_only", "both") and sqlite_record is not None:
                candidates.append(("sqlite", sqlite_record))
            if scope in ("all", "mongodb", "mongodb_only", "both") and mongo_record is not None:
                candidates.append(("mongodb", mongo_record))
            if not candidates:
                continue
            matching = [
                (source, record)
                for source, record in candidates
                if not term or any(
                    term in str(record[field] if record[field] is not None else "").casefold()
                    for field in self.field_names
                )
            ]
            if not matching:
                continue
            record = choose_winner(*(item[1] for item in available))
            public_record = {
                key: value
                for key, value in record.items()
                if not key.startswith("_") and key != "replication_enabled"
            }
            public_record["record_key"] = record_key
            public_record["sources"] = [source for source, _ in available]
            public_record["version"] = max(int(item[1].get("_version", 0)) for item in available)
            public_record["updated_at"] = max(item[1].get("updated_at", "") for item in available)
            found.append(public_record)
        found.sort(key=lambda item: (item["Transaction_ID"], item["record_key"]))
        return found

    def search_page(self, query, scope, page):
        if page < 1:
            raise ValueError("Page must be a positive integer.")
        records = self.search(query, scope)
        total = len(records)
        page_count = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
        page = min(page, page_count)
        start = (page - 1) * PAGE_SIZE
        return {
            "records": records[start : start + PAGE_SIZE],
            "total": total,
            "page": page,
            "page_size": PAGE_SIZE,
        }

    def status(self):
        sqlite_keys = set(self.sqlite.record_keys())
        mongo_keys = set(self.mongodb.record_keys())
        return {
            "sqlite_count": len(sqlite_keys),
            "mongodb_count": len(mongo_keys),
            "sqlite_only_count": len(sqlite_keys - mongo_keys),
            "mongodb_only_count": len(mongo_keys - sqlite_keys),
            "shared_count": len(sqlite_keys & mongo_keys),
            "replication_enabled": self.sqlite.is_replication_enabled(),
            "sync_interval_seconds": SYNC_INTERVAL_SECONDS,
            "recent_syncs": self.sqlite.latest_sync_events(),
        }

    def set_replication_enabled(self, enabled):
        if not isinstance(enabled, bool):
            raise ValueError("Replication enabled must be true or false.")
        with self.sync_lock:
            self.sqlite.set_replication_enabled(enabled)
        return enabled

    def update_record(self, record_key, source, changes):
        if source not in ("sqlite", "mongodb"):
            raise ValueError("Choose SQLite or MongoDB as the edit source.")
        if not isinstance(changes, dict):
            raise ValueError("The update body must be a JSON object.")
        if "Transaction_ID" in changes:
            raise ValueError("Transaction_ID cannot be changed.")
        unknown = set(changes) - set(self.field_names) - {"Transaction_ID"}
        if unknown:
            raise ValueError("Unknown field(s): " + ", ".join(sorted(unknown)))

        with self.sync_lock:
            sqlite_records, mongo_records = self.raw_records()
            pair = self.locations(sqlite_records, mongo_records).get(record_key)
            if pair is None:
                raise KeyError("Record not found.")
            current = choose_winner(*pair)
            updated = {field: current[field] for field in self.field_names}
            updated.update({key: self.validate_value(key, value) for key, value in changes.items() if key != "Transaction_ID"})
            updated.update(
                {
                    "_version": max(int(item.get("_version", 0)) for item in pair if item) + 1,
                    "updated_at": utc_now(),
                    "modified_by": source,
                    "replication_enabled": True,
                    "_record_key": record_key,
                    "_sync_pending": True,
                }
            )
            (self.sqlite if source == "sqlite" else self.mongodb).upsert(updated)
        return updated

    def validate_value(self, field, value):
        kind = self.field_types[field].strip().lower()
        if value is None or value == "":
            if kind in ("integer", "int", "decimal", "float", "real", "numeric"):
                return None
            return ""
        try:
            if kind in ("integer", "int"):
                if isinstance(value, bool):
                    raise ValueError()
                converted = int(value)
                if str(converted) != str(value).strip():
                    raise ValueError()
                return converted
            if kind in ("decimal", "float", "real", "numeric"):
                converted = float(value)
                if not math.isfinite(converted):
                    raise ValueError()
                return converted
            text = str(value).strip()
            if kind == "date":
                date.fromisoformat(text)
            elif kind == "time":
                datetime_time.fromisoformat(text)
            return text
        except (TypeError, ValueError):
            raise ValueError("Invalid {} value for {}.".format(self.field_types[field], field))

    def replicate(self):
        with self.sync_lock:
            if not self.sqlite.is_replication_enabled():
                return
            sqlite_records = self.sqlite.pending_records()
            mongo_records = self.mongodb.pending_records()
            pairs = self.locations(sqlite_records, mongo_records)
            for record_key, (sqlite_record, mongo_record) in pairs.items():
                enabled_records = [
                    record for record in (sqlite_record, mongo_record)
                    if record and record.get("replication_enabled") and record.get("_sync_pending")
                ]
                if not enabled_records:
                    continue
                winner = choose_winner(*enabled_records)
                synced = dict(winner)
                synced["_sync_pending"] = False
                comparable_fields = self.field_names + [
                    "_record_key", "_version", "updated_at", "modified_by", "replication_enabled"
                ]
                if sqlite_record is None or any(
                    sqlite_record.get(field) != synced.get(field) for field in comparable_fields
                ):
                    self.sqlite.upsert(synced)
                    self.sqlite.record_sync(record_key, winner["Transaction_ID"], "MongoDB → SQLite")
                elif sqlite_record.get("_sync_pending"):
                    self.sqlite.upsert(synced)
                if mongo_record is None or any(
                    mongo_record.get(field) != synced.get(field) for field in comparable_fields
                ):
                    self.mongodb.upsert(synced)
                    self.sqlite.record_sync(record_key, winner["Transaction_ID"], "SQLite → MongoDB")
                elif mongo_record.get("_sync_pending"):
                    self.mongodb.upsert(synced)


def replication_worker(application):
    while True:
        try:
            application.replicate()
        except Exception:
            traceback.print_exc()
        time.sleep(max(0.1, SYNC_INTERVAL_SECONDS))


def public_error(handler, status, message):
    handler.send_json(status, {"error": message})


class RequestHandler(BaseHTTPRequestHandler):
    application = None

    def log_message(self, format_string, *args):
        print("{} - {}".format(self.address_string(), format_string % args))

    def send_json(self, status, payload):
        content = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(content)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/records":
            params = parse_qs(parsed.query)
            scope = params.get("scope", ["all"])[0]
            if scope not in ("all", "sqlite", "mongodb", "sqlite_only", "mongodb_only", "both"):
                return public_error(
                    self,
                    400,
                    "Scope must be all, sqlite, mongodb, sqlite_only, mongodb_only, or both.",
                )
            try:
                page = int(params.get("page", ["1"])[0])
                if page < 1:
                    raise ValueError()
            except ValueError:
                return public_error(self, 400, "Page must be a positive integer.")
            result = self.application.search_page(params.get("q", [""])[0], scope, page)
            result["scope"] = scope
            self.send_json(200, result)
            return
        if parsed.path == "/api/status":
            self.send_json(200, self.application.status())
            return
        static_files = {
            "/": ("index.html", "text/html; charset=utf-8"),
            "/index.html": ("index.html", "text/html; charset=utf-8"),
            "/styles.css": ("styles.css", "text/css; charset=utf-8"),
            "/app.js": ("app.js", "text/javascript; charset=utf-8"),
        }
        entry = static_files.get(parsed.path)
        if entry:
            path = WEB_ROOT / entry[0]
            if not path.is_file():
                return public_error(self, 500, "A required web asset is missing.")
            content = path.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", entry[1])
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
            return
        public_error(self, 404, "Not found.")

    def do_POST(self):
        if urlparse(self.path).path != "/api/replication":
            return public_error(self, 404, "Not found.")
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 1024:
                return public_error(self, 400, "Request body must be between 1 byte and 1 KB.")
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(payload, dict) or not isinstance(payload.get("enabled"), bool):
                raise ValueError("Provide enabled as true or false.")
            enabled = self.application.set_replication_enabled(payload["enabled"])
            message = (
                "Replication enabled. Pending edits will sync shortly."
                if enabled
                else "Replication paused. Edits will stay in their selected database until resumed."
            )
            self.send_json(200, {"replication_enabled": enabled, "message": message})
        except (ValueError, json.JSONDecodeError, UnicodeDecodeError) as error:
            public_error(self, 400, str(error))
        except Exception:
            traceback.print_exc()
            public_error(self, 500, "Replication could not be updated.")

    def do_PUT(self):
        parsed = urlparse(self.path)
        match = re.fullmatch(r"/api/records/([^/]+)", parsed.path)
        if not match:
            return public_error(self, 404, "Not found.")
        params = parse_qs(parsed.query)
        source = params.get("source", [""])[0]
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 1024 * 1024:
                return public_error(self, 400, "Request body must be between 1 byte and 1 MB.")
            changes = json.loads(self.rfile.read(length).decode("utf-8"))
            record = self.application.update_record(unquote(match.group(1)), source, changes)
            self.send_json(
                200,
                {
                    "record": {key: value for key, value in record.items() if not key.startswith("_") and key != "replication_enabled"},
                    "message": (
                        "Saved to {}. Replication is paused; this edit will sync when resumed.".format(source)
                        if not self.application.sqlite.is_replication_enabled()
                        else "Saved to {}. Automatic replication is enabled.".format(source)
                    ),
                },
            )
        except KeyError as error:
            public_error(self, 404, str(error).strip("'"))
        except (ValueError, json.JSONDecodeError, UnicodeDecodeError) as error:
            public_error(self, 400, str(error))
        except Exception:
            traceback.print_exc()
            public_error(self, 500, "The update could not be saved.")


def main():
    try:
        application = SalesApplication.connect()
    except Exception as error:
        raise SystemExit(
            "Could not connect to both databases. Start the MongoDB service and check MONGODB_URI. "
            "Details: {}".format(error)
        )
    RequestHandler.application = application
    threading.Thread(target=replication_worker, args=(application,), daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", int(os.environ.get("PORT", "8000"))), RequestHandler)
    print("Sales data demo running at http://127.0.0.1:{}".format(server.server_port))
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping.")
    finally:
        server.server_close()
        application.sqlite.close()
        application.mongodb.close()


if __name__ == "__main__":
    main()
