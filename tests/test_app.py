import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from app import (
    SalesApplication,
    SQLiteStore,
    choose_winner,
    load_dictionary,
    load_transaction_records,
    split_initial_records,
)


class MemoryStore:
    def __init__(self):
        self.records = {}
        self.sync_events = []
        self.replication_enabled = True

    def all_records(self):
        return [dict(record) for record in self.records.values()]

    def upsert(self, record):
        self.records[record["_record_key"]] = dict(record)

    def upsert_many(self, records):
        for record in records:
            self.upsert(record)

    def count(self):
        return len(self.records)

    def record_sync(self, record_key, transaction_id, direction):
        self.sync_events.append((record_key, transaction_id, direction))

    def latest_sync_events(self, limit=8):
        return self.sync_events[-limit:]

    def record_keys(self):
        return list(self.records)

    def pending_records(self):
        return [
            dict(record) for record in self.records.values()
            if record.get("_sync_pending")
        ]

    def is_replication_enabled(self):
        return self.replication_enabled

    def set_replication_enabled(self, enabled):
        self.replication_enabled = enabled


class SampleDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dictionary = load_dictionary()
        cls.records = load_transaction_records(cls.dictionary)

    def test_transaction_csv_is_loaded_and_split_into_exact_thirds(self):
        records = self.records
        expected_fields = {row["Column_Name"] for row in self.dictionary}
        self.assertEqual(len(records), 18045)
        self.assertTrue(all(set(record) == expected_fields | {"_record_key"} for record in records))
        self.assertEqual(len({record["_record_key"] for record in records}), len(records))
        self.assertEqual(len({record["Transaction_ID"] for record in records}), 18000)

        partitions = split_initial_records(records)
        self.assertEqual({name: len(items) for name, items in partitions.items()}, {
            "sqlite": 6015, "mongodb": 6015, "both": 6015
        })
        self.assertTrue(any(record["Customer_Age"] is None for record in records))

    def test_sqlite_bulk_import_preserves_duplicate_transaction_ids(self):
        sqlite, mongodb = MemoryStore(), MemoryStore()
        application = SalesApplication(self.dictionary, sqlite, mongodb)
        duplicate_groups = {}
        for record in self.records:
            duplicate_groups.setdefault(record["Transaction_ID"], []).append(record)
        duplicate_rows = next(group for group in duplicate_groups.values() if len(group) > 1)

        with TemporaryDirectory() as directory:
            store = SQLiteStore(Path(directory) / "records.sqlite3", self.dictionary)
            try:
                seeded = [
                    application.with_metadata(record, "2026-01-01T10:00:00+00:00", False)
                    for record in duplicate_rows
                ]
                store.upsert_many(seeded)

                self.assertEqual(store.count(), len(duplicate_rows))
                self.assertEqual(
                    len({record["Transaction_ID"] for record in store.all_records()}),
                    1,
                )
                self.assertEqual(len(store.record_keys()), len(duplicate_rows))
            finally:
                store.close()

    def test_database_filters_distinguish_exclusive_and_shared_records(self):
        sqlite, mongodb = MemoryStore(), MemoryStore()
        application = SalesApplication(self.dictionary, sqlite, mongodb)
        partitions = split_initial_records(self.records[:36])
        timestamp = "2026-01-01T10:00:00+00:00"
        for record in partitions["sqlite"]:
            sqlite.upsert(application.with_metadata(record, timestamp, False))
        for record in partitions["mongodb"]:
            mongodb.upsert(application.with_metadata(record, timestamp, False))
        for record in partitions["both"]:
            shared = application.with_metadata(record, timestamp, True)
            sqlite.upsert(shared)
            mongodb.upsert(shared)

        self.assertEqual(len(application.search("", "sqlite")), 24)
        self.assertEqual(len(application.search("", "mongodb")), 24)
        self.assertEqual(len(application.search("", "sqlite_only")), 12)
        self.assertEqual(len(application.search("", "mongodb_only")), 12)
        self.assertEqual(len(application.search("", "both")), 12)
        self.assertTrue(all(record["sources"] == ["sqlite", "mongodb"] for record in application.search("", "both")))

        shared_in_sqlite_view = next(
            record for record in application.search("", "sqlite")
            if record["Transaction_ID"] in {item["Transaction_ID"] for item in partitions["both"]}
        )
        self.assertEqual(shared_in_sqlite_view["sources"], ["sqlite", "mongodb"])
        self.assertEqual(application.status()["shared_count"], 12)

    def test_search_pages_cover_all_matching_records_without_overlap(self):
        sqlite, mongodb = MemoryStore(), MemoryStore()
        application = SalesApplication(self.dictionary, sqlite, mongodb)
        timestamp = "2026-01-01T10:00:00+00:00"
        for record in self.records[:120]:
            sqlite.upsert(application.with_metadata(record, timestamp, False))

        first_page = application.search_page("", "all", 1)
        second_page = application.search_page("", "all", 2)
        third_page = application.search_page("", "all", 3)
        past_last_page = application.search_page("", "all", 4)

        self.assertEqual([len(first_page["records"]), len(second_page["records"]), len(third_page["records"])], [50, 50, 20])
        self.assertEqual(first_page["total"], 120)
        self.assertEqual(third_page["page"], 3)
        self.assertEqual(
            len({
                record["record_key"]
                for page in (first_page, second_page, third_page)
                for record in page["records"]
            }),
            120,
        )
        self.assertEqual(past_last_page["page"], 3)
        self.assertEqual(past_last_page["records"], third_page["records"])

    def test_latest_server_timestamp_wins_and_tie_break_is_deterministic(self):
        earlier = {"updated_at": "2026-01-01T10:00:00+00:00", "_version": 9, "modified_by": "mongodb"}
        later = {"updated_at": "2026-01-01T10:00:01+00:00", "_version": 2, "modified_by": "sqlite"}
        self.assertIs(choose_winner(earlier, later), later)

        same_time_sql = {"updated_at": "2026-01-01T10:00:01+00:00", "_version": 2, "modified_by": "sqlite"}
        same_time_mongo = {"updated_at": "2026-01-01T10:00:01+00:00", "_version": 2, "modified_by": "mongodb"}
        self.assertIs(choose_winner(same_time_sql, same_time_mongo), same_time_sql)

    def test_editing_a_single_database_record_enables_bidirectional_replication(self):
        sqlite, mongodb = MemoryStore(), MemoryStore()
        application = SalesApplication(self.dictionary, sqlite, mongodb)
        record = self.records[0]
        sqlite.upsert(application.with_metadata(record, "2026-01-01T10:00:00+00:00", False))

        application.update_record(record["_record_key"], "sqlite", {"Customer_Name": "Updated Customer"})
        self.assertEqual(mongodb.count(), 0)

        application.replicate()

        self.assertEqual(sqlite.count(), 1)
        self.assertEqual(mongodb.count(), 1)
        self.assertEqual(mongodb.all_records()[0]["Customer_Name"], "Updated Customer")
        self.assertTrue(mongodb.all_records()[0]["replication_enabled"])
        self.assertEqual(sqlite.sync_events[-1][2], "SQLite → MongoDB")

    def test_paused_replication_holds_edits_until_resumed(self):
        sqlite, mongodb = MemoryStore(), MemoryStore()
        application = SalesApplication(self.dictionary, sqlite, mongodb)
        record = self.records[0]
        sqlite.upsert(application.with_metadata(record, "2026-01-01T10:00:00+00:00", False))

        application.set_replication_enabled(False)
        application.update_record(record["_record_key"], "sqlite", {"Customer_Name": "Pending Update"})
        application.replicate()

        self.assertEqual(mongodb.count(), 0)
        self.assertFalse(application.status()["replication_enabled"])

        application.set_replication_enabled(True)
        application.replicate()

        self.assertEqual(mongodb.count(), 1)
        self.assertEqual(mongodb.all_records()[0]["Customer_Name"], "Pending Update")

    def test_replication_copies_latest_timestamp_to_both_stores(self):
        sqlite, mongodb = MemoryStore(), MemoryStore()
        application = SalesApplication(self.dictionary, sqlite, mongodb)
        record = self.records[0]
        old = application.with_metadata(record, "2026-01-01T10:00:00+00:00", True)
        newer = dict(
            old,
            Customer_Name="Newer",
            updated_at="2026-01-01T10:00:01+00:00",
            _version=2,
            _sync_pending=True,
        )
        sqlite.upsert(old)
        mongodb.upsert(newer)

        application.replicate()

        self.assertEqual(sqlite.all_records()[0]["Customer_Name"], "Newer")
        self.assertEqual(mongodb.all_records()[0]["Customer_Name"], "Newer")
        self.assertEqual(sqlite.sync_events[-1][2], "MongoDB → SQLite")


if __name__ == "__main__":
    unittest.main()
