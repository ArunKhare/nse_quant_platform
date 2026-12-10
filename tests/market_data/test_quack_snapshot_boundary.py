import json
import sqlite3

import duckdb
import threading
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from nse_quant.market_data.quack_snapshot_boundary import (
    AUTHORIZED_QUACK_READ_SQL,
    QUACK_AUTHORIZATION_MACRO,
    MarketStateSnapshotPublisher,
    MarketStateSnapshotUnavailable,
    QuackSnapshotSession,
    SnapshotPublisher,
    _authorization_macro_statement,
    read_market_state_snapshot,
    require_exact_market_state_snapshot,
    serve,
)


class PublisherTests(unittest.TestCase):
    def test_commit_rollback_and_monotonicity(self):
        db = sqlite3.connect(":memory:", isolation_level=None)
        publisher = SnapshotPublisher(db)
        publisher.initialize()
        now = datetime.now(UTC)
        item = dict(capture_id="one", source_time=now.isoformat(), received_at=now.isoformat())
        snapshot = dict(
            version=1,
            underlying="NIFTY",
            capture_id="one",
            captured_at=now.isoformat(),
            spot=dict(item, price=100),
            quotes=[dict(item, token=1, bid=2, ask=3)],
        )
        args = dict(underlying="NIFTY", expected_tokens=frozenset({1}), as_of=now, max_age=timedelta(seconds=10))
        publisher.publish(snapshot, **args)
        before = db.execute("SELECT payload FROM market_snapshot_slot").fetchone()
        with self.assertRaisesRegex(ValueError, "advancing"):
            publisher.publish(snapshot, **args)
        changed = dict(snapshot, captured_at=(now + timedelta(seconds=1)).isoformat(), quotes=[])
        with self.assertRaises(ValueError):
            publisher.publish(changed, **dict(args, as_of=now + timedelta(seconds=1)))
        self.assertEqual(before, db.execute("SELECT payload FROM market_snapshot_slot").fetchone())
        with (
            patch("os.getpid", return_value=publisher.pid + 1),
            self.assertRaisesRegex(RuntimeError, "process"),
        ):
            publisher.publish(snapshot, **args)
        db.close()

    def test_bad_port_does_not_start(self):
        with self.assertRaises(ValueError):
            serve(None, port=0)

    def test_unknown_service_is_rejected_before_database_access(self):
        with self.assertRaisesRegex(ValueError, "unsupported_quack_service"):
            serve(None, port=12345, service="unknown")

    def test_services_share_one_global_authorization_macro_on_owner_connection(self):
        class Result:
            def fetchall(self):
                return []

        class Connection:
            def __init__(self):
                self.statements = []

            def execute(self, sql, _params=None):
                self.statements.append(sql)
                return Result()

        connection = Connection()
        serve(
            connection,
            port=12345,
            token="A" * 43,
            service="market_state_snapshot",
        )
        serve(
            connection,
            port=12346,
            token="B" * 43,
            service="native_surface_iv30",
        )
        # Reinitializing one service must not replace the shared policy with a
        # narrower per-service allowlist.
        serve(
            connection,
            port=12346,
            token="B" * 43,
            service="native_surface_iv30",
        )
        macro_statements = [
            item for item in connection.statements if item.startswith("CREATE OR REPLACE MACRO ")
        ]
        self.assertEqual(len(macro_statements), 3)
        self.assertTrue(all(QUACK_AUTHORIZATION_MACRO in item for item in macro_statements))
        self.assertTrue(all("market_state_snapshot_slot" in item for item in macro_statements))
        self.assertTrue(all("native_surface_iv30_slot" in item for item in macro_statements))
        setting_statements = [
            item for item in connection.statements if item.startswith("SET GLOBAL quack_authorization_function=")
        ]
        self.assertEqual(
            setting_statements,
            [f"SET GLOBAL quack_authorization_function='{QUACK_AUTHORIZATION_MACRO}'"] * 3,
        )

    def test_global_authorization_macro_allows_every_governed_slot_and_denies_other_sql(self):
        connection = duckdb.connect(":memory:")
        try:
            connection.execute(_authorization_macro_statement())
            for query in AUTHORIZED_QUACK_READ_SQL:
                with self.subTest(query=query):
                    result = connection.execute(
                        f"SELECT {QUACK_AUTHORIZATION_MACRO}(?, ?)",
                        ["test-session", query],
                    ).fetchone()
                    self.assertEqual(result, (True,))

            for query in (
                "SELECT * FROM bronze.event_variants",
                "SELECT * FROM silver.option_stream_observations",
                "SELECT 1",
                "DELETE FROM native_surface_iv30_slot",
                "SELECT payload FROM native_surface_iv30_slot WHERE slot = 2",
            ):
                with self.subTest(query=query):
                    result = connection.execute(
                        f"SELECT {QUACK_AUTHORIZATION_MACRO}(?, ?)",
                        ["test-session", query],
                    ).fetchone()
                    self.assertEqual(result, (False,))
        finally:
            connection.close()

    def test_publisher_rejects_cross_thread_connection_use(self):
        db = sqlite3.connect(":memory:", isolation_level=None)
        publisher = SnapshotPublisher(db)
        failures = []

        def initialize_from_other_thread():
            try:
                publisher.initialize()
            except BaseException as exc:
                failures.append(exc)

        worker = threading.Thread(target=initialize_from_other_thread)
        worker.start()
        worker.join(timeout=5)

        self.assertFalse(worker.is_alive())
        self.assertEqual(len(failures), 1)
        self.assertRegex(str(failures[0]), "publisher_thread_mismatch")
        db.close()

    def test_server_rejects_unbounded_or_invalid_resource_settings(self):
        for kwargs, error in (
            ({"memory_limit": "unlimited"}, "invalid_memory_limit"),
            ({"memory_limit": "512MB; LOAD httpfs"}, "invalid_memory_limit"),
            ({"threads": 0}, "invalid_thread_limit"),
            ({"threads": True}, "invalid_thread_limit"),
            ({"threads": 33}, "invalid_thread_limit"),
        ):
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(ValueError, error):
                serve(None, port=12345, **kwargs)

    def test_reader_session_is_process_and_thread_owned(self):
        class Connection:
            def __init__(self):
                self.closed = False

            def execute(self, *_args, **_kwargs):
                return self

            def fetchall(self):
                return [(1,)]

            def close(self):
                self.closed = True

        connection = Connection()
        session = QuackSnapshotSession(
            connection,
            "quack:127.0.0.1:12345",
            "A" * 43,
        )
        self.assertEqual(session.execute("SELECT 1").fetchall(), [(1,)])
        failures = []

        def execute_from_other_thread():
            try:
                session.execute("SELECT 1")
            except BaseException as exc:
                failures.append(exc)

        worker = threading.Thread(target=execute_from_other_thread)
        worker.start()
        worker.join(timeout=5)

        self.assertFalse(worker.is_alive())
        self.assertEqual(len(failures), 1)
        self.assertRegex(str(failures[0]), "quack_reader_thread_mismatch")
        session.close()
        session.close()
        self.assertTrue(connection.closed)
        with self.assertRaisesRegex(RuntimeError, "quack_reader_closed"):
            session.execute("SELECT 1")



class MarketStateQuackTests(unittest.TestCase):
    @staticmethod
    def payload(now: datetime, snapshot_id: str = "snapshot-one") -> dict:
        return {
            "schema_version": "market_state_v1",
            "snapshot_id": snapshot_id,
            "run_id": "capture-run",
            "source_ts": (now - timedelta(seconds=1)).isoformat(),
            "published_at": now.isoformat(),
            "complete": True,
            "decision_eligibility_asserted": False,
            "history_manifest": {"manifest_id": "history-one"},
        }

    def test_market_state_publisher_and_reader_round_trip(self):
        db = sqlite3.connect(":memory:", isolation_level=None)
        publisher = MarketStateSnapshotPublisher(db)
        publisher.initialize()
        published_at = datetime.now(UTC) - timedelta(milliseconds=20)
        payload = self.payload(published_at)
        publisher.publish(payload, max_age_seconds=30)

        result = read_market_state_snapshot(
            db,
            max_age_seconds=30,
            now=published_at + timedelta(seconds=1),
        )
        self.assertEqual(result, payload)
        db.close()

    def test_market_state_publisher_preserves_last_good_slot_on_rejection(self):
        db = sqlite3.connect(":memory:", isolation_level=None)
        publisher = MarketStateSnapshotPublisher(db)
        publisher.initialize()
        published_at = datetime.now(UTC) - timedelta(milliseconds=20)
        valid = self.payload(published_at)
        publisher.publish(valid, max_age_seconds=30)

        next_published_at = datetime.now(UTC) - timedelta(milliseconds=5)
        invalid = self.payload(next_published_at, "snapshot-two")
        invalid["decision_eligibility_asserted"] = True
        with self.assertRaises(MarketStateSnapshotUnavailable):
            publisher.publish(invalid, max_age_seconds=30)

        stored = db.execute("SELECT payload FROM market_state_snapshot_slot WHERE slot = 1").fetchone()
        self.assertEqual(json.loads(stored[0]), valid)
        db.close()

    def test_quack_payload_must_match_the_pinned_file_payload(self):
        payload = self.payload(datetime.now(UTC))
        self.assertEqual(require_exact_market_state_snapshot(payload, dict(payload)), payload)

        altered = dict(payload, complete=False)
        with self.assertRaisesRegex(MarketStateSnapshotUnavailable, "payload_mismatch"):
            require_exact_market_state_snapshot(altered, payload)

    def test_market_state_reader_rejects_stale_or_ineligible_payload(self):
        db = sqlite3.connect(":memory:")
        db.execute(
            "CREATE TABLE market_state_snapshot_slot "
            "(slot INTEGER PRIMARY KEY CHECK(slot=1), payload VARCHAR NOT NULL)"
        )
        now = datetime.now(UTC)
        stale = self.payload(now - timedelta(seconds=10))
        db.execute(
            "INSERT INTO market_state_snapshot_slot VALUES (1, ?)",
            (json.dumps(stale),),
        )
        with self.assertRaisesRegex(MarketStateSnapshotUnavailable, "stale"):
            read_market_state_snapshot(db, max_age_seconds=1, now=now)

        stale["published_at"] = now.isoformat()
        stale["source_ts"] = (now - timedelta(seconds=1)).isoformat()
        stale["decision_eligibility_asserted"] = True
        db.execute("UPDATE market_state_snapshot_slot SET payload = ?", (json.dumps(stale),))
        with self.assertRaisesRegex(MarketStateSnapshotUnavailable, "identity_or_contract"):
            read_market_state_snapshot(db, max_age_seconds=30, now=now)
        db.close()

    def test_market_state_service_is_allowlisted_and_token_is_validated_before_connection_use(self):
        with self.assertRaisesRegex(ValueError, "invalid_quack_token"):
            serve(None, port=12345, service="market_state_snapshot", token="not-a-token")
