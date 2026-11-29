import sqlite3
import threading
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from nse_quant.market_data.quack_snapshot_boundary import (
    QuackSnapshotSession,
    SnapshotPublisher,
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
            serve(None, port=12345, service="unknown")  # type: ignore[arg-type]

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
            with self.subTest(kwargs=kwargs):
                with self.assertRaisesRegex(ValueError, error):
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
