"""Tests for durable report acceptance and receiver delivery."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from schedule import (
    MAX_REPORT_PAYLOAD,
    Observation,
    ReportConflictError,
    Schedule,
)


PROJECT_ROOT = Path(__file__).resolve().parent


class ScriptedReceiver:
    """In-memory append-only archive with scriptable commit/timeout points."""

    def __init__(self):
        self.records = {}
        self.append_calls = []
        self.lookup_calls = []
        # Optional callables return "before" or "after" to model a timeout.
        self.append_failure = None
        self.lookup_timeout = False

    def append(self, key, payload):
        self.append_calls.append((key, payload))
        failure = None
        if self.append_failure is not None:
            failure = self.append_failure(key, payload)
        if failure == "before":
            raise TimeoutError("append timed out before commit")

        old = self.records.get(key)
        if old is not None and old != payload:
            raise AssertionError("test receiver would overwrite a key")
        self.records[key] = payload

        if failure == "after":
            raise TimeoutError("append timed out after commit")

    def lookup(self, key):
        self.lookup_calls.append(key)
        if self.lookup_timeout:
            raise TimeoutError("lookup timed out")
        return self.records.get(key)


class ReportValidationTest(unittest.TestCase):
    def test_disabled_schedule_keeps_original_unbounded_clock(self):
        schedule = Schedule()
        self.assertEqual(schedule.advance(10**13), ())

    def test_partial_report_configuration_is_invalid(self):
        receiver = ScriptedReceiver()
        with self.assertRaises(ValueError):
            Schedule(report_db="state.db")
        with self.assertRaises(ValueError):
            Schedule(report_agent="agent")
        with self.assertRaises(ValueError):
            Schedule(receiver=receiver)
        with self.assertRaises(ValueError):
            Schedule(report_db="state.db", report_agent="agent")

    def test_report_names_agent_and_plan_bounds(self):
        receiver = ScriptedReceiver()
        schedule = Schedule(
            report_db=":memory:", report_agent="agent", receiver=receiver)

        with self.assertRaises(ValueError):
            Schedule(
                report_db=":memory:", report_agent="x" * 65,
                receiver=receiver)

        invalid_names = ["", "x" * 65, 7, None]
        for name in invalid_names:
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    schedule.add_report(
                        name, first=0, period=1, grace=0,
                        collect=lambda due, now: b"x")

        invalid_plans = [
            dict(first=-1, period=1, grace=0),
            dict(first=True, period=1, grace=0),
            dict(first=0, period=0, grace=0),
            dict(first=0, period=True, grace=0),
            dict(first=0, period=1, grace=-1),
            dict(first=0, period=1, grace=1),
            dict(first=10**12 + 1, period=1, grace=0),
            dict(first=0, period=10**12 + 1, grace=0),
        ]
        for plan in invalid_plans:
            with self.subTest(plan=plan):
                with self.assertRaises(ValueError):
                    schedule.add_report(
                        "bad", collect=lambda due, now: b"x", **plan)

        with self.assertRaises(ValueError):
            schedule.advance(10**12 + 1)

    def test_shared_namespace_and_sixteen_source_limit(self):
        schedule = Schedule()
        schedule.add("shared", first=0, period=1, grace=0,
                     action=lambda due: None)
        reports = Schedule(
            report_db=":memory:", report_agent="agent",
            receiver=ScriptedReceiver())
        reports.add_maintenance(
            "maint", first=0, period=2, grace=0, pool="p",
            durations=(1,), action=lambda due, phase, now: None)

        with self.assertRaises(ValueError):
            reports.add_report(
                "maint", first=0, period=1, grace=0,
                collect=lambda due, now: b"x")

        for index in range(16):
            reports.add_report(
                f"r{index}", first=0, period=100, grace=0,
                collect=lambda due, now: b"x")
        with self.assertRaises(ValueError):
            reports.add_report(
                "r16", first=0, period=100, grace=0,
                collect=lambda due, now: b"x")

        with self.assertRaises(ValueError):
            schedule.add_report(
                "x", first=0, period=1, grace=0,
                collect=lambda due, now: b"x")

    def test_collect_error_or_invalid_bytes_do_not_consume_slot(self):
        receiver = ScriptedReceiver()
        schedule = Schedule(
            report_db=":memory:", report_agent="agent", receiver=receiver)
        calls = []

        def flaky(due, now):
            calls.append((due, now))
            if len(calls) == 1:
                raise RuntimeError("device read failed")
            return b"recovered"

        schedule.add_report("A", first=0, period=10, grace=0, collect=flaky)

        with self.assertRaisesRegex(RuntimeError, "device read failed"):
            schedule.advance(0)
        self.assertEqual(receiver.append_calls, [])
        self.assertEqual(schedule._reports["A"].next_due, 0)

        self.assertEqual(schedule.advance(0), ())
        self.assertEqual(calls, [(0, 0), (0, 0)])
        self.assertEqual(schedule._reports["A"].next_due, 10)
        self.assertEqual(
            receiver.records[("agent", "A", 0)], b"recovered")

        for bad_payload in (b"", b"x" * (MAX_REPORT_PAYLOAD + 1), "text", 8):
            with self.subTest(payload=bad_payload):
                local = Schedule(
                    report_db=":memory:", report_agent="agent",
                    receiver=ScriptedReceiver())
                local.add_report(
                    "B", first=0, period=10, grace=0,
                    collect=lambda due, now, value=bad_payload: value)
                with self.assertRaises(ValueError):
                    local.advance(0)
                self.assertEqual(local._reports["B"].next_due, 0)

    def test_report_collect_is_reentrant_protected(self):
        schedule = Schedule(
            report_db=":memory:", report_agent="agent",
            receiver=ScriptedReceiver())

        def collect(due, now):
            with self.assertRaises(RuntimeError):
                schedule.advance(now + 1)
            with self.assertRaises(RuntimeError):
                schedule.add_report(
                    "inside", first=0, period=1, grace=0,
                    collect=lambda d, n: b"x")
            return b"ok"

        schedule.add_report(
            "A", first=0, period=1, grace=0, collect=collect)
        schedule.advance(0)


class PersistentReportFlowTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / "schedule.sqlite3"
        self.receiver = ScriptedReceiver()

    def make_schedule(self):
        schedule = Schedule(
            report_db=self.db, report_agent="agent", receiver=self.receiver)
        a_calls = []
        b_calls = []

        def collect_a(due, now):
            a_calls.append((due, now))
            return b"A-original-tick-0"

        def collect_b(due, now):
            b_calls.append((due, now))
            return b"B-accepted-tick-1"

        schedule.add_report(
            "A", first=0, period=100, grace=0, collect=collect_a)
        schedule.add_report(
            "B", first=1, period=100, grace=0, collect=collect_b)
        return schedule, a_calls, b_calls

    def restart_with_impostors(self):
        schedule = Schedule(
            report_db=self.db, report_agent="agent", receiver=self.receiver)
        a_calls = []
        b_calls = []

        def collect_a(due, now):
            a_calls.append((due, now))
            return b"A-IMPOSTOR"

        def collect_b(due, now):
            b_calls.append((due, now))
            return b"B-IMPOSTOR"

        schedule.add_report(
            "A", first=0, period=100, grace=0, collect=collect_a)
        schedule.add_report(
            "B", first=1, period=100, grace=0, collect=collect_b)
        return schedule, a_calls, b_calls

    def test_clock_and_append_quota_are_recovered(self):
        schedule = Schedule(
            report_db=self.db, report_agent="agent", receiver=self.receiver)
        schedule.advance(7)
        schedule.close()

        restarted = Schedule(
            report_db=self.db, report_agent="agent", receiver=self.receiver)
        with self.assertRaises(ValueError):
            restarted.advance(6)
        restarted.advance(7)  # same-tick retry remains legal

        restarted._reserve_append_quota(7)
        restarted.close()

        quota_recovery = Schedule(
            report_db=self.db, report_agent="agent", receiver=self.receiver)
        self.assertEqual(quota_recovery._append_tick, 7)
        quota_recovery.advance(7)
        self.assertEqual(self.receiver.append_calls, [])
        quota_recovery.close()

    def test_reserved_but_uncalled_append_loses_only_that_tick(self):
        schedule = Schedule(
            report_db=self.db, report_agent="agent", receiver=self.receiver)
        schedule.add_report(
            "A", first=0, period=100, grace=0,
            collect=lambda due, now: b"A-before-reservation")
        schedule._accept_sample(
            schedule._reports["A"], 0, 100, b"A-reserved-original")
        schedule._reserve_append_quota(0)
        schedule.close()

        restarted = Schedule(
            report_db=self.db, report_agent="agent", receiver=self.receiver)
        restarted.add_report(
            "A", first=0, period=100, grace=0,
            collect=lambda due, now: b"A-IMPOSTOR")
        restarted.advance(0)
        self.assertEqual(self.receiver.append_calls, [])
        self.assertEqual(
            restarted._pending.payload, b"A-reserved-original")

        restarted.advance(1)
        self.assertEqual(
            self.receiver.records[("agent", "A", 0)],
            b"A-reserved-original")
        restarted.close()

    def test_lookup_confirmation_frees_quota_for_b_at_tick_one(self):
        schedule, _, _ = self.make_schedule()
        self.receiver.append_failure = lambda key, payload: "after"
        schedule.advance(0)
        self.assertEqual(
            set(self.receiver.records), {("agent", "A", 0)})
        schedule.close()

        recovered, new_a, new_b = self.restart_with_impostors()
        recovered._reports["B"].collect = lambda due, now: (
            new_b.append((due, now)) or b"B-real-tick-1")
        self.receiver.append_failure = None
        self.assertEqual(recovered.advance(1), ())

        expected = {
            ("agent", "A", 0): b"A-original-tick-0",
            ("agent", "B", 1): b"B-real-tick-1",
        }
        self.assertEqual(self.receiver.records, expected)
        self.assertEqual(new_a, [])
        self.assertEqual(new_b, [(1, 1)])

        append_count = len(self.receiver.append_calls)
        lookup_count = len(self.receiver.lookup_calls)
        recovered.advance(1)
        recovered.advance(1)
        self.assertEqual(len(self.receiver.append_calls), append_count)
        self.assertEqual(len(self.receiver.lookup_calls), lookup_count)
        self.assertEqual(new_b, [(1, 1)])
        recovered.close()

        again, _, again_b = self.restart_with_impostors()
        again.advance(1)
        self.assertEqual(len(self.receiver.append_calls), append_count)
        self.assertEqual(again_b, [])
        again.close()

    def test_successful_duplicate_append_uses_tick_one_quota_for_a(self):
        schedule, _, _ = self.make_schedule()
        self.receiver.append_failure = lambda key, payload: "after"
        schedule.advance(0)
        schedule.close()

        recovered, new_a, new_b = self.restart_with_impostors()
        recovered._reports["B"].collect = lambda due, now: (
            new_b.append((due, now)) or b"B-real-tick-1")
        self.receiver.lookup_timeout = True
        self.receiver.append_failure = None

        recovered.advance(1)
        # Lookup was ambiguous, so the idempotent A append used tick 1's quota.
        # A is acknowledged by the normal duplicate return; B was still
        # accepted at tick 1 and must wait for tick 2.
        self.assertEqual(new_a, [])
        self.assertEqual(new_b, [(1, 1)])
        self.assertEqual(
            self.receiver.records[("agent", "A", 0)], b"A-original-tick-0")
        self.assertNotIn(("agent", "B", 1), self.receiver.records)
        self.assertEqual(recovered._pending.payload, b"B-real-tick-1")

        append_count = len(self.receiver.append_calls)
        recovered.advance(1)
        self.assertEqual(len(self.receiver.append_calls), append_count)
        recovered.close()

        delivered, _, delivered_b = self.restart_with_impostors()
        delivered.advance(2)
        self.assertEqual(delivered_b, [])
        self.assertEqual(
            self.receiver.records[("agent", "B", 1)], b"B-real-tick-1")
        delivered.close()

    def test_precommit_failure_reappends_original_and_b_waits_until_tick_two(self):
        schedule, _, _ = self.make_schedule()
        self.receiver.append_failure = lambda key, payload: "before"
        schedule.advance(0)
        self.assertEqual(self.receiver.records, {})
        schedule.close()

        recovered, new_a, new_b = self.restart_with_impostors()
        # The restarted collectors are deliberately different.  The test's
        # make_schedule payload for B was not used after the simulated crash,
        # so register the real tick-1 collector on this first recovery object.
        recovered._reports["B"].collect = lambda due, now: (
            new_b.append((due, now)) or b"B-real-tick-1")
        self.receiver.append_failure = None
        recovered.advance(1)

        self.assertEqual(new_a, [])
        self.assertEqual(new_b, [(1, 1)])
        self.assertEqual(
            self.receiver.records, {("agent", "A", 0): b"A-original-tick-0"})
        self.assertIsNotNone(recovered._pending)
        self.assertEqual(recovered._pending.payload, b"B-real-tick-1")
        tick_one_appends = [
            call for call in self.receiver.append_calls
            if call[0][2] in (0, 1)
        ]
        # tick 0 A attempt + tick 1 A retry; B's quota is spent by A at tick 1.
        self.assertEqual(len(tick_one_appends), 2)

        append_count = len(self.receiver.append_calls)
        recovered.advance(1)
        self.assertEqual(len(self.receiver.append_calls), append_count)
        recovered.close()

        second, second_a, second_b = self.restart_with_impostors()
        second.advance(2)
        self.assertEqual(second_a, [])
        self.assertEqual(second_b, [])  # retained bytes are delivered
        self.assertEqual(
            self.receiver.records[("agent", "B", 1)], b"B-real-tick-1")
        self.assertEqual(
            self.receiver.records[("agent", "A", 0)], b"A-original-tick-0")
        second.close()

    def test_unknown_state_blocks_b_and_later_tick_expires_it(self):
        self.receiver.records[("agent", "A", 0)] = b"A-original-tick-0"
        schedule, _, b_calls = self.make_schedule()
        self.receiver.append_failure = lambda key, payload: "before"
        schedule.advance(0)  # Times out, while the archive already has A.
        schedule.close()

        self.receiver.lookup_timeout = True
        recovered, _, recovery_b = self.restart_with_impostors()
        recovered._reports["B"].collect = lambda due, now: (
            recovery_b.append((due, now)) or b"B-should-not-be-sampled")

        recovered.advance(1)
        self.assertEqual(recovery_b, [])
        self.assertIsNotNone(recovered._pending)
        self.assertEqual(recovered._pending.name, "A")
        append_count = len(self.receiver.append_calls)

        recovered.advance(1)
        self.assertEqual(recovery_b, [])
        # The second advance is another advance call, so it may query once,
        # but the persisted tick quota forbids another append.
        self.assertEqual(len(self.receiver.append_calls), append_count)
        recovered.close()

        self.receiver.lookup_timeout = False
        self.receiver.append_failure = None
        confirmed, _, tick_two_b = self.restart_with_impostors()
        confirmed._reports["B"].collect = lambda due, now: (
            tick_two_b.append((due, now)) or b"B-too-late")
        confirmed.advance(2)

        self.assertEqual(tick_two_b, [])
        self.assertEqual(confirmed._reports["B"].next_due, 101)
        self.assertNotIn(("agent", "B", 1), self.receiver.records)
        confirmed.close()

    def test_lookup_conflict_is_reported_and_sample_retained(self):
        schedule, _, _ = self.make_schedule()
        self.receiver.append_failure = lambda key, payload: "before"
        schedule.advance(0)
        key = ("agent", "A", 0)
        self.receiver.records[key] = b"different receiver bytes"
        schedule.close()

        recovered, _, _ = self.restart_with_impostors()
        with self.assertRaises((ValueError, RuntimeError, ReportConflictError)):
            recovered.advance(1)
        self.assertIsNotNone(recovered._pending)
        self.assertEqual(
            recovered._pending.payload, b"A-original-tick-0")
        recovered.close()

    def test_old_and_protected_maintenance_coexist_with_timeout_reports(self):
        receiver = ScriptedReceiver()
        receiver.lookup_timeout = True
        receiver.append_failure = lambda key, payload: "before"
        schedule = Schedule(
            report_db=self.db, report_agent="agent", receiver=receiver)
        old_calls = []
        maintenance_calls = []
        schedule.add(
            "old-tick", first=1, period=100, grace=0,
            action=lambda due: old_calls.append(due))
        schedule.add_maintenance(
            "protected-phase", first=1, period=100, grace=10, pool="P",
            durations=(5,),
            action=lambda due, phase, now:
                maintenance_calls.append((due, phase, now)))
        self.assertTrue(schedule.protect("P", 1, 4))

        schedule.add_report(
            "A", first=0, period=100, grace=0,
            collect=lambda due, now: b"persistent-a")

        self.assertEqual(schedule.advance(0), ())
        observations = schedule.advance(1)
        self.assertEqual(
            observations,
            (Observation("old-tick", 1, 0, True),))
        self.assertEqual(old_calls, [1])
        self.assertEqual(maintenance_calls, [])
        self.assertEqual(schedule._pending.name, "A")

        # The half-open window ends at tick 4, and [4, 9) does not cross it.
        observations = schedule.advance(4)
        self.assertEqual(
            observations,
            (Observation("protected-phase", 1, 0, True),))
        self.assertEqual(maintenance_calls, [(1, 0, 4)])
        self.assertEqual(schedule._pending.name, "A")
        self.assertEqual(schedule._append_tick, 4)
        schedule.close()


WORKER_SCRIPT = r'''
import json
import os
from pathlib import Path
import sys

from schedule import Schedule


class FileReceiver:
    def __init__(self, archive_path):
        self.archive_path = Path(archive_path)
        self.log_path = self.archive_path.parent / "calls.jsonl"
        self.collect_path = self.archive_path.parent / "collects.jsonl"

    def _read_archive(self):
        if not self.archive_path.exists():
            return {}
        raw = json.loads(self.archive_path.read_text(encoding="utf-8"))
        return {
            tuple(item["key"]): bytes.fromhex(item["payload_hex"])
            for item in raw
        }

    def _write_archive(self, records):
        items = [
            {"key": list(key), "payload_hex": payload.hex()}
            for key, payload in sorted(records.items())
        ]
        tmp = self.archive_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(items, sort_keys=True), encoding="utf-8")
        fd = os.open(tmp, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self.archive_path)

    def _log(self, path, event):
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(event, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())

    def append(self, key, payload):
        self._log(self.log_path, {
            "tick": int(os.environ["TICK"]),
            "pid": os.getpid(),
            "key": list(key),
            "payload_hex": payload.hex(),
        })
        mode = os.environ.get("CRASH_MODE", "")
        if mode == "pre" and key[1] == "A" and key[2] == 0:
            os._exit(90)

        records = self._read_archive()
        if key in records and records[key] != payload:
            raise ValueError("different bytes already archived")
        records[key] = payload
        self._write_archive(records)

        if mode == "post" and key[1] == "A" and key[2] == 0:
            os._exit(91)

    def lookup(self, key):
        return self._read_archive().get(tuple(key))


def main():
    db_path, archive_path, tick_text, stage = sys.argv[1:5]
    tick = int(tick_text)
    receiver = FileReceiver(archive_path)
    schedule = Schedule(
        report_db=db_path, report_agent="agent", receiver=receiver)

    def log_collect(name, due, now):
        receiver._log(receiver.collect_path, {
            "stage": stage, "name": name, "due": due, "now": now,
            "pid": os.getpid(),
        })

    def collect_a(due, now):
        log_collect("A", due, now)
        if stage == "initial":
            return b"A-original-bytes"
        return b"A-IMPOSTOR-" + stage.encode("ascii")

    def collect_b(due, now):
        log_collect("B", due, now)
        if stage == "tick1":
            return b"B-sampled-exactly-at-tick-1"
        return b"B-IMPOSTOR-" + stage.encode("ascii")

    schedule.add_report(
        "A", first=0, period=100, grace=0, collect=collect_a)
    schedule.add_report(
        "B", first=1, period=100, grace=0, collect=collect_b)

    schedule.advance(tick)
    if os.environ.get("TWICE") == "1":
        schedule.advance(tick)
    schedule.close()


if __name__ == "__main__":
    main()
'''


class CrossProcessPowerLossTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root / "state.sqlite3"
        self.archive = self.root / "receiver" / "archive.json"
        self.archive.parent.mkdir(parents=True)

        # Keep the tiny trusted worker in this test's private temporary
        # directory rather than the system-wide script directory.
        self.worker = self.root / "report_worker.py"
        self.worker.write_text(WORKER_SCRIPT, encoding="utf-8")

    def run_worker(self, tick, stage, *, crash=None, twice=False):
        env = os.environ.copy()
        env["PYTHONPATH"] = (
            str(PROJECT_ROOT) + os.pathsep + env.get("PYTHONPATH", ""))
        env["TICK"] = str(tick)
        env["TWICE"] = "1" if twice else "0"
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        if crash is not None:
            env["CRASH_MODE"] = crash
        else:
            env.pop("CRASH_MODE", None)
        return subprocess.run(
            [sys.executable, str(self.worker), str(self.db),
             str(self.archive), str(tick), stage],
            env=env, capture_output=True, text=True, timeout=10, check=False)

    def read_archive(self):
        if not self.archive.exists():
            return {}
        raw = json.loads(self.archive.read_text(encoding="utf-8"))
        return {
            tuple(item["key"]): bytes.fromhex(item["payload_hex"])
            for item in raw
        }

    def read_jsonl(self, name):
        path = self.archive.parent / name
        if not path.exists():
            return []
        return [
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line
        ]

    def test_committed_a_then_lost_ack_allows_b_in_tick_one(self):
        initial = self.run_worker(0, "initial", crash="post")
        self.assertEqual(initial.returncode, 91, initial.stderr)
        self.assertEqual(
            self.read_archive(),
            {("agent", "A", 0): b"A-original-bytes"})

        recovered = self.run_worker(1, "tick1", twice=True)
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        for stage in ("restart-one", "restart-two"):
            repeated = self.run_worker(1, stage)
            self.assertEqual(repeated.returncode, 0, repeated.stderr)

        self.assertEqual(
            self.read_archive(),
            {
                ("agent", "A", 0): b"A-original-bytes",
                ("agent", "B", 1): b"B-sampled-exactly-at-tick-1",
            })

        calls = self.read_jsonl("calls.jsonl")
        tick_zero = [call for call in calls if call["tick"] == 0]
        tick_one = [call for call in calls if call["tick"] == 1]
        self.assertEqual(len(tick_zero), 1)
        self.assertEqual(len(tick_one), 1)
        self.assertEqual(tick_one[0]["key"], ["agent", "B", 1])
        self.assertEqual(
            tick_one[0]["payload_hex"],
            b"B-sampled-exactly-at-tick-1".hex())

        collects = self.read_jsonl("collects.jsonl")
        b_collects = [item for item in collects if item["name"] == "B"]
        a_after_initial = [
            item for item in collects
            if item["name"] == "A" and item["stage"] != "initial"
        ]
        self.assertEqual(
            [(item["due"], item["now"]) for item in b_collects], [(1, 1)])
        self.assertEqual(a_after_initial, [])

    def test_precommit_crash_reappends_original_a_and_delivers_b_tick_two(self):
        initial = self.run_worker(0, "initial", crash="pre")
        self.assertEqual(initial.returncode, 90, initial.stderr)
        self.assertEqual(self.read_archive(), {})

        recovered = self.run_worker(1, "tick1", twice=True)
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        same_tick_restart = self.run_worker(1, "restart-one")
        self.assertEqual(same_tick_restart.returncode, 0,
                         same_tick_restart.stderr)

        self.assertEqual(
            self.read_archive(),
            {("agent", "A", 0): b"A-original-bytes"})
        tick_one_calls = [
            call for call in self.read_jsonl("calls.jsonl")
            if call["tick"] == 1
        ]
        self.assertEqual(len(tick_one_calls), 1)
        self.assertEqual(tick_one_calls[0]["key"], ["agent", "A", 0])
        self.assertEqual(
            tick_one_calls[0]["payload_hex"], b"A-original-bytes".hex())

        second = self.run_worker(2, "tick2", twice=True)
        self.assertEqual(second.returncode, 0, second.stderr)
        restart_two = self.run_worker(2, "restart-two")
        self.assertEqual(restart_two.returncode, 0, restart_two.stderr)

        archive = self.read_archive()
        self.assertEqual(
            archive,
            {
                ("agent", "A", 0): b"A-original-bytes",
                ("agent", "B", 1): b"B-sampled-exactly-at-tick-1",
            })

        calls = self.read_jsonl("calls.jsonl")
        tick_two_calls = [call for call in calls if call["tick"] == 2]
        self.assertEqual(len(tick_two_calls), 1)
        self.assertEqual(tick_two_calls[0]["key"], ["agent", "B", 1])
        self.assertEqual(
            tick_two_calls[0]["payload_hex"],
            b"B-sampled-exactly-at-tick-1".hex())

        collects = self.read_jsonl("collects.jsonl")
        self.assertEqual(
            [(c["name"], c["due"], c["now"]) for c in collects],
            [("A", 0, 0), ("B", 1, 1)])


if __name__ == "__main__":
    unittest.main()
