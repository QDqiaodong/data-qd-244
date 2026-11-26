from unittest import TestCase

from demo import run
from schedule import Observation, Schedule



class ScheduleTest(TestCase):
    def test_real_maintenance_only_runs_nonexpired_slot(self):
        self.assertEqual(run(), (10, 2, "completed slot 40"))

    def test_boundaries_and_order(self):
        schedule = Schedule()
        called = []
        schedule.add("z", first=4, period=3, grace=1, action=lambda t: called.append(("z", t)))
        schedule.add("a", first=4, period=3, grace=1, action=lambda t: called.append(("a", t)))
        schedule.add("b", first=5, period=3, grace=0, action=lambda t: called.append(("b", t)))
        self.assertEqual(schedule.advance(3), ())
        self.assertEqual(schedule.advance(5), (Observation("a", 4, 0, True),
                                               Observation("z", 4, 0, True),
                                               Observation("b", 5, 0, True)))
        self.assertEqual(called, [("a", 4), ("z", 4), ("b", 5)])
        with self.assertRaises(ValueError):
            schedule.advance(4)

    def test_exception_consumes_attempt_but_not_later_jobs(self):
        schedule = Schedule()
        calls = []

        def fail(t):
            calls.append(t)
            raise RuntimeError("maintenance failed")

        schedule.add("first", first=0, period=10, grace=0, action=fail)
        schedule.add("last", first=0, period=10, grace=0, action=calls.append)
        with self.assertRaisesRegex(RuntimeError, "maintenance failed"):
            schedule.advance(0)
        self.assertEqual(schedule.advance(0), (Observation("last", 0, 0, True),))
        self.assertEqual(schedule.advance(0), ())
        self.assertEqual(calls, [0, 0])

    def test_many_missed_slots_coalesce_without_individual_execution(self):
        schedule = Schedule()
        calls = []
        schedule.add("task", first=1, period=2, grace=0, action=calls.append)
        self.assertEqual(schedule.advance(1_000_001), (Observation("task", 1_000_001, 500_000, True),))
        self.assertEqual(calls, [1_000_001])


def recording_action(calls, label):
    def action(due, phase, now):
        calls.append((label, due, phase, now))
    return action


class MaintenanceProtectionTest(TestCase):
    def test_eager_phase_ends_exactly_at_protection_start(self):
        schedule = Schedule()
        calls = []
        schedule.add_maintenance(
            "A", first=0, period=100, grace=2, pool="P",
            durations=(3, 3), action=recording_action(calls, "A"))
        schedule.add_maintenance(
            "B", first=4, period=100, grace=7, pool="P",
            durations=(1,), action=recording_action(calls, "B"))
        schedule.add_maintenance(
            "Q", first=6, period=100, grace=10, pool="Q",
            durations=(1,), action=recording_action(calls, "Q"))
        schedule.add(
            "old-q", first=6, period=100, grace=10,
            action=lambda due: calls.append(("old", due)))

        self.assertEqual(schedule.advance(0),
                         (Observation("A", 0, 0, True),))
        # [0, 3) and [6, 10) are disjoint half-open intervals.
        self.assertTrue(schedule.protect("P", 6, 10))

        # Eager strategy: start the next phase because [3, 6) does not cross
        # [6, 10).  Continuation has no Observation.
        self.assertEqual(schedule.advance(3), ())
        self.assertEqual(
            [c for c in calls if c[0] == "A"],
            [("A", 0, 0, 0), ("A", 0, 1, 3)])

        # At tick 6 A's hold has ended exactly at the window start.  P's B
        # cannot overlap the window; Q and the legacy job are unaffected.
        self.assertEqual(
            schedule.advance(6),
            (Observation("Q", 6, 0, True),
             Observation("old-q", 6, 0, True)))
        self.assertNotIn(("B", 4, 0, 6), calls)

        # The window has ended at tick 10, so B can make its first attempt.
        self.assertEqual(schedule.advance(10),
                         (Observation("B", 4, 0, True),))
        self.assertEqual(schedule.advance(13), ())

        self.assertEqual(calls, [
            ("A", 0, 0, 0),
            ("A", 0, 1, 3),
            ("Q", 6, 0, 6),
            ("old", 6),
            ("B", 4, 0, 10),
        ])

    def test_missed_phase_boundary_is_not_backfilled_and_waits_out_window(self):
        def build(with_window):
            schedule = Schedule()
            calls = []
            schedule.add_maintenance(
                "A", first=0, period=100, grace=2, pool="P",
                durations=(3, 3), action=recording_action(calls, "A"))
            schedule.add_maintenance(
                "B", first=4, period=100, grace=7, pool="P",
                durations=(1,), action=recording_action(calls, "B"))
            self.assertEqual(schedule.advance(0),
                             (Observation("A", 0, 0, True),))
            if with_window:
                self.assertTrue(schedule.protect("P", 6, 10))
            return schedule, calls

        with self.subTest("protection prevents a crossing 4 to 7 phase"):
            schedule, calls = build(True)
            self.assertEqual(schedule.advance(4), ())
            self.assertEqual([c for c in calls if c[0] == "A"],
                             [("A", 0, 0, 0)])

            self.assertEqual(schedule.advance(6), ())
            self.assertEqual(schedule.advance(10), ())
            # A is resumed at the real tick 10; B's tick-4 slot is then lost.
            self.assertEqual(
                calls,
                [("A", 0, 0, 0), ("A", 0, 1, 10)])
            self.assertEqual(
                schedule.advance(13),
                (Observation("B", 4, 0, False),))
            self.assertNotIn("B", [c[0] for c in calls])

        with self.subTest("without the window the phase starts at real tick 4"):
            schedule, calls = build(False)
            self.assertEqual(schedule.advance(4), ())
            self.assertEqual(
                calls,
                [("A", 0, 0, 0), ("A", 0, 1, 4)])

    def test_protection_coalesces_postponed_slots_and_same_tick_is_idempotent(self):
        schedule = Schedule()
        calls = []
        durations = [1]
        schedule.add_maintenance(
            "timer", first=1, period=4, grace=2, pool="P",
            durations=durations,
            action=recording_action(calls, "timer"))
        durations.append(99)  # Must not affect registration.
        self.assertTrue(schedule.protect("P", 0, 11))

        self.assertEqual(schedule.advance(1), ())
        self.assertEqual(schedule.advance(5), ())
        self.assertEqual(calls, [])

        expected = (Observation("timer", 9, 2, True),)
        self.assertEqual(schedule.advance(11), expected)
        self.assertEqual(calls, [("timer", 9, 0, 11)])

        self.assertEqual(schedule.advance(11), ())
        self.assertEqual(len(calls), 1)

    def test_continuation_failure_holds_pool_and_other_pool_can_retry_same_tick(self):
        schedule = Schedule()
        calls = []

        def a_action(due, phase, now):
            calls.append(("A", due, phase, now))
            if phase == 1:
                raise RuntimeError("phase failed")

        schedule.add_maintenance(
            "A", first=0, period=100, grace=2, pool="P",
            durations=(3, 3), action=a_action)
        schedule.add_maintenance(
            "B", first=4, period=100, grace=7, pool="P",
            durations=(1,), action=recording_action(calls, "B"))
        schedule.add_maintenance(
            "C", first=3, period=100, grace=10, pool="Q",
            durations=(1,), action=recording_action(calls, "C"))

        self.assertEqual(schedule.advance(0),
                         (Observation("A", 0, 0, True),))

        with self.assertRaisesRegex(RuntimeError, "phase failed"):
            schedule.advance(3)
        self.assertEqual(
            calls, [("A", 0, 0, 0), ("A", 0, 1, 3)])

        # The failed phase occupies [3, 6); [4, 8) intersects it.  False must
        # not leave a promise behind.
        self.assertFalse(schedule.protect("P", 4, 8))
        self.assertTrue(schedule.protect("P", 10, 11))

        # The exception did not consume C; re-advancing at the same tick runs
        # the other pool's task.
        self.assertEqual(schedule.advance(3),
                         (Observation("C", 3, 0, True),))
        self.assertEqual(
            calls[-1], ("C", 3, 0, 3))

        self.assertEqual(schedule.advance(4), ())
        self.assertEqual(schedule.advance(5), ())
        self.assertNotIn(("B", 4, 0, 4), calls)
        self.assertNotIn(("B", 4, 0, 5), calls)

        # The failure hold ends at tick 6.  B can start then, and A is never
        # called again.
        self.assertEqual(schedule.advance(6),
                         (Observation("B", 4, 0, True),))
        self.assertEqual(schedule.advance(6), ())
        self.assertEqual([c for c in calls if c[0] == "A"],
                         [("A", 0, 0, 0), ("A", 0, 1, 3)])
        self.assertIn(("B", 4, 0, 6), calls)

    def test_nonfitting_candidate_does_not_block_fitting_same_pool_candidate(self):
        schedule = Schedule()
        calls = []
        schedule.add_maintenance(
            "long", first=0, period=100, grace=10, pool="P",
            durations=(6,), action=recording_action(calls, "long"))
        schedule.add_maintenance(
            "short", first=0, period=100, grace=10, pool="P",
            durations=(1,), action=recording_action(calls, "short"))
        self.assertTrue(schedule.protect("P", 5, 10))

        self.assertEqual(schedule.advance(0),
                         (Observation("short", 0, 0, True),))
        self.assertEqual(calls, [("short", 0, 0, 0)])

        # Once short's [0, 1) hold ends, long [1, 7) still crosses [5, 10).
        self.assertEqual(schedule.advance(1), ())
        self.assertEqual([c[0] for c in calls], ["short"])

    def test_declaration_validation_limits_and_shared_namespace(self):
        schedule = Schedule()

        with self.assertRaises(ValueError):
            schedule.protect("missing", 0, 1)

        schedule.add_maintenance(
            "one", first=0, period=2, grace=1, pool="P",
            durations=[1], action=lambda *args: None)

        with self.assertRaises(ValueError):
            schedule.add("one", first=0, period=2, grace=1,
                         action=lambda due: None)
        with self.assertRaises(ValueError):
            schedule.add_maintenance(
                "two", first=True, period=2, grace=1, pool="P",
                durations=[1], action=lambda *args: None)
        with self.assertRaises(ValueError):
            schedule.add_maintenance(
                "three", first=0, period=2, grace=1, pool="P",
                durations=[0], action=lambda *args: None)
        with self.assertRaises(ValueError):
            schedule.add_maintenance(
                "four", first=0, period=2, grace=1, pool="P",
                durations=[1_000_001], action=lambda *args: None)
        with self.assertRaises(ValueError):
            schedule.add_maintenance(
                "five", first=0, period=2, grace=1, pool="P",
                durations=[1] * 17, action=lambda *args: None)
        with self.assertRaises(ValueError):
            schedule.add_maintenance(
                "six", first=10**12 + 1, period=2, grace=1, pool="P",
                durations=[1], action=lambda *args: None)
        with self.assertRaises(ValueError):
            schedule.protect("P", True, 5)
        with self.assertRaises(ValueError):
            schedule.protect("P", -1, 5)
        with self.assertRaises(ValueError):
            schedule.protect("P", 5, 5)
        with self.assertRaises(ValueError):
            schedule.protect("P", 0, 10**12 + 1)

        self.assertTrue(schedule.protect("P", 1, 2))
        self.assertFalse(schedule.protect("P", 2, 3))

    def test_callbacks_cannot_reenter_or_change_schedule(self):
        schedule = Schedule()

        def action(due, phase, now):
            with self.assertRaises(RuntimeError):
                schedule.advance(now + 1)
            with self.assertRaises(RuntimeError):
                schedule.protect("P", now + 1, now + 2)
            with self.assertRaises(RuntimeError):
                schedule.add_maintenance(
                    "inside", first=0, period=2, grace=0, pool="P",
                    durations=(1,), action=lambda *args: None)

        schedule.add_maintenance(
            "outer", first=0, period=2, grace=0, pool="P",
            durations=(1,), action=action)
        self.assertEqual(schedule.advance(0),
                         (Observation("outer", 0, 0, True),))

    def test_capacity_limits(self):
        schedule = Schedule()
        noop = lambda *args: None  # noqa: E731

        for i in range(64):
            schedule.add_maintenance(
                f"pool-task-{i}", first=0, period=1000, grace=0,
                pool=f"pool-{i}", durations=(1,), action=noop)
        with self.assertRaises(ValueError):
            schedule.add_maintenance(
                "65th-pool", first=0, period=1000, grace=0,
                pool="new-pool", durations=(1,), action=noop)

        for i in range(256 - 64):
            schedule.add_maintenance(
                f"same-pool-{i}", first=0, period=1000, grace=0,
                pool="pool-0", durations=(1,), action=noop)
        with self.assertRaises(ValueError):
            schedule.add_maintenance(
                "257th-task", first=0, period=1000, grace=0,
                pool="pool-0", durations=(1,), action=noop)
