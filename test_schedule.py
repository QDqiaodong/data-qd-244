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
