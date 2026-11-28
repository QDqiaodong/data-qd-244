"""按需修复承诺（reserve_repair / repair_status）的验收测试。

测试只使用内存中的真实回调记录与独立的半开区间预期，不依赖网络或等待。
关键观察用中文打印：保护接纳结果、计划材料、巡检回调与各阶段实际占用。
"""

import unittest

from schedule import Observation, Schedule


class _Recorder:
    """记录回调事实，并可选择性地让某次回调抛出指定异常。"""

    def __init__(self, label, material=None, fail_phase=None, error=None):
        self.label = label
        self.material = material if material is not None else f"material-{label}"
        self.inspect_calls = []
        self.deliver_calls = []
        self.fail_phase = fail_phase
        self.error = error

    def inspect(self, pool, tick):
        self.inspect_calls.append((pool, tick))
        if self.fail_phase == "inspect":
            raise self.error
        return self.material

    def deliver(self, pool, tick, material):
        self.deliver_calls.append((pool, tick, material))
        if self.fail_phase == "deliver":
            raise self.error


def _register_pools(schedule, *pools):
    """用登记在远期 tick 的旧式维护把池注册进调度器，默认不实际运行。"""
    for pool in pools:
        schedule.add_maintenance(
            f"register-{pool}", first=10_000, period=100, grace=0,
            pool=pool, durations=(1,), action=lambda *args: None)


class RepairPromiseValidationTest(unittest.TestCase):
    def _schedule(self):
        schedule = Schedule()
        _register_pools(schedule, "P", "Q")
        return schedule

    def test_invalid_arguments_raise_and_refusal_runs_nothing(self):
        schedule = self._schedule()
        recorder = _Recorder("A")

        def reserve(**overrides):
            params = dict(
                earliest=0, inspect_by=2, deadline=4, durations=(1, 1),
                pools=(["P"], ["P"]),
                inspect=recorder.inspect, deliver=recorder.deliver)
            params.update(overrides)
            return schedule.reserve_repair("A", **params)

        with self.assertRaises(ValueError):
            reserve(earliest=-1)
        with self.assertRaises(ValueError):
            reserve(inspect_by=5, deadline=4)  # 检查晚于截止
        with self.assertRaises(ValueError):
            reserve(durations=(1,))           # 必须两段
        with self.assertRaises(ValueError):
            reserve(durations=(0, 1))         # 段长必须为正
        with self.assertRaises(ValueError):
            reserve(pools=(["P"],))           # 必须两组池
        with self.assertRaises(ValueError):
            reserve(pools=(["P"], []))        # 组内非空
        with self.assertRaises(ValueError):
            reserve(pools=(["NOPE"], ["P"]))  # 池必须来自旧维护登记
        with self.assertRaises(ValueError):
            reserve(deadline=25)              # 规划窗口超过 24 tick
        with self.assertRaises(ValueError):
            schedule.repair_status("missing")

        # 无法按期完成的请求被拒绝，且不触发任何回调、不留占用。
        impossible = reserve(inspect_by=1, durations=(2, 1))
        self.assertFalse(impossible)
        self.assertEqual(recorder.inspect_calls, [])
        self.assertEqual(recorder.deliver_calls, [])
        self.assertNotIn("A", schedule._repairs)
        self.assertIsNone(schedule._pools["P"].repair)
        print("校验：非法参数抛 ValueError；不可行请求被拒绝且无回调、无占用")

    def test_capacity_limits_three_pools_four_repairs(self):
        schedule = Schedule()
        _register_pools(schedule, "P", "Q", "R", "S")
        noop = (lambda *args: None)

        with self.assertRaises(ValueError):
            schedule.reserve_repair(
                "wide", earliest=0, inspect_by=10, deadline=12,
                durations=(1, 1), pools=(["P", "S"], ["Q", "R"]),
                inspect=noop, deliver=noop)

        for index in range(4):
            self.assertTrue(schedule.reserve_repair(
                f"R{index}", earliest=20 + index, inspect_by=40 + index,
                deadline=42 + index, durations=(1, 1),
                pools=(["P"], ["Q"]), inspect=noop, deliver=noop))
        with self.assertRaises(ValueError):
            schedule.reserve_repair(
                "R4", earliest=60, inspect_by=70, deadline=72,
                durations=(1, 1), pools=(["P"], ["Q"]),
                inspect=noop, deliver=noop)
        print("容量：修复最多涉及三个池、最多四项存续修复")

    def test_reservation_and_protection_run_no_callbacks(self):
        schedule = self._schedule()
        recorder = _Recorder("A")
        self.assertTrue(schedule.reserve_repair(
            "A", earliest=2, inspect_by=4, deadline=6, durations=(1, 1),
            pools=(["P"], ["P"]),
            inspect=recorder.inspect, deliver=recorder.deliver))
        self.assertTrue(schedule.protect("P", 8, 9))
        self.assertEqual(recorder.inspect_calls, [])
        self.assertEqual(recorder.deliver_calls, [])
        print("预约与保护均不运行回调")


class AcceptanceOneTest(unittest.TestCase):
    """验收一：保护端点从 2 改为 3 的接纳差异与真实交付。"""

    def _build(self, protect_end):
        schedule = Schedule()
        _register_pools(schedule, "P")
        q_calls = []
        # Q 的旧维护在 tick 0 实际开工，占用 Q 到 tick 3。
        schedule.add_maintenance(
            "Q-maint", first=0, period=100, grace=0, pool="Q",
            durations=(3,),
            action=lambda due, phase, now: q_calls.append((due, phase, now)))
        recorder = _Recorder("A")
        accepted = schedule.reserve_repair(
            "A", earliest=0, inspect_by=1, deadline=3, durations=(1, 1),
            pools=(["P"], ["P", "Q"]),
            inspect=recorder.inspect, deliver=recorder.deliver)
        return schedule, recorder, q_calls, accepted, protect_end

    def test_protection_end_two_accepted_and_delivery_at_tick_two(self):
        schedule, recorder, q_calls, accepted, protect_end = self._build(2)
        self.assertTrue(accepted)
        self.assertEqual(schedule.advance(0),
                         (Observation("Q-maint", 0, 0, True),))
        protection = schedule.protect("P", 1, protect_end)
        self.assertTrue(protection)
        schedule.advance(1)
        schedule.advance(2)
        schedule.advance(3)

        print(f"[验收一] 保护 P [1,{protect_end}) 实际结果：{protection}")
        print(f"[验收一] 计划材料与交付回调：{recorder.deliver_calls}")
        print(f"[验收一] Q 旧维护实际占用回调：{q_calls}")

        self.assertEqual(recorder.inspect_calls, [("P", 0)])
        # 保护 [1,2) 下，P 的 tick 1 被保护，交付实际在 tick 2 的 P 开始。
        self.assertEqual(recorder.deliver_calls,
                         [("P", 2, "material-A")])
        self.assertEqual(schedule.repair_status("A"), "delivered")
        # Q 的旧占用不被搬动。
        self.assertEqual(q_calls, [(0, 0, 0)])

    def test_protection_end_three_rejected_but_promise_still_delivered(self):
        schedule, recorder, q_calls, accepted, protect_end = self._build(3)
        self.assertTrue(accepted)
        schedule.advance(0)
        protection = schedule.protect("P", 1, protect_end)
        self.assertFalse(protection)
        schedule.advance(1)
        schedule.advance(2)
        schedule.advance(3)

        print(f"[验收一] 保护 P [1,{protect_end}) 实际结果：{protection}")
        print(f"[验收一] 计划材料与交付回调：{recorder.deliver_calls}")
        print(f"[验收一] Q 旧维护实际占用回调：{q_calls}")

        # 拒绝不破坏承诺：A 仍真实交付，且交付回调拿到同一份材料。
        self.assertEqual(recorder.deliver_calls,
                         [("P", 1, "material-A")])
        self.assertEqual(schedule.repair_status("A"), "delivered")
        self.assertEqual(q_calls, [(0, 0, 0)])


class AcceptanceTwoTest(unittest.TestCase):
    """验收二：无物理竞争不得吞掉旧巡检；保护改变可交付池。"""

    def _build(self, with_protection):
        schedule = Schedule()
        _register_pools(schedule, "P")
        patrol_calls = []
        # Q 周期巡检 tick 1 到期、宽限 0、长 1、周期 10。
        schedule.add_maintenance(
            "Q-patrol", first=1, period=10, grace=0, pool="Q",
            durations=(1,),
            action=lambda due, phase, now: patrol_calls.append((due, now)))
        recorder = _Recorder("A")
        schedule.reserve_repair(
            "A", earliest=0, inspect_by=1, deadline=2, durations=(1, 1),
            pools=(["P"], ["P", "Q"]),
            inspect=recorder.inspect, deliver=recorder.deliver)
        schedule.advance(0)
        protection = schedule.protect("P", 1, 2) if with_protection else None
        return schedule, recorder, patrol_calls, protection

    def test_without_protection_patrol_runs_on_idle_pool(self):
        schedule, recorder, patrol, protection = self._build(False)
        at_one = schedule.advance(1)
        at_two = schedule.advance(2)

        print(f"[验收二] 无保护：保护结果={protection}")
        print(f"[验收二] 巡检回调（应在 tick 1 实跑）：{patrol}")
        print(f"[验收二] 交付回调与材料：{recorder.deliver_calls}")

        # A 在 P 交付，Q 没有物理竞争，旧巡检必须真实运行。
        self.assertEqual(recorder.deliver_calls, [("P", 1, "material-A")])
        self.assertEqual(patrol, [(1, 1)])
        self.assertEqual(at_one, (Observation("Q-patrol", 1, 0, True),))
        self.assertEqual(at_two, ())

    def test_with_protection_delivery_moves_to_q_and_patrol_misses(self):
        schedule, recorder, patrol, protection = self._build(True)
        self.assertTrue(protection)
        at_one = schedule.advance(1)
        at_two = schedule.advance(2)

        print(f"[验收二] 加 P [1,2) 保护：保护结果={protection}")
        print(f"[验收二] 巡检回调（tick 1 不应执行）：{patrol}")
        print(f"[验收二] tick 2 观察：{at_two}")
        print(f"[验收二] 交付回调与材料：{recorder.deliver_calls}")

        # 保护可行且被接纳，A 只能从 Q 交付，物理上顶掉 Q 的 tick 1 巡检。
        self.assertEqual(recorder.deliver_calls, [("Q", 1, "material-A")])
        self.assertEqual(patrol, [])
        self.assertEqual(at_one, ())
        self.assertEqual(at_two, (Observation("Q-patrol", 1, 0, False),))
        self.assertEqual(schedule.repair_status("A"), "delivered")


class AcceptanceThreeTest(unittest.TestCase):
    """验收三：共享工作区独占、失败不重跑、工作区可再用、材料互不覆盖。"""

    class _Boom(RuntimeError):
        pass

    def _build(self):
        schedule = Schedule()
        _register_pools(schedule, "P", "Q")
        a_recorder = _Recorder("A", fail_phase="deliver",
                               error=self._Boom("tick 3 delivery failure"))
        # A 检查只能在 P、交付只能在 P；最早 0、检查最晚 tick 1、截止 4。
        schedule.reserve_repair(
            "A", earliest=0, inspect_by=1, deadline=4, durations=(1, 1),
            pools=(["P"], ["P"]),
            inspect=a_recorder.inspect, deliver=a_recorder.deliver)
        self.assertTrue(schedule.protect("P", 1, 3))
        return schedule, a_recorder

    def _reserve_b(self, schedule, recorder, deadline):
        return schedule.reserve_repair(
            "B", earliest=1, inspect_by=5, deadline=deadline,
            durations=(1, 1), pools=(["Q"], ["Q"]),
            inspect=recorder.inspect, deliver=recorder.deliver)

    def test_workspace_exclusivity_failure_and_reuse(self):
        schedule, a_recorder = self._build()
        b_recorder = _Recorder("B")

        rejected = self._reserve_b(schedule, b_recorder, 5)
        accepted = self._reserve_b(schedule, b_recorder, 6)
        print(f"[验收三] B 截止 5 申请结果：{rejected}（应为 False）")
        print(f"[验收三] B 截止 6 申请结果：{accepted}（应为 True）")
        self.assertFalse(rejected)
        self.assertTrue(accepted)

        schedule.advance(0)
        self.assertEqual(schedule.repair_status("A"), "inspected")
        schedule.advance(1)
        schedule.advance(2)
        # A 仍占用工作区期间，B 不得提前开工。
        self.assertEqual(b_recorder.inspect_calls, [])
        print(f"[验收三] tick 2 前 B 检查回调（应为空）：{b_recorder.inspect_calls}")

        with self.assertRaises(self._Boom):
            schedule.advance(3)
        self.assertEqual(schedule.repair_status("A"), "failed")
        # 失败不重跑：同 tick 再推进不再调用 A 的交付。
        schedule.advance(3)
        self.assertEqual(len(a_recorder.deliver_calls), 1)
        self.assertEqual(b_recorder.inspect_calls, [])
        print(f"[验收三] A tick 3 交付回调（失败且不重跑）：{a_recorder.deliver_calls}")

        schedule.advance(4)
        schedule.advance(5)
        print(f"[验收三] B 检查回调（不得早于 tick 4）：{b_recorder.inspect_calls}")
        print(f"[验收三] B 交付回调与材料：{b_recorder.deliver_calls}")

        self.assertEqual(b_recorder.inspect_calls, [("Q", 4)])
        self.assertEqual(b_recorder.deliver_calls, [("Q", 5, "material-B")])
        self.assertEqual(schedule.repair_status("B"), "delivered")
        # 两份材料各自独立，B 不会看到或覆盖 A 的材料。
        self.assertEqual(a_recorder.deliver_calls[0][2], "material-A")
        self.assertEqual(b_recorder.deliver_calls[0][2], "material-B")


class RepairSemanticsTest(unittest.TestCase):
    """区间语义、跳 tick 不回填、失败占用与工作区空档封锁的独立核对。"""

    def test_skipped_time_is_not_backfilled_and_unrun_callbacks_stay_unrun(self):
        schedule = Schedule()
        _register_pools(schedule, "P")
        recorder = _Recorder("A")
        self.assertTrue(schedule.reserve_repair(
            "A", earliest=0, inspect_by=1, deadline=3, durations=(1, 1),
            pools=(["P"], ["P"]),
            inspect=recorder.inspect, deliver=recorder.deliver))
        # 直接跳过检查许可截止：不能伪造阶段。
        schedule.advance(2)
        self.assertEqual(schedule.repair_status("A"), "failed")
        self.assertEqual(recorder.inspect_calls, [])
        self.assertEqual(recorder.deliver_calls, [])
        print("跳 tick：错过检查截止记 failed，不回填、不运行回调")

    def test_inspected_then_skip_past_deadline_fails_without_delivery(self):
        schedule = Schedule()
        _register_pools(schedule, "P")
        recorder = _Recorder("A")
        schedule.reserve_repair(
            "A", earliest=0, inspect_by=2, deadline=3, durations=(1, 1),
            pools=(["P"], ["P"]),
            inspect=recorder.inspect, deliver=recorder.deliver)
        schedule.advance(0)
        self.assertEqual(schedule.repair_status("A"), "inspected")
        schedule.advance(4)  # 跳过交付截止 tick 3
        self.assertEqual(schedule.repair_status("A"), "failed")
        self.assertEqual(recorder.deliver_calls, [])
        print("已检查后跳过截止：未交付即 failed，交付回调未被标记执行")

    def test_workspace_gap_blocks_another_inspection_without_pool_conflict(self):
        schedule = Schedule()
        _register_pools(schedule, "P", "Q", "R")
        # A 在 P 检查、在 Q 交付；两段之间工作区归 A，但没有池被物理占用。
        schedule.reserve_repair(
            "A", earliest=0, inspect_by=1, deadline=4, durations=(1, 1),
            pools=(["P"], ["Q"]),
            inspect=lambda pool, tick: "a",
            deliver=lambda pool, tick, material: None)
        b_recorder = _Recorder("B")
        # B 想在空档 tick 1 于空闲的 R 检查，但工作区仍归 A，紧计划无法接纳。
        tight = schedule.reserve_repair(
            "B", earliest=1, inspect_by=2, deadline=3, durations=(1, 1),
            pools=(["R"], ["R"]),
            inspect=b_recorder.inspect, deliver=b_recorder.deliver)
        self.assertFalse(tight)
        later = schedule.reserve_repair(
            "B", earliest=1, inspect_by=6, deadline=7, durations=(1, 1),
            pools=(["R"], ["R"]),
            inspect=b_recorder.inspect, deliver=b_recorder.deliver)
        self.assertTrue(later)

        schedule.advance(0)
        schedule.advance(1)  # A 在 Q 交付，工作区端点 tick 2
        schedule.advance(2)
        self.assertEqual(b_recorder.inspect_calls, [("R", 2)])
        print("工作区空档：无池物理竞争仍阻止他项先行检查，端点后可交接")

    def test_failed_inspection_holds_occupancy_to_endpoint_and_never_reruns(self):
        schedule = Schedule()
        _register_pools(schedule, "P")
        error = RuntimeError("inspect boom")
        recorder = _Recorder("A", fail_phase="inspect", error=error)
        schedule.reserve_repair(
            "A", earliest=0, inspect_by=2, deadline=4, durations=(1, 1),
            pools=(["P"], ["P"]),
            inspect=recorder.inspect, deliver=recorder.deliver)
        with self.assertRaises(RuntimeError):
            schedule.advance(0)
        self.assertEqual(schedule.repair_status("A"), "failed")
        # 实际占用 [0,1) 保留到端点。
        self.assertEqual(schedule._pools["P"].repair, (0, 1))
        # 同 tick 重推不重跑回调。
        schedule.advance(0)
        self.assertEqual(recorder.inspect_calls, [("P", 0)])
        schedule.advance(1)
        self.assertIsNone(schedule._pools["P"].repair)
        print("检查失败：占用保留到端点后释放，failed 不重跑")

    def test_virtual_planned_occupancy_does_not_block_unrelated_maintenance(self):
        schedule = Schedule()
        _register_pools(schedule, "P", "Q", "R")
        maintenance_calls = []
        # 旧维护在 R 池（与修复的 P/Q 无物理竞争），tick 1 到期宽限 0。
        schedule.add_maintenance(
            "R-job", first=1, period=10, grace=0, pool="R",
            durations=(1,),
            action=lambda due, phase, now: maintenance_calls.append((due, now)))
        schedule.reserve_repair(
            "A", earliest=5, inspect_by=8, deadline=10, durations=(1, 1),
            pools=(["P"], ["Q"]),
            inspect=lambda pool, tick: "m",
            deliver=lambda pool, tick, material: None)
        observation = schedule.advance(1)
        self.assertEqual(observation,
                         (Observation("R-job", 1, 0, True),))
        self.assertEqual(maintenance_calls, [(1, 1)])
        print("预约中的虚拟占用不阻挡无物理竞争池上的旧任务")


if __name__ == "__main__":
    unittest.main(verbosity=2)
