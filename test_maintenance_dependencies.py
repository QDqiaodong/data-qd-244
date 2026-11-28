"""维护前置依赖（requires / max_age）与不可变校验版本令牌的验收测试。

只使用标准库与内存中的真实阶段回调、可控版本数据源，无网络、无等待。
实现统一采用**路线甲（固定并保留不可变前置版本）**：下游开始时冻结一个
``CompletionToken`` 并在版本源上保留对应版本，全部阶段只读取该令牌中的
同一版本，同槽只发布一次，最终阶段完成后才释放保留。
关键事实用中文打印：校验令牌、各阶段实际读取版本、保留/释放与唯一发布。
"""

import unittest

from schedule import (
    CompletionToken,
    Observation,
    PrerequisiteVersion,
    Schedule,
)


class VersionedSource:
    """记录版本的可控数据源：保留计数阻止清理，发布每槽至多一次。"""

    def __init__(self, initial_version):
        self._current = initial_version
        self.versions = {initial_version: f"payload-of-{initial_version}"}
        self.retain_counts = {initial_version: 0}
        self.events = []          # ("retain"|"release"|"read"|"publish", ...)
        self.cleaned = set()
        self.published = []       # (slot_due, version, content)

    # -- 调度器要求的四个接口 --
    def current_version(self):
        return self._current

    def read(self, version):
        if self.retain_counts.get(version, 0) <= 0 and version != self._current:
            raise AssertionError(f"读取了未保留且已不是当前的版本 {version}")
        self.events.append(("read", version))
        return self.bytes_for(version)

    def retain(self, version):
        if version not in self.versions:
            raise KeyError(version)
        self.retain_counts[version] = self.retain_counts.get(version, 0) + 1
        self.events.append(("retain", version, self.retain_counts[version]))

    def release(self, version):
        count = self.retain_counts.get(version, 0)
        if count <= 0:
            raise AssertionError(f"版本 {version} 被重复或提前释放")
        self.retain_counts[version] = count - 1
        self.events.append(("release", version, count - 1))

    # -- 测试控制面 --
    def publish_new_version(self, version):
        self.versions[version] = f"payload-of-{version}"
        self.retain_counts[version] = 0
        self._current = version

    def bytes_for(self, version):
        return self.versions[version].encode()

    def cleanup_old_versions(self):
        """模拟存储压实：只允许回收完全没有保留的旧版本。"""
        before = set(self.cleaned)
        for version in list(self.versions):
            if version == self._current:
                continue
            if self.retain_counts.get(version, 0) == 0:
                del self.versions[version]
                self.cleaned.add(version)
        return sorted(self.cleaned - before)

    def publish(self, due, version):
        """下游的唯一发布出口；同一计划槽发布第二次即测试失败。"""
        if any(slot == due for slot, _, _ in self.published):
            raise AssertionError(f"计划槽 {due} 被重复发布")
        content = self.bytes_for(version)
        self.published.append((due, version, content))
        self.events.append(("publish", due, version))
        return content

    def retained(self, version):
        return self.retain_counts.get(version, 0) > 0


def make_verifier(source, log, fail_at=None, error=None):
    """校验任务 V 的阶段回调：完整成功即确认数据源当前版本。"""

    def action(due, phase, now):
        log.append(("V", due, phase, now))
        if fail_at == (due, phase):
            raise error
    return action


def make_compactor(source, log):
    """压实任务 C 的阶段回调：每个阶段实读令牌中的同一版本，末段发布。"""

    def action(due, phase, now, token):
        if not isinstance(token, CompletionToken):
            raise AssertionError("依赖任务必须收到 CompletionToken")
        version = token.version_of("V")
        # 真实读取被保留的不可变版本。
        source.read(version)
        log.append(("C", due, phase, now, tuple(token.prerequisite_names),
                    version))
        # 只在最终阶段发布完整结果，同一计划槽至多一次。
        if phase == 1:
            source.publish(due, version)
    return action


def build_route_a_scenario(*, verifier_failure=None):
    """构造题面时间线：V 两段确认版本，C 两段压实，边界在 tick 2 与 tick 4。

    槽位安排：
      tick 0  V 首段（尝试开始）
      tick 1  V 末段完整成功 -> g0
      tick 2  V 新尝试首段；C 首段持 g0 令牌开始（两阶段边界之一）
      tick 3  V 新尝试末段 -> g1（或按用例抛指定异常）
      tick 4  C 末段：路线甲仍从 g0 完成唯一发布（两阶段边界之二）
    """
    schedule = Schedule()
    source = VersionedSource("g0")
    v_log = []
    c_log = []
    error = RuntimeError("verifier blew up")
    fail_at = (2, 1) if verifier_failure else None

    schedule.add_maintenance(
        "V", first=0, period=2, grace=1, pool="verify",
        durations=(1, 1), action=make_verifier(
            source, v_log, fail_at=fail_at, error=error))
    schedule.attach_version_source("V", source)
    schedule.add_maintenance(
        "C", first=2, period=100, grace=10, pool="compact",
        durations=(2, 1), action=make_compactor(source, c_log),
        requires=("V",), max_age=10**6)

    # 无关旧式任务与另一池维护，必须照常推进。
    legacy_calls = []
    schedule.add("old", first=0, period=100, grace=10,
                 action=lambda due: legacy_calls.append(due))
    other_calls = []
    schedule.add_maintenance(
        "D", first=0, period=100, grace=10, pool="other",
        durations=(1,),
        action=lambda due, phase, now: other_calls.append((due, phase, now)))
    return schedule, source, v_log, c_log, legacy_calls, other_calls, error


class RouteATokenTimelineTest(unittest.TestCase):
    def test_g0_pinned_across_new_verifier_version_and_published_once(self):
        schedule, source, v_log, c_log, legacy, other, _ = \
            build_route_a_scenario()

        # tick 0：V 首段开始；V 尚未完整成功，C 没有可消费的槽。
        self.assertEqual(schedule.advance(0),
                         (Observation("D", 0, 0, True),
                          Observation("V", 0, 0, True),
                          Observation("old", 0, 0, True)))
        self.assertEqual(c_log, [])
        self.assertFalse(source.retained("g0"))

        # tick 1：V 末段完整成功确认 g0（续段不产生 Observation）；
        # C 的首槽 due=2 尚未到期。
        self.assertEqual(schedule.advance(1), ())
        self.assertEqual(
            schedule._maintenance["V"].latest_attempt.state, "succeeded")
        self.assertEqual(
            schedule._maintenance["V"].latest_attempt.version, "g0")
        self.assertEqual(c_log, [])

        # tick 2：V 新尝试首段与 C 首段同时进行；C 冻结 g0 令牌。
        obs2 = schedule.advance(2)
        self.assertEqual(obs2, (Observation("C", 2, 0, True),
                                Observation("V", 2, 0, True)))
        token_seen = schedule._pools["compact"].run.token
        self.assertIsInstance(token_seen, CompletionToken)
        self.assertEqual(token_seen.prerequisite_names, ("V",))
        self.assertEqual(token_seen.version_of("V"), "g0")
        self.assertEqual(token_seen.due, 2)
        self.assertEqual(token_seen.started_at, 2)
        self.assertEqual(token_seen.completed_at_of("V"), 1)
        self.assertEqual(token_seen.due_of("V"), 0)
        self.assertIsInstance(token_seen.prerequisites[0], PrerequisiteVersion)
        self.assertTrue(source.retained("g0"))
        self.assertEqual(c_log[-1][:5], ("C", 2, 0, 2, ("V",)))
        self.assertEqual(c_log[-1][5], "g0")
        print("[路线甲] tick2 令牌：", token_seen, "；g0 保留计数：",
              source.retain_counts["g0"])

        # V 的新尝试已开始：旧成功对“尚未开始”的下游即刻失效；C 已开始，
        # 其冻结令牌不受影响。
        self.assertEqual(schedule._maintenance["V"].latest_attempt.state,
                         "running")
        # 即使此刻做清理，g0 因保留而不能被回收（保留资源未提前释放）。
        self.assertEqual(source.cleanup_old_versions(), [])
        self.assertIn("g0", source.versions)

        # tick 3：V 新尝试完整成功产生 g1（续段无 Observation）；
        # C 首段 hold 到 tick 4，无续段。
        source.publish_new_version("g1")
        self.assertEqual(schedule.advance(3), ())
        self.assertEqual(
            schedule._maintenance["V"].latest_attempt.version, "g1")
        self.assertIs(schedule._pools["compact"].run.token, token_seen)
        self.assertTrue(source.retained("g0"))
        self.assertFalse(source.retained("g1"))
        print("[路线甲] tick3 新版本 g1 已确认；C 仍固定 g0，g0 保留：",
              source.retain_counts["g0"])

        # tick 4：C 末段从 g0 完成，整个生命周期只发布一次；
        # V 的下一周期槽（due=4）同 tick 正常开始，互不干扰。
        self.assertEqual(schedule.advance(4),
                         (Observation("V", 4, 0, True),))
        c_phases = [entry[2] for entry in c_log]
        self.assertEqual(c_phases, [0, 1])
        self.assertTrue(all(entry[5] == "g0" for entry in c_log),
                        "压实各阶段只能读取令牌固定的 g0，不得混入 g1")
        self.assertEqual(source.published, [(2, "g0", source.bytes_for("g0"))])
        # 发布完成即释放保留；g1 从未被该槽保留。
        self.assertFalse(source.retained("g0"))
        self.assertEqual(
            [e for e in source.events if e[0] == "release"],
            [("release", "g0", 0)])
        print("[路线甲] tick4 阶段读取版本：", [e[5] for e in c_log],
              "；唯一发布：", source.published, "；释放后 g0 保留：",
              source.retain_counts["g0"])

        # 同 tick 重推：无重复阶段、无重复发布。
        self.assertEqual(schedule.advance(4), ())
        self.assertEqual(len(c_log), 2)
        self.assertEqual(len(source.published), 1)

        # 无关任务全程按原语义推进。
        self.assertEqual(legacy, [0])
        self.assertEqual(other, [(0, 0, 0)])
        self.assertEqual(v_log[:4], [("V", 0, 0, 0), ("V", 0, 1, 1),
                                     ("V", 2, 0, 2), ("V", 2, 1, 3)])
        self.assertEqual(v_log[4], ("V", 4, 0, 4))

    def test_verifier_failure_propagates_while_pinned_g0_compacts_once(self):
        schedule, source, v_log, c_log, legacy, other, error = \
            build_route_a_scenario(verifier_failure=True)

        schedule.advance(0)
        schedule.advance(1)  # g0 完整成功
        # tick 2：C 首段冻结并保留 g0；V 新尝试首段同时开始。
        self.assertEqual(schedule.advance(2),
                         (Observation("C", 2, 0, True),
                          Observation("V", 2, 0, True)))
        self.assertTrue(source.retained("g0"))

        # tick 3：V 新尝试末段按原契约抛出指定异常。
        source.publish_new_version("g1")
        with self.assertRaisesRegex(RuntimeError, "verifier blew up"):
            schedule.advance(3)
        failed_attempt = schedule._maintenance["V"].latest_attempt
        self.assertEqual(failed_attempt.state, "failed")
        self.assertIsNone(failed_attempt.version)
        # 失败的末段回调确实被调用并抛出，但失败尝试绝不冒充 g1。
        self.assertEqual(v_log[-1], ("V", 2, 1, 3))
        self.assertNotIn("g1", [v for _, _, v in source.published])

        # 同 tick 重推：失败不重跑，C 仍暂停等待 tick 4，无发布。
        self.assertEqual(schedule.advance(3), ())
        self.assertEqual(source.published, [])
        run = schedule._pools["compact"].run
        self.assertIsNotNone(run)
        self.assertEqual(run.token.version_of("V"), "g0")
        self.assertTrue(source.retained("g0"))

        # tick 4：路线甲只完成仍被固定保留且完整的 g0 结果；
        # V 的下一周期槽同 tick 照常开始（失败槽不重试，新槽不受影响）。
        self.assertEqual(schedule.advance(4),
                         (Observation("V", 4, 0, True),))
        self.assertTrue(all(entry[5] == "g0" for entry in c_log))
        self.assertEqual(source.published, [(2, "g0", source.bytes_for("g0"))])
        self.assertFalse(source.retained("g0"))
        self.assertEqual(legacy, [0])
        self.assertEqual(other, [(0, 0, 0)])
        print("[路线甲-失败] V 异常原样传播；C 仅完成固定 g0 唯一发布：",
              source.published)


class PrerequisiteGatingTest(unittest.TestCase):
    def _setup(self, max_age):
        schedule = Schedule()
        source = VersionedSource("g0")
        calls = []

        def verify(due, phase, now):
            calls.append(("V", due, phase, now))

        def compact(due, phase, now, token):
            calls.append(("C", due, phase, now,
                          token.version_of("V")))

        # V 的周期取得足够大，使失败/成功场景里 tick 0 之后不会再有新槽。
        schedule.add_maintenance(
            "V", first=0, period=100, grace=3, pool="vp",
            durations=(1,), action=verify)
        schedule.attach_version_source("V", source)
        schedule.add_maintenance(
            "C", first=0, period=8, grace=3, pool="cp",
            durations=(1,), action=compact,
            requires=("V",), max_age=max_age)
        return schedule, source, calls

    def test_blocked_inside_grace_does_not_consume_then_observes_once_after(self):
        schedule, source, calls = self._setup(max_age=None)

        # tick 0：V 尚未成功，C 在宽限内被阻塞：无回调、无观察、槽未消费。
        self.assertEqual(schedule.advance(0),
                         (Observation("V", 0, 0, True),))
        self.assertEqual([c for c in calls if c[0] == "C"], [])
        self.assertEqual(schedule._maintenance["C"].next_due, 0)

        # tick 1：V 完整成功，C 立刻以 g0 令牌开始并消费槽 0。
        self.assertEqual(schedule.advance(1),
                         (Observation("C", 0, 0, True),))
        self.assertEqual(calls[-1], ("C", 0, 0, 1, "g0"))
        self.assertEqual(schedule._maintenance["C"].next_due, 8)
        self.assertFalse(source.retained("g0"))  # 单阶段完成即释放

    def test_expired_while_blocked_observes_exactly_once_without_callback(self):
        schedule, source, calls = self._setup(max_age=None)

        # V 永远不成功（让其首段失败），C 槽 0 宽限到 tick 3。
        def boom(due, phase, now):
            raise RuntimeError("no verification")
        schedule._maintenance["V"].action = boom
        with self.assertRaises(RuntimeError):
            schedule.advance(0)
        self.assertEqual(schedule.advance(0), ())  # 同 tick 重推不补
        self.assertEqual(schedule.advance(1), ())
        self.assertEqual(schedule.advance(2), ())
        # tick 3 仍在宽限（now-due == grace 不算过期）：只阻塞。
        self.assertEqual(schedule.advance(3), ())
        self.assertEqual(schedule._maintenance["C"].next_due, 0)
        # tick 4 过宽限：按原规则只观察一次 ran=False，不调用回调。
        self.assertEqual(schedule.advance(4),
                         (Observation("C", 0, 0, False),))
        self.assertEqual(schedule._maintenance["C"].next_due, 8)
        self.assertEqual([c for c in calls if c[0] == "C"], [])
        self.assertEqual(schedule.advance(4), ())

    def test_max_age_equality_boundary_authorizes_but_one_tick_later_expires(self):
        schedule, source, calls = self._setup(max_age=2)
        schedule.advance(0)  # V 于 tick 0 完整成功 g0

        # now - completed_at == max_age（等值边界）：授权。
        self.assertEqual(schedule.advance(2),
                         (Observation("C", 0, 0, True),))
        self.assertEqual(calls[-1], ("C", 0, 0, 2, "g0"))

    def test_max_age_one_tick_past_boundary_blocks_then_expires_observes(self):
        schedule, source, calls = self._setup(max_age=2)
        schedule.advance(0)  # completed_at = 0
        # tick 1、2 在宽限/新鲜度内但先不推进 C：用保护窗口占住 cp 池。
        self.assertTrue(schedule.protect("cp", 0, 3))
        self.assertEqual(schedule.advance(1), ())
        self.assertEqual(schedule.advance(2), ())
        # tick 3：窗口结束，但新鲜度 3 > max_age 2，前置不再授权，C 阻塞。
        self.assertEqual(schedule.advance(3), ())
        self.assertEqual([c for c in calls if c[0] == "C"], [])
        # tick 4 过宽限：按原规则只观察一次 ran=False（V 的远期槽不在此前）。
        self.assertEqual(schedule.advance(4),
                         (Observation("C", 0, 0, False),))
        self.assertEqual([c for c in calls if c[0] == "C"], [])

    def test_max_age_zero_means_same_tick_only(self):
        schedule, source, calls = self._setup(max_age=0)
        schedule.advance(0)  # V tick 0 成功
        # 同 tick 重推：C 可在 tick 0 同 tick 开始（等值 0 授权）。
        self.assertEqual(schedule.advance(0),
                         (Observation("C", 0, 0, True),))
        self.assertEqual(calls[-1], ("C", 0, 0, 0, "g0"))

    def test_running_or_failed_prerequisite_never_authorizes(self):
        schedule = Schedule()
        source = VersionedSource("g0")
        log = []
        schedule.add_maintenance(
            "V", first=0, period=10, grace=9, pool="vp",
            durations=(1, 1), action=lambda *a: log.append(("V", a)))
        schedule.attach_version_source("V", source)
        schedule.add_maintenance(
            "C", first=0, period=10, grace=9, pool="cp",
            durations=(1,), action=lambda *a: log.append(("C", a)),
            requires=("V",))
        # V 首段返回只是 running，不是完整成功。
        self.assertEqual(schedule.advance(0),
                         (Observation("V", 0, 0, True),))
        self.assertEqual(schedule.advance(0), ())
        self.assertEqual([c for c in log if c[0] == "C"], [])

        # 让 V 末段失败：失败结果同样不授权。
        def fail(due, phase, now):
            raise RuntimeError("v-fail")
        schedule._maintenance["V"].action = fail
        with self.assertRaisesRegex(RuntimeError, "v-fail"):
            schedule.advance(1)
        self.assertEqual(schedule.advance(1), ())
        self.assertEqual([c for c in log if c[0] == "C"], [])

    def test_new_attempt_invalidates_old_success_for_unstarted_downstream(self):
        schedule = Schedule()
        source = VersionedSource("g0")
        log = []
        # V 为两段任务：槽 0 在 tick 0/1 完整成功 g0；下一槽 due=3 的新尝试
        # 从 tick 3 开始并持续到 tick 5。C 的首槽 due=4 落在 V 新尝试的
        # 进行中：即使池完全空闲、g0 仍在新鲜度内，running 的新尝试也让
        # g0 旧成功对“尚未开始”的 C 即刻失效。
        schedule.add_maintenance(
            "V", first=0, period=3, grace=2, pool="pv",
            durations=(1, 1),
            action=lambda d, p, n: log.append(("V", d, p, n)))
        schedule.attach_version_source("V", source)
        schedule.add_maintenance(
            "C", first=4, period=100, grace=6, pool="pc",
            durations=(1,),
            action=lambda d, p, n, t: log.append(("C", d, p, n,
                                                  t.version_of("V"))),
            requires=("V",))
        self.assertEqual(schedule.advance(0),
                         (Observation("V", 0, 0, True),))
        self.assertEqual(schedule.advance(1), ())  # V 完整成功 g0
        self.assertEqual(
            schedule._maintenance["V"].latest_attempt.state, "succeeded")
        # tick 3：V 新尝试首段开始，g0 旧成功立即被新 running 尝试取代。
        self.assertEqual(schedule.advance(3),
                         (Observation("V", 3, 0, True),))
        self.assertEqual(
            schedule._maintenance["V"].latest_attempt.state, "running")
        # 新校验在末段确认前发布 g1。
        source.publish_new_version("g1")
        # tick 4：V 末段完成并确认 g1；本 tick 的候选清单在执行前构建，
        # 那时 V 仍在进行中，所以 C 不产生条目：无回调、槽不消费、不占池。
        self.assertEqual(schedule.advance(4), ())
        self.assertEqual([c for c in log if c[0] == "C"], [])
        self.assertEqual(schedule._maintenance["C"].next_due, 4)
        self.assertIsNone(schedule._pools["pc"].run)
        self.assertEqual(
            schedule._maintenance["V"].latest_attempt.state, "succeeded")
        self.assertEqual(
            schedule._maintenance["V"].latest_attempt.version, "g1")
        # tick 5：C 只能凭新成功的 g1 令牌开始，g0 旧成功永不复活。
        self.assertEqual(schedule.advance(5),
                         (Observation("C", 4, 0, True),))
        self.assertEqual(log[-1], ("C", 4, 0, 5, "g1"))


class DependencyDeclarationValidationTest(unittest.TestCase):
    def _schedule_with_v(self):
        schedule = Schedule()
        source = VersionedSource("g0")
        schedule.add_maintenance(
            "V", first=0, period=10, grace=0, pool="vp",
            durations=(1,), action=lambda *a: None)
        schedule.attach_version_source("V", source)
        return schedule, source

    def test_unknown_duplicate_self_and_bad_max_age_rejected(self):
        schedule, _ = self._schedule_with_v()

        with self.assertRaisesRegex(ValueError, "unregistered"):
            schedule.add_maintenance(
                "C1", first=0, period=10, grace=0, pool="cp",
                durations=(1,), action=lambda *a: None,
                requires=("ghost",))
        with self.assertRaisesRegex(ValueError, "unique"):
            schedule.add_maintenance(
                "C2", first=0, period=10, grace=0, pool="cp",
                durations=(1,), action=lambda *a: None,
                requires=("V", "V"))
        with self.assertRaisesRegex(ValueError, "itself"):
            schedule.add_maintenance(
                "C3", first=0, period=10, grace=0, pool="cp",
                durations=(1,), action=lambda *a: None,
                requires=("C3",))
        with self.assertRaisesRegex(ValueError, "max_age"):
            schedule.add_maintenance(
                "C4", first=0, period=10, grace=0, pool="cp",
                durations=(1,), action=lambda *a: None, max_age=3)
        for bad_age in (True, False, -1, 10**12 + 1, 1.5, "3"):
            with self.assertRaises(ValueError):
                schedule.add_maintenance(
                    f"C-bad-{bad_age!r}", first=0, period=10, grace=0,
                    pool="cp", durations=(1,), action=lambda *a: None,
                    requires=("V",), max_age=bad_age)
        with self.assertRaisesRegex(ValueError, "list or tuple"):
            schedule.add_maintenance(
                "C5", first=0, period=10, grace=0, pool="cp",
                durations=(1,), action=lambda *a: None, requires="V")

    def test_boundary_max_age_values_accepted(self):
        schedule, _ = self._schedule_with_v()
        for age in (0, 10**12):
            schedule.add_maintenance(
                f"C-ok-{age}", first=0, period=10, grace=0, pool=f"p{age}",
                durations=(1,), action=lambda *a: None,
                requires=("V",), max_age=age)

    def test_prerequisite_without_version_source_rejected_at_first_advance(self):
        schedule = Schedule()
        schedule.add_maintenance(
            "V", first=0, period=10, grace=0, pool="vp",
            durations=(1,), action=lambda *a: None)
        schedule.add_maintenance(
            "C", first=0, period=10, grace=0, pool="cp",
            durations=(1,), action=lambda *a: None, requires=("V",))
        with self.assertRaisesRegex(ValueError, "version source"):
            schedule.advance(0)

    def test_cycle_guard_rejects_any_reachable_cycle(self):
        schedule, _ = self._schedule_with_v()
        # 手工构造最终有环的图（正常登记顺序无法形成前向环，这里验证守卫）。
        a = schedule._maintenance["V"]
        schedule._maintenance["X"] = type(a)(
            name="X", first=0, period=10, grace=0, pool="px",
            durations=(1,), action=lambda *a: None, next_due=0,
            requires=("Y",), version_source=object())
        schedule._maintenance["Y"] = type(a)(
            name="Y", first=0, period=10, grace=0, pool="py",
            durations=(1,), action=lambda *a: None, next_due=0,
            requires=("X",), version_source=object())
        with self.assertRaisesRegex(ValueError, "cycle"):
            schedule.advance(0)

    def test_no_dependency_keeps_legacy_callback_signature(self):
        schedule = Schedule()
        seen = []
        schedule.add_maintenance(
            "S", first=0, period=10, grace=0, pool="p",
            durations=(1, 1),
            action=lambda due, phase, now: seen.append((due, phase, now)))
        schedule.advance(0)
        schedule.advance(1)
        self.assertEqual(seen, [(0, 0, 0), (0, 1, 1)])

    def test_attach_version_source_validation(self):
        schedule, _ = self._schedule_with_v()
        with self.assertRaisesRegex(ValueError, "unknown"):
            schedule.attach_version_source("nope", object())
        with self.assertRaisesRegex(ValueError, "callable"):
            schedule.attach_version_source("V", object())
        with self.assertRaisesRegex(ValueError, "already"):
            schedule.attach_version_source("V", VersionedSource("g2"))


class MultiPrerequisiteAndIsolationTest(unittest.TestCase):
    def test_token_covers_all_prerequisites_and_other_pool_advances(self):
        schedule = Schedule()
        src_v = VersionedSource("v0")
        src_w = VersionedSource("w0")
        log = []
        schedule.add_maintenance(
            "V", first=0, period=10, grace=9, pool="pv",
            durations=(1,), action=lambda *a: log.append(("V", a)))
        schedule.attach_version_source("V", src_v)
        schedule.add_maintenance(
            "W", first=0, period=10, grace=9, pool="pw",
            durations=(1,), action=lambda *a: log.append(("W", a)))
        schedule.attach_version_source("W", src_w)

        def compact(due, phase, now, token):
            self.assertEqual(token.prerequisite_names, ("V", "W"))
            log.append(("C", due, phase, now,
                        token.version_of("V"), token.version_of("W")))

        schedule.add_maintenance(
            "C", first=0, period=10, grace=9, pool="pc",
            durations=(1,), action=compact, requires=("V", "W"))
        other = []
        schedule.add_maintenance(
            "Z", first=0, period=10, grace=9, pool="pz",
            durations=(1,),
            action=lambda d, p, n: other.append((d, p, n)))

        # tick 0：只有 V、W、Z 能跑；C 等两个前置都完整成功。
        self.assertEqual(
            schedule.advance(0),
            (Observation("V", 0, 0, True),
             Observation("W", 0, 0, True),
             Observation("Z", 0, 0, True)))
        self.assertEqual(other, [(0, 0, 0)])
        self.assertEqual(schedule.advance(1),
                         (Observation("C", 0, 0, True),))
        self.assertEqual(log[-1], ("C", 0, 0, 1, "v0", "w0"))
        self.assertFalse(src_v.retained("v0"))
        self.assertFalse(src_w.retained("w0"))

    def test_failed_phase_releases_retention_and_never_publishes(self):
        schedule = Schedule()
        source = VersionedSource("g0")
        published = []

        def verify(due, phase, now):
            pass

        def compact(due, phase, now, token):
            version = token.version_of("V")
            source.read(version)
            if phase == 1:
                raise RuntimeError("compaction failed")
            published.append((due, phase, version))

        schedule.add_maintenance(
            "V", first=0, period=10, grace=9, pool="pv",
            durations=(1,), action=verify)
        schedule.attach_version_source("V", source)
        schedule.add_maintenance(
            "C", first=0, period=10, grace=9, pool="pc",
            durations=(1, 1), action=compact, requires=("V",))
        schedule.advance(0)
        schedule.advance(1)  # C 首段成功，g0 被保留
        self.assertTrue(source.retained("g0"))
        with self.assertRaisesRegex(RuntimeError, "compaction failed"):
            schedule.advance(2)
        # 失败立即释放保留，且没有任何发布。
        self.assertFalse(source.retained("g0"))
        self.assertEqual(published, [(0, 0, "g0")])
        self.assertEqual(schedule._maintenance["C"].latest_attempt.state,
                         "failed")
        # 同 tick 重推不重试。
        self.assertEqual(schedule.advance(2), ())
        self.assertEqual(len(published), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
