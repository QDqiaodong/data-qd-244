"""备份介质退役（BackupRetention / attach_backup_retirement）的验收测试。

用可记录实际读写、峰值与回调的本地存储替身，通过真实推进、存储调用与
恢复入口核对：破坏性清理回调开始前，仍承诺的恢复点及其依赖必须已经
迁出源池；额度、注入故障与保护窗口决定清理是否在该次推进执行。
关键事实用中文简短打印：清理时刻、恢复字节与实际写量。
"""

import unittest

from schedule import BackupRetention, Observation, Schedule


FULL_F = (None, 0, b"abcdefghijkl")
DELTA_D = ("f", 0, b"12345678")
DELTA_A = ("d", 0, b"WXYZ")
DELTA_B = ("d", 8, b"QRST")
A_BYTES = b"WXYZ5678ijkl"
B_BYTES = b"12345678QRST"


class StoreDouble:
    """本地存储替身：记录实际读写、目标池峰值与不可读后的越界访问。"""

    def __init__(self):
        self.pools = {}
        self.unreadable = set()
        self.fail_put_at = None  # 第 N 次 put（1 起计）抛 OSError，只失败一次
        self.reset_counters()

    def reset_counters(self):
        self.reads = []           # (pool, key)
        self.writes = []          # (pool, key, nbytes)，仅成功写入
        self.failed_writes = []   # (pool, key, nbytes)，抛出 OSError 的写请求
        self.deletes = []         # (pool, key)
        self.blocked = []         # 不可读后仍被访问的池
        self._put_count = 0
        self.peak = {pool: self._occupancy(pool) for pool in self.pools}

    def _occupancy(self, pool):
        return sum(len(record[2]) for record in self.pools.get(pool, {}).values())

    def occupancy(self, pool):
        return self._occupancy(pool)

    def _check(self, pool):
        if pool in self.unreadable:
            self.blocked.append(pool)
            raise OSError(f"pool {pool} is unplugged")

    def _track(self, pool):
        occupancy = self._occupancy(pool)
        if occupancy > self.peak.get(pool, 0):
            self.peak[pool] = occupancy

    def keys(self, pool):
        self._check(pool)
        return sorted(self.pools.get(pool, ()))

    def get(self, pool, key):
        self._check(pool)
        self.reads.append((pool, key))
        return self.pools[pool][key]

    def put(self, pool, key, record):
        self._check(pool)
        self._put_count += 1
        if self.fail_put_at is not None and self._put_count == self.fail_put_at:
            self.failed_writes.append((pool, key, len(record[2])))
            raise OSError("injected destination write failure")
        if key in self.pools.setdefault(pool, {}):
            raise ValueError("put must create, not overwrite")
        self.pools[pool][key] = record
        self.writes.append((pool, key, len(record[2])))
        self._track(pool)

    def delete(self, pool, key):
        self._check(pool)
        del self.pools[pool][key]
        self.deletes.append((pool, key))
        self._track(pool)

    def write_bytes(self, pool="S"):
        return sum(nbytes for owner, _, nbytes in self.writes if owner == pool)


def seeded_store():
    """独立原始状态：R 有 f 与增量 d；S 有以 d 为父的末端增量 A、B。"""
    store = StoreDouble()
    store.put("R", "f", FULL_F)
    store.put("R", "d", DELTA_D)
    store.put("S", "A", DELTA_A)
    store.put("S", "B", DELTA_B)
    store.reset_counters()
    return store


def make_retention(store, peak, write, settled):
    return BackupRetention(
        store, source="R", destination="S", points={"A": "A", "B": "B"},
        peak_bytes=peak, write_bytes=write, settled_bytes=settled)


def build(peak, write, settled, expected):
    """登记清理作业并绑定退役；清理回调使 R 不可读并实际还原仍承诺的点。"""
    store = seeded_store()
    retention = make_retention(store, peak, write, settled)
    schedule = Schedule()
    calls = []
    settled_seen = []

    def cleanup(due, phase, now):
        settled_seen.append(store.occupancy("S"))
        store.unreadable.add("R")
        got = {point: retention.restore(point) for point in expected}
        calls.append((due, phase, now, got))

    schedule.add_maintenance(
        "retire", first=0, period=100, grace=1, pool="R",
        durations=(1,), action=cleanup)
    schedule.attach_backup_retirement("retire", retention)
    # 构造期的校验读不计入推进期的实测读写。
    store.reset_counters()
    return store, retention, schedule, calls, settled_seen


class AcceptanceOneTest(unittest.TestCase):
    """第 1 组：三组额度下清理都必须在 tick 0 执行一次，恢复逐字节一致。"""

    def _check(self, peak, write, settled):
        store, retention, schedule, calls, settled_seen = build(
            peak, write, settled, {"A": A_BYTES, "B": B_BYTES})

        first = schedule.advance(0)
        again = schedule.advance(0)

        # 只观察一次成功的计划槽 0；同 tick 重推不重复。
        self.assertEqual(first, (Observation("retire", 0, 0, True),))
        self.assertEqual(again, ())
        self.assertEqual(len(calls), 1)
        due, phase, now, got = calls[0]
        self.assertEqual((due, phase, now), (0, 0, 0))
        # 清理回调内 R 已不可读，A、B 仍各自返回原字节。
        self.assertEqual(got, {"A": A_BYTES, "B": B_BYTES})
        self.assertEqual(retention.restore("A"), A_BYTES)
        self.assertEqual(retention.restore("B"), B_BYTES)
        self.assertNotIn("R", store.blocked)
        # 实测峰值、写量与清理开始时占用都落在额度内。
        self.assertLessEqual(store.peak["S"], peak)
        self.assertLessEqual(store.write_bytes("S"), write)
        self.assertEqual(len(settled_seen), 1)
        self.assertLessEqual(settled_seen[0], settled)
        print(f"[退役1] 额度(峰{peak}/写{write}/稳{settled})：tick {now} 清理，"
              f"实测写量 {store.write_bytes('S')}、峰值 {store.peak['S']}、"
              f"清理开始时占用 {settled_seen[0]}")
        print(f"[退役1] R 不可读后恢复：A={got['A']!r} B={got['B']!r}")

    def test_base_quotas(self):
        self._check(32, 24, 28)

    def test_tighter_write_quota(self):
        self._check(32, 20, 28)

    def test_tighter_settled_quota(self):
        self._check(32, 24, 24)


class AcceptanceTwoTest(unittest.TestCase):
    """第 2 组：落稳 22 时两点都在则不清理不消费；解除 A 后必须清理。"""

    def test_both_points_pinned_defers_cleanup_without_consuming_slot(self):
        store, retention, schedule, calls, _ = build(
            32, 24, 22, {"A": A_BYTES, "B": B_BYTES})

        self.assertEqual(schedule.advance(0), ())
        self.assertEqual(calls, [])
        # 没有合规落点：没有任何迁出写入或删除，承诺全部保留。
        self.assertEqual(store.writes, [])
        self.assertEqual(store.deletes, [])
        self.assertEqual(retention.restore("A"), A_BYTES)
        self.assertEqual(retention.restore("B"), B_BYTES)

        # 槽未被消费：tick 1 再评估仍不清理，tick 2 过期按原方式报未执行。
        self.assertEqual(schedule.advance(1), ())
        self.assertEqual(calls, [])
        self.assertEqual(schedule.advance(2),
                         (Observation("retire", 0, 0, False),))
        self.assertEqual(retention.restore("A"), A_BYTES)
        self.assertEqual(retention.restore("B"), B_BYTES)
        print("[退役2] 落稳 22 两点都在：tick 0/1 不清理不消费，"
              "tick 2 报未执行；两个原恢复点仍可用")

    def test_unpin_a_lets_cleanup_run_and_b_restores_from_s(self):
        store, retention, schedule, calls, settled_seen = build(
            32, 24, 22, {"B": B_BYTES})
        retention.unpin("A")

        self.assertEqual(schedule.advance(0),
                         (Observation("retire", 0, 0, True),))
        self.assertEqual(len(calls), 1)
        due, _, now, got = calls[0]
        self.assertEqual((due, now), (0, 0))
        # 同样的存储限制下，仍承诺的 B 从 S 恢复原字节。
        self.assertEqual(got, {"B": B_BYTES})
        self.assertEqual(retention.restore("B"), B_BYTES)
        with self.assertRaises(KeyError):
            retention.restore("A")
        self.assertNotIn("R", store.blocked)
        self.assertLessEqual(settled_seen[0], 22)
        print(f"[退役2] 解除 A 后 tick {now} 清理：B={got['B']!r}，"
              f"实测写量 {store.write_bytes('S')}、落稳 {settled_seen[0]}")


class AcceptanceThreeTest(unittest.TestCase):
    """第 3 组：写入故障、清理回调异常与保护窗口。"""

    def test_write_failure_defers_cleanup_and_slot_zero_is_honored_later(self):
        store, retention, schedule, calls, _ = build(
            32, 24, 28, {"A": A_BYTES, "B": B_BYTES})
        other_calls = []
        schedule.add("other", first=0, period=100, grace=0,
                     action=lambda due: other_calls.append(due))
        # 目标盘接受第一笔新写入，第二笔抛 OSError。
        store.fail_put_at = 2

        self.assertEqual(schedule.advance(0),
                         (Observation("other", 0, 0, True),))
        self.assertEqual(other_calls, [0])       # 无关旧任务照常执行
        self.assertEqual(calls, [])              # 清理不得开始
        self.assertEqual(len(store.failed_writes), 1)
        # 失败暂存已清，源对象未被迁移器删除，A、B 仍各自可恢复。
        self.assertEqual(set(store.keys("S")), {"A", "B"})
        self.assertEqual(set(store.keys("R")), {"f", "d"})
        self.assertEqual(retention.restore("A"), A_BYTES)
        self.assertEqual(retention.restore("B"), B_BYTES)
        print(f"[退役3] 第二笔写注入故障：tick 0 未清理，"
              f"失败写请求 {store.failed_writes}，暂存已清")

        # 撤掉故障推进 tick 1，清理必须兑现原计划槽 0。
        store.fail_put_at = None
        second = schedule.advance(1)
        self.assertEqual(second, (Observation("retire", 0, 0, True),))
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][3], {"A": A_BYTES, "B": B_BYTES})
        self.assertEqual(retention.restore("A"), A_BYTES)
        self.assertEqual(retention.restore("B"), B_BYTES)
        self.assertNotIn("R", store.blocked)
        print(f"[退役3] 撤掉故障后 tick 1 兑现计划槽 {second[0].due}，"
              f"实际写量 {store.write_bytes('S')}")

    def test_cleanup_exception_propagates_and_migrated_points_stay(self):
        store, retention, schedule, calls, _ = build(
            32, 24, 28, {"A": A_BYTES, "B": B_BYTES})
        boom = RuntimeError("cleanup boom")

        def failing_cleanup(due, phase, now):
            calls.append((due, phase, now))
            store.unreadable.add("R")
            raise boom

        schedule._maintenance["retire"].action = failing_cleanup
        with self.assertRaises(RuntimeError) as context:
            schedule.advance(0)
        self.assertIs(context.exception, boom)
        # 同 tick 重推不重复清理；已迁出的恢复点不回滚到源池。
        self.assertEqual(schedule.advance(0), ())
        self.assertEqual(len(calls), 1)
        self.assertEqual(retention.restore("A"), A_BYTES)
        self.assertEqual(retention.restore("B"), B_BYTES)
        self.assertNotIn("R", store.blocked)
        print("[退役3] 清理回调异常原样传播；同 tick 不重清，两点仍能恢复")

    def test_protection_window_defers_even_migration_writes(self):
        store, retention, schedule, calls, _ = build(
            32, 24, 28, {"A": A_BYTES, "B": B_BYTES})
        self.assertTrue(schedule.protect("R", 0, 1))

        # 保护窗口内连迁出写入也不得发生。
        self.assertEqual(schedule.advance(0), ())
        self.assertEqual(calls, [])
        self.assertEqual(store.writes, [])
        self.assertEqual(store.reads, [])

        self.assertEqual(schedule.advance(1),
                         (Observation("retire", 0, 0, True),))
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][3], {"A": A_BYTES, "B": B_BYTES})
        print(f"[退役3] R [0,1) 保护下 tick 0 无任何写入，"
              f"tick 1 清理，实际写量 {store.write_bytes('S')}")


class RetentionValidationTest(unittest.TestCase):
    def test_invalid_configurations_raise_value_error(self):
        store = seeded_store()

        def build_retention(**overrides):
            params = dict(source="R", destination="S", points={"A": "A"},
                          peak_bytes=32, write_bytes=24, settled_bytes=28)
            params.update(overrides)
            return BackupRetention(store, **params)

        with self.assertRaises(ValueError):
            build_retention(source="S", destination="S")   # 两池必须不同
        with self.assertRaises(ValueError):
            build_retention(source="")
        with self.assertRaises(ValueError):
            build_retention(destination="")
        with self.assertRaises(ValueError):
            build_retention(peak_bytes=-1)
        with self.assertRaises(ValueError):
            build_retention(write_bytes=True)              # 布尔不是整数
        with self.assertRaises(ValueError):
            build_retention(settled_bytes="x")
        with self.assertRaises(ValueError):
            build_retention(points={"A": "missing"})       # 键必须存在
        with self.assertRaises(ValueError):
            build_retention(points={f"p{i}": "A" for i in range(9)})
        with self.assertRaises(ValueError):
            build_retention(points="not-a-mapping")
        with self.assertRaises(ValueError):
            BackupRetention(object(), source="R", destination="S", points={},
                            peak_bytes=0, write_bytes=0, settled_bytes=0)
        print("校验：非法配置抛 ValueError")

    def test_attach_validation_and_single_binding(self):
        store = seeded_store()
        retention = make_retention(store, 32, 24, 28)
        schedule = Schedule()
        noop = lambda *args: None  # noqa: E731
        schedule.add_maintenance(
            "two-phase", first=0, period=100, grace=1, pool="R",
            durations=(1, 1), action=noop)
        schedule.add_maintenance(
            "other-pool", first=0, period=100, grace=1, pool="Q",
            durations=(1,), action=noop)
        schedule.add_maintenance(
            "retire", first=0, period=100, grace=1, pool="R",
            durations=(1,), action=noop)

        with self.assertRaises(ValueError):
            schedule.attach_backup_retirement("missing", retention)
        with self.assertRaises(ValueError):
            schedule.attach_backup_retirement("two-phase", retention)
        with self.assertRaises(ValueError):
            schedule.attach_backup_retirement("other-pool", retention)
        with self.assertRaises(ValueError):
            schedule.attach_backup_retirement("retire", object())

        schedule.attach_backup_retirement("retire", retention)
        with self.assertRaises(ValueError):
            schedule.attach_backup_retirement("retire", retention)

        other = Schedule()
        other.add_maintenance(
            "retire-2", first=0, period=100, grace=1, pool="R",
            durations=(1,), action=noop)
        with self.assertRaises(ValueError):
            other.attach_backup_retirement("retire-2", retention)
        print("校验：非法绑定抛 ValueError；一个调度器最多一项介质退役")

    def test_unpin_and_restore_key_error_semantics(self):
        store = seeded_store()
        retention = make_retention(store, 32, 24, 28)
        retention.unpin("A")
        with self.assertRaises(KeyError):
            retention.restore("A")
        retention.unpin("A")          # 再次解除同一个已知点不报错
        retention.unpin("unknown")    # 未知点解除也不报错
        with self.assertRaises(KeyError):
            retention.restore("unknown")
        self.assertEqual(retention.restore("B"), B_BYTES)
        print("校验：解除承诺幂等；未知或已解除点 restore 抛 KeyError")

    def test_callbacks_cannot_unpin_or_attach(self):
        store = seeded_store()
        retention = make_retention(store, 32, 24, 28)
        schedule = Schedule()
        errors = []

        def cleanup(due, phase, now):
            for mutate in (
                    lambda: retention.unpin("A"),
                    lambda: schedule.attach_backup_retirement(
                        "retire", retention)):
                try:
                    mutate()
                except RuntimeError as exc:
                    errors.append(str(exc))

        schedule.add_maintenance(
            "retire", first=0, period=100, grace=1, pool="R",
            durations=(1,), action=cleanup)
        schedule.attach_backup_retirement("retire", retention)
        self.assertEqual(schedule.advance(0),
                         (Observation("retire", 0, 0, True),))
        self.assertEqual(len(errors), 2)
        self.assertEqual(retention.restore("A"), A_BYTES)
        print("校验：推进回调中解除承诺或绑定抛 RuntimeError")

    def test_unbound_schedule_runs_without_any_migration(self):
        store = seeded_store()
        schedule = Schedule()
        calls = []
        schedule.add_maintenance(
            "retire", first=0, period=100, grace=1, pool="R",
            durations=(1,),
            action=lambda due, phase, now: calls.append((due, phase, now)))
        self.assertEqual(schedule.advance(0),
                         (Observation("retire", 0, 0, True),))
        self.assertEqual(calls, [(0, 0, 0)])
        self.assertEqual(store.writes, [])
        self.assertEqual(store.reads, [])
        print("校验：无绑定时原任务按原契约运行，无任何迁出读写")


if __name__ == "__main__":
    unittest.main(verbosity=2)
