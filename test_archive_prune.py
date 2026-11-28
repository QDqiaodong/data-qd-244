"""在线备份目录与两阶段旧根回收（BackupArchive / attach_archive_prune）。

存储替身记录真实读写轨迹（含失败写与失败删除），所有恢复都同时经目录入口和
只拿物理头键、沿盘上父链行走的独立读取器核对。测试无网络、无睡眠。
关键事实用中文简短打印：故障后读到的字节、成功续段的写量、旧根是否仍在。
"""

import unittest

from schedule import BackupArchive, Observation, Schedule


POOL = "P"
ROOT_F = (None, 0, b"abcdefgh")
DELTA_A = ("f", 0, b"AB")
A_BYTES = b"ABcdefgh"
C_BYTES = b"AXcdefgh"
D_BYTES = b"AXcdefYh"


class StoreDouble:
    """记录真实 I/O 的本地存储替身；可一次性注入 put/delete 故障。"""

    def __init__(self):
        self.pools = {}
        self.reads = []           # (pool, key)
        self.writes = []          # (pool, key, nbytes)，成功写入
        self.failed_writes = []   # (pool, key, nbytes)，抛 OSError 的写
        self.deletes = []         # (pool, key)
        self.fail_next_put = False
        self.fail_delete_keys = set()

    def keys(self, pool):
        return sorted(self.pools.get(pool, {}))

    def get(self, pool, key):
        self.reads.append((pool, key))
        return self.pools[pool][key]

    def put(self, pool, key, record):
        if self.fail_next_put:
            # 一次性故障：失败操作不创建任何对象。
            self.fail_next_put = False
            self.failed_writes.append((pool, key, len(record[2])))
            raise OSError("injected put failure")
        if key in self.pools.setdefault(pool, {}):
            raise ValueError("put must create, not overwrite")
        self.pools[pool][key] = record
        self.writes.append((pool, key, len(record[2])))

    def delete(self, pool, key):
        if key in self.fail_delete_keys:
            self.fail_delete_keys.discard(key)
            raise OSError("injected delete failure")
        del self.pools[pool][key]
        self.deletes.append((pool, key))

    def maintenance_bytes(self, snapshot, pool=POOL):
        return sum(n for owner, _key, n in self.writes[snapshot:]
                   if owner == pool)

    def snapshot(self):
        return len(self.writes)


def seed(store, *, with_unrelated=False):
    """f 为 8 字节完整根，a 在偏移 0 覆盖 b"AB"；可选无关独立分支 g/G。"""
    store.pools.setdefault(POOL, {})
    store.pools[POOL]["f"] = ROOT_F
    store.pools[POOL]["a"] = DELTA_A
    if with_unrelated:
        store.pools[POOL]["g"] = (None, 0, b"unrelated-root")
        store.pools[POOL]["G"] = ("g", 2, b"RR")
    store.writes.clear()
    store.reads.clear()


def walk_restore(store, pool, head_key):
    """不经过目录：只凭物理头键沿盘上 (parent, offset, data) 父链恢复。"""
    links = []
    current = head_key
    seen = set()
    while current not in seen:
        parent, offset, data = store.get(pool, current)
        links.append((parent, offset, bytes(data)))
        seen.add(current)
        if parent is None:
            break
        current = parent
    else:
        raise AssertionError("physical chain is cyclic")
    restored = None
    for parent, offset, data in reversed(links):
        if restored is None:
            restored = data
        else:
            restored = restored[:offset] + data \
                + restored[offset + len(data):]
    return restored


def physical_chain(store, pool, head_key):
    """独立沿盘上父链收集物理键（终端在前，根在后）。"""
    keys = []
    current = head_key
    seen = set()
    while current not in seen:
        parent, _offset, _data = store.get(pool, current)
        keys.append(current)
        seen.add(current)
        if parent is None:
            return keys
        current = parent
    raise AssertionError("physical chain is cyclic")


def build_case(*, protected=True, with_unrelated=False):
    store = StoreDouble()
    seed(store, with_unrelated=with_unrelated)
    points = {"F": "f", "A": "a"}
    if with_unrelated:
        points["G"] = "G"
    archive = BackupArchive(store, pool=POOL, points=points)
    # 先登记 f 的备份名，再解除后才能把它作为无名字直指的旧根绑定。
    archive.release("F")

    schedule = Schedule()
    calls = []
    legacy_calls = []

    def action(due, phase, now):
        calls.append({
            "due": due, "phase": phase, "now": now,
            "keys": set(store.keys(POOL)),
        })

    schedule.add_maintenance(
        "prune", first=0, period=100, grace=1, pool=POOL,
        durations=(1, 1), action=action)
    schedule.attach_archive_prune(
        "prune", archive, old_root="f", online_delta_bytes=2)
    schedule.add("other", first=0, period=100, grace=1,
                 action=lambda due: legacy_calls.append(due))
    if protected:
        assert schedule.protect(POOL, 1, 3)
    return store, archive, schedule, calls, legacy_calls


def assert_roots_unchanged(test, store, archive, *, d_head=None):
    test.assertEqual(archive.restore("A"), A_BYTES)
    test.assertEqual(walk_restore(store, POOL, archive.head_of("A")), A_BYTES)
    if d_head is not None:
        test.assertEqual(archive.restore("D"), D_BYTES)
        test.assertEqual(walk_restore(store, POOL, d_head), D_BYTES)
    test.assertIn("f", store.keys(POOL))


class OnlineAppendAndTwoPhasePruneTest(unittest.TestCase):
    def test_full_timeline_append_release_quota_and_reclaim(self):
        store, archive, schedule, calls, legacy_calls = build_case()

        # tick 0：原调度实际允许首段，准备写不超过 8 字节，公开头不换。
        snap = store.snapshot()
        first = schedule.advance(0)
        prep_bytes = store.maintenance_bytes(snap)
        self.assertEqual(first, (Observation("other", 0, 0, True),
                                 Observation("prune", 0, 0, True)))
        self.assertEqual(legacy_calls, [0])
        self.assertEqual([c["phase"] for c in calls], [0])
        self.assertGreater(prep_bytes, 0)
        self.assertLessEqual(prep_bytes, 8)
        self.assertEqual(archive.head_of("A"), "a")
        self.assertEqual(walk_restore(store, POOL, "a"), A_BYTES)
        self.assertIn("f", store.keys(POOL))

        # 保护暂停期间的在线追加：C 覆 1 字节，D 再覆 1 字节，然后释放 C。
        self.assertTrue(archive.append("C", parent="A", offset=1, data=b"X"))
        self.assertTrue(archive.append("D", parent="C", offset=6, data=b"Y"))
        c_head = archive.head_of("C")
        d_head = archive.head_of("D")
        archive.release("C")
        with self.assertRaises(KeyError):
            archive.head_of("C")
        # C 已无名字，但 D 的真实物理链仍经过它，一段覆盖都不能少。
        self.assertEqual(archive.restore("D"), D_BYTES)
        self.assertEqual(walk_restore(store, POOL, d_head), D_BYTES)
        self.assertIn(c_head, physical_chain(store, POOL, d_head))

        # 阶段间额度仅 2 字节，已用满：再追加 1 字节必须拒绝且不写盘。
        before_writes = len(store.writes)
        self.assertFalse(archive.append("E", parent="D", offset=0, data=b"Z"))
        self.assertEqual(len(store.writes), before_writes)
        with self.assertRaises(KeyError):
            archive.head_of("E")

        # tick 1、2 被 [1,3) 保护暂停：无续段回收 I/O、无续段回调。
        for tick in (1, 2):
            snap = store.snapshot()
            self.assertEqual(schedule.advance(tick), ())
            self.assertEqual(store.maintenance_bytes(snap), 0)
        self.assertEqual([c["phase"] for c in calls], [0])

        # tick 3：续段维护写不超过 2 字节，且回调开始前 f 已真正消失。
        snap = store.snapshot()
        self.assertEqual(schedule.advance(3), ())
        finalize_bytes = store.maintenance_bytes(snap)
        self.assertLessEqual(finalize_bytes, 2)
        self.assertEqual([c["phase"] for c in calls], [0, 1])
        self.assertNotIn("f", calls[1]["keys"])  # 用户回调内核实
        self.assertNotIn("f", store.keys(POOL))

        # 回调内与返回后，restore 与独立物理链读取都得到相同存活字节。
        self.assertEqual(archive.restore("A"), A_BYTES)
        self.assertEqual(archive.restore("D"), D_BYTES)
        new_a = archive.head_of("A")
        new_d = archive.head_of("D")
        self.assertEqual(walk_restore(store, POOL, new_a), A_BYTES)
        self.assertEqual(walk_restore(store, POOL, new_d), D_BYTES)
        for head in (new_a, new_d):
            self.assertNotIn("f", physical_chain(store, POOL, head))
        # 公开头确实在回收成功后才更换。
        self.assertNotEqual(new_a, "a")
        self.assertNotEqual(new_d, d_head)

        # 同 tick 重推不重复回调，成功后的绑定不再触发任何存储操作。
        snap = store.snapshot()
        self.assertEqual(schedule.advance(3), ())
        self.assertEqual(len(calls), 2)
        self.assertEqual(store.maintenance_bytes(snap), 0)

        print(f"[回收1] 故障前基线：准备写 {prep_bytes} 字节、续段写 "
              f"{finalize_bytes} 字节；f 仍在={ 'f' in store.keys(POOL) }，"
              f"A={archive.restore('A')!r} D={archive.restore('D')!r}")

    def test_released_branch_without_descendant_is_fully_collected(self):
        store, archive, schedule, calls, _legacy = build_case()
        schedule.advance(0)
        # 只追加 C 并释放：没有 D，C 没有任何存活恢复义务。
        self.assertTrue(archive.append("C", parent="A", offset=1, data=b"X"))
        c_head = archive.head_of("C")
        archive.release("C")
        schedule.advance(1)
        schedule.advance(2)

        snap = store.snapshot()
        schedule.advance(3)
        self.assertLessEqual(store.maintenance_bytes(snap), 2)
        self.assertEqual([c["phase"] for c in calls], [0, 1])
        self.assertNotIn("f", store.keys(POOL))
        self.assertNotIn(c_head, store.keys(POOL))   # C 的无用分支不留存
        self.assertEqual(archive.restore("A"), A_BYTES)
        self.assertEqual(
            walk_restore(store, POOL, archive.head_of("A")), A_BYTES)
        # 盘上每个剩余对象都从某个存活名字可达，且无链经过旧根。
        reachable = set()
        for name in ("A",):
            reachable.update(physical_chain(store, POOL, archive.head_of(name)))
        self.assertEqual(set(store.keys(POOL)), reachable)
        print(f"[回收1] 省略 D：回收完成，C 无用分支已清，f 仍在="
              f"{ 'f' in store.keys(POOL) }，A={archive.restore('A')!r}")

    def test_unrelated_branch_survives_reclamation(self):
        store, archive, schedule, _calls, _legacy = build_case(
            with_unrelated=True)
        schedule.advance(0)
        schedule.advance(1)
        schedule.advance(2)
        schedule.advance(3)
        self.assertNotIn("f", store.keys(POOL))
        self.assertIn("g", store.keys(POOL))
        self.assertEqual(archive.restore("G"), b"unRRlated-root")
        self.assertEqual(
            walk_restore(store, POOL, archive.head_of("G")),
            b"unRRlated-root")
        print("[回收1] 无关独立分支 g/G 在回收后逐字节保留")


class FaultInjectionTest(unittest.TestCase):
    def test_failed_foreground_put_then_failed_old_root_delete(self):
        store, archive, schedule, calls, legacy_calls = build_case()
        schedule.advance(0)

        # C 的第一次追加写失败：名字不公开、A 不变、额度不消耗。
        store.fail_next_put = True
        self.assertFalse(
            archive.append("C", parent="A", offset=1, data=b"X"))
        self.assertEqual(len(store.failed_writes), 1)
        with self.assertRaises(KeyError):
            archive.head_of("C")
        self.assertEqual(archive.head_of("A"), "a")
        self.assertEqual(archive.restore("A"), A_BYTES)
        self.assertFalse(store.fail_next_put)

        # 失败请求可原样重试，随后 D 成功。
        self.assertTrue(archive.append("C", parent="A", offset=1, data=b"X"))
        self.assertTrue(archive.append("D", parent="C", offset=6, data=b"Y"))
        d_head = archive.head_of("D")
        schedule.advance(1)
        schedule.advance(2)

        # tick 3 第一次尝试：旧根删除失败 -> 无回调、无新观察、一切可读。
        store.fail_delete_keys = {"f"}
        snap = store.snapshot()
        self.assertEqual(schedule.advance(3), ())
        first_attempt_bytes = store.maintenance_bytes(snap)
        self.assertLessEqual(first_attempt_bytes, 2)
        self.assertEqual([c["phase"] for c in calls], [0])
        self.assertEqual(archive.head_of("A"), "a")
        self.assertEqual(archive.head_of("D"), d_head)
        assert_roots_unchanged(self, store, archive, d_head=d_head)
        self.assertIn("f", store.keys(POOL))
        self.assertEqual(store.deletes.count((POOL, "f")), 0)
        print(f"[回收2] 删 f 失败后读取：A={archive.restore('A')!r} "
              f"D={archive.restore('D')!r}；本次尝试写 "
              f"{first_attempt_bytes} 字节，f 仍在=True")

        # 解除故障、同 tick 再推进：兑现原槽续段一次，真正移除旧根。
        snap = store.snapshot()
        self.assertEqual(schedule.advance(3), ())
        second_attempt_bytes = store.maintenance_bytes(snap)
        self.assertLessEqual(second_attempt_bytes, 2)
        self.assertEqual([c["phase"] for c in calls], [0, 1])
        self.assertNotIn("f", store.keys(POOL))
        self.assertEqual(archive.restore("A"), A_BYTES)
        self.assertEqual(archive.restore("D"), D_BYTES)
        self.assertEqual(walk_restore(store, POOL, archive.head_of("A")),
                         A_BYTES)
        self.assertEqual(walk_restore(store, POOL, archive.head_of("D")),
                         D_BYTES)
        self.assertEqual(legacy_calls, [0])
        # 再推不重复回调。
        self.assertEqual(schedule.advance(3), ())
        self.assertEqual(len(calls), 2)
        print(f"[回收2] 同 tick 续段成功：本次尝试写 {second_attempt_bytes} "
              f"字节（暂存嫁接复用），f 仍在="
              f"{ 'f' in store.keys(POOL) }")

    def test_phase_zero_preparation_failure_defers_without_observation(self):
        store, archive, schedule, calls, legacy_calls = build_case(
            protected=False)
        store.fail_next_put = True
        snap = store.snapshot()
        # tick 0：准备写故障，无回收用户回调、无成功观察、槽未消费。
        self.assertEqual(schedule.advance(0),
                         (Observation("other", 0, 0, True),))
        self.assertEqual(store.maintenance_bytes(snap), 0)
        self.assertEqual(len(store.failed_writes), 1)
        self.assertEqual(calls, [])
        assert_roots_unchanged(self, store, archive)
        self.assertEqual(archive.head_of("A"), "a")

        # tick 1（无保护）仍在宽限 1 内：兑现原计划槽 0 的首段。
        self.assertFalse(store.fail_next_put)
        first = schedule.advance(1)
        self.assertEqual(first, (Observation("prune", 0, 0, True),))
        self.assertEqual([c["phase"] for c in calls], [0])
        # tick 2 续段完成回收。
        schedule.advance(2)
        self.assertEqual([c["phase"] for c in calls], [0, 1])
        self.assertNotIn("f", store.keys(POOL))
        self.assertEqual(archive.restore("A"), A_BYTES)
        self.assertEqual(legacy_calls, [0])
        print(f"[回收2] 阶段 0 准备写故障：tick 0 无回调且原链可读；"
              f"tick 1 兑现槽 0，回收后 f 仍在="
              f"{ 'f' in store.keys(POOL) }")


class ArchiveSemanticsTest(unittest.TestCase):
    def _archive(self, **seed_kwargs):
        store = StoreDouble()
        seed(store, **seed_kwargs)
        return store, BackupArchive(store, pool=POOL,
                                    points={"F": "f", "A": "a"})

    def test_unknown_released_and_parent_key_errors(self):
        store, archive = self._archive()
        archive.release("F")
        for bad in ("F", "missing"):
            with self.assertRaises(KeyError):
                archive.head_of(bad)
            with self.assertRaises(KeyError):
                archive.restore(bad)
            with self.assertRaises(KeyError):
                archive.release(bad)
            with self.assertRaises(KeyError):
                archive.append("X", parent=bad, offset=0, data=b"1")
        self.assertEqual(archive.restore("A"), A_BYTES)

    def test_invalid_arguments_raise_value_error(self):
        store, archive = self._archive()
        with self.assertRaises(ValueError):
            archive.append("", parent="A", offset=0, data=b"1")
        with self.assertRaises(ValueError):
            archive.append("x" * 65, parent="A", offset=0, data=b"1")
        with self.assertRaises(ValueError):
            archive.append("A", parent="A", offset=0, data=b"1")  # 重名
        with self.assertRaises(ValueError):
            archive.append("OOB", parent="A", offset=8, data=b"1")
        with self.assertRaises(ValueError):
            archive.append("BAD", parent="A", offset=0, data=b"")
        with self.assertRaises(ValueError):
            archive.append("BAD", parent="A", offset=-1, data=b"1")
        # 失败的非法请求不公开名字。
        with self.assertRaises(KeyError):
            archive.head_of("BAD")

    def test_append_capacity_and_retry_after_refusal(self):
        store = StoreDouble()
        store.pools[POOL] = {"f": ROOT_F}
        archive = BackupArchive(store, pool=POOL, points={"F": "f"})
        # 1 个具名点 -> 还可公开 7 个新名字（同时具名上限 8）。
        for i in range(7):
            self.assertTrue(
                archive.append(f"N{i}", parent="F", offset=0, data=b"z"))
        self.assertFalse(
            archive.append("overflow", parent="F", offset=0, data=b"z"))
        archive.release("N5")
        archive.release("N6")
        # 第 8 次成功追加仍被接受；第 9 次超过累计 8 次成功追加上限。
        self.assertTrue(
            archive.append("N7", parent="F", offset=0, data=b"z"))
        self.assertFalse(
            archive.append("N8", parent="F", offset=0, data=b"z"))
        # 被拒名字未公开，可换名重试；成功用过的名字不重用。
        with self.assertRaises(KeyError):
            archive.head_of("N8")
        with self.assertRaises(ValueError):
            archive.append("N7", parent="F", offset=0, data=b"z")

    def test_put_oserror_returns_false_and_keeps_allowance(self):
        store, archive = self._archive()
        store.fail_next_put = True
        self.assertFalse(
            archive.append("C", parent="A", offset=1, data=b"X"))
        self.assertFalse(store.fail_next_put)
        with self.assertRaises(KeyError):
            archive.head_of("C")
        # 未消耗成功追加额度，重试成功。
        self.assertTrue(
            archive.append("C", parent="A", offset=1, data=b"X"))
        self.assertEqual(archive.restore("C"), C_BYTES)

    def test_initial_validation(self):
        store = StoreDouble()
        seed(store)
        with self.assertRaises(ValueError):
            BackupArchive(store, pool=POOL, points={})  # 至少一个名字
        with self.assertRaises(ValueError):
            BackupArchive(
                store, pool=POOL,
                points={f"P{i}": "f" for i in range(9)})
        with self.assertRaises(ValueError):
            BackupArchive(store, pool=POOL, points={"A": "missing"})
        with self.assertRaises(ValueError):
            BackupArchive(object(), pool=POOL, points={"A": "a"})
        # 无环且完整：人为制造环后必须拒绝挂载。
        store.pools[POOL]["a"] = ("loop", 0, b"AB")
        store.pools[POOL]["loop"] = ("a", 0, b"cd")
        with self.assertRaises(ValueError):
            BackupArchive(store, pool=POOL, points={"A": "a"})

    def test_attach_validation(self):
        store, archive = self._archive()
        archive.release("F")
        schedule = Schedule()
        noop = lambda *args: None  # noqa: E731
        schedule.add_maintenance(
            "one", first=0, period=100, grace=1, pool=POOL,
            durations=(1,), action=noop)
        schedule.add_maintenance(
            "three", first=0, period=100, grace=1, pool=POOL,
            durations=(1, 1, 1), action=noop)
        schedule.add_maintenance(
            "two", first=0, period=100, grace=1, pool="Q",
            durations=(1, 1), action=noop)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "missing", archive, old_root="f", online_delta_bytes=2)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "one", archive, old_root="f", online_delta_bytes=2)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "three", archive, old_root="f", online_delta_bytes=2)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "two", archive, old_root="f", online_delta_bytes=2)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "two", object(), old_root="f", online_delta_bytes=2)
        # 布尔不是整数；额度边界 0 与 32768 合法，越界非法。
        schedule.add_maintenance(
            "prune", first=0, period=100, grace=1, pool=POOL,
            durations=(1, 1), action=noop)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "prune", archive, old_root="f", online_delta_bytes=True)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "prune", archive, old_root="f", online_delta_bytes=-1)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "prune", archive, old_root="f",
                online_delta_bytes=32769)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "prune", archive, old_root="missing",
                online_delta_bytes=2)
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "prune", archive, old_root="a", online_delta_bytes=2)
        # f 仍被名字直指时不能当旧根。
        store2 = StoreDouble()
        seed(store2)
        named = BackupArchive(store2, pool=POOL, points={"F": "f", "A": "a"})
        with self.assertRaises(ValueError):
            schedule.attach_archive_prune(
                "prune", named, old_root="f", online_delta_bytes=2)

        schedule.attach_archive_prune(
            "prune", archive, old_root="f", online_delta_bytes=0)
        with self.assertRaises(ValueError):  # 一个调度器只绑一项回收
            schedule.attach_archive_prune(
                "prune", archive, old_root="f", online_delta_bytes=0)
        other_schedule = Schedule()
        other_schedule.add_maintenance(
            "prune-2", first=0, period=100, grace=1, pool=POOL,
            durations=(1, 1), action=noop)
        with self.assertRaises(ValueError):  # 一个目录只绑一项回收
            other_schedule.attach_archive_prune(
                "prune-2", archive, old_root="f", online_delta_bytes=0)

    def test_mutation_inside_callbacks_raises_runtime_error(self):
        store, archive = self._archive()
        archive.release("F")
        schedule = Schedule()
        errors = []

        def action(due, phase, now):
            for mutate in (
                    lambda: archive.append(
                        "Z", parent="A", offset=0, data=b"1"),
                    lambda: archive.release("A"),
                    lambda: schedule.attach_archive_prune(
                        "prune", archive, old_root="f",
                        online_delta_bytes=2)):
                try:
                    mutate()
                except RuntimeError as exc:
                    errors.append(str(exc))

        schedule.add_maintenance(
            "prune", first=0, period=100, grace=1, pool=POOL,
            durations=(1, 1), action=action)
        schedule.attach_archive_prune(
            "prune", archive, old_root="f", online_delta_bytes=2)
        schedule.advance(0)
        self.assertEqual(len(errors), 3)
        self.assertEqual(archive.restore("A"), A_BYTES)
        print("校验：维护回调中追加、释放或绑定均抛 RuntimeError")


if __name__ == "__main__":
    unittest.main(verbosity=2)
