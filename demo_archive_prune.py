"""在线备份目录两阶段回收的可运行示例（仅标准库、进程内状态）。

运行：python3 demo_archive_prune.py

演示三件事：
1. 前台 append 被拒绝（容量或阶段间额度）时如何处理——返回 False、不公开
   名字、不消耗成功追加额度，原请求可重试；
2. 两阶段回收期间公开头何时稳定、何时需要读者重新取头；
3. 用只拿物理头键、沿盘上父链行走的独立读取器核对恢复字节。
"""

from schedule import BackupArchive, Schedule


class MemoryStore:
    def __init__(self):
        self.pools = {}
        self.trace = []

    def keys(self, pool):
        return sorted(self.pools.get(pool, {}))

    def get(self, pool, key):
        return self.pools[pool][key]

    def put(self, pool, key, record):
        if key in self.pools.setdefault(pool, {}):
            raise ValueError("put must create, not overwrite")
        self.pools[pool][key] = record
        self.trace.append(("put", key, len(record[2])))

    def delete(self, pool, key):
        del self.pools[pool][key]
        self.trace.append(("delete", key, 0))


def walk(store, pool, head):
    """独立读者：不经过目录，只凭物理头键沿盘上父链恢复。"""
    links = []
    current = head
    seen = set()
    while current not in seen:
        parent, offset, data = store.get(pool, current)
        links.append((parent, offset, bytes(data)))
        seen.add(current)
        if parent is None:
            break
        current = parent
    restored = None
    for _parent, offset, data in reversed(links):
        restored = data if restored is None else (
            restored[:offset] + data + restored[offset + len(data):])
    return restored


def main():
    store = MemoryStore()
    pool = "disk-1"
    store.pools[pool] = {
        "f": (None, 0, b"abcdefgh"),       # 已过期、但仍被后代引用的旧根
        "a": ("f", 0, b"AB"),              # 当前备份 A 的头
    }
    archive = BackupArchive(
        store, pool=pool, points={"F": "f", "A": "a"})
    archive.release("F")                   # f 不再被名字直指，但 a 仍依赖它

    schedule = Schedule()
    schedule.add_maintenance(
        "prune", first=0, period=100, grace=1, pool=pool,
        durations=(1, 1), action=lambda due, phase, now: None)
    schedule.attach_archive_prune(
        "prune", archive, old_root="f", online_delta_bytes=2)
    schedule.protect(pool, 1, 3)

    # 读者在回收成功前缓存的头键一直有效。
    head_a_before = archive.head_of("A")
    schedule.advance(0)                    # 阶段 0：只准备，不换公开头
    assert archive.head_of("A") == head_a_before
    print(f"阶段0后：A 的头仍是 {head_a_before!r}，"
          f"独立读取 {walk(store, pool, head_a_before)!r}")

    # 阶段间在线追加。拒绝时不抛异常：False 即“稍后重试”，名字从未公开。
    assert archive.append("C", parent="A", offset=1, data=b"X")
    assert archive.append("D", parent="C", offset=6, data=b"Y")
    refused = archive.append("E", parent="D", offset=0, data=b"Z")
    print(f"第三次追加（超出 2 字节阶段间额度）返回 {refused}；"
          f"E 是否公开：{refused}")
    assert refused is False
    try:
        archive.head_of("E")
    except KeyError:
        print("E 从未公开，head_of('E') 抛 KeyError；该请求可在额度恢复后重试")

    schedule.advance(1)
    schedule.advance(2)                    # 保护窗口内不做续段回收 I/O
    schedule.advance(3)                    # 阶段 1：回收完成后才更换公开头

    print(f"旧根 f 是否还在盘上：{'f' in store.keys(pool)}")
    new_head_a = archive.head_of("A")
    new_head_d = archive.head_of("D")
    assert new_head_a != head_a_before     # 成功后必须重新取头
    print(f"回收后重新取头：A -> {new_head_a!r}，D -> {new_head_d!r}")
    print("独立沿物理链恢复："
          f"A={walk(store, pool, new_head_a)!r}，"
          f"D={walk(store, pool, new_head_d)!r}")
    print("写/删轨迹：", store.trace)


if __name__ == "__main__":
    main()
