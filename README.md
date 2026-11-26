# data-qd-244 · 周期维护与错过窗口

`Schedule.add` 声明首次计划 tick、固定周期、可容忍迟到 tick 和维护回调。
`advance(now)` 对每个任务最多考虑最近一个到期槽，更早槽合并跳过；
若最近槽仍在容忍窗口内，就用计划 tick 执行回调，否则只记录未执行。
多个槽按计划 tick、任务名升序处理。失败回调的槽已消费，异常向上传播，
未尝试的其他任务可在同一 tick 再推进。相同 tick 不会重复执行同一槽。

Python 3.9+，仅标准库。时钟由调用方提供，非负单调整数；无后台线程、
持久化、跨进程接管、回调超时或重入。回调不自行修改或推进调度。
样例使用固定时钟和临时维护文件，不靠等待。

```sh
python3 -B -m unittest -v
python3 demo.py
```

预期 `expired slot 10; coalesced 2; completed slot 40`，只为槽 40 写入文件。

## 新式分阶段维护

使用同一个 `Schedule.add_maintenance(...)`，不会创建第二个调度器：

```python
schedule.add_maintenance(
    "vacuum-p",
    first=0,
    period=100,
    grace=2,
    pool="P",
    durations=(3, 3),
    action=lambda due, phase, now: ...,
)
```

- `first/period/grace` 沿用旧式整数规则，并与保护端点一样不得为布尔值、
  不得超过 `10**12`。
- 任务名与 `add` 共用命名空间；实例最多 256 个新式任务、64 个池。
- `durations` 是含 1–16 个正整数的列表或元组，每段最多 `10**6` tick；
  登记时复制，调用方之后修改原列表不会影响调度。
- 回调签名为 `action(due, phase, now)`，`phase` 从 0 开始。阶段只在实际
  `advance(now)` 中启动；调度器不会把错过的阶段补发到过去。
- 阶段从实际启动 tick `now` 起持有池到 `now + duration`，即使回调提前返回
  也不提前释放。半开占用为 `[now, now + duration)`，因此在结束端点 tick
  恰好可以交接。
- 新式槽只在首次回调正常返回（`Observation.ran is True`）或确认过期
  （`ran is False`）的那次 `advance` 中产生一条 `Observation`。后续阶段
  不再产生观察记录；这里的 `ran=True` 只表示首段成功，不表示整个槽完成。

## 前台保护窗口

```python
schedule.protect("P", 6, 10)  # -> bool
```

`protect(pool, start, end)` 请求池 `P` 的半开窗口 `[start, end)`。起点不得
早于最近一次有效推进 tick（尚未 `advance` 时按 0），且必须满足
`start < end`。池不存在或参数非法时抛 `ValueError`。

每个池最多保留一个尚未结束的窗口。若已有未结束窗口，或请求与某个已启动
阶段的占用相交，返回 `False` 且不改变既有承诺和维护状态；否则登记窗口并
返回 `True`。保护本身不推进时钟、不触发回调，也不影响其他池或旧式任务。

## 采用的交接策略

本实现采用**检查点尽早续段**策略：

1. 每个阶段按 `[start_tick, start_tick + duration)` 预留池。
2. 到下一次实际 `advance(now)` 且上一段占用已经结束时，只要下一段完整
   区间不与已接纳的保护窗口相交，就立即启动下一段；恰好在窗口起点结束
   不算相交。
3. 如果下一段会跨入保护窗口，则不在该 tick 启动，保留该槽在检查点的共享
   工作区，也不让同池其他槽插入；等到窗口结束后的实际 `advance` tick 再
   续段。不会把阶段回填到之前的 tick。
4. 首段尚未开始的槽仍只跟踪最近到期槽。池忙或首段放不下时，在宽限内只
   推迟、不消费；之后按新的实际 tick 重新合并和判过期。
5. 任一回调抛错后，该槽不重试、不继续；失败阶段仍持有池到其原占用上界，
   到端点后的推进才允许弃用该工作区并让同池其他槽开工。异常之后可在同一
   tick 再次 `advance(now)`，以派发尚未尝试的其他任务。

测试全部使用内存中的真实回调记录和 `protect(...)` 返回值，无网络、无等待。
