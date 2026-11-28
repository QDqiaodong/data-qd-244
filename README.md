# data-qd-244 · 周期维护与错过窗口

`Schedule.add` 声明首次计划 tick、固定周期、可容忍迟到 tick 和维护回调。
`advance(now)` 对每个任务最多考虑最近一个到期槽，更早槽合并跳过；
若最近槽仍在容忍窗口内，就用计划 tick 执行回调，否则只记录未执行。
多个槽按计划 tick、任务名升序处理。失败回调的槽已消费，异常向上传播，
未尝试的其他任务可在同一 tick 再推进。相同 tick 不会重复执行同一槽。

Python 3.9+，仅标准库。时钟由调用方提供，非负单调整数；没有后台线程。
旧式任务和分阶段维护的回调、保护窗口与阶段现场仍只在内存中；报告路径额外提供
本地事务持久化和进程重启恢复。回调不自行修改或推进调度。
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

## 维护前置依赖与不可变校验版本（路线甲）

`add_maintenance(...)` 新增两个可选参数，旧式无依赖调用的签名与行为完全
不变；前置任务通过一个版本数据源登记其已校验数据版本：

```python
schedule.add_maintenance(
    "compact-p",
    first=0, period=100, grace=2, pool="P",
    durations=(3, 3),
    action=compact,            # 有依赖时签名为 action(due, phase, now, token)
    requires=("verify-p",),    # 唯一且已登记的维护任务名；默认 () 表示无依赖
    max_age=10,                # 可选：前置完整成功的最大允许年龄 tick
)
schedule.attach_version_source("verify-p", source)
```

- `requires` 为列表或元组，名字必须唯一、非空、已登记，且不能包含任务
  自身；依赖图在**首次 `advance` 前闭合**，未知前置、缺少版本源或最终有环
  都在任何回调运行前抛 `ValueError`。`max_age` 只在有依赖时有意义，必须
  是非布尔、非负且不大于 `10**12` 的整数（含等值边界 0 与 `10**12`）。
- 版本数据源由调用方注入，提供四个方法：`current_version()` 取当前版本
  标识；`read(version)` 读取某不可变版本；`retain(version)` 保留版本使其
  不被清理；`release(version)` 释放保留。

**完整成功的判定。** 只有前置任务最近一次**实际尝试**的所有阶段回调都
正常返回、且最终阶段占用到其声明端点，才算完整成功；首段回调返回、
`Observation.ran` 或更早的成功记录都不能代替。前置的新尝试一旦开始，
旧成功对**尚未开始**的下游立即失效；进行中或已失败的尝试都不授权。

**前置新鲜度。** 依赖任务的首段只在每个前置都完整成功且
`now - completed_at <= max_age` 时才能开始（等值边界授权，再大一个 tick
即过期）。前置未就绪时，下游不调用回调、不消费仍在宽限内的槽、也不阻挡
无关任务；宽限过后按原规则只产生一次 `ran=False` 观察。

**采用的版本一致性路线：路线甲（固定并保留不可变版本）。**

1. 下游首段开始时，调度器为每个前置快照一条不可变
   `PrerequisiteVersion(name, due, completed_at, version)`，组成冻结的
   `CompletionToken` 传给每一个阶段回调，并在数据源上 `retain` 对应版本。
2. 令牌不可变：之后前置开始新尝试、产生新版本、失败或源数据清理，都不能
   改变该下游已绑定的版本；全部阶段只能读取令牌中的同一版本，禁止每阶段
   随手读最新版本而把一个压实结果混成多个版本。
3. 保留资源在整个下游槽运行期间不得提前释放；因此并发的新校验、源清理都
   无法回收该版本。只有末段完成（发布唯一完整结果之后）或槽失败放弃时才
   `release`，且每个保留恰好释放一次。
4. 同一计划槽至多发布一次完整结果；同 tick 重推不会重复阶段或重复发布。
   前置回调抛错仍按原契约原样传播，失败不授权下游，其他独立池任务照常
   推进。

`CompletionToken` 可读字段：`due`、`started_at`、`prerequisites`，以及
`prerequisite_names`、`version_of(name)`、`completed_at_of(name)`、
`due_of(name)`。无依赖任务的回调继续使用 `action(due, phase, now)` 原签名。
`test_maintenance_dependencies.py` 用记录版本的可控数据源和真实阶段回调
核对令牌内容、各阶段实际读取版本、保留/清理与唯一发布，无网络、无等待。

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

## 限时交付的按需修复承诺

`reserve_repair(...)` 在同一调度器上登记一类两段式按需修复：先在能读源侧的
候选池上**检查**取得材料，再在能访问目标的候选池上**交付**同一份材料。
返回 `True` 表示值班方取得了一个带明确截止时刻的承诺；返回 `False` 表示在
现有全部已签、未失败承诺（含保护窗口）下无法按期排入，此时不触发任何回调、
不留任何占用。预约与保护本身都不运行回调。

```python
schedule.reserve_repair(
    "repair-A",
    earliest=0,          # 最早可开工 tick，不得早于当前时钟
    inspect_by=1,        # 检查半开区间结束点不得晚于该 tick
    deadline=3,          # 交付半开区间结束点不得晚于该 tick
    durations=(1, 1),    # 检查段长、交付段长，均为正整数
    pools=(["P"], ["P", "Q"]),  # 检查组、交付组，池名均来自旧维护登记
    inspect=inspect_cb,  # inspect(pool, tick) -> material
    deliver=deliver_cb,  # deliver(pool, tick, material)，拿到同一任务的材料
)
schedule.repair_status("repair-A")
# -> "waiting" | "inspected" | "delivered" | "failed"
```

- 新能力有独立上限：最多涉及三个池、最多四项存续（`waiting`/`inspected`）
  修复、`deadline - earliest` 规划窗口最多 24 tick；旧接口不受这些上限影响。
- 每个阶段从实际开始 tick 到声明端点独占所选池，半开区间 `[start, end)`，
  端点接触不算重叠；交付段必须在检查段端点之后或恰在端点开始。
- 一块唯一的共享维修工作区从检查阶段开始到交付阶段端点归本任务独占：即使
  两段之间没有任何池被它物理占用，另一修复也不能在此空档先行检查。阶段失败
  时本次实际占用至少保留到其端点，再释放工作区。
- 接纳只在能与所有已签、未失败承诺一并排入可用区间时成立；已开始的阶段不能
  移动，未开始的阶段允许改排，原保护窗口不会被搬动。`failed` 不重跑，未运行
  的回调不会被标记成执行过。
- 仍由 `advance(now)` 驱动，逐 tick 推进时按确定性的尽早策略兑现承诺；跳过
  时刻不会回填伪造的阶段，无法再满足的请求在真实 tick 记 `failed`。
- 修复阶段优先于旧周期维护：必须在某 tick 履行的修复阶段会真实占用池，旧
  维护抢不到且过宽限就照旧给出 `ran=False` 的未执行观察；但仅存在于预约中的
  虚拟占用不会阻挡没有物理资源冲突的旧任务。修复与旧任务回调抛错都原样传播。
- `protect(pool, start, end)` 现在额外核对未交付修复：若新增保护下所有承诺仍
  能按期交付就接纳，否则拒绝且不破坏旧承诺。

## 断电不丢的报告路径

启用报告时必须同时提供 `report_db`、`report_agent` 和 `receiver`；不启用时仍
使用原来的无参构造，时钟也仍接受任意大的非负整数：

```python
schedule = Schedule(
    report_db="/var/lib/inspection/reports.sqlite3",
    report_agent="agent-1",
    receiver=receiver,
)
schedule.add_report(
    "temperature",
    first=0,
    period=100,
    grace=2,
    collect=lambda due, now: read_sensor(),  # returns bytes, 1..4096 bytes
)
```

- `report_db` 是本地可靠状态路径（标准库 SQLite）；若传入已存在的目录，状态
  文件为其中的 `schedule_reports.sqlite3`。同一路径只供同一 `report_agent`
  的一个进程使用。重启时沿用路径、代理标识和相同的名称/计划，并在第一次
  `advance` 前重新登记 `collect`。
- 报告名与 `add`、`add_maintenance` 共用命名空间；最多 16 个报告源。名称和
  代理标识均为 1–64 字符的非空字符串；`first/period/grace` 采用分阶段任务的
  非布尔整数边界。报告模式的 `advance(now)` 限定 `0 <= now <= 10**12`，并从
  状态中恢复单调时钟。
- `collect(due, now)` 只在实际推进到宽限内候选槽时调用，返回 `bytes` 且长度
  为 1–4096。采样回调抛错时原样传播；返回类型或长度非法时抛 `ValueError`。
  这两种情况都不消费该槽、不接受样本，也不调用接收端。

`receiver` 由调用者注入，需提供：

```python
receiver.append((report_agent, name, due), payload)
receiver.lookup((report_agent, name, due))
```

键中的 `due` 是计划 tick，不是实际采样 tick。`append` 正常返回即视为已提交；
相同键和相同字节可以安全重推，接收端必须保持只有一条记录，同键不同字节不能
覆盖。`lookup` 返回已提交字节或确定未提交的 `None`；两个方法都可能抛
`TimeoutError`，超时不能证明提交结果。

每个代理始终至多有一个“已接受但未确认”的样本。接受样本时，本地事务会同时
持久化键字段、原始字节和该报告源已推进的槽位；此后只交付这份原始字节，重启后
也不会调用新的采样函数冒充它。每次 `advance`：

1. 先执行原有旧式任务和分阶段维护，再执行报告路径；报告不产生新的
   `Observation`、不占维护池，也不受 `protect` 窗口拦截。
2. 对留存样本最多调用一次 `lookup`。查到相同字节才删除本地位置；查到不同字节
   会抛 `ReportConflictError`（同时是 `ValueError` 和 `RuntimeError`）并保留
   样本。`lookup` 的 `TimeoutError` 按状态不明处理。
3. 若样本尚未确认且本 tick 还有追加额度，就调用一次幂等 `append`。每个代理
   每个 tick 最多一次 `append`；调用前先把该 tick 的额度持久化，因此超时、
   同 tick 重推、进程重启或“预留后、调用前死亡”都不会增加额度。接收端
   `TimeoutError` 不会从 `advance` 向上抛，样本继续保留并在后续推进交付。
4. 只有查到相同字节或 `append` 正常返回才释放位置。状态仍不明时绝不采集新
   样本。位置空闲后才按原算术合并各报告源的最新未消费槽：过宽限槽只消费不
   采样，宽限内候选按 `(due, name)` 选一个，每次推进最多接受一份新样本。
5. 若旧样本由 `lookup` 确认而未花费本 tick 追加额度，新样本可在同一次推进
   追加；若本 tick 的一次 `append` 已用于旧样本，仍会采集并持久化当前宽限内
   的新样本，但只能等后续 tick 用接受时的字节交付。位置占满时不提前消费宽限内
   槽位；释放后按实际 tick 重算，过期槽不补采。

`test_reports.py` 除进程内恢复测试外，还使用标准库子进程和接收端内的
`os._exit(...)` 可控提交后/提交前断电点，核对跨进程保留的键、原始字节、采样
次数和每 tick 追加额度；无网络、无睡眠。

## 备份介质退役前的恢复点迁移

值班组在停用磁盘上登记的退役清理（单阶段 `add_maintenance`）真正开始前，
必须把已对外承诺的恢复点迁出这块盘。`BackupRetention` 持有恢复目录，
`attach_backup_retirement` 把它绑到源池上的清理作业：

```python
retention = BackupRetention(
    store,                     # 调用方注入的对象存储
    source="R",                # 退役盘（非空池名）
    destination="S",           # 目标盘（与源不同，不要求登记维护任务）
    points={"A": "key-a"},     # 恢复点名 -> 逻辑对象键，登记时全部承诺
    peak_bytes=32,             # 迁移过程中目标池任一时刻的总占用上限
    write_bytes=24,            # 一次候选迁移尝试的写入总字节上限（含失败写请求）
    settled_bytes=28,          # 清理回调开始时目标池实际总占用上限
)
schedule.add_maintenance(
    "retire", first=0, period=100, grace=1, pool="R",
    durations=(1,), action=cleanup)
schedule.attach_backup_retirement("retire", retention)
```

- 存储接口：`store.keys(pool)` 返回该池键集；`store.get(pool, key)` 读记录；
  `store.put(pool, key, record)` 只新建不覆盖；`store.delete(pool, key)` 删除
  已存在的键。记录为 `(parent, offset, data)`：`parent=None` 是完整记录
  （`offset=0`），否则先还原父记录、再从 `offset` 起用 `data` 等长覆盖。
  初始逻辑键在两池全局唯一，总计最多 64 个初始对象、8 个恢复点，每条记录
  数据 1–4096 字节；目录输入保证两池内合法无环。
- `retention.restore(point)` 返回该点完整字节，可从清理回调中只读调用；
  `retention.unpin(point)` 解除承诺（再次解除不报错），之后该点 `restore`
  抛 `KeyError`（未知点同样）。解除承诺与绑定不得在推进回调中进行，违反按
  原调度的 `RuntimeError` 处理；非法配置或绑定抛 `ValueError`。
- 一个调度器最多绑定一项介质退役；任务必须登记在源池上且为单阶段。无绑定
  时，旧任务、保护、维修和报告接口全部按原契约运行。

**清理授权。** 迁出只在本次 `advance(now)` 中候选槽按原规则可启动（池空闲、
首段不跨保护窗口、仍在宽限内）时才尝试，不为准备迁出绕过占用、窗口或宽限。
迁移器在三个额度内为全部仍承诺的恢复点选择合规落点：逐键搬迁原记录（键与
内容不变，允许原键在两池短暂并存）、为承诺点建立完整镜像、或把末端增量嫁接
到目标池中还原字节相等且链已本地闭合的既有对象（偏移与载荷不变）；不使用
第三盘或旁路副本。写入全部完成后才提交目录（承诺链改由目标池解析），提交
后回收被替换的目标池旧记录；源对象的删除始终由清理回调负责，迁移器不删源
对象。有合规落点且存储正常时，本次推进必须完成迁出并执行原回调；清理回调
开始时，仍承诺的恢复点及其依赖已离开源池，拔掉源盘即可按原名逐字节恢复。

**失败语义。** 没有合规落点或目标 `put` 抛 `OSError` 时：不运行清理、不消费
仍在宽限内的槽、不报已执行；保留全部仍承诺的恢复点，清掉本次失败留下的暂存
对象。后续推进按最新槽与宽限规则再评估，过期则按原方式返回未执行观察。清理
回调一旦启动，原调度的占用、异常传播与槽消费语义不变；即使回调删了部分源
对象后抛错，已迁出的恢复点也不回滚到源池。无关作业的推进与保护不受迁出
成败影响。只做内存目录与调用方注入的存储：不引入进程间协调、新时钟、后台
任务或真实删盘命令，也不要求进程崩溃恢复。

`test_backup_retirement.py` 用记录实际读写、峰值与回调的本地存储替身验收：
三组额度下 tick 0 各清理一次且恢复逐字节一致；落稳额度收紧时两点都在则不
清理不消费槽、解除一点后必须清理；注入写入故障时清理推迟、暂存清掉、无关
旧任务照常，撤掉故障后下一 tick 兑现原计划槽 0；保护窗口内连迁出写入也不
发生。

## 在线备份目录与两阶段旧根回收

`BackupArchive` 在一块**仍在服务**的备份盘上维护可在线追加的恢复点目录，
并通过 `Schedule.attach_archive_prune` 把一次旧根回收接到原有的两阶段维护
任务上。这不是整块盘退役：`BackupRetention`、未绑定作业、保护窗口与维修
承诺的行为全部不变，只用标准库、进程内目录和调用方注入的存储。

```python
archive = BackupArchive(
    store,                       # 复用 keys/get/put/delete，由本目录独占
    pool="disk-1",
    points={"A": "a"},           # 备份名 -> 物理头键；至多 8 名、64 个自有对象
)
schedule.add_maintenance(
    "prune", first=0, period=100, grace=1, pool="disk-1",
    durations=(1, 1),            # 必须是无前置依赖、恰有两段的任务
    action=maintenance_callback)
schedule.attach_archive_prune(
    "prune", archive,
    old_root="f",                # 完整记录：盘上仍在、绑定时已无名字直指
    online_delta_bytes=2,        # 0..32768 的非布尔整数
)
```

**在线追加与读取。** 记录沿用 `(parent, offset, data)` 格式与等长覆盖语义；
已有对象只读不覆盖，每条新增量写入一个全新物理键，`put` 成功后才公开新
名字。

- `head_of(name)` 返回当前能沿盘上物理父键读通的头键；`restore(name)` 走
  真实存储链返回完整字节。读者也可以只拿头键自己沿父链恢复，目录不提供
  内存别名或缓存。
- `append(name, *, parent, offset, data) -> bool` 的 `parent` 是**备份名**；
  可在刚追加的点上继续追加。名字 1–64 字符、成功用过的名字不重用；非法
  参数、重名或记录越界抛 `ValueError`；未知或已释放名字的读、释放、用作
  父点抛 `KeyError`。目录最多同时 8 个具名点、挂载后累计最多 8 次成功
  追加。
- `release(name)` 只解除名字，不删后代可能仍需的记录；释放后该名字不能
  再读、再释放或当父点。
- **前台拒绝的处理。** 容量到顶、阶段间在线额度用尽或本次 `put` 抛
  `OSError` 时，`append` 返回 `False`：名字不公开、不消耗成功追加额度、
  失败写不创建对象，同一个请求可以原样重试。调用方应把 `False` 当作
  “稍后再试”，而不是异常；只有非法参数才需要先改正再重试。

**两阶段回收。** 一个调度器、一个目录各只绑定一项回收，且不能与既有介质
退役绑在同一池；绑定错误抛 `ValueError`。维护回调中不能追加、释放或
绑定，违规抛 `RuntimeError`。

1. **阶段 0（准备）。** 只有原调度实际允许该阶段开始时才做回收 I/O。为
   当前仍具名、且依赖旧根的点准备替代落点（完整镜像），写入额度为
   “具名依赖点数 × 旧根完整字节长度”；不删旧分支、不更换任何公开头。
   维护 `put` 抛 `OSError` 时不启动用户回调、不消费槽、不推进阶段，有用的
   准备成果保留到下次尝试。
2. **在线窗口。** 从阶段 0 用户回调**正常返回**起，到回收成功或该槽因
   回调失败终止，合规追加必须继续被接收，但累计成功写入的增量载荷不得
   超过 `online_delta_bytes`；释放名字不退额度，读不受限。
3. **阶段 1（回收）。** 必须在原用户回调开始前完成回收，每次尝试的写入
   额度只有 `online_delta_bytes`，阶段 0 的余量不带过来。允许写入存活点
   的完整镜像，或保留原偏移与载荷、改挂到逐字节相同父内容的增量（含已
   释放但仍为后代所需的中间增量）。所有删除（旧根、无用旧分支、无用暂存）
   都在目录提交前真正落盘；提交后公开头才更换，存活名字的字节与不做回收
   时完全一致，但物理链不再经过旧根，也不会把旧根换个键冒充回收。
4. **故障与失败。** 维护 `put` 或旧根删除抛 `OSError` 时本次不启动用户
   回调、不消费未开始的槽、不推进已开始阶段；公开头、恢复内容与旧根都
   不变，同 tick 或后续合法推进可继续，成功的前台追加不回滚。用户回调
   自己抛错仍按原契约传播并消耗、占用到期；已生效的回收不回滚。回收成功
   后绑定不再触发任何存储操作，同 tick 重推不重复回调。

**读者何时重取头。** 回收成功前，既有名字的公开头保持不变，缓存的头键
始终可读；阶段 1 成功返回后，读者必须重新调用 `head_of`/`restore` 取新
头，不承诺旧头键继续可用。

```sh
python3 -B demo_archive_prune.py
```

示例用进程内存储演示：额度内追加成功、超额追加返回 `False` 且名字不公开、
保护窗口暂停续段、tick 3 回收后旧根消失且经独立物理链恢复出
`A=b'ABcdefgh'`、`D=b'AXcdefYh'`。`test_archive_prune.py` 用记录真实 I/O
（含失败写、失败删除）的存储替身，经真实头键、物理父链、存储键集与写入
轨迹核对全部语义，无网络、无睡眠。

