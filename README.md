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
python3 -m unittest -v
python3 demo.py
```

预期 `expired slot 10; coalesced 2; completed slot 40`，只为槽 40 写入文件。
