# 并发、资源记账和性能测量

从 [AIO.Run](../godel/pkg/godel-aio/aio.go) 进入，先看谁能修改队列和资源预留，再看哪些操作可以同时执行。完整启动过程见[调用链](../godel/docs/scheduling-flow.md)，端到端数据见 [kind 对照](../bench/results/optimized/summary.md)。

## 一次调度怎样与上一批绑定重叠

```mermaid
sequenceDiagram
    participant I as Informer
    participant S as AIO 主循环
    participant B as Binder 工作协程
    participant K as API Server
    I->>S: 通知 Pod 或 Node 变化
    S->>S: 合并事件，刷新受影响的节点和 Gang
    S->>S: 单元排队、选点、Assume、整组复核
    S->>B: 交付已预留的第 1 批
    par 提交 Binding
        B->>K: 并发请求，逐 Pod 返回
        B-->>S: 独立结果通道和合并通知
    and 调度下一批
        I->>S: 新事件
        S->>S: 计入在途预留后规划第 2 批
    end
    K-->>I: 更新已绑定 Pod
    I->>S: 观察到 nodeName 后由实际占用接管
```

- [事件循环](../godel/pkg/common/eventhandlers.go)收到首个通知后等待固定的 12 ms，后续事件不会推迟截止时间。即使还有 API 请求在途，新事件也可以触发下一轮。每秒的时钟处理退避与失败重试。仅收到 Binding 完成信号时，不唤醒所有等待资源的单元。
- 主循环拥有队列、快照、Gang 搜索分支和预留。一个单元通过逐层门槛后才交接。另一个单元选点前，所有已成功交接的成员都已计入容量，含 eGPU 卡号、算力与显存。失败的分支只撤销自己的预留。
- [工作池](../godel/pkg/godel-binder/workers.go)只处理获准请求。队列容量为绑定协程数的 32 倍。队满时停止投递，保留尚未交付的 Assume，等待下一次通知。每次请求有独立结果通道，校验 Pod UID、版本、目标节点及卡号后才能应用结果。
- [Binder](../godel/pkg/godel-binder/binder_unit.go)在新一轮观察到节点被替换、封锁、增加污点或容量不足时，可撤回仍在队列中的任务。已经发出的请求由 API 返回结果，单次调用有 5 秒超时。明确失败的成员退回调度。结果不明时保留容量并在原目标退避重试。若目标一直无法复核，结果不明的预留可能需要等待 Pod 状态更新。Kubernetes 的 Binding 单次提交一个 Pod，已成功的成员无法随同组失败成员回滚。
- 直接调用离线 `Reconcile` 或 `--demo` 保持同步，便于断点跟踪。自定义 Bind 插件若保存可变状态，应保护并发访问，或使用一个绑定协程。

## 对照原版

参考本机 Godel 工作树的 HEAD `fff061925bb` 和 godel-rescheduler 的 HEAD `db5ac3786`。左列路径从对应原版的 `pkg/` 起算。右列包含针对 Mini 负载做的简化和本地优化。

| 原版定位 | Mini 内的做法 |
| --- | --- |
| `godel-scheduler/core/unit_scheduler/unit_scheduler.go` 的快照刷新和并行更新 Pod | [增量索引](../godel/pkg/godel-scheduler/pod_index.go)追踪 UID、所属 Gang 与节点。分进程的 [Dispatch / Assume](../godel/pkg/communicator/parallel.go) 有界并发 Patch，主循环按输入顺序收集错误与成功项 |
| `godel-scheduler/core/pod_scheduler/scheduling.go` 的 findNodesThatPassFilters 与 `framework/runtime/framework.go` 的打分 | [Filter](../godel/pkg/godel-scheduler/core/pod_scheduler/scheduling.go) 与 [Score](../godel/pkg/godel-scheduler/framework/runtime/score.go) 按节点区间并发，结果按输入顺序合并。先按插件分别归一化，再加权 |
| `godel-binder/godel_binder.go` 的 CheckAndBindUnit 与 BindPhase | 独立维护[实际资源占用](../godel/pkg/godel-binder/occupancy.go)，异步提交同组、跨组的 Binding，复核与结果处理保持单一写入者 |
| `godel-rescheduler/cache/cache.go` 的 UpdateSnapshot 和 `rescheduler_handler.go` 的节点过滤 | [刷新变化节点](../godel-rescheduler/pkg/godel-rescheduler/cache/cache.go)，共享调度器节点过滤。[试放](../godel-rescheduler/pkg/godel-rescheduler/cache/trial.go)记录修改过的节点和 Pod，失败只恢复这些条目 |
| `godel-rescheduler/policycontroller/round.go` 与 `movementcontroller.go` 的整批复核和并行驱逐 | [预检与分批执行](../godel-rescheduler/pkg/godel-rescheduler/policycontroller/movementcontroller.go)按 ReplicaSet 分隔并发请求，出错后停止后续批次。详见[重调度策略、剪枝与基准](../godel-rescheduler/README.md) |

Informer 对象和 AIO 投影按不可变对象使用。每次仍需列出 Pod 和节点，按对象身份检查变化。移动、删除、替换同时刷新旧键和新键，只有受影响的 Gang 重建树。未改变的节点继续复用资源账目，节点缓存会对齐本地 Assume，避免预留和 Watch 双计。每轮快照仍有与集群规模相关的遍历和映射复制开销。

节点过滤失败缓存仅记录基础快照的资源不足结果，按节点代次失效。试放和抢占产生的临时失败不会写入。只有明确实现 `ConcurrentNodes() bool` 且返回 true 的插件才可并发访问只读状态。未声明并发安全的 Filter 使该轮过滤串行。Score 逐个插件决定。所有打分插件都保证中性时省去打分及排序，仍检查约束和分支中的资源变化。有拓扑标签、GPU 或 eGPU 请求时按配置启用相应评分。

## 参数与观测

| 参数 | 默认值 | 使用位置 |
| --- | ---: | --- |
| `--bind-workers` | 16 | AIO 和 Binder，取值 1 到 128。设置为 1 保留异步交接 |
| `--patch-workers` | 8 | 分进程 Dispatcher 和 Scheduler，取值 1 到 128 |
| `--node-parallelism` | 0 | AIO、Scheduler 和 Rescheduler。1 串行，2 到 128 指定上限，0 自动 |
| `--eviction-workers` | 1 | 仅 Rescheduler，取值 1 到 128。仍需显式关闭 dry-run、指定一次执行与命名空间才能驱逐 |
| `--diagnostics-address` | 空 | 所有组件，只允许回环 IP 和端口，默认关闭 |

自动模式对调度器按候选数除以 256 向下取整，至少为 1，最多为 16 和 GOMAXPROCS 的较小值。200 节点的默认设置会串行评估节点，保留绑定并发。重调度器更新至少 64 个变化节点时自动启用最多 4 路刷新。重调度仍按轮运行单个策略，默认只打印计划。Mini 保留单副本和单调度工作流，没有原版的多子集群并发工作流、Movement / Reservation 控制器和选主。

仅在独立测试集群调试时，为 AIO 增加 `--diagnostics-address=127.0.0.1:6060`，再在相同网络命名空间执行以下命令。性能对照时保持关闭。

```bash
curl -fsS http://127.0.0.1:6060/metrics
go tool pprof -top 'http://127.0.0.1:6060/debug/pprof/profile?seconds=15'
```

[指标实现](../godel/pkg/metrics/metrics.go)提供调用次数 `mini_stage_calls_total`、累计秒数 `mini_stage_duration_seconds_total` 和进行中的调用数 `mini_stage_active`。调度器的阶段有 `reconcile`、`dispatch`、`schedule`、`cache_queue`、`schedule_unit` 和 `bind`。观察两个时间点的耗时增量除以调用增量，可得到该区间的平均耗时。阶段有嵌套和并发，不能直接相加当作墙钟时间。

## 调度器微基准

Apple M5 Pro、darwin/arm64、Go 1.26.2、GOMAXPROCS=4。用完全相同的测试代码在旧源码和最终源码上各测 5 次，逐指标取中位数。分配量是每次操作期间累计分配的字节数。附[优化前](../godel/testdata/bench-before.txt)和[优化后](../godel/testdata/bench-after.txt)的原始输出。

| 200 节点场景 | 优化前 µs/op | 优化后 µs/op | 优化前 / 后 | 分配 B/op（前 → 后） |
| --- | ---: | ---: | ---: | ---: |
| BinderReconcile | 1,041.67 | 90.56 | 11.50× | 1,752,538 → 42,800 |
| CacheAndQueue | 1,148.25 | 52.52 | 21.87× | 2,514,906 → 10,152 |
| PrepareRank/CPU | 49.36 | 11.72 | 4.21× | 163,480 → 5,158 |
| PrepareRank/Topology | 61.94 | 27.78 | 2.23× | 173,757 → 54,029 |
| PrepareRank/GPU | 43.50 | 25.02 | 1.74× | 112,968 → 54,092 |
| PrepareRank/EGPU | 275.82 | 66.88 | 4.12× | 868,668 → 50,023 |

[CacheAndQueue](../godel/pkg/godel-scheduler/cache_benchmark_test.go) 和 [BinderReconcile](../godel/pkg/godel-binder/binder_benchmark_test.go) 预热后每轮替换 2,000 个已绑定 Pod 中的一个对象。Binder 还要检查一个缺员组。[PrepareRank](../godel/pkg/godel-scheduler/core/pod_scheduler/performance_test.go) 每次为一个请求过滤和排序，累积试放预留，每 1,000 次清空一次。此规模下节点评估默认串行，收益来自减少重复计算、分配和排序。上述测试都不发送 Binding，不能据此推算端到端加速比。

在项目根目录执行下列命令。解包旧源码后，将上面三个链接对应的测试文件复制到相同相对路径，即可使用同一条命令复测旧版。

```bash
GOMAXPROCS=4 go test -p 1 -run '^$' -bench '^(BenchmarkBinderReconcile|BenchmarkCacheAndQueue|BenchmarkPrepareRank)$' -benchmem -benchtime=250ms -count=5 ./godel/pkg/godel-binder ./godel/pkg/godel-scheduler ./godel/pkg/godel-scheduler/core/pod_scheduler
```

