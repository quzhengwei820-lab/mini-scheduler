# 从 main.go 跟到 Binding

建议先用 `go run ./cmd/godel-aio --demo` 观察一次成功调度，再用 `go test -v ./cmd/godel-scheduler/app -run TestSplitServers` 看三进程怎样通过 Pod 交接。前者给一轮固定的 Pod / Node 输入，后者启动三个独立的 Informer Factory，共享一个模拟 API Server。

## 1. 入口和装配

| 对照原版的入口 | 本项目中的下一步 |
| --- | --- |
| [cmd/godel-scheduler/main.go](../cmd/godel-scheduler/main.go) | [NewGodelSchedulerCmd](../cmd/godel-scheduler/app/server.go) → `app.Run` → `scheduler.NewWithConfig` → `Scheduler.Run` |
| [cmd/godel-dispatcher/main.go](../cmd/godel-dispatcher/main.go) | [NewDispatcherCommand](../cmd/godel-dispatcher/app/server.go) → `dispatcher.New` → `Dispatch` |
| [cmd/godel-binder/main.go](../cmd/godel-binder/main.go) | [NewGodelBinderCmd](../cmd/godel-binder/app/server.go) → `binder.New` → `Binder.Run` → `CheckAndBindUnits` |
| [cmd/godel-aio/main.go](../cmd/godel-aio/main.go) | [NewAIOCommand](../cmd/godel-aio/app/server.go) → [aio.NewWithConfig](../pkg/godel-aio/aio.go) 一次装配三个组件 |

四个命令共用 [options.NewCommand → runCommand → Options.Config](../cmd/godel-scheduler/app/options/options.go) 和 [Config.Complete](../cmd/godel-scheduler/app/config/config.go)。调度参数和校验放在 [apis/config](../pkg/godel-scheduler/apis/config/types.go)。每个命令的 `Run` 负责选择对应组件。集群模式在 [common.Run](../pkg/common/eventhandlers.go) 注册 Pod 和 Node 的回调，启动 Informer，等缓存同步后才消费事件。回调只发通知。[RunWithWake](../pkg/common/eventhandlers.go) 在收到首个通知后合并 12 ms 内的变化，再进行一次调度。绑定结果也会唤醒主循环。一秒定时器负责到期单元和失败重试。

原版为每个子系统分别维护配置、健康检查、选主和指标服务。这里保留单工作流和单副本。单进程中三个组件共享一次观察结果，主循环顺序完成分发、预留和复核。[绑定协程](../pkg/godel-binder/workers.go)可以在处理下一批任务期间提交上一批的 Binding。详见[并发边界](../../docs/performance.md)。

## 2. 先看 Pod 处于什么状态

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Dispatched : DispatchPod
    Dispatched --> Dispatched : 等待成员或退避
    Dispatched --> Assumed : AssumePod
    Assumed --> Dispatched : RejectPod
    Assumed --> Assumed : 绑定结果不确定
    Assumed --> Bound : BindPod 后观察到 nodeName
```

[Communicator](../pkg/communicator/communicator.go) 定义这条交接协议。Dispatcher 只接收指定 `schedulerName` 且没有调度门控的活跃 Pod。Scheduler 只对 Dispatched 成员选点。Binder 只处理 Assumed 成员。

- [AIO 模式](../pkg/communicator/inmemory_communicator.go) 以 UID 和 resourceVersion 关联内存状态，按需复制并复用只读的 Pod 视图，忽略工作负载自带的交接注解。普通调度只有最后一次 Binding 写入 API。
- [分进程模式](../pkg/communicator/apiserver_communicator.go) 通过带 UID 和 resourceVersion 的 Merge Patch 更新交接注解。Scheduler 在本地临时记住已成功提交的 Assume，避免 Watch 延迟时重复使用容量。新版本到达后采用观察结果。

## 3. 沿一个 Gang 的调用栈读

下表左列是本机原版 Godel 的定位线索，右列是本项目的断点。原版包含多个子集群、工作负载类型和分层调度单元。这里保留一个默认 ScheduleDataSet，可同时处理普通 Pod、单层 Gang 和[多层 Gang](hierarchical-gang.md)。

| 原版方法或模块 | 本项目的断点和要观察的值 |
| --- | --- |
| `Dispatcher.sendPodToScheduler` | [Dispatcher.Dispatch](../pkg/godel-dispatcher/dispatcher.go) 将 Pod 交给唯一的调度实例，查看 `comm.DispatchPod` |
| `Scheduler.createDataSet`、`ScheduleSwitch.Run` | [scheduler.NewWithConfig](../pkg/godel-scheduler/scheduler.go) 创建队列、Unit Scheduler 及插件，再看 [ScheduleDataSet.Run](../pkg/godel-scheduler/switch.go) 消费 Ready 批次 |
| `eventhandlers.go`、`podeventshandler.go` | [updateCacheAndQueue](../pkg/godel-scheduler/eventhandlers.go) 计入所有调度器已绑定的活跃 Pod 和本调度器尚未确认的预留 |
| `SchedulingQueue`、`nextUnit` | [Groups](../pkg/godel-scheduler/queue/unit.go) 按 namespace 和 Gang 名聚合，[Ready](../pkg/godel-scheduler/queue/scheduling_queue.go) 按优先级取出一批 |
| `unitScheduler.Schedule`、`scheduleLSU` | [Schedule](../pkg/godel-scheduler/core/unit_scheduler/scheduling.go) 调用 [Plan](../pkg/godel-scheduler/core/unit_scheduler/unit_scheduler.go)。观察 `need = max(0, MinMember - Bound)`、`SyncSnapshot`、`searchGroups` |
| `schedulerCache.UpdateSnapshot`、`pkg/util/generationstore` | [SyncSnapshot](../pkg/godel-scheduler/cache/store.go) 利用 [ListStore](../pkg/util/generationstore/liststore.go) 的 generation 复制变化，按 UpdatedSet 恢复快照本地修改并清理删除节点 |
| `framework/unit_runtime` | [RunLocatingPlugins → RunGroupingPlugin](../pkg/godel-scheduler/framework/unit_runtime/unit_framework.go) 决定尝试哪些 NodeGroup，默认使用全部节点 |
| `podScheduler.ScheduleInSpecificNodeGroup` | [Prepare](../pkg/godel-scheduler/core/pod_scheduler/scheduling.go) 依次执行 PreFilter、Filter，检查节点约束和 [NodeResourcesFit](../pkg/godel-scheduler/framework/plugins/noderesourcesfit/node_resources_fit.go)。没有可用节点时可执行 PostFilter |
| `findNodesThatFitPod`、`prioritizeNodes` | [placeMin](../pkg/godel-scheduler/core/unit_scheduler/gang.go) 每次试放调用 `Rank`，叠加当前分支的 reserved 并重做过滤。[评分框架](../pkg/godel-scheduler/framework/runtime/score.go) 调用 PreScore、Score 和可选 NormalizeScore。[GPUBinPacking](../pkg/godel-scheduler/framework/plugins/gpubinpacking/gpu_bin_packing.go) 偏好放入后 GPU 利用率高的节点 |
| `applyToCache`、`PersistSuccessfulPods` | [Schedule 的后半段](../pkg/godel-scheduler/core/unit_scheduler/scheduling.go) 用 [Handoffs](../pkg/communicator/parallel.go) 提交获准方案的 `comm.AssumePod`。分进程并发写入，主循环对成功项按原顺序记账。当前单元已交接的资源会从下一单元的可用容量中扣除 |
| `Binder.CheckAndBindUnit`、`BindPhase` | [CheckAndBindUnit](../pkg/godel-binder/binder_unit.go) 复核目标节点 UID、约束、整组资源及门槛。[BindPhase](../pkg/godel-binder/binder.go) 进入 [PreBind → Bind → PostBind](../pkg/godel-binder/framework/framework.go)，[DefaultBinder](../pkg/godel-binder/framework/plugins/defaultbinder/default_binder.go) 最终调用 `comm.BindPod` |

[碎片整理指南](../../docs/fragmentation.md) 继续跟踪 `Rank` 里的网络域评分、GPU 形状评分和 eGPU 选卡。调度器在 Gang 分支中预留算力与显存，Binder 按选中的卡号复核整组。可通过 [AIO 测试](../pkg/godel-aio/fragmentation_test.go) 查看最终 Binding。

原版的 PodGroup 在这里用 Pod 注解表示。多层单元由 [BuildTree](../pkg/godel-scheduler/queue/tree.go) 组装，沿 [scheduleLSU](../pkg/godel-scheduler/core/unit_scheduler/hierarchy.go) 递归调度。各层的门槛只计算直接成员。最小集合先按可选节点数、请求大小和 Pod ID 排序，最多搜索 10,000 步。搜索失败会撤销分支预留，满足门槛后再贪心放置其他成员。[剪枝缓存](../pkg/godel-scheduler/core/pod_scheduler/prune.go) 只记基础快照上的资源不足。回溯产生的临时失败不会进入缓存。

## 4. 失败后看谁负责下一步

| 现象 | 下一步 | 可运行的测试 |
| --- | --- | --- |
| Gang 人数不足、参数不一致或还有未确定的成员 | Waiting，成员变化后重新判断 | [队列测试](../pkg/godel-scheduler/queue/scheduling_queue_test.go) |
| 资源不够 | Unschedulable，等 Pod / Node 事件或 60 秒超时，仍遵守退避 | [AIO 优先级和退避](../pkg/godel-aio/aio_test.go) |
| 插件或交接报错 | Backoff，依次等 1、2、4、8、10 秒，随后保持 10 秒 | [AIO 插件失败](../pkg/godel-aio/aio_test.go) |
| 分进程模式中只观察到部分 Gang 的 Assume | 最多等 5 秒，再退回未提交的成员，避免半组永久占用 | [Binder 单元测试](../pkg/godel-binder/binder_unit_test.go) |
| 部分 Binding 成功，后续失败 | 已成功的成员保留。明确失败的未绑定成员可以重排，结果不明的请求继续预留并在原节点退避重试 | [绑定观察与重试](../pkg/godel-aio/aio_test.go) |
| 普通调度失败且开启了抢占 | [PlanPreemption](../pkg/godel-scheduler/core/unit_scheduler/preempting.go) 在独立快照中试排，[preempt](../pkg/godel-scheduler/preempting.go) 通过 Eviction 提交，实际释放后重新调度 | [抢占测试](../pkg/godel-aio/preempting_test.go) |

队列的优先级取待调度成员中最低的 `spec.priority`，同级先看最老成员创建时间，再看单元键。没有创建时间时使用首次入队时间。同名 Pod 全部换成新 UID 时会建立新单元。每轮仍列出 Informer 中的 Pod 和节点。[增量索引](../pkg/godel-scheduler/pod_index.go) 比较不可变对象，只对受影响的分组重建树、对受影响的节点重新计算资源。

接口版本可对照 [Cobra Command](https://pkg.go.dev/github.com/spf13/cobra@v1.10.2#Command)、[client-go SharedInformer](https://pkg.go.dev/k8s.io/client-go@v0.35.4/tools/cache#SharedInformer) 和 [PodInterface](https://pkg.go.dev/k8s.io/client-go@v0.35.4/kubernetes/typed/core/v1#PodInterface)。
