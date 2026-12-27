# 多层 Gang

以需要 8 个 Pod 的训练任务为例。根组要求 1 个 WorkerSet，其中要有 2 个 Worker，每个 Worker 下有 2 个 Role，每个 Role 要 2 个 Pod。只到达 7 个 Pod 时，3 个 Role 已满足要求，WorkerSet 只计入 1 个完整的 Worker，根组计入 0 个达标的 WorkerSet。最后一个 Pod 到齐、所有资源都能放下时，Binder 才会开始绑定。

## 表达成员关系

保留原来的 `mini-scheduler.io/gang` 作为同一命名空间下的根组名。`mini-scheduler.io/min-member` 表示根组门槛。可选的 `mini-scheduler.io/gang-path` 从根的下一层开始，依次填写 `子组名:门槛`，用斜线分隔。下面是上例中第一个 Worker 的第一个 Role 下某个 Pod 的片段。

```yaml
metadata:
  annotations:
    mini-scheduler.io/gang: training
    mini-scheduler.io/min-member: "1"
    mini-scheduler.io/gang-path: set:2/w0:2/r0:2
spec:
  schedulerName: mini-scheduler
```

[包含 8 个成员的完整清单](../deploy/example-hierarchical-gang.yaml)可以直接交给已部署 Mini 的测试集群。示例将任务命名为 `mini-tree`。同一角色的第二个 Pod 使用相同路径。其余三对 Pod 的路径分别为 `set:2/w0:2/r1:2`、`set:2/w1:2/r0:2` 和 `set:2/w1:2/r1:2`。末层的 2 表示两个 Pod，中间两层的 2 都表示两个达标子组。根层的 1 表示一个达标的 set。

- 不带路径的 Gang 仍按根组的 Pod 数量判断。
- 同一根组必须统一使用单层或多层。相同路径的门槛须一致，某一层不能混合子组和 Pod。无效单元在队列中等待修正。每条路径最多 32 个子层、4096 字节。
- 调度器从现有 Pod 推导组树。尚未创建的子组只受父层最小值约束。若要求所有子组一起运行，必须把每一层门槛都设为该层的完整成员数。

## 与 Godel 的调用链对照

对照本机 Godel 的 `570e411b01b` 和 `origin/dev/1.35` 中的 `pkg/godel-scheduler/core/unit_scheduler/unit_scheduler.go`。原版用 PodGroup 的父子关系描述多层调度单元（LSU）。Mini 的每个树节点用 [GangGroup](../pkg/framework/api/gang.go) 表示，无需额外安装 CRD。

| 阶段 | Mini 的断点和检查内容 |
| --- | --- |
| 入队 | [Groups 与 BuildTree](../pkg/godel-scheduler/queue/tree.go) 按根组聚合，按路径建立子树。[groupWaiting](../pkg/godel-scheduler/queue/scheduling_queue.go) 自底向上计算门槛。已绑定且活跃的 Pod 只对其所在叶子计数 |
| 试放 | [searchGroups](../pkg/godel-scheduler/core/unit_scheduler/unit_scheduler.go) 在每个候选 NodeGroup 内只做一遍 Pod 基础过滤。[prepareLSU 和 scheduleLSU](../pkg/godel-scheduler/core/unit_scheduler/hierarchy.go) 先试满足必须的子组，再尝试额外子组和多出的 Pod |
| 回滚 | [placeMin](../pkg/godel-scheduler/core/unit_scheduler/gang.go) 在兄弟分支失败时回到上一个候选节点或物理卡，撤销临时的 CPU、内存、GPU 和 eGPU 占用。搜索受原有 10,000 步预算约束 |
| 交接 | [Schedule](../pkg/godel-scheduler/core/unit_scheduler/scheduling.go) 只交接获准的放置结果。[Binder](../pkg/godel-binder/binding_tree.go) 从自己的视图重建树，逐层复核，失败子树释放在该轮复核中占用的资源 |

大规模复现请使用本次测试的单进程 godel-aio。分进程模式为每个 Assume 发送一次 PATCH，Binder 等待不完整的交接最多 5 秒。默认客户端的 5 QPS 可能让大组超时并反复重排。Kubernetes Binding 按 Pod 提交，部分成功后只能在下一轮基于观察结果重排。默认不抢占。即使开启单层抢占，多层组也不会发起抢占或成为候选受害者。重调度同样跳过 Gang。Mini 没有持久化 PodGroup 的成功历史，依赖当前存活成员重新判断各级门槛。

## 本地验证

从 godel 目录运行以下命令。第一项使用模拟 API 检查端到端的角色和成员门槛。第二项覆盖 200 节点上的 10×10×10 任务、可选分支、逐卡回滚以及 Binder 的部分交接。

```bash
go test ./pkg/godel-aio -run TestHierarch -v
go test ./pkg/godel-scheduler/queue ./pkg/godel-scheduler/core/unit_scheduler ./pkg/godel-binder
```

[本地 kind 压测](../../bench/README.md) 提供真实 Binding 的生成脚本、三方对照和多层场景。
