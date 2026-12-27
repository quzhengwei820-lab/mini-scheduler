# 跟一次碎片整理

在 mini-scheduler 根目录运行 `make demo-fragments`。所有命令使用模拟客户端。每个场景使用独立数据，重调度只打印试算结果。原有 CPU 均衡仍是默认策略。

| 想观察的行为 | 离线演示 | 预期结果 |
| --- | --- | --- |
| 首次调度聚拢网络域 | `go run ./godel/cmd/godel-aio --demo` | Gang 落到同属 leaf-1 的 node-a 和 node-b。small 与已有任务共用 node-e 的 1 号卡 |
| 重调度腾空网络域 | `go run ./godel-rescheduler/cmd/godel-rescheduler --demo --policy=TopologyBinPacking` | 从 leaf-1 的 node-a 和 node-c 各移出一张卡的负载，leaf-2 的 node-b 从 6/8 到 7/8 再到 8/8 |
| 为后续 Gang 留出空间 | 上一条追加 `--gang-cards=8 --gang-pod-cards=4` | 第二步出现 `gangSlotDelta=1`，可容纳的同规格 Gang 从 1 组增加到 2 组 |
| 整卡 GPU 归并 | `go run ./godel-rescheduler/cmd/godel-rescheduler --demo --policy=GPUBinPacking` | node-a 的 2/8 合入 node-b 的 6/8，腾出一台 8 卡节点 |
| eGPU 归并 | `go run ./godel-rescheduler/cmd/godel-rescheduler --demo --policy=EGPUBinPacking` | 将 250 milliGPU、20 单位显存合入已有 750、60 的目标卡，腾出源卡 |

## 首次调度怎样选域、选节点、选卡

从 [AIO 入口](../godel/cmd/godel-aio/main.go) 或 [独立 Scheduler 入口](../godel/cmd/godel-scheduler/main.go) 到 [NewWithConfig](../godel/pkg/godel-scheduler/scheduler.go)，再到 [Prepare 和 Rank](../godel/pkg/godel-scheduler/core/pod_scheduler/scheduling.go)。可按以下顺序设断点。

1. [NetworkTopologyDomain](../godel/pkg/godel-scheduler/framework/plugins/networktopologydomain/network_topology_domain.go) 读取 Node 标签，默认键为 `mini-scheduler.io/network-domain`。按域汇总可调度节点，包含本次 Pod 无法单独放入的同域节点。对有请求的 CPU、内存、整卡、milliGPU 和显存分别按剩余量从小到大排名，再取平均分。剩余越少，得分越高。缺标签得零分，仍可兜底。域分优先于节点分，属于软偏好，Gang 可以跨域。
2. 域分相同时，整卡任务结合 [GPUBinPacking](../godel/pkg/godel-scheduler/framework/plugins/gpubinpacking/gpu_bin_packing.go) 的放置后利用率和 [GPUShapePacking](../godel/pkg/godel-scheduler/framework/plugins/gpushapepacking/gpu_shape_packing.go) 的空闲卡形状变化。后者偏好保留能被更大 2 的幂整除的余量，如优先把余 5 卡变成余 4 卡，保留另一块已有的 4 卡空间。
3. [EGPUBinPacking](../godel/pkg/godel-scheduler/framework/plugins/egpubinpacking/egpu.go) 要求同一张卡同时满足算力和显存，在可行卡中优先使用已部分占用的卡。[Gang 回溯](../godel/pkg/godel-scheduler/core/unit_scheduler/gang.go) 每一步都更新分支内的节点、域和卡占用，失败则撤销。成功交接的预留会计入下一单元。[Binder](../godel/pkg/godel-binder/binder_unit.go) 在提交 Binding 前再次检查整组和具体卡号。开启抢占时，试算同步释放并恢复对应卡的资源。

示例的 leaf-1 余 2 张卡，leaf-2 余 9 张。对照运行 `go run ./godel/cmd/godel-aio --demo --topology-key=`，首个成员会选择 leaf-2 的 node-0。用 `--gpu-shape-packing=false` 可以单独关闭整卡形状评分。两个项目的 `--gpu-resource` 默认均为 `nvidia.com/gpu`，拓扑键可换成已有的机架或交换机标签，例如 `--topology-key=example.org/rack`。

## 重调度怎样判断值得移动

[main.go](../godel-rescheduler/cmd/godel-rescheduler/main.go) → [策略注册](../godel-rescheduler/pkg/godel-rescheduler/framework/runtime/registry/registry.go) → [RunBatch](../godel-rescheduler/pkg/godel-rescheduler/policycontroller/round.go) → Detect → Reschedule → 新快照复核 → [打印或驱逐](../godel-rescheduler/pkg/godel-rescheduler/policycontroller/movementcontroller.go)。每次选一条策略。所有迁移都会复用调度器的节点过滤，逐步扣减本轮已试放的容量。

- [GPUBinPacking](../godel-rescheduler/pkg/godel-rescheduler/framework/plugins/gpu-bin-packing/gpu-bin-packing.go) 把单节点作为最小整理范围。优先尝试低占用的源节点，目标为已有 GPU 负载的节点。只有能迁完源节点全部整卡负载才保留方案。
- [TopologyBinPacking](../godel-rescheduler/pkg/godel-rescheduler/framework/plugins/gpu-bin-packing/topology_bin_packing.go) 把同一标签值的整卡节点合为一个网络域。默认 `--gang-cards=0`，目标是清空一个域的 GPU 负载。缺少拓扑标签的节点跳过。整卡策略保守排除带有普通 Pod 无法容忍的硬污点的节点，以及上报 eGPU 资源的节点。
- [Gang 容量计算](../godel-rescheduler/pkg/godel-rescheduler/framework/plugins/gpu-bin-packing/topology_bin_packing_group.go) 在 `--gang-cards` 大于零时生效。先将每台节点的余卡向下取整到 `--gang-pod-cards` 的整数倍，再在域内求和并整除每组卡数。比较所有域的总组数，计入接收域的损失，只保留净增为正的方案。示例中 7+7 余卡只能放下两个 4 卡成员，整理后 8+8 可以放四个。该值是 GPU 容量估算，实际 Gang 仍须通过全部调度约束。
- [EGPUBinPacking](../godel-rescheduler/pkg/godel-rescheduler/framework/plugins/egpu-bin-packing/egpu_bin_packing.go) 先尝试腾空较空闲的卡。按显存和算力选择剩余空间较小的已用卡，支持同节点换卡和跨节点试放。源卡上有不可迁移的占用、或任一 Pod 放不下，就放弃这张源卡的整批试算。接收卡不会再作为源卡。

三个整理策略只在 `nodeLevel` 和 `accelerator` 标签值分别相同的节点之间试放，双方都缺失时视为相同。每轮最多 `--max-movements=8` 个 Pod。给整域示例加 `--max-movements=1` 可看到 `no movement`。规划使用确定性贪心搜索，可能遗漏需要更复杂交换的方案。学习版保留单层拓扑和节点粒度的整卡资源，未建模 NUMA、跨层网络树或实时网络流量。

## eGPU 数据约定

[节点清单解析](../godel/pkg/util/pod/cards.go) 以注解代替原版 KCNR 设备数据。下面是演示里的节点数据片段，设备资源总量由节点侧上报，显存单位要在节点、卡清单与 Pod 中一致。

```yaml
metadata:
  annotations:
    mini-scheduler.io/egpu-cards: '{"0":{"milliGPU":1000,"gpuMemory":80},"1":{"milliGPU":1000,"gpuMemory":80}}'
status:
  allocatable:
    resource.katalyst.kubewharf.io/milligpu: "2000"
    resource.katalyst.kubewharf.io/gpu_memory: "160"
```

Pod 的容器资源片段如下。一个 Pod 请求 1 到 1000 milliGPU 和正数显存，使用一张卡，不能同时请求整卡 GPU。

```yaml
resources:
  requests:
    resource.katalyst.kubewharf.io/milligpu: "250"
    resource.katalyst.kubewharf.io/gpu_memory: "20"
  limits:
    resource.katalyst.kubewharf.io/milligpu: "250"
    resource.katalyst.kubewharf.io/gpu_memory: "20"
```

[Communicator](../godel/pkg/communicator/communicator.go) 在 Binding 上携带 `mini-scheduler.io/egpu-card`。已绑定的 eGPU Pod 也必须能读到对应卡号。缺少设备清单、分配未知或已超额的节点会停止参与 eGPU 选卡。真实设备分配需要节点侧组件识别并落实此约定，单靠注解无法保证物理设备分配。

## 执行边界与回归测试

重调度默认 dry-run。只考虑显式标记 `mini-scheduler.io/reschedule=true`、由 ReplicaSet 管理且满足[迁移条件](../godel-rescheduler/README.md)的 Pod。已运行的 Gang 成员受保护。每轮会重新取快照，对完整批次复核。通过 `RunBatch` 读取完整计划，兼容接口 `RunOnce` 执行同一轮并只返回首项。

真实执行逐个提交 Eviction，PDB 拒绝会停止后续请求，已经成功的驱逐无法回滚。没有 Movement 或 Reservation CRD，也未实现先启动替补再停止原 Pod。节点与卡号是建议值，ReplicaSet 重建后的 Pod 由调度器根据实时资源重新选点。

- [首次调度到 Binding](../godel/pkg/godel-aio/fragmentation_test.go) 覆盖拓扑域评分、同卡双资源约束、Gang 回溯与预留。
- [策略及驱逐保护](../godel-rescheduler/pkg/godel-rescheduler/fragmentation_test.go) 覆盖预算不足、不可迁移成员、显存不足、可用副本和 PDB 拒绝。
- [两个项目的联动](../godel-rescheduler/integration/fragmentation_test.go) 模拟替补 Pod 在资源未变时落到预期位置。[竞争场景](../godel-rescheduler/integration/pipeline_test.go) 展示容量变化后重新选点。

对照本机原版源码时，调度侧可从同名的 `networktopologydomain`、`gpushapepacking` 插件读起。重调度侧对照 `feat/GB300_fragment_tidy` 的 `gpu-bin-packing` 和 `feat/egpuStartBeforeStop` 的 `egpu-bin-packing`。
