# pointwise-delivery —— 不稳网络节点的部署声明控制面

实现一个向网络不稳定节点下发**部署声明**的控制面。一个工作负载需要三类数据：

| 数据类别 | 模型 | 内容示例 |
| --- | --- | --- |
| 镜像 `image` | `ImageSpec`（引用 + 分层内容） | `registry.local/payment-api:v1` |
| 启动参数 `launch` | `LaunchSpec`（命令 / 参数 / 环境变量 / 依赖挂载点） | `--data-dir /data` |
| 挂载 `mounts` | `MountsSpec`（`source -> target` 列表） | `vol:payment-data-v1 -> /data` |

三类数据被拆成三个**独立版本化组件**分片下发，到达顺序任意、链路可丢包/延迟/乱序/重投。
本仓库把题目要求的两种装配方法实现为**共用同一安全核心、可在同一条网络轨迹上对比**的两条路径，
并完整演练了「本地推迟某个组件更新 → 控制面回滚 → 节点上报未满足依赖 → 拒绝用旧挂载拼就绪实例」。

- 纯 Python 标准库，**无第三方依赖**，Python ≥ 3.10（开发环境 3.11）。
- 20 个 `unittest` 测试全部通过；端到端剧本含 11 项显式不变量检查，两条路径全部 PASS。

## 快速运行

```bash
# 1) 全部测试（排列组合、混沌网络、篡改、幂等、端到端剧本、CLI）
python3 -m unittest discover -s tests -t . -v

# 2) 完整剧本 + 两路径对比 + 11 项检查（任一失败退出码为 2）
python3 -m delivery demo
# 等价入口
python3 main.py

# 3) 只看对比指标表；导出结构化 JSON 报告
python3 -m delivery compare
python3 -m delivery compare --json reports/comparison.json

# 或一键自检（测试 + 剧本）
bash run_checks.sh
```

已生成的样例产物：`reports/demo-output.txt`（完整演示转录）、`reports/comparison.json`（结构化报告）。

## 两条可对比路径

两条路径跑在**同一个确定性故障脚本**（`delivery/scenario.py::build_scripted_faults`）上，
网络轨迹逐 tick 相同，因此差异只来自装配策略本身。

### 路径 A：整份声明等待到齐 —— `Strategy.BARRIER`

`Node._handle_barrier` 把同一声明（`declaration_id` 相同）的三个片段放入声明缓冲区；
**到齐之前不做任何本地副作用**（不拉镜像、不校验参数、不准备挂载点），也不产生实例。
三个片段到齐后，一次性校验摘要、预装三类组件，再调用共用的 `resolve_binding` 绑定并原子切换活动实例。

适合：声明各部分强耦合、希望「要么整单生效、要么完全不动」的场景；代价是回滚/更新时
即使大部分组件本地已有，也必须等整份新声明的片段重新到齐（确定性剧本中 r3 就绪于逻辑 tick 14）。

### 路径 B：按组件预装后绑定 —— `Strategy.POINTWISE`

`Node._handle_pointwise` 对每个到达且摘要校验通过的组件**立即独立预装**：
镜像逐分层校验并登记到内容存储、启动参数做语法/非空校验、挂载条目校验并准备挂载点；
每个组件以 `(workload, kind, version, digest)` 精确寻址。每收到一个片段就尝试绑定，
只有声明钉选的三个**精确版本+摘要**全部可解析时才生成 `Binding` 与 `WorkloadInstance`。

适合：弱网/高丢包、分片到达顺序不定的场景——进度可累积、可断点续传、重发按摘要幂等去重；
回滚到旧修订时，若旧组件仍在本地内容存储，回滚声明的首个片段到达即可绑定
（确定性剧本中 r3 就绪于逻辑 tick 12，早于 barrier 的 tick 14）。

> 两条路径共用 `delivery/node.py::resolve_binding` 安全核心，因此安全语义完全一致，
> 差异仅在「何时预装、以什么为绑定触发条件」。

## 核心安全不变量：不许用旧挂载拼出已就绪实例

声明通过 `ComponentRef(workload, kind, version, digest)` 把三类数据**精确钉死**。
绑定器对每个类别执行：

1. **精确解析**：只接受存储中坐标匹配**且摘要相等**的组件；同类别旧版本（如 `mnt-v1`
   缓存）不能顶替声明要求的 `mnt-v2`。缺失时产出结构化 `DependencyProblem`
   （`missing_component` / `deferred_locally` / `digest_mismatch` …），实例保持
   `blocked`，绝不生成「Ready」。
2. **跨数据一致性**：启动参数声明 `mount_targets_used`（如 `--data-dir /data2`），
   绑定前校验每个挂载点都由被钉选的挂载组件提供；新参数 + 旧挂载（只提供 `/data`）
   会得到 `mount_target_unsatisfied`。这是混拼的第二道闸（有专门单测）。
3. **last-good 语义**：新声明受阻时，节点当前活动实例仍是上一个**合法且自洽**的旧修订
   （剧本中始终是 r1），但状态快照里 `desired=r2/blocked` 并携带未满足依赖；
   控制面通过 `StatusReport` 收到这些问题。
4. **回滚是新声明、不是覆盖**：控制面回滚 = 发布新修订 `r3`（`rollback_of=r2`），
   其钉选的是 r1 的同一批 `Component`（版本与摘要完全相同）。节点据此**合法复用**
   本地精确旧组件绑定 r3——这与「用旧挂载凑新声明」有本质区别：r3 声明明确要求的
   就是 `mnt-v1@<digest>`，绑定指纹与 r1 完全相同（剧本中均为 `c15e689f817c8033`）。

## 剧本时间线（确定性，两条路径各跑一遍）

工作负载 `payment-api`：

- **r1 首发**：`img-v1 / launch-v1 / mnt-v1`（挂载 `vol:payment-data-v1 -> /data`
  与 `config:payment-config-v1 -> /etc/payment/config`）。故障脚本强制实际处理顺序为
  **挂载(t=1) → 镜像(t=3) → 启动参数(t=2 丢失，t=4 重投成功)**，即乱序 + 丢包。
  两条路径均在 t=4 绑定 Ready（指纹 `c15e689f817c8033`）。
- **r2 更新 + 本地推迟**：发布 `img-v2 / launch-v2 / mnt-v2`，其中新挂载把数据目录
  迁到 `/data2`（`vol:payment-data-v2 -> /data2`）。节点在本地安装
  `DeferPolicy.add_hold("payment-api", MOUNTS, "mnt-v2")`：`mnt-v2` 消息完整到达、
  摘要校验通过，但被停放进 `deferred_inbox`，**不进可绑定存储**（闸门 `next-release`）。
  其余组件到达后，r2 的评估最终收敛为恰好一条问题：
  `[本地推迟更新] payment-api/mounts@mnt-v2:f30f0e655d19`。
  节点上报该依赖（控制面 `status_history` 可查）；活动实例保持 r1；历史绑定只有 `r1`。
- **控制面回滚**：`ControlPlane.rollback("payment-api", "r1", new_revision="r3")`
  发布 r3-rollback，钉选 r1 精确摘要。r3 于 tick 11 发布；pointwise 在 tick 12
  首个 r3 片段（launch）到达、本地三个 r1 摘要全命中时即绑定 r3；barrier 依次缓冲
  launch(t12)、mounts(t13)，镜像经历一次丢包后于 t14 重投到齐才绑定。
  最终两条路径 `active=r3/ready`、问题清零；`mnt-v2` 仍留在推迟信箱，从未被任何实例使用。

> 上面的 tick 是离散网络的逻辑时钟（与具体调度步数有关）；对比指标以
> `reports/comparison.json` 中 `metrics.r3_ready_tick` 等字段为准，相对结论
> （pointwise 回滚绑定不晚于首个回滚片段、barrier 必须等齐）由测试事件推导断言。

11 项检查（C1–C11）覆盖：网络真实乱序丢包、r1 就绪与精确挂载、r2 依赖上报且控制面可见、
last-good 保持、r2 从未绑定、旧挂载混拼为零、回滚恢复与状态一致、回滚精确复用旧摘要、
推迟组件终局未激活、状态上报送达。

此外 `TestChaosFullStory` 用 12 个随机种子（30% 丢包 + 随机延迟）对两条路径各跑完整剧本，
`TestChaosNetwork` 用固定种子验证单发布在混沌网络下的 Ack 全确认与就绪；
开发期还曾以 60 种子 × 2 路径共 120 次混沌运行验证核心不变量零失败。

## 代码结构

```
delivery/
  model.py         # 枚举、Component/Declaration/Ref/Problem/Binding/Instance/Status、消息、Event、摘要
  network.py       # Network 离散事件总线 + ScriptedFaults（确定性对比轨迹）+ ChaosFaults（种子随机）
  node.py          # ComponentStore（精确摘要）、LocalStager（三类预装）、resolve_binding（安全核心）、
                   # DeferPolicy（本地推迟）、Node（barrier / pointwise 两路径 + 状态上报）
  controlplane.py  # ControlPlane：发布/回滚、Campaign 与 Ack 跟踪、超时重发、节点状态入库
  scenario.py      # 夹具、确定性故障脚本、run_story 三阶段剧本、11 项检查、compare_strategies 对比
  cli.py           # `python -m delivery demo|compare`，中文终端报告与 JSON 导出
  __main__.py
main.py            # 仓库根入口（等价 demo）
tests/test_delivery.py  # 20 个 unittest 测试
run_checks.sh      # 一键测试 + 演示
reports/           # 生成的演示转录与 JSON 对比报告（样例产物）
```

## 设计边界与可扩展点

- 这里的「网络」是进程内离散事件模拟，刻意把丢包/乱序/延迟/重投做成可复现的故障模型，
  使两条路径的对比和不变量验证完全确定、可在 CI 运行；`Network` 只依赖
  `submit / tick / register` 三个概念，后续可把 `Network` 替换为真实消息总线
  （HTTP/gRPC + 消息队列）而不动 `Node`/`ControlPlane` 的装配与判定逻辑。
- 「本地预装」目前以带可观测副作用记录的 `LocalStager` 模拟（拉取分层、校验参数、准备挂载点）；
  接入真实运行时（containerd/OCI 拉镜像、kubelet 式挂载准备、容器启动）时，只需替换
  `LocalStager.prepare` 与 `Node._activate` 的启动动作，依赖解析与安全闸不变。
- 节点状态通过 `StatusReport` 消息上行，控制面保留 `status_history`；真实部署中可对接
  Kubernetes NodeStatus / 自定义 CRD 或心跳通道。
