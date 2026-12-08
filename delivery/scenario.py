"""端到端场景与两路径对比。

剧本（确定性，两条路径跑同一条网络轨迹）：

1. **r1 首发**：payment-api 的镜像/启动参数/挂载三类数据以
   ``挂载 → 镜像 → 启动参数`` 的乱序到达，其中两条消息经历丢包重投。
   两条路径都在三类精确版本到齐后绑定出 Ready 的 r1 实例。
2. **r2 更新 + 本地推迟**：控制面发布 r2（镜像 img-v2、参数 launch-v2、
   挂载 mnt-v2，挂载点从 ``/data`` 迁到 ``/data2``）。节点在本地对
   ``mounts/mnt-v2`` 安装推迟策略：该组件消息到达后被停放，不进可绑定
   集合。r2 其余组件到达后，绑定器只能报出未满足依赖
   ``payment-api/mounts@mnt-v2``；活动实例仍是合法的 r1 last-good，
   绝不会用缓存的 mnt-v1 拼出 r2 就绪实例。控制面收到节点状态上报。
3. **控制面回滚**：控制面发布新修订 r3-rollback，钉选 r1 的同一批精确
   组件摘要。pointwise 路径直接命中本地预装的 r1 组件立即绑定；barrier
   路径等 r3 三个片段重新到齐后一次性装配。最终两条路径都回到 Ready，
   且绑定的挂载摘要与 r1 完全一致（这是回滚合法复用旧组件，而非混拼）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .controlplane import ControlPlane
from .model import (
    Component,
    ComponentKind,
    ImageSpec,
    LaunchSpec,
    Mount,
    MountsSpec,
    NodeStatus,
    Strategy,
)
from .network import FaultModel, Network, Rule, ScriptedFaults
from .node import DeferPolicy, Node

WORKLOAD = "payment-api"
NODE_ID = Network.NODE

R1_DECL = "decl-payment-api-r1"
R2_DECL = "decl-payment-api-r2"
R3_DECL = "decl-payment-api-r3-rollback"

R1_VERSIONS = {
    ComponentKind.IMAGE: "img-v1",
    ComponentKind.LAUNCH: "launch-v1",
    ComponentKind.MOUNTS: "mnt-v1",
}
R2_VERSIONS = {
    ComponentKind.IMAGE: "img-v2",
    ComponentKind.LAUNCH: "launch-v2",
    ComponentKind.MOUNTS: "mnt-v2",
}


# ---------------------------------------------------------------------------
# 夹具：三份组件数据
# ---------------------------------------------------------------------------

def r1_components() -> dict[ComponentKind, Component]:
    return {
        ComponentKind.IMAGE: Component(
            WORKLOAD, ComponentKind.IMAGE, R1_VERSIONS[ComponentKind.IMAGE],
            ImageSpec(
                reference="registry.local/payment-api:v1",
                layers=("layer:base-debian12@aaa111", "layer:payment-api-app@bbb222"),
            ),
        ),
        ComponentKind.LAUNCH: Component(
            WORKLOAD, ComponentKind.LAUNCH, R1_VERSIONS[ComponentKind.LAUNCH],
            LaunchSpec(
                command=("/usr/local/bin/payment-api",),
                args=("--port", "8080", "--data-dir", "/data", "--log-level", "info"),
                env={"LOG_LEVEL": "info", "PORT": "8080"},
                mount_targets_used=("/data", "/etc/payment/config"),
            ),
        ),
        ComponentKind.MOUNTS: Component(
            WORKLOAD, ComponentKind.MOUNTS, R1_VERSIONS[ComponentKind.MOUNTS],
            MountsSpec(mounts=(
                Mount(name="data", source="vol:payment-data-v1", target="/data", read_only=False),
                Mount(name="config", source="config:payment-config-v1",
                      target="/etc/payment/config", read_only=True),
            )),
        ),
    }


def r2_components() -> dict[ComponentKind, Component]:
    return {
        ComponentKind.IMAGE: Component(
            WORKLOAD, ComponentKind.IMAGE, R2_VERSIONS[ComponentKind.IMAGE],
            ImageSpec(
                reference="registry.local/payment-api:v2",
                layers=("layer:base-debian12@aaa111", "layer:payment-api-app@ccc333-v2"),
            ),
        ),
        ComponentKind.LAUNCH: Component(
            WORKLOAD, ComponentKind.LAUNCH, R2_VERSIONS[ComponentKind.LAUNCH],
            LaunchSpec(
                command=("/usr/local/bin/payment-api",),
                args=("--port", "8080", "--data-dir", "/data2", "--log-level", "debug"),
                env={"LOG_LEVEL": "debug", "PORT": "8080"},
                mount_targets_used=("/data2", "/etc/payment/config"),
            ),
        ),
        ComponentKind.MOUNTS: Component(
            WORKLOAD, ComponentKind.MOUNTS, R2_VERSIONS[ComponentKind.MOUNTS],
            MountsSpec(mounts=(
                Mount(name="data", source="vol:payment-data-v2", target="/data2", read_only=False),
                Mount(name="config", source="config:payment-config-v2",
                      target="/etc/payment/config", read_only=True),
            )),
        ),
    }


def build_scripted_faults() -> ScriptedFaults:
    """同一条确定性故障轨迹：乱序 + 若干丢包重投。"""
    return ScriptedFaults(rules={
        # r1：挂载最先到(t1)，镜像 t3，启动参数 t2 丢一次后 t4 到
        f"component:{R1_DECL}:{ComponentKind.MOUNTS.value}": Rule(delay=1),
        f"component:{R1_DECL}:{ComponentKind.IMAGE.value}": Rule(delay=3),
        f"component:{R1_DECL}:{ComponentKind.LAUNCH.value}": Rule(delay=2, losses=1, backoff=2),
        # r2：挂载 t1 到达即被本地推迟；镜像丢一次；启动参数 t2
        f"component:{R2_DECL}:{ComponentKind.MOUNTS.value}": Rule(delay=1),
        f"component:{R2_DECL}:{ComponentKind.IMAGE.value}": Rule(delay=1, losses=1, backoff=2),
        f"component:{R2_DECL}:{ComponentKind.LAUNCH.value}": Rule(delay=2),
        # r3 回滚：镜像丢一次，挂载晚一点，其余快速
        f"component:{R3_DECL}:{ComponentKind.IMAGE.value}": Rule(delay=1, losses=1, backoff=2),
        f"component:{R3_DECL}:{ComponentKind.LAUNCH.value}": Rule(delay=1),
        f"component:{R3_DECL}:{ComponentKind.MOUNTS.value}": Rule(delay=2),
    }, default=Rule(delay=1, losses=0))


# ---------------------------------------------------------------------------
# 运行结果与检查
# ---------------------------------------------------------------------------

@dataclass
class Check:
    check_id: str
    name: str
    passed: bool
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.check_id, "name": self.name, "passed": self.passed, "detail": self.detail}


@dataclass
class StoryRun:
    strategy: Strategy
    network: Network
    cp: ControlPlane
    node: Node
    checks: list[Check] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)
    snap_r1: NodeStatus | None = None
    snap_r2: NodeStatus | None = None
    snap_r3: NodeStatus | None = None

    @property
    def ok(self) -> bool:
        return all(c.passed for c in self.checks)

    def timeline(self) -> list[dict[str, Any]]:
        events = self.network.events + self.node.events + self.cp.events
        events.sort(key=lambda e: (e.tick, {"network": 0, "control-plane": 1, "node": 2}[e.actor]))
        return [e.to_dict() for e in events]


def pump_until_idle(net: Network, cp: ControlPlane, max_ticks: int = 200,
                     timeout_ticks: int = 8) -> int:
    spent = 0
    while spent < max_ticks:
        net.tick()
        cp.resend_timeouts(net.now, timeout_ticks=timeout_ticks)
        spent += 1
        if net.pending == 0:
            return spent
    return spent


# ---------------------------------------------------------------------------
# 剧本执行
# ---------------------------------------------------------------------------

def run_story(strategy: Strategy | str = Strategy.POINTWISE,
              faults: FaultModel | None = None) -> StoryRun:
    strategy = Strategy(strategy)
    net = Network(faults or build_scripted_faults())
    cp = ControlPlane(net, node_id=NODE_ID)
    policy = DeferPolicy()
    node = Node(node_id=NODE_ID, network=net, strategy=strategy, policy=policy)
    run = StoryRun(strategy=strategy, network=net, cp=cp, node=node)

    r1 = r1_components()
    r2 = r2_components()
    r1_mounts_digest = r1[ComponentKind.MOUNTS].digest
    r2_mounts_digest = r2[ComponentKind.MOUNTS].digest

    # ---- 阶段 1：r1 首发（乱序 + 丢包） --------------------------------
    cp.publish_release(WORKLOAD, "r1", r1, declaration_id=R1_DECL,
                       note="初始发布：三类数据乱序到达")
    pump_until_idle(net, cp, max_ticks=80)
    node.report_status()
    pump_until_idle(net, cp, max_ticks=80)
    run.snap_r1 = node.status_snapshot()

    # ---- 阶段 2：本地推迟 mnt-v2，发布 r2 ------------------------------
    policy.add_hold(WORKLOAD, ComponentKind.MOUNTS, R2_VERSIONS[ComponentKind.MOUNTS])
    cp.publish_release(WORKLOAD, "r2", r2, declaration_id=R2_DECL,
                       note="v2 更新：挂载迁移 /data -> /data2；节点本地推迟 mounts 更新")
    pump_until_idle(net, cp, max_ticks=80)
    node.report_status()
    pump_until_idle(net, cp, max_ticks=80)
    run.snap_r2 = node.status_snapshot()

    # ---- 阶段 3：控制面回滚到 r1（新修订 r3，钉选旧精确摘要） -----------
    cp.rollback(WORKLOAD, "r1", new_revision="r3", declaration_id=R3_DECL,
                note="控制面在 r2 受阻后回滚到 r1 的精确组件版本")
    pump_until_idle(net, cp, max_ticks=80)
    node.report_status()
    pump_until_idle(net, cp, max_ticks=80)
    run.snap_r3 = node.status_snapshot()

    run.metrics = _extract_metrics(run, r1_mounts_digest, r2_mounts_digest)
    run.checks = _evaluate(run, r1_mounts_digest, r2_mounts_digest)
    return run


# ---------------------------------------------------------------------------
# 指标提取
# ---------------------------------------------------------------------------

def _first_tick(events: list[Any], kind: str, **data_match: Any) -> int | None:
    for e in events:
        if e.kind == kind and all(e.data.get(k) == v for k, v in data_match.items()):
            return e.tick
    return None


def _extract_metrics(run: StoryRun, r1_mounts_digest: str, r2_mounts_digest: str) -> dict[str, Any]:
    node_events = run.node.events
    arrived_order_r1 = [
        e.data["kind"] for e in node_events
        if e.kind == "component_arrived" and e.data.get("revision") == "r1"
    ]
    ready_ticks = {
        e.data["revision"]: e.tick
        for e in node_events if e.kind == "instance_ready"
    }
    first_prestage = _first_tick(node_events, "component_prestaged")
    first_complete = _first_tick(node_events, "declaration_complete")
    r2_block_events = [e for e in node_events
                       if e.kind == "bind_blocked" and e.data.get("revision") == "r2"]
    r2_mounts_diag_tick: int | None = None
    for e in r2_block_events:
        probs = e.data.get("problems", [])
        if len(probs) == 1 and probs[0].get("kind") == "mounts" \
                and probs[0].get("reason") == "deferred_locally":
            r2_mounts_diag_tick = e.tick
    bound_revisions = [i.revision for i in run.node.instance_history]
    r2_buffered = sum(
        1 for e in node_events
        if e.kind == "fragment_buffered" and e.data.get("declaration_id") == R2_DECL
    )
    r2_prepared = sum(
        1 for e in node_events
        if e.kind == "component_prestaged" and e.data.get("declaration_id") == R2_DECL
    )
    mixed = []
    for inst in run.node.instance_history:
        pinned = run.node.declarations[inst.declaration_id].requirements[ComponentKind.MOUNTS]
        # 实例绑定的挂载摘要必须等于该声明钉选的挂载摘要（禁止跨版本混拼）
        if inst.binding.mount_ref().digest != pinned.digest:
            mixed.append(inst.declaration_id)
    return {
        "strategy": run.strategy.value,
        "arrival_order_r1": arrived_order_r1,
        "network_submitted": run.network.submitted,
        "network_delivered": run.network.delivered,
        "network_lost": run.network.lost,
        "network_retried": run.network.retried,
        "r1_first_component_tick": _first_tick(node_events, "component_arrived", revision="r1"),
        "r1_first_local_side_effect_tick": first_prestage if run.strategy is Strategy.POINTWISE else first_complete,
        "r1_ready_tick": ready_ticks.get("r1"),
        "r2_mounts_diagnosed_tick": r2_mounts_diag_tick,
        "r3_ready_tick": ready_ticks.get("r3"),
        "component_prestaged_events": sum(1 for e in node_events if e.kind == "component_prestaged"),
        "barrier_complete_events": sum(1 for e in node_events if e.kind == "declaration_complete"),
        "fragment_buffered_events": sum(1 for e in node_events if e.kind == "fragment_buffered"),
        "r2_buffered_fragments": r2_buffered,
        "r2_prepared_components": r2_prepared,
        "store_cache_hits": run.node.store.cache_hits,
        "cp_status_reports": len(run.cp.status_history),
        "bound_revisions": bound_revisions,
        "mixed_generation_bindings": sorted(set(mixed)),
        "deferred_coordinates": run.snap_r2.deferred_coordinates if run.snap_r2 else [],
        "r1_mounts_digest": r1_mounts_digest,
        "r2_mounts_digest": r2_mounts_digest,
    }


# ---------------------------------------------------------------------------
# 不变量检查
# ---------------------------------------------------------------------------

def _check(cid: str, name: str, passed: bool, detail: str) -> Check:
    return Check(cid, name, passed, detail)


def _evaluate(run: StoryRun, r1_mounts_digest: str, r2_mounts_digest: str) -> list[Check]:
    checks: list[Check] = []
    m = run.metrics
    node, cp = run.node, run.cp
    s1, s2, s3 = run.snap_r1, run.snap_r2, run.snap_r3
    assert s1 is not None and s2 is not None and s3 is not None

    # C1 网络确实不稳且顺序被打乱
    order_ok = m["arrival_order_r1"] == ["mounts", "image", "launch"]
    checks.append(_check(
        "C1", "乱序到达 + 丢包重投被网络轨迹真实执行",
        order_ok and m["network_lost"] >= 3 and m["network_retried"] >= 3,
        f"r1 节点处理顺序={m['arrival_order_r1']}（规范顺序应为 image/launch/mounts）；"
        f"丢包 {m['network_lost']} 次、重投 {m['network_retried']} 次、"
        f"成功投递 {m['network_delivered']} 条信封",
    ))

    # C2 r1 首发就绪
    a1 = s1.active.get(WORKLOAD)
    checks.append(_check(
        "C2", "r1 声明三类到齐后实例 Ready",
        bool(a1 and a1["revision"] == "r1" and a1["status"] == "ready"),
        f"r1 快照 active={a1 and a1['revision']}/{a1['status']}，"
        f"r1 就绪 tick={m['r1_ready_tick']}",
    ))

    # C3 r1 使用的是 v1 旧挂载（正确的首发版本；从历史绑定中找 r1）
    r1_inst = next((i for i in node.instance_history if i.revision == "r1"), None)
    r1_mount_ok = bool(
        r1_inst and r1_inst.revision == "r1"
        and r1_inst.binding.mount_ref().digest == r1_mounts_digest
        and ("vol:payment-data-v1", "/data") in list(zip(r1_inst.mount_sources, r1_inst.mount_targets))
    )
    checks.append(_check(
        "C3", "r1 绑定精确的 mnt-v1 挂载（/data <- vol:payment-data-v1）",
        r1_mount_ok,
        f"挂载摘要={r1_inst.binding.mount_ref().coordinate() if r1_inst else None}",
    ))

    # C4 r2 节点报出未满足依赖（且控制面收到了该上报）
    r2_mount_problems = [
        p for p in s2.problems
        if p.kind is ComponentKind.MOUNTS and p.reason.value == "deferred_locally"
        and R2_VERSIONS[ComponentKind.MOUNTS] in p.required_coordinate
        and r2_mounts_digest[:12] in p.required_coordinate
    ]
    cp_saw_r2 = any(
        any(p.kind is ComponentKind.MOUNTS and p.reason.value == "deferred_locally"
            and R2_VERSIONS[ComponentKind.MOUNTS] in p.required_coordinate
            for p in st.problems)
        for st in cp.status_history
    )
    checks.append(_check(
        "C4", "节点对 r2 报出未满足依赖 mounts@mnt-v2（本地推迟），控制面已收到",
        len(r2_mount_problems) == 1 and cp_saw_r2,
        "节点 r2 问题=" + "; ".join(
            f"[{p.reason.zh}] {p.required_coordinate}：{p.detail}" for p in s2.problems)
        + f" | 控制面收到含该依赖的状态上报={cp_saw_r2}",
    ))

    # C5 r2 期间活动实例仍是合法 r1 last-good，期望态 blocked
    a2 = s2.active.get(WORKLOAD)
    d2 = s2.desired.get(WORKLOAD)
    checks.append(_check(
        "C5", "r2 受阻时活动实例保持 r1 last-good，期望声明状态为 blocked",
        bool(a2 and a2["revision"] == "r1" and d2 and d2["revision"] == "r2"
             and d2["state"] == "blocked"),
        f"active={a2 and a2['revision']}；desired={d2 and d2['revision']}/{d2['state']}",
    ))

    # C6 从未绑定过 r2 实例
    no_r2_bound = "r2" not in m["bound_revisions"]
    checks.append(_check(
        "C6", "从未为 r2 生成/绑定任何实例",
        no_r2_bound, f"历史绑定修订序列={m['bound_revisions']}",
    ))

    # C7 核心安全不变量：不得用旧挂载拼 r2 就绪实例
    deferred_held = node.deferred_inbox.get((WORKLOAD, "mounts", R2_VERSIONS[ComponentKind.MOUNTS]))
    v2_in_store = node.store.get_by_key((WORKLOAD, "mounts", R2_VERSIONS[ComponentKind.MOUNTS]))
    stale_mix_blocked = (
        m["mixed_generation_bindings"] == []
        and deferred_held is not None
        and deferred_held.digest == r2_mounts_digest
        and v2_in_store is None
        and not any(i.binding.mount_ref().version == R2_VERSIONS[ComponentKind.MOUNTS]
                    for i in node.instance_history)
    )
    checks.append(_check(
        "C7", "禁止旧挂载混拼：mnt-v2 仅在推迟信箱、从未入存储/绑定；所有绑定摘要与声明钉选一致",
        stale_mix_blocked,
        f"混拼绑定={m['mixed_generation_bindings']}；mnt-v2 在推迟信箱={deferred_held is not None}；"
        f"mnt-v2 误入可绑定存储={v2_in_store is not None}；"
        f"历史实例挂载版本={[i.binding.mount_ref().version for i in node.instance_history]}",
    ))

    # C8 回滚后恢复 Ready（r3），控制面最新状态一致
    a3 = s3.active.get(WORKLOAD)
    d3 = s3.desired.get(WORKLOAD)
    cp_latest_ok = cp.node_status is not None and cp.node_status.active.get(WORKLOAD, {}).get("revision") == "r3"
    checks.append(_check(
        "C8", "控制面回滚后节点回到 Ready（新修订 r3），控制面最新状态一致",
        bool(a3 and a3["revision"] == "r3" and a3["status"] == "ready"
             and d3 and d3["state"] == "ready" and not s3.problems and cp_latest_ok),
        f"节点 active={a3 and a3['revision']}/{a3['status']}；desired={d3 and d3['state']}；"
        f"残余问题={len(s3.problems)}；控制面最新 active="
        f"{cp.node_status.active.get(WORKLOAD, {}).get('revision') if cp.node_status else None}",
    ))

    # C9 回滚绑定的是与 r1 完全相同的精确旧挂载（合法复用）
    r3_inst = node.instances.get(WORKLOAD)
    r3_mount_ok = bool(
        r3_inst and r3_inst.revision == "r3"
        and r3_inst.binding.mount_ref().digest == r1_mounts_digest
        and r3_inst.binding.declaration_id == R3_DECL
        and tuple(r3_inst.mount_targets) == ("/data", "/etc/payment/config")
        and tuple(r3_inst.mount_sources) == ("vol:payment-data-v1", "config:payment-config-v1")
    )
    checks.append(_check(
        "C9", "回滚 r3 精确复用 r1 的 mnt-v1（同摘要、同挂载点），而非任意旧数据",
        r3_mount_ok,
        f"r3 挂载绑定={r3_inst.binding.mount_ref().coordinate() if r3_inst else None}；"
        f"r1 摘要={r1_mounts_digest[:12]}；r3 就绪 tick={m['r3_ready_tick']}",
    ))

    # C10 推迟的 v2 最终仍未被激活
    v2_never_used = not any(
        c.digest == r2_mounts_digest for inst in node.instance_history
        for c in [inst.binding.parts[ComponentKind.MOUNTS]]
    )
    checks.append(_check(
        "C10", "被本地推迟的 mnt-v2 在回滚后仍未被任何实例使用",
        v2_never_used and deferred_held is not None,
        f"历史绑定中出现 mnt-v2 摘要={not v2_never_used}；推迟信箱保留="
        f"{[c.coordinate() for c in node.deferred_inbox.values()]}",
    ))

    # C11 状态上报通道工作
    checks.append(_check(
        "C11", "节点三次状态快照均通过网络上报到控制面",
        m["cp_status_reports"] >= 3,
        f"控制面收到 StatusReport {m['cp_status_reports']} 份",
    ))

    return checks


# ---------------------------------------------------------------------------
# 两路径对比
# ---------------------------------------------------------------------------

@dataclass
class Comparison:
    barrier: StoryRun
    pointwise: StoryRun

    def table_rows(self) -> list[dict[str, Any]]:
        mb, mp = self.barrier.metrics, self.pointwise.metrics
        rows = [
            ("r1 三类数据到达顺序", "、".join(mb["arrival_order_r1"]),
             "、".join(mp["arrival_order_r1"]), "相同网络轨迹"),
            ("网络丢包/重投", f"{mb['network_lost']} / {mb['network_retried']}",
             f"{mp['network_lost']} / {mp['network_retried']}", "两条路径完全一致"),
            ("r1 首次本地副作用 tick", mb["r1_first_local_side_effect_tick"],
             mp["r1_first_local_side_effect_tick"], "pointwise 组件到达即预装；barrier 到齐才一次性装配"),
            ("r1 Ready tick", mb["r1_ready_tick"], mp["r1_ready_tick"], "均在最后一个片段到齐后就绪"),
            ("r2 挂载依赖诊断 tick", mb["r2_mounts_diagnosed_tick"],
             mp["r2_mounts_diagnosed_tick"], "均精确定位到 mounts@mnt-v2"),
            ("r2 受阻前已触发本地预装的组件",
             f"缓冲 {mb['r2_buffered_fragments']} 个片段 / 预装 0",
             f"已独立预装 {mp['r2_prepared_components']} 个（img-v2、launch-v2）",
             "barrier 到齐前不产生镜像拉取/参数校验/挂载准备副作用；pointwise 到达即预装"),
            ("r3 回滚 Ready tick", mb["r3_ready_tick"], mp["r3_ready_tick"],
             "pointwise 命中本地精确旧组件立即绑定；barrier 等 r3 片段重传到齐"),
            ("存储摘要缓存命中", mb["store_cache_hits"], mp["store_cache_hits"], "重发/回滚复用已验证组件"),
            ("历史绑定修订序列", "、".join(mb["bound_revisions"]),
             "、".join(mp["bound_revisions"]), "都只有 r1 -> r3，绝无 r2"),
            ("混拼绑定数", len(mb["mixed_generation_bindings"]),
             len(mp["mixed_generation_bindings"]), "核心安全不变量，必须为 0"),
            ("全部检查通过", str(self.barrier.ok), str(self.pointwise.ok), "同一组 11 项不变量"),
        ]
        return [
            {"metric": a, "barrier": b, "pointwise": c, "note": d}
            for a, b, c, d in rows
        ]

    def to_dict(self) -> dict[str, Any]:
        return {
            "barrier": {"ok": self.barrier.ok, "metrics": self.barrier.metrics,
                        "checks": [c.to_dict() for c in self.barrier.checks]},
            "pointwise": {"ok": self.pointwise.ok, "metrics": self.pointwise.metrics,
                          "checks": [c.to_dict() for c in self.pointwise.checks]},
            "table": self.table_rows(),
        }


def compare_strategies() -> Comparison:
    """用同一条确定性故障轨迹分别跑两条路径。"""
    return Comparison(
        barrier=run_story(Strategy.BARRIER),
        pointwise=run_story(Strategy.POINTWISE),
    )
