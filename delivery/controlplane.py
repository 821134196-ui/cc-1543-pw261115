"""控制面：发布部署声明、分片下发三类组件、跟踪回执、接收节点状态、回滚。

控制面是声明与组件内容的唯一权威来源。一次发布产生一个 :class:`Release`
（一份 :class:`Declaration` + 三个 :class:`Component`），并为每个组件生成
一条 :class:`ComponentDelivery` 投入不稳定网络。回滚不是覆盖旧发布，而是
**新建一个回滚修订**，其声明钉选到目标旧修订的同一组精确组件摘要。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .model import (
    Ack,
    Component,
    ComponentDelivery,
    ComponentKind,
    Declaration,
    Event,
    KINDS,
    NodeStatus,
    StatusReport,
)
from .network import Envelope, Network


@dataclass
class DeliveryState:
    message_id: str
    component_coordinate: str
    message: ComponentDelivery
    sent_at_tick: int
    resends: int = 0
    acked: bool = False
    ack_state: str | None = None
    ack_reason: str = ""


@dataclass
class Campaign:
    declaration_id: str
    revision: str
    states: dict[ComponentKind, DeliveryState] = field(default_factory=dict)

    def all_acked(self) -> bool:
        return all(s.acked for s in self.states.values())

    def acked_count(self) -> int:
        return sum(1 for s in self.states.values() if s.acked)


@dataclass
class Release:
    revision: str
    declaration: Declaration
    components: dict[ComponentKind, Component]


class ControlPlane:
    def __init__(self, network: Network | None = None, node_id: str = Network.NODE):
        self.network = network
        self.node_id = node_id
        self.releases: dict[str, Release] = {}
        self.declarations: dict[str, Declaration] = {}
        self.campaigns: dict[str, Campaign] = {}
        self.current_revision: dict[str, str] = {}
        self.node_status: NodeStatus | None = None
        self.status_history: list[NodeStatus] = []
        self.events: list[Event] = []
        self._seq = 0

        if network is not None:
            network.register(Network.CP, self._on_envelope)

    def log(self, event_kind: str, message: str, **data: Any) -> Event:
        ev = Event(tick=self.network.now if self.network else 0,
                   actor="control-plane", kind=event_kind, message=message, data=data)
        self.events.append(ev)
        return ev

    # ------------------------------------------------------------------
    # 发布
    # ------------------------------------------------------------------
    def publish_release(
        self,
        workload: str,
        revision: str,
        components: dict[ComponentKind, Component],
        *,
        declaration_id: str | None = None,
        rollback_of: str | None = None,
        note: str = "",
    ) -> Release:
        """发布一个完整修订：登记声明并把三个组件分片投入网络。"""
        self._seq += 1
        decl_id = declaration_id or f"decl-{workload}-{revision}"
        if decl_id in self.declarations:
            raise ValueError(f"声明 id 已存在: {decl_id}")

        requirements = {k: components[k].ref() for k in KINDS}
        declaration = Declaration(
            declaration_id=decl_id,
            workload=workload,
            revision=revision,
            requirements=requirements,
            created_seq=self._seq,
            rollback_of=rollback_of,
            note=note,
        )
        release = Release(revision=revision, declaration=declaration, components=dict(components))
        self.releases[revision] = release
        self.declarations[decl_id] = declaration
        self.current_revision[workload] = revision

        campaign = Campaign(declaration_id=decl_id, revision=revision)
        for kind in KINDS:
            comp = components[kind]
            message = ComponentDelivery(
                message_id=f"msg-{decl_id}-{kind.value}",
                declaration=declaration,
                component=comp,
            )
            state = DeliveryState(
                message_id=message.message_id,
                component_coordinate=comp.coordinate(),
                message=message,
                sent_at_tick=self.network.now if self.network else 0,
            )
            campaign.states[kind] = state
            if self.network is not None:
                self.network.submit(
                    message, sender=Network.CP, receiver=self.node_id,
                    key=f"component:{decl_id}:{kind.value}",
                )
            self.log(
                "declaration_published",
                f"发布 {workload} 修订 {revision}（声明 {decl_id}"
                f"{f'，回滚自 {rollback_of}' if rollback_of else ''}）："
                f"{kind.zh} -> {comp.coordinate()}",
                declaration_id=decl_id, revision=revision, kind=kind.value,
                coordinate=comp.coordinate(), rollback_of=rollback_of, note=note,
            )
        self.campaigns[decl_id] = campaign
        return release

    def rollback(
        self,
        workload: str,
        target_revision: str,
        *,
        new_revision: str | None = None,
        declaration_id: str | None = None,
        note: str | None = None,
    ) -> Release:
        """把工作负载回滚到 ``target_revision``。

        生成一个**新的回滚修订**，其声明钉选目标修订的同一批组件
        （相同版本与摘要），因此节点可以用本地已有的精确旧组件合法绑定，
        而不是“拿旧挂载凑新声明”。
        """
        if target_revision not in self.releases:
            raise KeyError(f"目标回滚修订不存在: {target_revision}")
        current = self.current_revision.get(workload)
        target = self.releases[target_revision]
        if new_revision is None:
            new_revision = f"r{len(self.releases) + 1}-rollback-{target_revision}"
        if declaration_id is None:
            declaration_id = f"decl-{workload}-{new_revision}"
        if note is None:
            note = f"控制面回滚：{current} -> {target_revision}（复用 {target_revision} 的精确组件版本）"
        self.log(
            "rollback_initiated",
            f"控制面发起回滚 {workload}: {current} -> {target_revision}，"
            f"新修订 {new_revision} 钉选旧组件摘要",
            workload=workload, from_revision=current, target_revision=target_revision,
            new_revision=new_revision,
        )
        return self.publish_release(
            workload,
            new_revision,
            target.components,  # 复用同一批 Component（版本+摘要完全一致）
            declaration_id=declaration_id,
            rollback_of=current,
            note=note,
        )

    # ------------------------------------------------------------------
    # 入站消息：Ack / 状态上报
    # ------------------------------------------------------------------
    def _on_envelope(self, env: Envelope) -> None:
        msg = env.message
        if isinstance(msg, Ack):
            self._handle_ack(msg)
        elif isinstance(msg, StatusReport):
            self.node_status = msg.status
            self.status_history.append(msg.status)
            self.log(
                "node_status_received",
                f"收到节点状态 t={msg.status.tick}：problems={len(msg.status.problems)}，"
                f"active={ {w: v['revision'] for w, v in msg.status.active.items()} }",
                tick=msg.status.tick,
                problems=[p.to_dict() for p in msg.status.problems],
                active={w: v["revision"] for w, v in msg.status.active.items()},
            )

    def _handle_ack(self, ack: Ack) -> None:
        for campaign in self.campaigns.values():
            for state in campaign.states.values():
                if state.message_id == ack.message_id:
                    state.acked = ack.accepted
                    state.ack_state = ack.state
                    state.ack_reason = ack.reason
                    self.log(
                        "ack_received",
                        f"收到回执 {ack.message_id} state={ack.state} accepted={ack.accepted}"
                        f"{(' reason=' + ack.reason) if ack.reason else ''}",
                        message_id=ack.message_id, state=ack.state,
                        accepted=ack.accepted, component=ack.component_key,
                        declaration_id=campaign.declaration_id,
                    )
                    return
        self.log("ack_unknown", f"收到无法关联的回执 {ack.message_id}", message_id=ack.message_id)

    # ------------------------------------------------------------------
    # 超时重发（控制面侧的可靠投递兜底；网络层丢包也会自行重投）
    # ------------------------------------------------------------------
    def resend_timeouts(self, now: int, timeout_ticks: int = 6, max_resends: int = 3) -> int:
        resent = 0
        for campaign in self.campaigns.values():
            for kind, state in campaign.states.items():
                if state.acked or state.resends >= max_resends:
                    continue
                if now - state.sent_at_tick < timeout_ticks:
                    continue
                if self.network is None:
                    continue
                state.resends += 1
                state.sent_at_tick = now
                self.network.submit(
                    state.message, sender=Network.CP, receiver=self.node_id,
                    key=f"component:{campaign.declaration_id}:{kind.value}:resend{state.resends}",
                )
                resent += 1
                self.log(
                    "component_resend",
                    f"组件 {state.component_coordinate} 超过 {timeout_ticks} tick 未确认，"
                    f"第 {state.resends} 次控制面重发",
                    declaration_id=campaign.declaration_id, kind=kind.value,
                    coordinate=state.component_coordinate, resend=state.resends,
                )
        return resent

    def campaign_summary(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for decl_id, c in self.campaigns.items():
            out[decl_id] = {
                "revision": c.revision,
                "acked": c.acked_count(),
                "total": len(c.states),
                "all_acked": c.all_acked(),
                "states": {
                    k.value: {"acked": s.acked, "state": s.ack_state, "resends": s.resends,
                               "coordinate": s.component_coordinate}
                    for k, s in c.states.items()
                },
            }
        return out
