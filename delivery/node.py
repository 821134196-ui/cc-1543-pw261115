"""节点侧：组件存储、依赖解析/绑定，以及两种装配路径。

* :class:`BarrierNode`（策略 ``barrier``）：把同一声明的三个组件片段都
  收进声明缓冲区，**到齐之前不做任何预装/绑定**；到齐后一次性校验、
  预装并原子切换实例。
* :class:`PointwiseNode`（策略 ``pointwise``）：每个组件一到达并通过摘要
  校验就独立预装（镜像拉取校验、启动参数校验、挂载点准备），随后尝试
  绑定；只有当声明钉选的三个**精确版本+摘要**都在本地可解析时才绑定。

两条路径共用同一个 :func:`resolve_binding` 安全核心：

* 绝不按“同类别任意旧版本”回退；缺哪个钉选组件就报哪条
  :class:`DependencyProblem`；
* 绑定前再做跨数据一致性检查（启动参数引用的挂载点必须由挂载组件提供），
  杜绝“新镜像/新参数 + 旧挂载”的混拼就绪实例。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .model import (
    Ack,
    Binding,
    Component,
    ComponentKind,
    ComponentDelivery,
    ComponentRef,
    DependencyProblem,
    Declaration,
    DesiredState,
    Event,
    KINDS,
    MountsSpec,
    NodeStatus,
    Reason,
    StatusReport,
    Strategy,
    WorkloadInstance,
    compute_component_digest,
)
from .network import Envelope, Network


CP_ID = Network.CP
NODE_ID = Network.NODE


class IntegrityError(RuntimeError):
    pass


@dataclass
class StagedComponent:
    component: Component
    staged_at_tick: int
    origin_message_id: str
    prepared: list[str] = field(default_factory=list)


class ComponentStore:
    """按 ``(workload, kind, version)`` 保存已验证组件；摘要必须精确匹配。"""

    def __init__(self) -> None:
        self._by_key: dict[tuple[str, str, str], StagedComponent] = {}
        self.cache_hits = 0

    def put(self, comp: Component, tick: int, origin_message_id: str) -> StagedComponent:
        if compute_component_digest(comp) != comp.digest:
            raise IntegrityError(f"组件摘要校验失败: {comp.coordinate()}")
        key = comp.ref().key()
        existing = self._by_key.get(key)
        if existing is not None:
            if existing.component.digest == comp.digest:
                self.cache_hits += 1
                return existing
            raise IntegrityError(
                f"同一坐标 {key} 出现不同摘要: "
                f"{existing.component.digest[:12]} != {comp.digest[:12]}"
            )
        staged = StagedComponent(component=comp, staged_at_tick=tick,
                                 origin_message_id=origin_message_id)
        self._by_key[key] = staged
        return staged

    def get_exact(self, ref: ComponentRef) -> Component | None:
        staged = self._by_key.get(ref.key())
        if staged is not None and staged.component.digest == ref.digest:
            return staged.component
        return None

    def get_by_key(self, key: tuple[str, str, str]) -> Component | None:
        staged = self._by_key.get(key)
        return staged.component if staged else None

    def coordinates(self) -> list[str]:
        return [s.component.coordinate() for s in self._by_key.values()]

    def __len__(self) -> int:
        return len(self._by_key)


class LocalStager:
    """对单个组件做类别相关的本地预装动作（模拟，带可观测副作用记录）。"""

    @staticmethod
    def prepare(comp: Component) -> list[str]:
        notes: list[str] = []
        payload = comp.payload
        if comp.kind is ComponentKind.IMAGE:
            layers = getattr(payload, "layers", ())
            total = sum(len(x) for x in layers)
            notes.append(
                f"image_pulled {getattr(payload, 'reference', '?')} "
                f"layers={len(layers)} bytes={total} digest={comp.digest[:12]}"
            )
        elif comp.kind is ComponentKind.LAUNCH:
            command = getattr(payload, "command", ())
            if not command:
                raise IntegrityError(f"启动参数缺少 command: {comp.coordinate()}")
            notes.append(
                f"launch_validated cmd={' '.join(command)} "
                f"args={len(getattr(payload, 'args', ()))} env={len(getattr(payload, 'env', {}))}"
            )
        elif comp.kind is ComponentKind.MOUNTS:
            mounts = getattr(payload, "mounts", ())
            targets = [m.target for m in mounts]
            if len(set(targets)) != len(targets):
                raise IntegrityError(f"挂载点重复: {targets}")
            notes.append(f"mounts_prepared targets={targets} sources={[m.source for m in mounts]}")
        return notes


@dataclass
class BindingOutcome:
    ok: bool
    binding: Binding | None
    problems: list[DependencyProblem]
    resolved: dict[ComponentKind, Component]


def resolve_binding(
    declaration: Declaration,
    available: dict[ComponentKind, Component | None],
    *,
    deferred_keys: set[tuple[str, str, str]],
    tick: int,
    strategy: Strategy,
) -> BindingOutcome:
    """依赖解析 + 精确绑定判定（两条路径共用的安全核心）。

    ``available`` 由各策略提供：pointwise 来自预装存储；barrier 来自
    已到齐的声明缓冲区。任何钉选组件缺失/摘要不符都会产生结构化问题，
    并且**不会**回退到同类别旧版本。
    """
    problems: list[DependencyProblem] = []
    resolved: dict[ComponentKind, Component] = {}

    for kind in KINDS:
        ref = declaration.ref_for(kind)
        comp = available.get(kind)
        if comp is not None and comp.digest == ref.digest and comp.version == ref.version:
            resolved[kind] = comp
            continue

        # 分类未满足原因，便于节点/控制面定位
        if ref.key() in deferred_keys:
            reason = Reason.DEFERRED_LOCALLY
            detail = "该组件更新被节点本地推迟策略停放，尚未进入可绑定集合"
        else:
            reason = Reason.MISSING_COMPONENT
            detail = "声明钉选的该版本组件尚未到达或未完成预装；禁止使用其他版本替代"
        problems.append(
            DependencyProblem(
                declaration_id=declaration.declaration_id,
                revision=declaration.revision,
                workload=declaration.workload,
                kind=kind,
                required_coordinate=ref.coordinate(),
                reason=reason,
                detail=detail,
            )
        )

    # 跨三类数据的一致性：启动参数引用的挂载点必须由挂载组件提供。
    # 这是防止“新启动参数 + 旧挂载”混拼的第二道闸。
    if not problems:
        launch = resolved[ComponentKind.LAUNCH].payload
        mounts_spec: MountsSpec = resolved[ComponentKind.MOUNTS].payload
        provided_targets = {m.target for m in mounts_spec.mounts}
        for target in getattr(launch, "mount_targets_used", ()):
            if target not in provided_targets:
                ref = declaration.ref_for(ComponentKind.MOUNTS)
                problems.append(
                    DependencyProblem(
                        declaration_id=declaration.declaration_id,
                        revision=declaration.revision,
                        workload=declaration.workload,
                        kind=ComponentKind.MOUNTS,
                        required_coordinate=ref.coordinate(),
                        reason=Reason.MOUNT_TARGET_UNSATISFIED,
                        detail=(
                            f"启动参数要求挂载点 {target}，但被钉选挂载组件 "
                            f"{ref.coordinate()} 仅提供 {sorted(provided_targets)}；"
                            f"不得用旧挂载拼就绪实例"
                        ),
                    )
                )

    if problems:
        return BindingOutcome(False, None, problems, resolved)

    binding = Binding(
        declaration_id=declaration.declaration_id,
        revision=declaration.revision,
        workload=declaration.workload,
        strategy=strategy,
        parts={k: declaration.ref_for(k) for k in KINDS},
        bound_at_tick=tick,
    )
    return BindingOutcome(True, binding, [], resolved)


class DeferPolicy:
    """节点本地的组件更新推迟策略。

    命中 ``holds`` 的组件消息即使完整到达并通过校验，也会被停放到
    ``deferred_inbox``，不进入预装存储、不参与绑定；其依赖对声明而言
    处于未满足状态，节点必须上报。
    """

    def __init__(self, holds: set[tuple[str, str, str]] | None = None, gate: str = "next-release"):
        self.holds: set[tuple[str, str, str]] = set(holds or [])
        self.gate = gate
        self.hold_events: list[dict[str, Any]] = []

    def add_hold(self, workload: str, kind: ComponentKind, version: str) -> None:
        self.holds.add((workload, kind.value, version))

    def matches(self, comp: Component) -> bool:
        return comp.ref().key() in self.holds


class Node:
    """部署节点：接收组件消息、按所选策略装配、上报状态。"""

    def __init__(
        self,
        node_id: str = NODE_ID,
        network: Network | None = None,
        strategy: Strategy | str = Strategy.POINTWISE,
        policy: DeferPolicy | None = None,
    ):
        self.node_id = node_id
        self.network = network
        self.strategy = Strategy(strategy)
        self.policy = policy or DeferPolicy()

        self.store = ComponentStore()
        self.deferred_inbox: dict[tuple[str, str, str], Component] = {}

        # barrier 路径的声明碎片缓冲区：declaration_id -> {kind: Component}
        self.barriers: dict[str, dict[ComponentKind, Component]] = {}
        self.declarations: dict[str, Declaration] = {}
        self.seen_messages: set[str] = set()

        self.instances: dict[str, WorkloadInstance] = {}          # 当前活动实例（最后成功绑定）
        self.instance_history: list[WorkloadInstance] = []       # 所有成功绑定过的实例
        self.desired: dict[str, DesiredState] = {}
        self.problems_by_decl: dict[str, list[DependencyProblem]] = {}

        self.events: list[Event] = []
        self._report_seq = 0

        if network is not None:
            network.register(node_id, self._on_envelope)

    # ------------------------------------------------------------------
    # 事件与回执
    # ------------------------------------------------------------------
    def log(self, event_kind: str, message: str, **data: Any) -> Event:
        ev = Event(tick=self._tick(), actor="node", kind=event_kind, message=message, data=data)
        self.events.append(ev)
        return ev

    def _send_ack(self, msg: ComponentDelivery, accepted: bool, state: str, reason: str = "") -> None:
        if self.network is None:
            return
        ack = Ack(
            message_id=msg.message_id,
            node_id=self.node_id,
            component_key=f"{msg.component.workload}/{msg.component.kind.value}@{msg.component.version}",
            accepted=accepted,
            state=state,
            reason=reason,
        )
        self.network.submit(ack, sender=self.node_id, receiver=Network.CP,
                             key=f"ack:{msg.message_id}")

    # ------------------------------------------------------------------
    # 网络入口
    # ------------------------------------------------------------------
    def _on_envelope(self, env: Envelope) -> None:
        msg = env.message
        if isinstance(msg, ComponentDelivery):
            self.handle_component(msg)
        # 节点不接收 Ack / StatusReport（它们是节点发出的）

    def handle_component(self, msg: ComponentDelivery) -> None:
        """处理一条组件下发消息（两条路径共用的入口）。"""
        comp = msg.component
        decl = msg.declaration

        # 幂等：控制面/网络重发同一 message_id 时不重复处理
        if msg.message_id in self.seen_messages:
            self.log("message_duplicate_ignored",
                     f"重复消息 {msg.message_id}（{comp.coordinate()}）已忽略",
                     message_id=msg.message_id, coordinate=comp.coordinate())
            self._send_ack(msg, True, "duplicate")
            return
        self.seen_messages.add(msg.message_id)

        self.declarations[decl.declaration_id] = decl
        self.log(
            "component_arrived",
            f"收到 {comp.kind.zh}数据 {comp.coordinate()}（声明 {decl.revision}/"
            f"{decl.declaration_id}，tick={self._tick()}）",
            declaration_id=decl.declaration_id, revision=decl.revision,
            kind=comp.kind.value, coordinate=comp.coordinate(),
        )

        # 1) 内容完整性校验
        if compute_component_digest(comp) != comp.digest:
            self.log("component_rejected", f"摘要校验失败，拒绝 {comp.coordinate()}",
                     coordinate=comp.coordinate(), reason="digest_mismatch")
            self._send_ack(msg, False, "rejected", "digest mismatch")
            self._record_declaration_problem(
                decl,
                [DependencyProblem(
                    declaration_id=decl.declaration_id, revision=decl.revision,
                    workload=decl.workload, kind=comp.kind,
                    required_coordinate=decl.ref_for(comp.kind).coordinate(),
                    reason=Reason.DIGEST_MISMATCH,
                    detail=f"到达内容摘要 {comp.digest[:12]} 与组件坐标不一致",
                )],
            )
            return

        # 2) 消息内组件必须与声明钉选完全一致
        pin = decl.ref_for(comp.kind)
        if pin.version != comp.version or pin.digest != comp.digest:
            self.log("component_rejected",
                     f"组件 {comp.coordinate()} 与声明钉选 {pin.coordinate()} 不匹配",
                     reason="component_pin_mismatch")
            self._send_ack(msg, False, "rejected", "pin mismatch")
            self._record_declaration_problem(
                decl,
                [DependencyProblem(
                    declaration_id=decl.declaration_id, revision=decl.revision,
                    workload=decl.workload, kind=comp.kind,
                    required_coordinate=pin.coordinate(),
                    reason=Reason.COMPONENT_PIN_MISMATCH,
                    detail=f"消息携带 {comp.coordinate()}，声明要求 {pin.coordinate()}",
                )],
            )
            return

        # 3) 节点本地推迟策略：停放，不进入可绑定集合
        if self.policy.matches(comp):
            self.deferred_inbox[comp.ref().key()] = comp
            self.policy.hold_events.append({
                "tick": self._tick(),
                "coordinate": comp.coordinate(), "gate": self.policy.gate,
            })
            self.log(
                "component_deferred",
                f"本地策略推迟 {comp.kind.zh}更新 {comp.coordinate()}（闸门={self.policy.gate}）："
                f"已停放，不预装、不绑定",
                coordinate=comp.coordinate(), gate=self.policy.gate,
            )
            self._send_ack(msg, True, "deferred", "parked by local defer policy")
            self.evaluate_declaration(decl)
            return

        # 4) 按策略进入不同装配路径
        if self.strategy is Strategy.POINTWISE:
            self._handle_pointwise(decl, comp, msg)
        else:
            self._handle_barrier(decl, comp, msg)

    # ------------------------------------------------------------------
    # 路径 B：按组件预装后绑定
    # ------------------------------------------------------------------
    def _handle_pointwise(self, decl: Declaration, comp: Component, msg: ComponentDelivery) -> None:
        was_cached = self.store.get_exact(comp.ref()) is not None
        staged = self.store.put(comp, self._tick(), msg.message_id)
        notes = LocalStager.prepare(comp)
        staged.prepared.extend(notes)
        self.log(
            "component_prestaged",
            f"[pointwise] {comp.kind.zh}组件已独立预装：{notes[0] if notes else comp.coordinate()}"
            f"{'（摘要缓存命中，跳过拉取）' if was_cached else ''}",
            declaration_id=decl.declaration_id, revision=decl.revision,
            kind=comp.kind.value, coordinate=comp.coordinate(), prepared=notes,
            cache_hit=was_cached,
        )
        self._send_ack(msg, True, "staged")
        self.evaluate_declaration(decl)

    # ------------------------------------------------------------------
    # 路径 A：整份声明等待到齐
    # ------------------------------------------------------------------
    def _handle_barrier(self, decl: Declaration, comp: Component, msg: ComponentDelivery) -> None:
        buf = self.barriers.setdefault(decl.declaration_id, {})
        is_duplicate_kind = comp.kind in buf and buf[comp.kind].digest == comp.digest
        buf[comp.kind] = comp
        present = sorted(k.value for k in buf)
        self.log(
            "fragment_buffered",
            f"[barrier] 声明 {decl.revision} 片段 {comp.kind.zh} 已入缓冲区，"
            f"到齐 {len(buf)}/{len(KINDS)}：{present}",
            declaration_id=decl.declaration_id, kind=comp.kind.value,
            present=present, complete=len(buf) == len(KINDS), duplicate=is_duplicate_kind,
        )
        self._send_ack(msg, True, "buffered")

        if len(buf) == len(KINDS):
            # 到齐：一次性把三个组件入库并做类别预装（此前没有任何预装副作用）
            prepared_notes: list[str] = []
            for kind in KINDS:
                c = buf[kind]
                staged = self.store.put(c, self._tick(), f"barrier:{decl.declaration_id}")
                notes = LocalStager.prepare(c)
                staged.prepared.extend(notes)
                prepared_notes.extend(notes)
            self.log(
                "declaration_complete",
                f"[barrier] 声明 {decl.revision} 三类数据到齐，一次性校验并预装 "
                f"{len(prepared_notes)} 项",
                declaration_id=decl.declaration_id, prepared=prepared_notes,
            )
        self.evaluate_declaration(decl)

    # ------------------------------------------------------------------
    # 统一评估：解析依赖 -> 绑定或上报未满足
    # ------------------------------------------------------------------
    def evaluate_declaration(self, decl: Declaration) -> BindingOutcome:
        if self.strategy is Strategy.POINTWISE:
            available = {k: self.store.get_exact(decl.ref_for(k)) for k in KINDS}
        else:
            buf = self.barriers.get(decl.declaration_id, {})
            available = {
                k: (buf[k] if k in buf and buf[k].digest == decl.ref_for(k).digest else None)
                for k in KINDS
            }

        outcome = resolve_binding(
            decl, available,
            deferred_keys=set(self.deferred_inbox.keys()),
            tick=self._tick(), strategy=self.strategy,
        )
        self.problems_by_decl[decl.declaration_id] = outcome.problems

        workload = decl.workload
        if outcome.ok and outcome.binding is not None:
            existing = self.instances.get(workload)
            if (
                existing is not None
                and existing.declaration_id == decl.declaration_id
                and existing.fingerprint == outcome.binding.fingerprint()
            ):
                # 同一声明 + 同一绑定指纹已激活（例如回滚声明的后续片段
                # 到达、或重复评估），幂等跳过，不重复生成实例。
                self.desired[workload] = DesiredState(
                    workload=workload, declaration_id=decl.declaration_id,
                    revision=decl.revision, state="ready", problems=[],
                )
                self.log("binding_already_active",
                         f"声明 {decl.revision} 已绑定且指纹一致（{outcome.binding.fingerprint()}），幂等跳过")
                return outcome
            inst = self._build_instance(decl, outcome.binding, outcome.resolved)
            self._activate(inst)
            self.desired[workload] = DesiredState(
                workload=workload, declaration_id=decl.declaration_id,
                revision=decl.revision, state="ready", problems=[],
            )
            self.log(
                "instance_ready",
                f"实例 {workload}@{decl.revision} 绑定成功并就绪 "
                f"指纹={inst.fingerprint}；挂载={inst.mount_targets}",
                declaration_id=decl.declaration_id, revision=decl.revision,
                fingerprint=inst.fingerprint,
                binding=outcome.binding.to_dict(),
            )
        else:
            self.desired[workload] = DesiredState(
                workload=workload, declaration_id=decl.declaration_id,
                revision=decl.revision, state="blocked", problems=list(outcome.problems),
            )
            coords = [p.required_coordinate for p in outcome.problems]
            self.log(
                "bind_blocked",
                f"声明 {decl.revision} 无法绑定：{len(outcome.problems)} 条未满足依赖 {coords}",
                declaration_id=decl.declaration_id, revision=decl.revision,
                problems=[p.to_dict() for p in outcome.problems],
            )
        return outcome

    def _build_instance(
        self, decl: Declaration, binding: Binding, resolved: dict[ComponentKind, Component]
    ) -> WorkloadInstance:
        image = resolved[ComponentKind.IMAGE].payload
        launch = resolved[ComponentKind.LAUNCH].payload
        mounts_spec = resolved[ComponentKind.MOUNTS].payload
        return WorkloadInstance(
            workload=decl.workload,
            declaration_id=decl.declaration_id,
            revision=decl.revision,
            binding=binding,
            started_at_tick=self._tick(),
            image_reference=image.reference,
            image_digest=resolved[ComponentKind.IMAGE].digest,
            command=tuple(launch.command),
            args=tuple(launch.args),
            env=dict(launch.env),
            mount_targets=tuple(m.target for m in mounts_spec.mounts),
            mount_sources=tuple(m.source for m in mounts_spec.mounts),
        )

    def _activate(self, inst: WorkloadInstance) -> None:
        previous = self.instances.get(inst.workload)
        self.instances[inst.workload] = inst
        self.instance_history.append(inst)
        if previous is not None and previous.declaration_id != inst.declaration_id:
            self.log(
                "instance_swapped",
                f"活动实例切换 {previous.revision}({previous.fingerprint}) -> "
                f"{inst.revision}({inst.fingerprint})；旧实例作为 last-good 保留",
                workload=inst.workload,
                from_revision=previous.revision, to_revision=inst.revision,
                from_fingerprint=previous.fingerprint, to_fingerprint=inst.fingerprint,
            )

    def _record_declaration_problem(
        self, decl: Declaration, problems: list[DependencyProblem]
    ) -> None:
        self.problems_by_decl[decl.declaration_id] = problems
        self.desired[decl.workload] = DesiredState(
            workload=decl.workload, declaration_id=decl.declaration_id,
            revision=decl.revision, state="blocked", problems=problems,
        )

    # ------------------------------------------------------------------
    # 状态上报
    # ------------------------------------------------------------------
    def status_snapshot(self) -> NodeStatus:
        active: dict[str, Any] = {}
        for w, inst in self.instances.items():
            active[w] = inst.describe()
        desired: dict[str, Any] = {}
        all_problems: list[DependencyProblem] = []
        for w, d in self.desired.items():
            desired[w] = {
                "declaration_id": d.declaration_id,
                "revision": d.revision,
                "state": d.state,
                "problems": [p.to_dict() for p in d.problems],
            }
            all_problems.extend(d.problems)
        return NodeStatus(
            node_id=self.node_id,
            tick=self._tick(),
            active=active,
            desired=desired,
            problems=all_problems,
            deferred_coordinates=[c.coordinate() for c in self.deferred_inbox.values()],
            staged_coordinates=self.store.coordinates(),
        )

    def report_status(self) -> NodeStatus:
        status = self.status_snapshot()
        self._report_seq += 1
        if self.network is not None:
            report = StatusReport(message_id=f"status-{self.node_id}-{self._report_seq}",
                                  status=status)
            self.network.submit(report, sender=self.node_id, receiver=Network.CP,
                                 key=f"status:{self._report_seq}")
            self.log("status_reported",
                     f"向控制面上报状态 t={status.tick}："
                     f"active={ {w: v['revision'] for w, v in status.active.items()} } "
                     f"problems={len(status.problems)}",
                     problems=[p.to_dict() for p in status.problems])
        return status

    def _tick(self) -> int:
        return self.network.now if self.network is not None else 0
