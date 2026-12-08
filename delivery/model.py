"""部署声明点wise下发控制面 —— 领域模型。

工作负载的一份部署声明由三类数据组成，它们作为三个独立的组件消息
在不稳定网络上到达，顺序任意：

* ``image``  镜像（引用 + 分层内容，带 sha256 摘要）
* ``launch`` 启动参数（命令、参数、环境变量、进程依赖的挂载点）
* ``mounts`` 挂载（卷/密钥/主机路径 -> 容器内挂载点）

每个组件都有独立版本号与内容摘要；声明通过 ``ComponentRef`` 把三类
数据**精确钉住**到具体版本+摘要。节点绑定实例时只允许解析到被钉住的
那一份组件，绝不允许用缓存里的旧版本拼出新声明的“就绪”实例。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, fields, is_dataclass
from enum import Enum
from typing import Any, Mapping, Sequence


# ---------------------------------------------------------------------------
# 基础枚举
# ---------------------------------------------------------------------------

class ComponentKind(str, Enum):
    """声明所需的三类数据。枚举顺序即规范化顺序，与到达顺序无关。"""

    IMAGE = "image"
    LAUNCH = "launch"
    MOUNTS = "mounts"

    @property
    def zh(self) -> str:
        return {
            ComponentKind.IMAGE: "镜像",
            ComponentKind.LAUNCH: "启动参数",
            ComponentKind.MOUNTS: "挂载",
        }[self]


KINDS: tuple[ComponentKind, ...] = (
    ComponentKind.IMAGE,
    ComponentKind.LAUNCH,
    ComponentKind.MOUNTS,
)


class Reason(str, Enum):
    """节点上报的未满足依赖原因。"""

    MISSING_COMPONENT = "missing_component"          # 被钉住的组件从未到达/未预装
    DEFERRED_LOCALLY = "deferred_locally"          # 节点本地策略把该组件更新推迟
    DIGEST_MISMATCH = "digest_mismatch"            # 同坐标内容摘要与声明不符
    COMPONENT_PIN_MISMATCH = "component_pin_mismatch"  # 消息自带组件与声明钉选不一致
    MOUNT_TARGET_UNSATISFIED = "mount_target_unsatisfied"  # 启动参数引用的挂载点无挂载提供
    DECLARATION_INCOMPLETE = "declaration_incomplete"  # 整份声明碎片尚未到齐（barrier 路径）

    @property
    def zh(self) -> str:
        return {
            Reason.MISSING_COMPONENT: "组件未到达",
            Reason.DEFERRED_LOCALLY: "本地推迟更新",
            Reason.DIGEST_MISMATCH: "摘要校验失败",
            Reason.COMPONENT_PIN_MISMATCH: "组件与声明钉选不匹配",
            Reason.MOUNT_TARGET_UNSATISFIED: "挂载点依赖未满足",
            Reason.DECLARATION_INCOMPLETE: "声明未到齐",
        }[self]


class Strategy(str, Enum):
    """两种可对比的下发/装配路径。"""

    BARRIER = "barrier"        # 整份声明等待到齐后一次性装配
    POINTWISE = "pointwise"    # 按组件预装，全部精确命中后绑定

    @property
    def zh(self) -> str:
        return {
            Strategy.BARRIER: "整单等待(barrier)",
            Strategy.POINTWISE: "组件预装+绑定(pointwise)",
        }[self]


# ---------------------------------------------------------------------------
# 规范化序列化与内容摘要
# ---------------------------------------------------------------------------

def jsonable(obj: Any) -> Any:
    """把领域对象转成可 JSON 序列化的纯数据（稳定、与插入顺序无关）。"""
    if is_dataclass(obj):
        return {f.name: jsonable(getattr(obj, f.name)) for f in fields(obj)}
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, Mapping):
        return {str(k): jsonable(v) for k, v in sorted(obj.items(), key=lambda kv: str(kv[0]))}
    if isinstance(obj, (Sequence, set, frozenset)) and not isinstance(obj, (str, bytes)):
        return [jsonable(v) for v in obj]
    return obj


def canonical_bytes(obj: Any) -> bytes:
    return json.dumps(
        jsonable(obj), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ---------------------------------------------------------------------------
# 组件载荷（三类数据的具体内容）
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Mount:
    """一条挂载：把 ``source`` 挂载到容器内 ``target``。"""

    name: str
    source: str          # 例如 vol:payment-data-v1 / secret:db-creds / host:/var/data
    target: str          # 例如 /data
    read_only: bool = False


@dataclass(frozen=True)
class ImageSpec:
    """镜像数据：引用 + 模拟分层内容（分层参与摘要，便于演示篡改/重发）。"""

    reference: str
    layers: tuple[str, ...]


@dataclass(frozen=True)
class LaunchSpec:
    """启动参数数据：命令、参数、环境变量，以及进程运行时需要的挂载点。"""

    command: tuple[str, ...]
    args: tuple[str, ...] = ()
    env: Mapping[str, str] = field(default_factory=dict)
    # 启动参数（如 --data-dir / --config）实际引用的容器内挂载点；
    # 绑定阶段会校验这些路径都能被挂载组件覆盖，防止新旧组件混拼。
    mount_targets_used: tuple[str, ...] = ()


@dataclass(frozen=True)
class MountsSpec:
    """挂载数据：一组挂载条目。"""

    mounts: tuple[Mount, ...]


Spec = ImageSpec | LaunchSpec | MountsSpec


@dataclass(frozen=True)
class ComponentRef:
    """声明对某个组件的精确钉选坐标：工作负载 + 类别 + 版本 + 内容摘要。"""

    workload: str
    kind: ComponentKind
    version: str
    digest: str

    def key(self) -> tuple[str, str, str]:
        """不含摘要的存储键（同坐标只允许存在一份被验证的内容）。"""
        return (self.workload, self.kind.value, self.version)

    def coordinate(self) -> str:
        return f"{self.workload}/{self.kind.value}@{self.version}:{self.digest[:12]}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "workload": self.workload,
            "kind": self.kind.value,
            "version": self.version,
            "digest": self.digest,
            "coordinate": self.coordinate(),
        }


@dataclass(frozen=True)
class Component:
    """一个版本化、带内容摘要的组件（三类数据之一）。"""

    workload: str
    kind: ComponentKind
    version: str
    payload: Spec
    digest: str = ""

    def __post_init__(self) -> None:
        if not self.digest:
            object.__setattr__(self, "digest", compute_component_digest(self))

    def ref(self) -> ComponentRef:
        return ComponentRef(self.workload, self.kind, self.version, self.digest)

    def coordinate(self) -> str:
        return self.ref().coordinate()


def compute_component_digest(comp: Component) -> str:
    return sha256_hex(
        canonical_bytes(
            {
                "workload": comp.workload,
                "kind": comp.kind,
                "version": comp.version,
                "payload": comp.payload,
            }
        )
    )


# ---------------------------------------------------------------------------
# 部署声明
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Declaration:
    """一份部署声明：把同一发布修订下的三个组件精确钉在一起。"""

    declaration_id: str
    workload: str
    revision: str                       # 发布修订 r1 / r2 / r3-rollback ...
    requirements: Mapping[ComponentKind, ComponentRef]
    created_seq: int
    rollback_of: str | None = None      # 若是回滚发布，指向被回滚的修订
    note: str = ""

    def ref_for(self, kind: ComponentKind) -> ComponentRef:
        return self.requirements[kind]

    def required_keys(self) -> set[tuple[str, str, str]]:
        return {ref.key() for ref in self.requirements.values()}

    def to_dict(self) -> dict[str, Any]:
        return {
            "declaration_id": self.declaration_id,
            "workload": self.workload,
            "revision": self.revision,
            "rollback_of": self.rollback_of,
            "note": self.note,
            "created_seq": self.created_seq,
            "requirements": {k.value: v.to_dict() for k, v in self.requirements.items()},
        }


# ---------------------------------------------------------------------------
# 依赖问题 / 绑定结果 / 实例 / 节点状态
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class DependencyProblem:
    """节点上报的一条未满足依赖。"""

    declaration_id: str
    revision: str
    workload: str
    kind: ComponentKind | None
    required_coordinate: str
    reason: Reason
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "declaration_id": self.declaration_id,
            "revision": self.revision,
            "workload": self.workload,
            "kind": self.kind.value if self.kind is not None else None,
            "kind_zh": self.kind.zh if self.kind is not None else None,
            "required": self.required_coordinate,
            "reason": self.reason.value,
            "reason_zh": self.reason.zh,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class Binding:
    """一次成功绑定的记录：实例实际使用的必须是声明钉选的那三个精确版本。"""

    declaration_id: str
    revision: str
    workload: str
    strategy: Strategy
    parts: Mapping[ComponentKind, ComponentRef]
    bound_at_tick: int

    def mount_ref(self) -> ComponentRef:
        return self.parts[ComponentKind.MOUNTS]

    def fingerprint(self) -> str:
        """绑定指纹：三个被绑定组件摘要的组合哈希。"""
        material = "|".join(
            f"{k.value}={self.parts[k].digest}" for k in KINDS
        )
        return sha256_hex(material.encode("utf-8"))[:16]

    def to_dict(self) -> dict[str, Any]:
        return {
            "declaration_id": self.declaration_id,
            "revision": self.revision,
            "workload": self.workload,
            "strategy": self.strategy.value,
            "bound_at_tick": self.bound_at_tick,
            "fingerprint": self.fingerprint(),
            "parts": {k.value: v.coordinate() for k, v in self.parts.items()},
        }


@dataclass
class WorkloadInstance:
    """节点上一个已绑定（并模拟启动）的工作负载实例。"""

    workload: str
    declaration_id: str
    revision: str
    binding: Binding
    started_at_tick: int
    image_reference: str
    image_digest: str
    command: tuple[str, ...]
    args: tuple[str, ...]
    env: dict[str, str]
    mount_targets: tuple[str, ...]
    mount_sources: tuple[str, ...]
    status: str = "ready"  # ready | starting

    @property
    def fingerprint(self) -> str:
        return self.binding.fingerprint()

    def describe(self) -> dict[str, Any]:
        return {
            "workload": self.workload,
            "revision": self.revision,
            "declaration_id": self.declaration_id,
            "status": self.status,
            "fingerprint": self.fingerprint,
            "image": f"{self.image_reference}@sha256:{self.image_digest[:12]}",
            "command": list(self.command),
            "args": list(self.args),
            "env": dict(self.env),
            "mounts": [
                {"source": s, "target": t}
                for s, t in zip(self.mount_sources, self.mount_targets)
            ],
            "bound_at_tick": self.binding.bound_at_tick,
        }


@dataclass
class DesiredState:
    """节点对某个工作负载“当前期望声明”的兑现状态。"""

    workload: str
    declaration_id: str
    revision: str
    state: str  # ready | blocked | pending
    problems: list[DependencyProblem] = field(default_factory=list)


@dataclass
class NodeStatus:
    """节点上报给控制面的状态快照（含未满足依赖）。"""

    node_id: str
    tick: int
    active: dict[str, dict[str, Any]] = field(default_factory=dict)
    desired: dict[str, dict[str, Any]] = field(default_factory=dict)
    problems: list[DependencyProblem] = field(default_factory=list)
    deferred_coordinates: list[str] = field(default_factory=list)
    staged_coordinates: list[str] = field(default_factory=list)

    def has_unmet_dependency(self, workload: str | None = None) -> bool:
        if workload is None:
            return bool(self.problems)
        return any(p.workload == workload for p in self.problems)

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "tick": self.tick,
            "active": self.active,
            "desired": self.desired,
            "problems": [p.to_dict() for p in self.problems],
            "deferred": self.deferred_coordinates,
            "staged": self.staged_coordinates,
        }


# ---------------------------------------------------------------------------
# 网络消息
# ---------------------------------------------------------------------------

@dataclass
class ComponentDelivery:
    """控制面 -> 节点：一个组件片段，信封里附带完整声明钉选清单。"""

    message_id: str
    declaration: Declaration
    component: Component


@dataclass
class Ack:
    """节点 -> 控制面：组件片段的接收/处理回执。"""

    message_id: str
    node_id: str
    component_key: str
    accepted: bool
    state: str  # staged | buffered | deferred | duplicate | rejected
    reason: str = ""


@dataclass
class StatusReport:
    """节点 -> 控制面：周期/事件触发的状态上报。"""

    message_id: str
    status: NodeStatus


# ---------------------------------------------------------------------------
# 统一时间线事件
# ---------------------------------------------------------------------------

@dataclass
class Event:
    tick: int
    actor: str       # network | control-plane | node
    kind: str
    message: str
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tick": self.tick,
            "actor": self.actor,
            "kind": self.kind,
            "message": self.message,
            "data": self.data,
        }
