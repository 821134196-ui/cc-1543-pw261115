"""不稳定网络模拟：离散时间、可丢包/延迟/乱序/重试的消息总线。

* :class:`ScriptedFaults` 用确定性规则脚本编排每个组件消息的延迟与丢包，
  保证两条对比路径跑在**完全相同**的网络轨迹上；
* :class:`ChaosFaults` 用固定种子的随机故障模型做压力/泛化验证。

网络只负责把 :class:`Envelope` 投递给注册的端点处理器；丢包后由网络
自身按退避重投，控制面也可以依据 Ack 超时重发（见 controlplane）。
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Callable, Protocol

from .model import Event


@dataclass
class Envelope:
    eid: str
    message: Any
    sender: str
    receiver: str
    key: str
    born_at: int
    deliver_at: int
    attempts: int = 0   # 实际投递尝试次数（含失败的丢包尝试）
    losses: int = 0    # 已经发生的丢包次数


Handler = Callable[[Envelope], None]


class FaultModel(Protocol):
    def initial_delay(self, key: str, message: Any) -> int: ...
    def decide(self, env: Envelope) -> tuple[bool, int]:
        """返回 (是否成功投递, 丢包后的退避 tick 数)。"""


@dataclass(frozen=True)
class Rule:
    """单个消息键的故障脚本。

    delay:   首次投递延迟（tick）
    losses:  前 losses 次投递尝试被丢弃，之后投递成功
    backoff: 每次丢包后的重投退避
    """

    delay: int = 1
    losses: int = 0
    backoff: int = 2


class ScriptedFaults:
    """按消息键匹配的确定性故障脚本；未命中的键走默认规则（可靠、1 tick）。"""

    def __init__(self, rules: dict[str, Rule] | None = None, default: Rule | None = None):
        self.rules = dict(rules or {})
        self.default = default or Rule(delay=1, losses=0)

    def _rule_for(self, key: str) -> Rule:
        best_key: str | None = None
        for pattern in self.rules:
            if key == pattern or key.startswith(pattern + ":") or key.startswith(pattern):
                if best_key is None or len(pattern) > len(best_key):
                    best_key = pattern
        return self.rules[best_key] if best_key is not None else self.default

    def initial_delay(self, key: str, message: Any) -> int:
        return max(1, self._rule_for(key).delay)

    def decide(self, env: Envelope) -> tuple[bool, int]:
        rule = self._rule_for(env.key)
        if env.losses < rule.losses:
            return False, max(1, rule.backoff)
        return True, 0


class ChaosFaults:
    """固定种子的随机丢包 + 随机延迟，用于多轮泛化验证。"""

    def __init__(
        self,
        seed: int = 1543,
        loss_rate: float = 0.3,
        delay_min: int = 1,
        delay_max: int = 5,
        backoff_min: int = 1,
        backoff_max: int = 3,
    ):
        self.rng = random.Random(seed)
        self.loss_rate = loss_rate
        self.delay_min = delay_min
        self.delay_max = delay_max
        self.backoff_min = backoff_min
        self.backoff_max = backoff_max

    def initial_delay(self, key: str, message: Any) -> int:
        return self.rng.randint(self.delay_min, self.delay_max)

    def decide(self, env: Envelope) -> tuple[bool, int]:
        if self.rng.random() < self.loss_rate:
            return False, self.rng.randint(self.backoff_min, self.backoff_max)
        return True, 0


class Network:
    """单进程内的消息总线（模拟两个端点：control-plane 与 node-1）。"""

    CP = "control-plane"
    NODE = "node-1"

    def __init__(self, faults: FaultModel | None = None):
        self.now = 0
        self.faults: FaultModel = faults or ScriptedFaults()
        self._queue: list[Envelope] = []
        self._handlers: dict[str, Handler] = {}
        self._eid = 0
        self.events: list[Event] = []
        # 统计
        self.submitted = 0
        self.delivered = 0
        self.lost = 0
        self.retried = 0

    # -- 端点注册 ---------------------------------------------------------
    def register(self, endpoint: str, handler: Handler) -> None:
        self._handlers[endpoint] = handler

    # -- 发送 -------------------------------------------------------------
    def submit(
        self,
        message: Any,
        sender: str,
        receiver: str,
        key: str = "",
        delay: int | None = None,
    ) -> Envelope:
        self._eid += 1
        if delay is None:
            delay = self.faults.initial_delay(key, message)
        env = Envelope(
            eid=f"env-{self._eid:04d}",
            message=message,
            sender=sender,
            receiver=receiver,
            key=key or type(message).__name__,
            born_at=self.now,
            deliver_at=self.now + max(1, delay),
        )
        self._queue.append(env)
        self.submitted += 1
        self.events.append(
            Event(
                tick=self.now,
                actor="network",
                kind="message_submitted",
                message=f"{sender} -> {receiver} [{env.key}] 计划 t={env.deliver_at} 投递",
                data={"key": env.key, "message_id": getattr(message, "message_id", None),
                      "deliver_at": env.deliver_at},
            )
        )
        return env

    # -- 时间推进 ---------------------------------------------------------
    def tick(self) -> None:
        """推进一个 tick，投递所有到期信封；丢包则安排退避重投。"""
        self.now += 1
        due = [e for e in self._queue if e.deliver_at <= self.now]
        for env in due:
            env.attempts += 1
            ok, backoff = self.faults.decide(env)
            if not ok:
                env.losses += 1
                self.lost += 1
                env.deliver_at = self.now + backoff
                self.retried += 1
                self.events.append(
                    Event(
                        tick=self.now,
                        actor="network",
                        kind="packet_lost",
                        message=f"[{env.key}] 第 {env.attempts} 次投递丢失，{backoff} tick 后重投",
                        data={"key": env.key, "attempt": env.attempts,
                              "losses": env.losses, "backoff": backoff,
                              "message_id": getattr(env.message, "message_id", None)},
                    )
                )
                continue
            # 投递成功：出队并交给接收端
            self._queue.remove(env)
            self.delivered += 1
            self.events.append(
                Event(
                    tick=self.now,
                    actor="network",
                    kind="message_delivered",
                    message=f"[{env.key}] 投递成功（尝试 {env.attempts} 次）",
                    data={"key": env.key, "attempts": env.attempts,
                          "message_id": getattr(env.message, "message_id", None)},
                )
            )
            handler = self._handlers.get(env.receiver)
            if handler is None:
                raise RuntimeError(f"网络端点 {env.receiver!r} 未注册处理器")
            handler(env)

    def advance(self, ticks: int) -> None:
        for _ in range(ticks):
            self.tick()

    def run_until_idle(self, max_ticks: int = 500) -> int:
        """跑到队列清空或超过 max_ticks；返回实际推进的 tick 数。"""
        spent = 0
        while self._queue and spent < max_ticks:
            self.tick()
            spent += 1
        return spent

    @property
    def pending(self) -> int:
        return len(self._queue)

    def delivery_order(self, key_prefix: str) -> list[tuple[int, str]]:
        """从事件流中取出某类消息实际成功投递的 (tick, key) 顺序。"""
        return [
            (e.tick, e.data["key"])
            for e in self.events
            if e.kind == "message_delivered" and e.data.get("key", "").startswith(key_prefix)
        ]
