"""pointwise-delivery：面向不稳网络节点的部署声明控制面。

两条可对比的下发路径：

* ``delivery.model``       领域模型（声明 / 三类组件 / 依赖问题 / 状态）
* ``delivery.network``     丢包、延迟、乱序、重投的离散事件网络
* ``delivery.node``        节点存储、精确依赖解析与两种装配策略
* ``delivery.controlplane`` 发布、回执跟踪、超时重发、状态接收、回滚
* ``delivery.scenario``    乱序 + 本地推迟 + 回滚的端到端剧本与对比

运行：``python -m delivery demo``（完整剧本 + 两路径对比 + 不变量检查）
测试：``python -m unittest discover -s tests -v``
"""

from .model import (
    Component,
    ComponentKind,
    ComponentRef,
    Declaration,
    DependencyProblem,
    NodeStatus,
    Reason,
    Strategy,
)
from .scenario import Comparison, compare_strategies, run_story

__version__ = "1.0.0"

__all__ = [
    "Component",
    "ComponentKind",
    "ComponentRef",
    "Declaration",
    "DependencyProblem",
    "NodeStatus",
    "Reason",
    "Strategy",
    "Comparison",
    "compare_strategies",
    "run_story",
]
