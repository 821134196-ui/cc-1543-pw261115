"""pointwise-delivery 测试套件（仅标准库 + unittest）。

覆盖：
* 摘要/模型基础；
* 两条路径在任意到达排列下的等价就绪行为；
* 依赖解析安全核心：精确版本钉选、拒绝旧挂载回退、跨数据挂载点一致性；
* 端到端剧本：乱序丢包 -> 本地推迟 mnt-v2 -> 节点上报未满足依赖 ->
  控制面回滚 r3 -> 精确复用 mnt-v1 恢复 Ready（两条路径 11 项检查全过）；
* 随机混沌网络下的可靠投递；
* 篡改/钉选不匹配/重复消息的处理；
* CLI 与 JSON 报告。
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from itertools import permutations

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from delivery.cli import main as cli_main
from delivery.controlplane import ControlPlane
from delivery.model import (
    Component,
    ComponentDelivery,
    ComponentKind,
    ComponentRef,
    Declaration,
    ImageSpec,
    LaunchSpec,
    Mount,
    MountsSpec,
    Reason,
    Strategy,
    compute_component_digest,
)
from delivery.network import ChaosFaults, Network
from delivery.node import DeferPolicy, Node, resolve_binding
from delivery.scenario import (
    R1_DECL,
    R2_DECL,
    R3_DECL,
    WORKLOAD,
    compare_strategies,
    pump_until_idle,
    r1_components,
    r2_components,
    run_story,
)

KINDS = (ComponentKind.IMAGE, ComponentKind.LAUNCH, ComponentKind.MOUNTS)


def make_declaration(components: dict[ComponentKind, Component],
                     decl_id: str = "decl-test", revision: str = "r-test",
                     created_seq: int = 1) -> Declaration:
    return Declaration(
        declaration_id=decl_id,
        workload=WORKLOAD,
        revision=revision,
        requirements={k: c.ref() for k, c in components.items()},
        created_seq=created_seq,
    )


def feed_direct(node: Node, decl: Declaration, components: dict[ComponentKind, Component],
                order: tuple[ComponentKind, ...]) -> None:
    for i, kind in enumerate(order):
        comp = components[kind]
        msg = ComponentDelivery(
            message_id=f"msg-{decl.declaration_id}-{kind.value}-{i}",
            declaration=decl,
            component=comp,
        )
        node.handle_component(msg)


class TestDigest(unittest.TestCase):
    def test_digest_stable_and_content_sensitive(self) -> None:
        comps = r1_components()
        for comp in comps.values():
            self.assertEqual(comp.digest, compute_component_digest(comp))
        img = comps[ComponentKind.IMAGE]
        changed = Component(WORKLOAD, ComponentKind.IMAGE, img.version,
                            ImageSpec(reference=img.payload.reference,
                                      layers=img.payload.layers + ("layer:extra",)))
        self.assertNotEqual(img.digest, changed.digest)
        # 坐标字符串包含版本与摘要前缀
        self.assertIn("img-v1", img.coordinate())
        self.assertTrue(img.coordinate().split(":")[-1].startswith(img.digest[:12]))

    def test_declaration_pins_exact_refs(self) -> None:
        decl = make_declaration(r1_components())
        self.assertEqual(set(decl.required_keys()), {
            (WORKLOAD, "image", "img-v1"),
            (WORKLOAD, "launch", "launch-v1"),
            (WORKLOAD, "mounts", "mnt-v1"),
        })


class TestArrivalPermutations(unittest.TestCase):
    """三类数据到达顺序任意：两种策略在全部 6 种排列下都必须正确就绪。"""

    def _assert_permutation(self, strategy: Strategy, order: tuple[ComponentKind, ...]) -> None:
        comps = r1_components()
        decl = make_declaration(comps, decl_id=f"decl-{strategy.value}-{order}",
                                revision=f"r-{order[0].value}")
        node = Node(network=None, strategy=strategy)
        feed_direct(node, decl, comps, order)
        inst = node.instances.get(WORKLOAD)
        self.assertIsNotNone(inst, f"{strategy} order={order} 未产生实例")
        assert inst is not None
        self.assertEqual(inst.revision, decl.revision)
        self.assertEqual(inst.status, "ready")
        self.assertEqual(inst.binding.mount_ref().digest, comps[ComponentKind.MOUNTS].digest)
        self.assertEqual(inst.mount_targets, ("/data", "/etc/payment/config"))
        # 恰好一个实例历史（幂等绑定）
        self.assertEqual([i.declaration_id for i in node.instance_history], [decl.declaration_id])

    def test_pointwise_all_permutations(self) -> None:
        for order in permutations(KINDS):
            with self.subTest(order=order):
                self._assert_permutation(Strategy.POINTWISE, order)

    def test_barrier_all_permutations(self) -> None:
        for order in permutations(KINDS):
            with self.subTest(order=order):
                self._assert_permutation(Strategy.BARRIER, order)

    def test_nothing_ready_before_all_three(self) -> None:
        comps = r1_components()
        decl = make_declaration(comps, decl_id="decl-partial")
        node = Node(network=None, strategy=Strategy.POINTWISE)
        feed_direct(node, decl, comps, (ComponentKind.MOUNTS, ComponentKind.IMAGE))
        self.assertNotIn(WORKLOAD, node.instances)
        self.assertEqual(len(node.store), 2)  # 两个组件已独立预装
        outcome = node.evaluate_declaration(decl)
        self.assertFalse(outcome.ok)
        self.assertEqual(len(outcome.problems), 1)
        self.assertEqual(outcome.problems[0].kind, ComponentKind.LAUNCH)
        self.assertEqual(outcome.problems[0].reason, Reason.MISSING_COMPONENT)


class TestResolverSafety(unittest.TestCase):
    def test_exact_pin_refuses_old_mount_fallback(self) -> None:
        """r2 声明钉选 mnt-v2；即使本地只有 mnt-v1（旧挂载），也不得绑定。"""
        r1 = r1_components()
        r2 = r2_components()
        decl = make_declaration(r2, decl_id=R2_DECL, revision="r2")
        available = {
            ComponentKind.IMAGE: r2[ComponentKind.IMAGE],
            ComponentKind.LAUNCH: r2[ComponentKind.LAUNCH],
            # 诱惑：用缓存的旧挂载 mnt-v1 顶替
            ComponentKind.MOUNTS: r1[ComponentKind.MOUNTS],
        }
        outcome = resolve_binding(decl, available, deferred_keys=set(), tick=1,
                                  strategy=Strategy.POINTWISE)
        self.assertFalse(outcome.ok)
        mount_problems = [p for p in outcome.problems if p.kind is ComponentKind.MOUNTS]
        self.assertEqual(len(mount_problems), 1)
        self.assertEqual(mount_problems[0].reason, Reason.MISSING_COMPONENT)
        self.assertIn("mnt-v2", mount_problems[0].required_coordinate)
        self.assertIsNone(outcome.binding)

    def test_deferred_component_classified_separately(self) -> None:
        r2 = r2_components()
        decl = make_declaration(r2, decl_id=R2_DECL, revision="r2")
        available = {k: None for k in KINDS}
        outcome = resolve_binding(
            decl, available,
            deferred_keys={(WORKLOAD, "mounts", "mnt-v2")},
            tick=1, strategy=Strategy.BARRIER,
        )
        reasons = {p.kind: p.reason for p in outcome.problems}
        self.assertEqual(reasons[ComponentKind.MOUNTS], Reason.DEFERRED_LOCALLY)
        self.assertEqual(reasons[ComponentKind.IMAGE], Reason.MISSING_COMPONENT)
        self.assertEqual(reasons[ComponentKind.LAUNCH], Reason.MISSING_COMPONENT)

    def test_mixed_launch_and_old_mount_fails_cross_check(self) -> None:
        """即便版本坐标被强行对齐，新启动参数引用 /data2 而旧挂载只给 /data，
        跨数据一致性闸也要拦截。"""
        r1 = r1_components()
        r2 = r2_components()
        mixed = {
            ComponentKind.IMAGE: r2[ComponentKind.IMAGE],
            ComponentKind.LAUNCH: r2[ComponentKind.LAUNCH],   # 要求 /data2
            ComponentKind.MOUNTS: r1[ComponentKind.MOUNTS],   # 只提供 /data
        }
        decl = Declaration(
            declaration_id="decl-mix", workload=WORKLOAD, revision="mix",
            requirements={k: c.ref() for k, c in mixed.items()}, created_seq=9,
        )
        outcome = resolve_binding(decl, mixed, deferred_keys=set(), tick=1,
                                  strategy=Strategy.POINTWISE)
        self.assertFalse(outcome.ok)
        self.assertTrue(any(p.reason is Reason.MOUNT_TARGET_UNSATISFIED for p in outcome.problems))
        problem = next(p for p in outcome.problems
                       if p.reason is Reason.MOUNT_TARGET_UNSATISFIED)
        self.assertIn("/data2", problem.detail)
        self.assertIn("旧挂载", problem.detail)

    def test_clean_v1_binds(self) -> None:
        comps = r1_components()
        decl = make_declaration(comps)
        outcome = resolve_binding(decl, comps, deferred_keys=set(), tick=1,
                                  strategy=Strategy.POINTWISE)
        self.assertTrue(outcome.ok, outcome.problems)
        self.assertEqual(outcome.binding.fingerprint(), outcome.binding.fingerprint())


class TestEndToEndStory(unittest.TestCase):
    def test_both_strategies_pass_all_invariants(self) -> None:
        for strategy in (Strategy.BARRIER, Strategy.POINTWISE):
            with self.subTest(strategy=strategy.value):
                run = run_story(strategy)
                failed = [c for c in run.checks if not c.passed]
                self.assertEqual(failed, [],
                                 msg="\n".join(f"{c.check_id}: {c.detail}" for c in failed))
                self.assertTrue(run.ok)
                m = run.metrics
                self.assertEqual(m["arrival_order_r1"], ["mounts", "image", "launch"])
                self.assertEqual(m["bound_revisions"], ["r1", "r3"])
                self.assertEqual(m["mixed_generation_bindings"], [])
                self.assertGreaterEqual(m["network_lost"], 3)
                # r2 最终只报 mounts@mnt-v2 一条
                r2_problems = run.node.problems_by_decl[R2_DECL]
                self.assertEqual(len(r2_problems), 1)
                self.assertIs(r2_problems[0].kind, ComponentKind.MOUNTS)
                self.assertIs(r2_problems[0].reason, Reason.DEFERRED_LOCALLY)
                # 控制面确实收到了含未满足依赖的状态
                self.assertTrue(any(
                    any(p.reason is Reason.DEFERRED_LOCALLY for p in st.problems)
                    for st in run.cp.status_history
                ))

    def test_comparison_records_path_difference(self) -> None:
        comp = compare_strategies()
        self.assertTrue(comp.barrier.ok and comp.pointwise.ok)
        mb, mp = comp.barrier.metrics, comp.pointwise.metrics
        # pointwise 回滚时本地已有精确 r1 组件：r3 首个片段到达当 tick 即绑定；
        # barrier 必须等 r3 三个片段（含丢包重投的镜像）全部到齐才绑定。
        self.assertLess(mp["r3_ready_tick"], mb["r3_ready_tick"])

        def first_arrival_tick(run, decl_id: str) -> int:
            return min(e.tick for e in run.node.events
                       if e.kind == "component_arrived" and e.data.get("declaration_id") == decl_id)

        pw_first_r3 = first_arrival_tick(comp.pointwise, R3_DECL)
        bw_last_r3 = max(e.tick for e in comp.barrier.node.events
                         if e.kind == "component_arrived" and e.data.get("declaration_id") == R3_DECL)
        self.assertEqual(mp["r3_ready_tick"], pw_first_r3)   # 首个 r3 片段到达即绑定
        self.assertEqual(mb["r3_ready_tick"], bw_last_r3)    # 最后一个 r3 片段到齐才绑定
        self.assertEqual(mp["r2_prepared_components"], 2)
        self.assertEqual(mb["r2_buffered_fragments"], 2)
        # 报告可 JSON 序列化
        payload = comp.to_dict()
        json.dumps(payload, ensure_ascii=False)
        self.assertEqual(len(payload["table"]), 11)

    def test_rollback_declaration_pins_exact_old_digests(self) -> None:
        run = run_story(Strategy.POINTWISE)
        r1_mount = r1_components()[ComponentKind.MOUNTS]
        r3_decl = run.cp.declarations[R3_DECL]
        self.assertEqual(r3_decl.rollback_of, "r2")
        self.assertEqual(r3_decl.requirements[ComponentKind.MOUNTS].digest, r1_mount.digest)
        self.assertEqual(r3_decl.requirements[ComponentKind.IMAGE].version, "img-v1")
        # 回滚后活动实例的挂载来源是 v1 卷
        inst = run.node.instances[WORKLOAD]
        self.assertEqual(inst.revision, "r3")
        self.assertIn("vol:payment-data-v1", inst.mount_sources)
        self.assertEqual(inst.mount_targets, ("/data", "/etc/payment/config"))
        # 被推迟的 v2 挂载始终停在信箱
        self.assertIn((WORKLOAD, "mounts", "mnt-v2"), run.node.deferred_inbox)


class TestChaosNetwork(unittest.TestCase):
    def test_pointwise_survives_random_loss_reorder(self) -> None:
        net = Network(ChaosFaults(seed=26111543, loss_rate=0.35, delay_min=1, delay_max=5))
        cp = ControlPlane(net)
        node = Node(network=net, strategy=Strategy.POINTWISE)
        cp.publish_release(WORKLOAD, "r1", r1_components(), declaration_id=R1_DECL)
        spent = pump_until_idle(net, cp, max_ticks=400, timeout_ticks=10)
        self.assertLess(spent, 400)
        inst = node.instances.get(WORKLOAD)
        self.assertIsNotNone(inst)
        assert inst is not None
        self.assertEqual(inst.status, "ready")
        self.assertEqual(inst.binding.mount_ref().digest,
                         r1_components()[ComponentKind.MOUNTS].digest)
        self.assertTrue(cp.campaigns[R1_DECL].all_acked(),
                        msg=json.dumps(cp.campaign_summary(), ensure_ascii=False, indent=2))

    def test_barrier_survives_random_loss_reorder(self) -> None:
        net = Network(ChaosFaults(seed=424242, loss_rate=0.4, delay_min=1, delay_max=6))
        cp = ControlPlane(net)
        node = Node(network=net, strategy=Strategy.BARRIER)
        cp.publish_release(WORKLOAD, "r1", r1_components(), declaration_id=R1_DECL)
        pump_until_idle(net, cp, max_ticks=400, timeout_ticks=10)
        inst = node.instances.get(WORKLOAD)
        self.assertIsNotNone(inst)
        assert inst is not None
        self.assertEqual(inst.status, "ready")
        self.assertTrue(cp.campaigns[R1_DECL].all_acked())


class TestChaosFullStory(unittest.TestCase):
    """完整 推迟->上报->回滚 剧本在多种随机故障轨迹下的核心不变量。"""

    def test_core_invariants_across_seeds(self) -> None:
        for strategy in (Strategy.BARRIER, Strategy.POINTWISE):
            for seed in range(12):
                with self.subTest(strategy=strategy.value, seed=seed):
                    faults = ChaosFaults(seed=9000 + seed, loss_rate=0.3,
                                         delay_min=1, delay_max=5)
                    run = run_story(strategy, faults=faults)
                    node = run.node
                    self.assertEqual([i.revision for i in node.instance_history], ["r1", "r3"])
                    self.assertTrue(all(
                        i.binding.mount_ref().version == "mnt-v1" for i in node.instance_history))
                    r2_problems = node.problems_by_decl[R2_DECL]
                    self.assertTrue(any(
                        p.kind is ComponentKind.MOUNTS
                        and p.reason is Reason.DEFERRED_LOCALLY
                        and "mnt-v2" in p.required_coordinate
                        for p in r2_problems))
                    self.assertEqual(node.instances[WORKLOAD].revision, "r3")
                    self.assertIn((WORKLOAD, "mounts", "mnt-v2"), node.deferred_inbox)
                    self.assertGreaterEqual(len(run.cp.status_history), 3)
                    self.assertEqual(run.network.pending, 0)
                    # 控制面至少有一份状态报告携带 r2 的未满足依赖
                    self.assertTrue(any(
                        any(p.reason is Reason.DEFERRED_LOCALLY for p in st.problems)
                        for st in run.cp.status_history
                    ))


class TestMessageGuards(unittest.TestCase):
    def test_duplicate_message_id_is_idempotent(self) -> None:
        comps = r1_components()
        decl = make_declaration(comps, decl_id="decl-dup")
        node = Node(network=None, strategy=Strategy.POINTWISE)
        feed_direct(node, decl, comps, KINDS)
        history_len = len(node.instance_history)
        # 重放最后一条消息（同一 message_id）
        last_kind = ComponentKind.MOUNTS
        msg = ComponentDelivery(message_id=f"msg-{decl.declaration_id}-{last_kind.value}-2",
                                declaration=decl, component=comps[last_kind])
        # 注意 feed_direct 生成的 id 带序号；这里直接重放一个已见过的 id：
        seen_id = f"msg-{decl.declaration_id}-{last_kind.value}-{KINDS.index(last_kind)}"
        replay = ComponentDelivery(message_id=seen_id, declaration=decl,
                                   component=comps[last_kind])
        node.handle_component(replay)
        self.assertEqual(len(node.instance_history), history_len)
        self.assertIn(seen_id, node.seen_messages)

    def test_tampered_digest_rejected(self) -> None:
        bad = Component(WORKLOAD, ComponentKind.IMAGE, "img-v1",
                        ImageSpec(reference="registry.local/payment-api:v1",
                                  layers=("layer:forged",)),
                        digest="0" * 64)
        decl = Declaration(
            declaration_id="decl-tamper", workload=WORKLOAD, revision="r1",
            requirements={
                ComponentKind.IMAGE: ComponentRef(WORKLOAD, ComponentKind.IMAGE, "img-v1", "0" * 64),
                ComponentKind.LAUNCH: r1_components()[ComponentKind.LAUNCH].ref(),
                ComponentKind.MOUNTS: r1_components()[ComponentKind.MOUNTS].ref(),
            },
            created_seq=1,
        )
        node = Node(network=None, strategy=Strategy.POINTWISE)
        msg = ComponentDelivery(message_id="msg-tamper-image", declaration=decl, component=bad)
        node.handle_component(msg)
        self.assertNotIn(WORKLOAD, node.instances)
        problems = node.problems_by_decl["decl-tamper"]
        self.assertEqual(len(problems), 1)
        self.assertIs(problems[0].reason, Reason.DIGEST_MISMATCH)

    def test_pin_mismatch_rejected(self) -> None:
        r1 = r1_components()
        comp = r1[ComponentKind.MOUNTS]
        other_digest = "f" * 64
        decl = Declaration(
            declaration_id="decl-pin", workload=WORKLOAD, revision="r2",
            requirements={
                ComponentKind.IMAGE: r1[ComponentKind.IMAGE].ref(),
                ComponentKind.LAUNCH: r1[ComponentKind.LAUNCH].ref(),
                ComponentKind.MOUNTS: ComponentRef(WORKLOAD, ComponentKind.MOUNTS,
                                                   "mnt-v2", other_digest),
            },
            created_seq=1,
        )
        node = Node(network=None, strategy=Strategy.POINTWISE)
        msg = ComponentDelivery(message_id="msg-pin-mounts", declaration=decl, component=comp)
        node.handle_component(msg)
        problems = node.problems_by_decl["decl-pin"]
        self.assertEqual(problems[0].reason, Reason.COMPONENT_PIN_MISMATCH)


class TestCLI(unittest.TestCase):
    def test_compare_cli_json(self) -> None:
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "report.json")
            with contextlib.redirect_stdout(io.StringIO()):
                rc = cli_main(["compare", "--json", out])
            self.assertEqual(rc, 0)
            with open(out, encoding="utf-8") as f:
                data = json.load(f)
            self.assertTrue(data["barrier"]["ok"])
            self.assertTrue(data["pointwise"]["ok"])

    def test_demo_cli_single_strategy(self) -> None:
        import contextlib
        import io
        with contextlib.redirect_stdout(io.StringIO()):
            rc = cli_main(["demo", "--strategy", "pointwise"])
        self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
