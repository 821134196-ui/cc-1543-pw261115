"""命令行入口：``python -m delivery demo|compare``。"""

from __future__ import annotations

import argparse
import json
import sys
import unicodedata
from typing import Any, Sequence

from .model import Strategy
from .scenario import Comparison, StoryRun, compare_strategies, run_story


# ---------------------------------------------------------------------------
# 终端宽度感知的对齐工具（中文按双宽处理）
# ---------------------------------------------------------------------------

def _width(s: str) -> int:
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in s)


def _pad(s: str, width: int) -> str:
    return s + " " * max(0, width - _width(s))


def _wrap(s: str, width: int) -> list[str]:
    """按显示宽度粗换行（优先在标点/空格处断行）。"""
    lines: list[str] = []
    cur = ""
    for ch in s:
        if _width(cur + ch) > width:
            lines.append(cur)
            cur = ch
        else:
            cur += ch
    if cur:
        lines.append(cur)
    return lines or [""]


# ---------------------------------------------------------------------------
# 渲染
# ---------------------------------------------------------------------------

_BANNER = "=" * 78
_SUB = "-" * 78


def render_header() -> str:
    return "\n".join([
        _BANNER,
        "  不稳网络节点的部署声明控制面 · pointwise-delivery",
        "  工作负载 payment-api 需要三类数据：镜像(image) / 启动参数(launch) / 挂载(mounts)",
        "  两条可对比路径：A=整份声明等待到齐(barrier)  B=按组件预装后绑定(pointwise)",
        _BANNER,
    ])


def render_story_log(run: StoryRun) -> str:
    lines = [_SUB, f"路径：{run.strategy.value}（{run.strategy.zh}）", _SUB]
    timeline = run.timeline()
    for ev in timeline:
        kind = ev["kind"]
        actor = ev["actor"]
        tick = ev["tick"]
        show = False
        if actor == "network":
            if kind == "packet_lost":
                show = True
            elif kind == "message_delivered" and ev["data"].get("key", "").startswith("component:"):
                show = True
        elif actor == "control-plane":
            show = kind in {
                "declaration_published", "rollback_initiated", "component_resend",
                "node_status_received",
            }
        elif actor == "node":
            show = kind in {
                "component_deferred", "component_prestaged", "declaration_complete",
                "bind_blocked", "instance_ready", "instance_swapped",
            }
        if not show:
            continue
        tag = {"network": "网络", "control-plane": "控制面", "node": "节点"}[actor]
        lines.append(f"  t={tick:>3} [{tag}] {ev['message']}")
    return "\n".join(lines)


def render_checks(run: StoryRun) -> str:
    lines = [_SUB, f"不变量检查 —— 路径 {run.strategy.value}", _SUB]
    for c in run.checks:
        mark = "PASS" if c.passed else "FAIL"
        lines.append(f"  [{mark}] {c.check_id} {c.name}")
        for wrapped in _wrap(c.detail, 96):
            lines.append(f"         {wrapped}")
    lines.append("")
    lines.append(f"  => 路径 {run.strategy.value} 总体结果：{'全部通过 ✅' if run.ok else '存在失败 ❌'}")
    return "\n".join(lines)


def render_comparison_table(comp: Comparison) -> str:
    rows = comp.table_rows()
    headers = ["对比指标", "A: 整单等待 barrier", "B: 组件预装 pointwise", "说明"]
    widths = [0, 0, 0, 0]
    table: list[list[str]] = [headers]
    for r in rows:
        table.append([str(r["metric"]), str(r["barrier"]), str(r["pointwise"]), str(r["note"])])
    for row in table:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], min(_width(cell), 46 if i == 3 else 30))

    out = [_BANNER, "两路径可对比指标（同一确定性网络轨迹、同一剧本）", _BANNER]
    header_line = "  ".join(_pad(h, widths[i]) for i, h in enumerate(headers))
    out.append(header_line)
    out.append("  " + "  ".join("-" * widths[i] for i in range(4)))
    for row in table[1:]:
        # 说明列可能较长，做换行
        wrapped_note = _wrap(row[3], widths[3])
        first = True
        for note_line in wrapped_note:
            cells = []
            for i in range(3):
                cells.append(_pad(row[i] if first else "", widths[i]))
            cells.append(_pad(note_line, widths[3]))
            out.append("  ".join(cells))
            first = False
    return "\n".join(out)


def render_conclusion(comp: Comparison) -> str:
    both_ok = comp.barrier.ok and comp.pointwise.ok
    mb, mp = comp.barrier.metrics, comp.pointwise.metrics
    return "\n".join([
        _BANNER,
        "结论",
        _BANNER,
        "1. 三类数据到达顺序任意（剧本中为 挂载→镜像→启动参数），两条路径都能在精确版本到齐后就绪。",
        "2. r2 的 mounts@mnt-v2 被节点本地策略推迟后，两条路径都上报了结构化未满足依赖，",
        "   活动实例保持合法的 r1 last-good；没有任何 r2 实例被绑定，更没有用旧挂载拼出就绪实例。",
        "3. 控制面回滚发布 r3（钉选 r1 的同一批摘要）后，两条路径都恢复 Ready；"
        f"pointwise 在回滚首个片段到达的 t={mp['r3_ready_tick']} 即凭本地精确摘要绑定，"
        f"barrier 则等 r3 片段重传到齐，于 t={mb['r3_ready_tick']} 绑定。",
        f"4. 11 项安全/行为不变量在两条路径上全部通过：{both_ok}",
    ])


# ---------------------------------------------------------------------------
# 命令
# ---------------------------------------------------------------------------

def _cmd_demo(args: argparse.Namespace) -> int:
    print(render_header())
    if args.strategy == "both":
        comp = compare_strategies()
        for run in (comp.barrier, comp.pointwise):
            print()
            print(render_story_log(run))
            print()
            print(render_checks(run))
        print()
        print(render_comparison_table(comp))
        print()
        print(render_conclusion(comp))
        if args.json:
            with open(args.json, "w", encoding="utf-8") as f:
                json.dump(comp.to_dict(), f, ensure_ascii=False, indent=2)
            print(f"\nJSON 报告已写入 {args.json}")
        return 0 if comp.barrier.ok and comp.pointwise.ok else 2
    run = run_story(Strategy(args.strategy))
    print(render_story_log(run))
    print()
    print(render_checks(run))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump({"strategy": run.strategy.value, "ok": run.ok,
                       "metrics": run.metrics,
                       "checks": [c.to_dict() for c in run.checks],
                       "timeline": run.timeline()}, f, ensure_ascii=False, indent=2)
        print(f"\nJSON 报告已写入 {args.json}")
    return 0 if run.ok else 2


def _cmd_compare(args: argparse.Namespace) -> int:
    comp = compare_strategies()
    print(render_header())
    print()
    print(render_comparison_table(comp))
    print()
    print(render_conclusion(comp))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(comp.to_dict(), f, ensure_ascii=False, indent=2)
        print(f"\nJSON 对比报告已写入 {args.json}")
    return 0 if comp.barrier.ok and comp.pointwise.ok else 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="delivery",
        description="不稳网络节点部署声明控制面：整单等待 vs 组件预装绑定 两条可对比路径",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="运行完整剧本（r1 首发 → 本地推迟 r2 挂载 → 回滚 r3）")
    p_demo.add_argument("--strategy", choices=["both", "barrier", "pointwise"], default="both")
    p_demo.add_argument("--json", metavar="PATH", help="把结构化结果写入 JSON 文件")
    p_demo.set_defaults(func=_cmd_demo)

    p_cmp = sub.add_parser("compare", help="只输出两路径对比指标表")
    p_cmp.add_argument("--json", metavar="PATH", help="把对比报告写入 JSON 文件")
    p_cmp.set_defaults(func=_cmd_compare)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    if argv is None:
        argv = sys.argv[1:]
    if not argv:
        argv = ["demo"]  # 无参数时默认运行完整剧本
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except Exception as exc:  # CLI 兜底：打印错误并返回非零
        print(f"delivery: 运行失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
