"""固定虚拟时钟回放：同一份事件脚本，两种保留窗口，输出变更日志与对比指标。

运行：python3 -m endpoint_publisher.replay
效果：打印完整报告，并把同一份内容写入仓库根目录 REPORT.md。
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from .publisher import (
    ADD,
    NOTE,
    REMOVE,
    ST_RETAINED,
    TO_CONFIRMED,
    TO_RETAINED,
    Config,
    EndpointPublisher,
    VirtualClock,
)

END_T = 32  # 回放结束时刻（虚拟秒）
SHORT, LONG = 5, 20  # 两种保留窗口（秒）
MIN_INSTANCES = 2
REPORT_TTL = 10

# 事件脚本：t -> 按顺序应用的事件
#   ("probe",  本地端点, 是否健康)
#   ("report", 远端域, 报告时间戳, {端点: 是否健康})
EVENTS = {
    0: [("probe", "l1", True), ("probe", "l2", True)],
    1: [("report", "B", 1, {"b1": True, "b2": True}), ("report", "D", 1, {"d1": True})],
    6: [("report", "B", 6, {"b1": True, "b2": True})],
    8: [("report", "B", 8, {"b1": True})],  # b2 从 B 拓扑中移除
    9: [("report", "B", 6, {"b1": True, "b2": True})],  # 现象①：乱序——ts=6 旧报告迟到
    10: [("probe", "l1", False), ("probe", "l2", False)],  # 现象②：同域集体重启
    14: [("report", "B", 14, {"b1": True})],
    20: [("report", "D", 20, {"d1": True})],  # 现象③：旧端点 d1 重新出现
    24: [("report", "B", 24, {"b1": True})],
    26: [("probe", "l1", True), ("probe", "l2", True)],  # 集体重启完成
    30: [("report", "B", 30, {"b1": True}), ("report", "D", 30, {"d1": True})],
}

SCENARIO_LINES = [
    "| t | 事件 | 对应现象 |",
    "|---|------|----------|",
    "| 0 | 本地探针：l1、l2 健康 | 初始：本地充足，无需补位 |",
    "| 1 | B 报告 ts=1 {b1,b2 健康}；D 报告 ts=1 {d1 健康} | 远端候选就绪（不发布） |",
    "| 6 | B 报告 ts=6 刷新 | — |",
    "| 8 | B 报告 ts=8 {b1}：b2 从拓扑移除 | — |",
    "| 9 | B 的 ts=6 旧报告迟到 | ① 乱序：应被拒绝，否则 b2 复活 |",
    "| 10 | 探针：l1、l2 同时异常 | ② 同域集体重启：触发远端补位 |",
    "| 11 | D 报告过期（最后到达 t=1，TTL 10s） | d1 转入过期保留 |",
    "| 14 | B 报告 ts=14 刷新 | — |",
    "| 16 | （仅保留 5s 运行）d1 保留届满 | 过期条目被移除 |",
    "| 20 | D 报告 ts=20 {d1 健康} | ③ 旧端点 d1 重新出现 |",
    "| 24 | B 报告 ts=24 刷新 | — |",
    "| 26 | 探针：l1、l2 同时恢复健康 | ② 重启完成：补位撤回 |",
    "| 30 | B、D 报告刷新 | 恢复稳态 |",
]


@dataclass
class RunResult:
    retention: int
    pub: EndpointPublisher
    snapshots: dict[int, tuple]  # t -> 该拍结束时的客户端视图
    metrics: dict


def run_scenario(retention: int) -> RunResult:
    """用固定虚拟时钟逐拍回放事件脚本。"""
    clock = VirtualClock()
    pub = EndpointPublisher(
        Config(min_instances=MIN_INSTANCES, report_ttl=REPORT_TTL, retention_window=retention),
        clock,
    )
    snapshots = {}
    for t in range(END_T + 1):
        clock.set(t)
        for ev in EVENTS.get(t, []):
            if ev[0] == "probe":
                pub.local_probe(ev[1], ev[2])
            else:
                pub.remote_report(ev[1], ev[2], ev[3])
        pub.expire_check()  # 事件之后评估过期/保留到期
        snapshots[t] = pub.view()
    return RunResult(retention, pub, snapshots, analyze(pub, snapshots))


def analyze(pub: EndpointPublisher, snapshots: dict[int, tuple]) -> dict:
    cfg = pub.cfg
    changes = pub.changes

    # 过期滞留段：转保留 → 下一次移除/转确认
    spans, open_spans = [], {}
    for ch in changes:
        if ch.action == TO_RETAINED:
            open_spans[ch.endpoint] = ch.t
        elif ch.action in (REMOVE, TO_CONFIRMED) and ch.endpoint in open_spans:
            spans.append(
                {
                    "key": ch.endpoint,
                    "from": open_spans.pop(ch.endpoint),
                    "to": ch.t,
                    "ended_by": ch.action,
                }
            )

    retained_ticks = sum(1 for vs in snapshots.values() for v in vs if v.state == ST_RETAINED)
    below_total = sum(1 for vs in snapshots.values() if len(vs) < cfg.min_instances)
    below_confirmed = sum(
        1
        for vs in snapshots.values()
        if sum(1 for v in vs if v.state != ST_RETAINED) < cfg.min_instances
    )

    # 会员空窗：每个出现过的端点，在首次~最后出现之间缺席的拍数
    gaps = {}
    keys = sorted({v.key for vs in snapshots.values() for v in vs})
    for k in keys:
        present = [t for t, vs in snapshots.items() if any(v.key == k for v in vs)]
        gaps[k] = (max(present) - min(present) + 1) - len(present)

    return {
        "retained_spans": spans,
        "retained_ticks": retained_ticks,  # 过期条目滞留总量（端点·秒）
        "below_total": below_total,  # 列表条目数低于目标的时长
        "below_confirmed": below_confirmed,  # 确认健康条目低于目标的时长
        "gaps": gaps,
        "d1_changes": sum(1 for c in changes if c.endpoint == "D/d1"),
        "n_changes": sum(1 for c in changes if c.action != NOTE),
        "n_notes": sum(1 for c in changes if c.action == NOTE),
        "rejections": [c for c in changes if "拒绝" in c.reason],
        "adds": [c for c in changes if c.action == ADD],
    }


# ---------- 报告渲染 ----------


def render_change_log(pub: EndpointPublisher) -> str:
    lines = ["| t | 端点 | 动作 | 原因 | 变更后列表 |", "|---|------|------|------|-----------|"]
    for c in pub.changes:
        resulting = "、".join(c.resulting) if c.resulting else "（空）"
        lines.append(f"| {c.t} | {c.endpoint} | {c.action} | {c.reason} | {resulting} |")
    return "\n".join(lines)


def render_timeline(snapshots: dict[int, tuple]) -> str:
    keys = sorted(
        {v.key for vs in snapshots.values() for v in vs},
        key=lambda k: (0 if k.startswith("local/") else 1, k),
    )
    t_max = max(snapshots)
    tens = "".join(str(t // 10) if t % 10 == 0 else " " for t in range(t_max + 1))
    ones = "".join(str(t % 10) for t in range(t_max + 1))
    lines = ["```", "          " + tens, "          " + ones]
    for k in keys:
        row = []
        for t in range(t_max + 1):
            v = next((v for v in snapshots[t] if v.key == k), None)
            row.append("·" if v is None else ("◌" if v.state == ST_RETAINED else "●"))
        lines.append(f"{k:<10}{''.join(row)}")
    lines.append("```")
    lines.append("● 在列表（本地健康/已确认补位）　◌ 在列表（过期保留）　· 不在列表")
    return "\n".join(lines)


def _span_desc(spans: list[dict]) -> str:
    if not spans:
        return "无"
    parts = []
    for s in spans:
        how = "随后被移除" if s["ended_by"] == REMOVE else "随后被新报告重新确认，未离列表"
        parts.append(f"{s['key']} 多留 {s['to'] - s['from']}s（t={s['from']}→{s['to']}，{how}）")
    return "；".join(parts)


def render_report(short: RunResult, long: RunResult) -> str:
    ms, ml = short.metrics, long.metrics
    out = []
    out.append("# 端点发布器仿真报告")
    out.append("")
    out.append("## 配置与模型")
    out.append("")
    out.append(f"- 目标规模 min_instances = {MIN_INSTANCES}：同域健康实例不足时，仅**已确认健康**的远端实例可补位")
    out.append(f"- 报告新鲜度 report_ttl = {REPORT_TTL}s：远端域超过此时长没有新报告即判定过期")
    out.append(f"- 保留窗口 retention_window ∈ {{{SHORT}s, {LONG}s}}：过期条目在列表中多留的时长（本报告的对比变量）")
    out.append("- 固定虚拟时钟：步长 1s，每拍先应用到达的事件、再评估过期与保留到期；全程无真实时间，回放可逐拍复现")
    out.append("- 乱序防护：远端报告按 report_ts 应用，ts 不增的旧报告直接拒绝")
    out.append("- 客户端只看到合并后的只读列表；条目状态 ∈ {本地, 远端补位, 过期保留}")
    out.append("")
    out.append("## 场景脚本（两次运行输入完全相同）")
    out.append("")
    out.extend(SCENARIO_LINES)
    out.append("")
    for res, label in ((short, f"运行 A：保留窗口 {SHORT}s"), (long, f"运行 B：保留窗口 {LONG}s")):
        out.append(f"## {label}")
        out.append("")
        out.append("### 列表变更日志（每次变化的原因）")
        out.append("")
        out.append(render_change_log(res.pub))
        out.append("")
        out.append("### 端点在列表中的时间线")
        out.append("")
        out.append(render_timeline(res.snapshots))
        out.append("")
    out.append(f"## 两种保留期对比（{SHORT}s vs {LONG}s）")
    out.append("")
    out.append(f"| 指标 | 保留 {SHORT}s | 保留 {LONG}s |")
    out.append("|------|-----------|------------|")
    out.append(f"| 过期端点在列表多留的时长 | {_span_desc(ms['retained_spans'])} | {_span_desc(ml['retained_spans'])} |")
    out.append(f"| 过期保留条目总量（端点·秒） | {ms['retained_ticks']} | {ml['retained_ticks']} |")
    out.append(f"| 列表条目数低于目标（{MIN_INSTANCES}）的时长 | {ms['below_total']}s | {ml['below_total']}s |")
    out.append(f"| 确认健康条目低于目标的时长 | {ms['below_confirmed']}s | {ml['below_confirmed']}s |")
    out.append(f"| d1 会员空窗（曾发布后缺席） | {ms['gaps'].get('D/d1', 0)}s | {ml['gaps'].get('D/d1', 0)}s |")
    out.append(f"| d1 相关列表变更次数 | {ms['d1_changes']} | {ml['d1_changes']} |")
    out.append(f"| 全部列表变更次数（不含备注） | {ms['n_changes']} | {ml['n_changes']} |")
    out.append(f"| 乱序旧报告 | 均被拒绝：{len(ms['rejections'])} 次 | 均被拒绝：{len(ml['rejections'])} 次 |")
    out.append("")
    out.append("### 补位是否及时")
    out.append("")
    out.append("- t=10 本地集体宕机：两种配置都在**同一拍**用已确认健康的 b1、d1 补齐两个名额。")
    out.append("- t=20 d1 重新确认健康：保留 5s 运行中 d1 已于 t=16 被移除，报告到达**同拍**重新补位；"
               "保留 20s 运行中 d1 从未离开列表，**同拍**由保留转为确认。")
    out.append(f"- 保留 {SHORT}s 运行在 t=16→20 有 {ms['below_total']}s 列表只剩 1 个条目："
               "这不是补位延迟，而是**没有合格候选可补**——d1 已过期、不允许拿过期实例凑数，"
               "只能等 D 的下一份报告。")
    out.append("")
    out.append("### 结论")
    out.append("")
    out.append(f"1. 保留窗口决定过期端点在列表里多留多久：{SHORT}s 窗口让 d1 多留 5s，{LONG}s 窗口让它多留 9s"
               "（随后被新报告重新确认，实际从未离开列表）。")
    out.append(f"2. 长保留期的收益是列表稳定：报告中断期间列表不掉条目（低于目标时长 {ml['below_total']}s vs "
               f"{ms['below_total']}s）、d1 无会员空窗、变更次数更少；代价是过期端点暴露更久"
               f"（{ml['retained_ticks']} vs {ms['retained_ticks']} 端点·秒），客户端可能被路由到已下线的实例。")
    out.append(f"3. 保留窗口不影响确认健康数：两种配置下确认条目不足时长同为 {ms['below_confirmed']}s——"
               "保留条目只是'留在列表里'，从不被当作合格的补位来源。")
    out.append("4. 远端健康节点的补位在两种配置下都及时（触发事件同拍完成）；"
               "是否出现服务空窗取决于有没有已确认健康的候选，而不是保留窗口的长短。")
    out.append("5. 乱序旧报告（t=9，ts=6 ≤ 已应用 ts=8）被按时间戳拒绝，避免了已下线的 b2 复活并在 t=10 被错误补位。")
    out.append("")
    return "\n".join(out)


def main() -> None:
    short = run_scenario(SHORT)
    long = run_scenario(LONG)
    report = render_report(short, long)
    print(report)
    out_path = Path(__file__).resolve().parent.parent / "REPORT.md"
    out_path.write_text(report + "\n", encoding="utf-8")
    print(f"\n（报告已写入 {out_path}）")


if __name__ == "__main__":
    main()
