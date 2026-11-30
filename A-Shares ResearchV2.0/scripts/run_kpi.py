"""质量 KPI 持续统计（P0-3）

把数据质量的双重度量拆开汇报（口径固化）：
  - 数据真实性 → 幻觉率（hallucination_validator 的 data_verification，随报告落库）
  - 格式完整性 → quality_gate 评分（从 full_report_md 现场重算，不落库）

用法：
    python scripts/run_kpi.py                 # 默认统计最近 200 条分析记录
    python scripts/run_kpi.py --limit 500

输出：reports/kpi/kpi_YYYYMMDD_HHMMSS.md
"""

import sys
import json
import argparse
from pathlib import Path
from collections import defaultdict
from datetime import datetime

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

PROJECT_ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import logging
logging.basicConfig(level=logging.WARNING, format="[%(name)s] %(message)s")

from db import get_recent_analysis_records, get_all_backtest_outcomes
from harness.quality_gate import score_report

DIM_LABELS = {"tech": "技术面", "fund": "基本面", "capital": "资金面",
              "industry": "行业面", "risk": "风险面", "valuation": "估值面"}


def collect_kpi(records: list) -> dict:
    """从分析记录中聚合 KPI 指标"""
    hallucination = defaultdict(lambda: {"rate_sum": 0.0, "rate_n": 0, "fail": 0, "n": 0})
    quality_scores = []
    versions = defaultdict(int)
    by_date = defaultdict(lambda: {"quality": [], "hall_rate": [], "n": 0})

    for rec in records:
        reports = rec.get("reports") or {}
        date = str(rec.get("analyzed_at", ""))[:10]
        quality_scores.append(score_report(rec.get("full_report_md") or rec.get("context_text") or ""))
        by_date[date]["quality"].append(quality_scores[-1])
        by_date[date]["n"] += 1

        for dim, r in reports.items():
            if not isinstance(r, dict):
                continue
            dv = r.get("data_verification")
            if isinstance(dv, dict) and dv.get("hallucination_rate") is not None:
                rate = float(dv["hallucination_rate"])
                h = hallucination[dim]
                h["rate_sum"] += rate
                h["rate_n"] += 1
                h["n"] += 1
                if not dv.get("passed", True):
                    h["fail"] += 1
                by_date[date]["hall_rate"].append(rate)

            pv = r.get("prompt_version")
            if pv:
                versions[f"{dim}@{pv}"] += 1

    return {
        "hallucination": hallucination,
        "quality_scores": quality_scores,
        "versions": dict(versions),
        "by_date": by_date,
    }


def build_kpi_report(records: list, outcomes: list) -> str:
    kpi = collect_kpi(records)
    lines = [
        "# 质量 KPI 报告",
        "",
        f"- **报告时间**：{datetime.now().strftime('%Y-%m-%d %H:%M')}",
        f"- **分析记录**：最近 {len(records)} 条",
        f"- **口径说明**：`数据真实性`看幻觉率（越低越好）；`格式完整性`看 quality_gate 分（两者分开统计，不合并总分）",
        "",
    ]

    # ── 幻觉率（数据真实性）──
    lines += ["## 幻觉率（数据真实性，核心 KPI）", "",
              "| 维度 | 样本数 | 平均幻觉率 | 超阈值次数 | 通过率 |", "|------|------|------|------|------|"]
    total_rate, total_n, total_fail = 0.0, 0, 0
    for dim in ["tech", "fund", "capital", "industry", "risk", "valuation"]:
        h = kpi["hallucination"].get(dim)
        if not h or h["rate_n"] == 0:
            continue
        avg = h["rate_sum"] / h["rate_n"]
        total_rate += h["rate_sum"]
        total_n += h["rate_n"]
        total_fail += h["fail"]
        pass_rate = 1 - h["fail"] / h["n"]
        lines.append(f"| {DIM_LABELS.get(dim, dim)}({dim}) | {h['n']} | {avg:.1%} | {h['fail']} | {pass_rate:.0%} |")
    if total_n:
        lines.append(f"| **合计** | {total_n} | **{total_rate/total_n:.1%}** | {total_fail} | {1 - total_fail/total_n:.0%} |")
        lines.append("")
        lines.append("> 幻觉率是 prompt 迭代的核心回归指标：版本升级后此表应持平或下降。")
    else:
        lines.append("| （暂无含 data_verification 的记录，需新分析落库后生成） | | | | |")

    # ── 格式完整性（quality_gate）──
    if kpi["quality_scores"]:
        avg_q = sum(kpi["quality_scores"]) / len(kpi["quality_scores"])
        lines += ["", "## 格式完整性（quality_gate 评分）", "",
                  f"- 平均质量分: **{avg_q:.0f}/100**（阈值 60；此分只衡量长度/结构/关键词，与数据真实性无关）"]

    # ── prompt 版本分布（A/B 归因素材）──
    if kpi["versions"]:
        lines += ["", "## Prompt 版本分布", ""]
        for v, n in sorted(kpi["versions"].items()):
            lines.append(f"- {v}: {n} 份子报告")

    # ── 按日趋势 ──
    dates = sorted(kpi["by_date"])
    if len(dates) >= 2:
        lines += ["", "## 按日趋势", "",
                  "| 日期 | 记录数 | 平均质量分 | 平均幻觉率 |", "|------|------|------|------|"]
        for d in dates[-15:]:
            e = kpi["by_date"][d]
            q = sum(e["quality"]) / len(e["quality"]) if e["quality"] else 0
            hr = (f"{sum(e['hall_rate'])/len(e['hall_rate']):.1%}" if e["hall_rate"] else "—")
            lines.append(f"| {d} | {e['n']} | {q:.0f} | {hr} |")

    # ── 方向准确率（回测闭环产出）──
    if outcomes:
        correct = sum(1 for o in outcomes if o.get("is_correct"))
        lines += ["", "## 方向准确率（全部已回测样本）", "",
                  f"- 样本 {len(outcomes)} 条，方向胜率 **{correct / len(outcomes):.0%}**",
                  "- 明细见 `scripts/run_backtest.py` 与 `scripts/run_calibration.py` 的报告"]

    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description="质量 KPI 统计")
    parser.add_argument("--limit", type=int, default=200, help="统计最近 N 条分析记录")
    args = parser.parse_args()

    records = get_recent_analysis_records(args.limit)
    outcomes = get_all_backtest_outcomes()
    report = build_kpi_report(records, outcomes)

    out_dir = PROJECT_ROOT / "reports" / "kpi"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"kpi_{datetime.now().strftime('%Y%m%d_%H%M%S')}.md"
    out_path.write_text(report, encoding="utf-8")
    print(f"[KPI] 报告已生成: {out_path}")

    # 控制台速览
    kpi = collect_kpi(records)
    total_n = sum(h["rate_n"] for h in kpi["hallucination"].values())
    if total_n:
        total_rate = sum(h["rate_sum"] for h in kpi["hallucination"].values()) / total_n
        print(f"[KPI] 平均幻觉率: {total_rate:.1%} | 样本 {total_n}")
    if kpi["quality_scores"]:
        print(f"[KPI] 平均质量分: {sum(kpi['quality_scores'])/len(kpi['quality_scores']):.0f}/100")


if __name__ == "__main__":
    main()
