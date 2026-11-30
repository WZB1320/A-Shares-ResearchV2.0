"""Confidence 校准曲线（P0-2）

自报置信度 vs 实际命中率：检验"75 分的 confidence 是不是真的 75% 准"。

用法：
    python scripts/run_calibration.py                 # 全量
    python scripts/run_calibration.py --horizons 20   # 指定展望期
    python scripts/run_calibration.py --stocks 600519

输出：reports/backtest/calibration_YYYYMMDD_HHMMSS.md
说明：10分位粒度分桶；每桶样本 <10 标注"样本不足"，全量样本 <30 时只出方向性结论。
"""

import sys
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

from db import get_all_backtest_outcomes

MIN_BUCKET_SAMPLES = 10   # 单桶样本低于此数 → 标注"样本不足"
MIN_TOTAL_SAMPLES = 30    # 全量样本低于此数 → 只出方向性结论


def build_calibration_report(outcomes: list, forecast_days=None) -> str:
    # 过滤有 confidence 的样本
    samples = [
        o for o in outcomes
        if (o.get("predicted_confidence") or 0) > 0
        and (forecast_days is None or o.get("forecast_days") == forecast_days)
    ]
    lines = [
        "# Confidence 校准报告",
        "",
        f"- **报告时间**：{datetime.now().strftime('%Y-%m-%d %H:%M')}",
        f"- **展望期**：{forecast_days if forecast_days else '全部'}",
        f"- **有效样本**：{len(samples)} 条（含 confidence 的已回测记录）",
        "",
    ]

    if len(samples) < MIN_TOTAL_SAMPLES:
        lines.append(
            f"> ⚠ 总样本 {len(samples)} < {MIN_TOTAL_SAMPLES}，以下结果仅为**方向性参考**，"
            "不用于调参或修正策略。请继续积累回测样本后重新评估。"
        )
        lines.append("")

    # ── 10 分位分桶校准 ──
    buckets = defaultdict(lambda: {"correct": 0, "total": 0, "rets": []})
    for o in samples:
        conf = int(o["predicted_confidence"])
        bucket = (conf // 10) * 10
        b = buckets[bucket]
        b["total"] += 1
        b["correct"] += int(o.get("is_correct") or 0)
        if o.get("return_pct") is not None:
            b["rets"].append(o["return_pct"])

    lines += ["## 校准曲线（10 分位分桶）", "",
              "| 置信度区间 | 样本数 | 实际命中率 | 声称水平(桶中点) | 偏差 | 校准评价 |",
              "|------|------|------|------|------|------|"]
    for bucket in sorted(buckets):
        s = buckets[bucket]
        actual = s["correct"] / s["total"] if s["total"] else 0
        claimed = (bucket + 5) / 100
        delta = actual - claimed
        note = ""
        if s["total"] < MIN_BUCKET_SAMPLES:
            note = "（样本不足）"
        if note:
            calib = note
        elif abs(delta) <= 0.10:
            calib = "✅ 良好"
        elif delta < 0:
            calib = "⚠ 系统性高估"
        else:
            calib = "⚠ 系统性低估"
        lines.append(
            f"| {bucket}-{bucket + 10} | {s['total']}{note} | {actual:.0%} | "
            f"{claimed:.0%} | {delta:+.0%} | {calib} |"
        )

    # ── 系统性偏差总结 ──
    total = sum(s["total"] for s in buckets.values())
    if total >= MIN_TOTAL_SAMPLES:
        weighted_actual = sum(
            (s["correct"] / s["total"]) * s["total"] for s in buckets.values() if s["total"]
        ) / total
        weighted_claimed = sum(
            ((b + 5) / 100) * s["total"] for b, s in buckets.items()
        ) / total
        bias = weighted_actual - weighted_claimed
        lines += ["", "## 总体偏差", ""]
        verdict = "校准良好" if abs(bias) <= 0.10 else (
            "系统性高估——建议下调 confidence（公式化校准系数可收紧）"
            if bias < 0 else "系统性低估——confidence 保守，可适当放宽"
        )
        lines.append(f"- 加权实际命中率: {weighted_actual:.0%} vs 加权声称水平: {weighted_claimed:.0%}")
        lines.append(f"- 总体偏差: {bias:+.0%} → **{verdict}**")
    else:
        lines += ["", "## 总体偏差", "", f"- 样本 {total} < {MIN_TOTAL_SAMPLES}，暂不计算总体偏差结论。"]

    # ── 按展望期分组的校准 ──
    by_h = defaultdict(lambda: {"correct": 0, "total": 0})
    for o in samples:
        h = o.get("forecast_days") or 60
        s = by_h[h]
        s["total"] += 1
        s["correct"] += int(o.get("is_correct") or 0)
    if len(by_h) > 1:
        lines += ["", "## 按展望期分组", "",
                  "| 展望期 | 样本数 | 命中率 |", "|------|------|------|"]
        for h in sorted(by_h):
            s = by_h[h]
            lines.append(f"| {h}日 | {s['total']} | {s['correct'] / s['total']:.0%} |")

    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description="Confidence 校准曲线")
    parser.add_argument("--horizons", type=int, default=None, help="指定展望期（单值）")
    parser.add_argument("--stocks", type=str, default=None, help="限定股票，逗号分隔")
    args = parser.parse_args()

    outcomes = get_all_backtest_outcomes(forecast_days=args.horizons)
    if args.stocks:
        stocks = {s.strip() for s in args.stocks.split(",")}
        outcomes = [o for o in outcomes if o.get("stock_code") in stocks]

    report = build_calibration_report(outcomes, args.horizons)

    out_dir = PROJECT_ROOT / "reports" / "backtest"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"calibration_{datetime.now().strftime('%Y%m%d_%H%M%S')}.md"
    out_path.write_text(report, encoding="utf-8")
    print(f"[校准] 报告已生成: {out_path}")


if __name__ == "__main__":
    main()
