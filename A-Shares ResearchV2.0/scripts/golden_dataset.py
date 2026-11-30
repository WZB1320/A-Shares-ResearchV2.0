"""Golden Dataset 回归测试基准（P0-1）

固定股票池 + 固定日期的数据快照，作为 Prompt/Skill 迭代的回归测试基准。

用法：
    python scripts/golden_dataset.py capture --stocks 600519,300750   # 抓取并落盘快照
    python scripts/golden_dataset.py run --snapshot data/golden/600519_20261130.json
    python scripts/golden_dataset.py compare --a reports/golden/A.json --b reports/golden/B.json

说明：
  - capture 需要真实数据源（DataConnector）可访问；run 需要配置 LLM。
  - 快照是纯静态数据：run 用 SnapshotConnector 回放，同一快照 + temperature=0
    连续两次运行的报告 diff 应仅含时间戳类字段，否则说明 prompt/skill 引入了不稳定性。
"""

import sys
import json
import argparse
from pathlib import Path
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

GOLDEN_DIR = PROJECT_ROOT / "data" / "golden"
GOLDEN_REPORT_DIR = PROJECT_ROOT / "reports" / "golden"

# 默认回归股票池：覆盖消费/科技/周期三个组别
DEFAULT_STOCKS = ["600519", "300750", "601086"]

# 快照需要持久化的数据块（与 DataConnector.fetch_all 的键对齐）
SNAPSHOT_KEYS = [
    "stock_code", "basic_info", "capital_data", "fundamental_data",
    "tech_data", "valuation_data", "financial_data",
]


def _now_tag() -> str:
    return datetime.now().strftime("%Y%m%d")


def _key_filled(key: str, value) -> int:
    """单数据块"填充度"评分，用于跨重试合并（同一维度取更完整的一次结果）"""
    if value is None:
        return 0
    if key == "tech_data":
        return min(len(value), 200) if isinstance(value, list) else 0
    if key == "fundamental_data":
        finance = value.get("finance") if isinstance(value, dict) else None
        return min(len(finance), 100) if isinstance(finance, list) else 0
    if key == "valuation_data":
        return 1 if isinstance(value, dict) and value.get("price") else 0
    if key == "basic_info":
        return 1 if isinstance(value, dict) and value.get("行业") else 0
    if key == "capital_data":
        return 1 if isinstance(value, dict) and (value.get("north") or value.get("margin")) else 0
    # 其余 dict：非空即 1
    return 1 if isinstance(value, dict) and any(v is not None for v in value.values()) else 0


def _load_existing_snapshot(code: str) -> dict:
    """加载该股票磁盘上最新的快照作为合并基线（akshare 限频下多次运行结果可累积）"""
    candidates = sorted(GOLDEN_DIR.glob(f"{code}_*.json"))
    if not candidates:
        return {}
    try:
        return json.loads(candidates[-1].read_text(encoding="utf-8"))
    except Exception:
        return {}


def _repair_snapshot(snap: dict) -> dict:
    """跨块修补：行业字段分裂修复。

    跨运行合并按数据块取最优，可能出现 fundamental_data.basic_info.行业 为空
    而顶层 basic_info.行业 完整的情况；估值 Skill 的行业分类读的是块内字段，
    空行业会导致行业自适应阈值退化为 default，故保存前用顶层字段修补。
    """
    top = snap.get("basic_info") or {}
    fund = snap.get("fundamental_data")
    if isinstance(top, dict) and top.get("行业") and isinstance(fund, dict):
        bi = fund.get("basic_info")
        if isinstance(bi, dict) and not bi.get("行业"):
            bi["行业"] = top["行业"]
            bi.pop("_no_data", None)
            fund["basic_info"] = bi
    return snap


def cmd_capture(stocks: list, attempts: int = 3) -> None:
    from layers.connectors import DataConnector
    import time

    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    for code in stocks:
        print(f"[Golden] 抓取 {code} ...")
        # 以磁盘已有快照为基线合并：限频接口缺失的维度可由历史运行补齐
        best = _load_existing_snapshot(code)
        best = {k: best.get(k) for k in SNAPSHOT_KEYS}
        best_score = -1
        for attempt in range(1, attempts + 1):
            try:
                connector = DataConnector(code)
                all_data = connector.fetch_all()
            except Exception as e:
                print(f"[Golden] ⚠ {code} 第{attempt}次抓取失败: {e}")
                time.sleep(15)
                continue

            snapshot = {k: all_data.get(k) for k in SNAPSHOT_KEYS}
            # 跨重试/跨运行合并：每个数据块保留最完整的一次（akshare 各接口间歇性失败）
            for k in SNAPSHOT_KEYS:
                if _key_filled(k, snapshot.get(k)) > _key_filled(k, best.get(k)):
                    best[k] = snapshot.get(k)
            best_score = sum(_key_filled(k, best.get(k)) > 0 for k in
                             ("tech_data", "fundamental_data", "valuation_data", "basic_info"))
            if best_score >= 4:
                break
            print(f"[Golden] ⚠ {code} 第{attempt}次抓取部分维度缺失(核心维度 {best_score}/4)，重试...")
            time.sleep(15)

        if best_score < 0:
            print(f"[Golden] ❌ {code} 全部重试失败")
            continue

        best = _repair_snapshot(best)
        best["_meta"] = {
            "captured_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "source": "akshare",
            "quality": f"核心维度 {best_score}/4（capital_data 仅本地API提供，快照中可为空）",
            "purpose": "golden regression baseline",
        }
        path = GOLDEN_DIR / f"{code}_{_now_tag()}.json"
        path.write_text(json.dumps(best, ensure_ascii=False, default=str), encoding="utf-8")
        print(f"[Golden] ✅ 快照已保存: {path} | 核心维度 {best_score}/4")


class SnapshotConnector:
    """从 Golden 快照回放数据的连接器（接口对齐 DataConnector 的 fetch_* 方法族）"""

    def __init__(self, snapshot: dict):
        self._snapshot = snapshot
        self._original_code = snapshot.get("stock_code", "unknown")
        self.stock_code = self._original_code

    def fetch_basic_info(self):
        return self._snapshot.get("basic_info")

    def fetch_capital_data(self):
        return self._snapshot.get("capital_data")

    def fetch_fundamental_data(self):
        return self._snapshot.get("fundamental_data")

    def fetch_tech_data(self):
        tech = self._snapshot.get("tech_data")
        return tech  # 快照中已是 records 列表，与 fetch_all 的输出形态一致

    def fetch_valuation_data(self):
        return self._snapshot.get("valuation_data")

    def fetch_financial_data(self):
        return self._snapshot.get("financial_data")

    def fetch_all(self):
        return {k: self._snapshot.get(k) for k in SNAPSHOT_KEYS}

    def clear_cache(self):
        pass

    def get_data(self, data_type):
        return self._snapshot.get(data_type)

    def get_available_sources(self):
        return ["golden_snapshot"]

    def get_primary_source(self):
        return "golden_snapshot"


def _normalize_code(code: str) -> str:
    """sh600519/600519.SH → 600519，保证输出文件名与 compare 参数一致"""
    code = str(code).strip().upper().replace(".SH", "").replace(".SZ", "")
    if code.startswith(("SH", "SZ")):
        code = code[2:]
    return code


def cmd_run(snapshot_path: Path, tag: str = "") -> None:
    if not snapshot_path.exists():
        print(f"[Golden] ❌ 快照不存在: {snapshot_path}")
        return
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    raw_code = snapshot.get("stock_code", "unknown")
    code = _normalize_code(raw_code)
    print(f"[Golden] 使用快照回放分析: {code} | 快照时间: {(snapshot.get('_meta') or {}).get('captured_at')}")

    from layers.agents.chief_agent import ChiefAgent

    connector = SnapshotConnector(snapshot)
    connector.stock_code = code  # 分析与落盘统一使用 6 位代码口径
    agent = ChiefAgent(data_connector=connector)
    result = agent.analyze(code)

    GOLDEN_REPORT_DIR.mkdir(parents=True, exist_ok=True)
    tag = tag or datetime.now().strftime("%Y%m%d_%H%M%S")
    out_json = GOLDEN_REPORT_DIR / f"{code}_run_{tag}.json"
    out_md = GOLDEN_REPORT_DIR / f"{code}_run_{tag}.md"

    summary = {
        "stock_code": code,
        "snapshot": str(snapshot_path),
        "run_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "overall_score": result.get("overall_score"),
        "overall_grade": result.get("overall_grade"),
        "overall_confidence": result.get("overall_confidence"),
        "prompt_versions": {
            dim: (r or {}).get("prompt_version")
            for dim, r in (result.get("reports") or {}).items()
        },
        "reports": {
            dim: {
                "score": (r or {}).get("overall_score"),
                "grade": (r or {}).get("grade"),
                "confidence": (r or {}).get("confidence"),
                "invalidation_condition": (r or {}).get("invalidation_condition", ""),
            }
            for dim, r in (result.get("reports") or {}).items()
        },
    }
    out_json.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    out_md.write_text(str(result.get("final_report", "")), encoding="utf-8")
    print(f"[Golden] ✅ 报告已保存: {out_json}")
    print(f"[Golden] 综合: {result.get('overall_score')}/100 {result.get('overall_grade')}")


def cmd_compare(path_a: Path, path_b: Path) -> None:
    if not path_a.exists() or not path_b.exists():
        print("[Golden] ❌ 待比较的报告文件不存在")
        return
    a = json.loads(path_a.read_text(encoding="utf-8"))
    b = json.loads(path_b.read_text(encoding="utf-8"))

    print(f"[Golden] 对比: {path_a.name} vs {path_b.name}")
    # 回归判定分级：LLM 在 temperature=0 下仍有小幅服务端抖动（±2分/相邻档）
    # - 可接受抖动：分数差 ≤5 且评级差 ≤1 档
    # - 回归异常：综合分差 ≥5 或评级跨 ≥2 档（需排查 prompt/skill 改动影响）
    grade_steps = ["强烈看多", "看多", "中性偏多", "中性", "中性偏空", "看空", "强烈看空"]

    def _grade_step(grade: str) -> int:
        try:
            return grade_steps.index(grade)
        except ValueError:
            return 3  # 未知档按中性算

    anomalies, jitters = [], []
    va, vb = a.get("overall_score"), b.get("overall_score")
    ga, gb = a.get("overall_grade"), b.get("overall_grade")
    if va != vb:
        item = ("overall_score", va, vb)
        if abs((vb or 0) - (va or 0)) >= 5 or abs(_grade_step(gb) - _grade_step(ga)) >= 2:
            anomalies.append(item)
        else:
            jitters.append(item + (ga, gb))
    if ga != gb:
        if abs(_grade_step(gb) - _grade_step(ga)) >= 2:
            anomalies.append(("overall_grade", ga, gb))
        else:
            jitters.append(("overall_grade", ga, gb))

    for dim, ra in (a.get("reports") or {}).items():
        rb = (b.get("reports") or {}).get(dim, {})
        sa, sb = ra.get("score"), rb.get("score")
        gda, gdb = ra.get("grade"), rb.get("grade")
        if sa != sb:
            item = (f"{dim}.score", sa, sb)
            (anomalies if abs((sb or 0) - (sa or 0)) >= 5 else jitters).append(item)
        if gda != gdb:
            item = (f"{dim}.grade", gda, gdb)
            (anomalies if abs(_grade_step(gdb) - _grade_step(gda)) >= 2 else jitters).append(item)
        if ra.get("confidence") != rb.get("confidence"):
            jitters.append((f"{dim}.confidence", ra.get("confidence"), rb.get("confidence")))

    if jitters:
        print(f"[Golden] 〰 可接受抖动 {len(jitters)} 处（≤5分或相邻档，LLM 固有）:")
        for name, va, vb, *rest in jitters:
            extra = f"（{rest[0]}→{rest[1]}）" if rest else ""
            print(f"  {name}: {va} → {vb}{extra}")
    if anomalies:
        print(f"[Golden] ⚠ 回归异常 {len(anomalies)} 处（≥5分或跨≥2档，需排查）:")
        for name, va, vb in anomalies:
            print(f"  {name}: {va} → {vb}")
    if not jitters and not anomalies:
        print("[Golden] ✅ 无差异，回归通过")


def main():
    parser = argparse.ArgumentParser(description="Golden Dataset 回归基准")
    sub = parser.add_subparsers(dest="command", required=True)

    p_cap = sub.add_parser("capture", help="抓取数据快照落盘")
    p_cap.add_argument("--stocks", type=str, default=",".join(DEFAULT_STOCKS))

    p_run = sub.add_parser("run", help="用快照回放跑一次完整分析")
    p_run.add_argument("--snapshot", type=str, required=True)
    p_run.add_argument("--tag", type=str, default="")

    p_cmp = sub.add_parser("compare", help="对比两次运行结果")
    p_cmp.add_argument("--a", type=str, required=True)
    p_cmp.add_argument("--b", type=str, required=True)

    args = parser.parse_args()
    if args.command == "capture":
        cmd_capture([s.strip() for s in args.stocks.split(",")])
    elif args.command == "run":
        cmd_run(PROJECT_ROOT / args.snapshot, args.tag)
    elif args.command == "compare":
        cmd_compare(PROJECT_ROOT / args.a, PROJECT_ROOT / args.b)


if __name__ == "__main__":
    main()
