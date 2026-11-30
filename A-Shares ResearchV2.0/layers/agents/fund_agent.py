import sys
import logging
from pathlib import Path
from typing import Dict, Optional

logger = logging.getLogger("FundAgent")

from config.llm_config import get_llm_client, get_model_id, DEFAULT_MODEL
from layers.connectors import DataConnector
from layers.skills.fund_skill import FundSkill, fund_skill
from layers.agents.base_agent import BaseAnalysisAgent, QUANT_ANCHOR_RULE

MAX_TOKENS = 2000


class FundAgent(BaseAnalysisAgent):
    """机构级基本面分析 Agent"""

    dimension = "fund"
    MAX_TOKENS = 2000
    PROMPT_VERSION = "1.1.1"  # 1.1.1: JSON示例中加入invalidation_condition字段

    def __init__(self, model_name: str = DEFAULT_MODEL, data_connector: Optional[DataConnector] = None):
        super().__init__(model_name, data_connector)
        self.fund_skill = fund_skill

    def _get_data(self, state: Optional[Dict]):
        if state is not None:
            return state.get("fundamental_data") or state.get("financial_data")
        if self.data_connector is not None:
            return self.data_connector.fetch_fundamental_data()
        return None

    def _run_skill(self, data):
        return self.fund_skill.analyze(data)

    def _system_prompt(self) -> str:
        return "你是一位资深券商基本面分析师。请严格输出JSON格式的结构化分析结果，不要输出任何其他内容。"

    def _build_prompt(self, stock_code: str, signals, quality_context: Optional[str]) -> str:
        return f"""你是一位资深券商基本面分析师，请基于以下财务分析数据，输出一份结构化的基本面研判报告。

{quality_context or ''}

{self._build_data_context(stock_code, signals)}

请严格按以下JSON格式输出（不要包含任何其他文字，只输出JSON）：
{{
  "dimension": "fund",
  "overall_score": 78,
  "grade": "看多",
  "confidence": 80,
  "thesis": "一句话核心判断",
  "key_signals": ["信号1", "信号2", "信号3"],
  "risk_factors": ["风险1", "风险2"],
  "recommendation": "操作建议",
  "invalidation_condition": "若下一报告期核心财务指标(如ROE跌破X%)证伪本判断，则作废",
  "supporting_data": {{
    "profitability": {{"quality": "高/中/低", "roe_level": "优秀/良好/一般/差"}},
    "growth": {{"stage": "高速增长/稳健增长/低速/衰退", "sustainability": "高/中/低"}},
    "balance": {{"leverage": "偏低/适中/偏高/危险", "liquidity": "充裕/正常/偏紧"}},
    "cashflow": {{"quality": "健康/一般/恶化", "ocf_match": "匹配/偏离"}}
  }}
}}

分析推理步骤（必须按此顺序分步思考）：
Step 1: 评估盈利能力，基于ROE、净利率、ROA，判断盈利质量处于行业什么水平
Step 2: 评估成长能力，基于营收增速、利润增速，判断增长的可持续性
Step 3: 评估资产负债健康度，基于资产负债率、流动比率，判断财务安全性
Step 4: 评估现金流质量，基于经营现金流/净利润，判断盈利是否真金白银
Step 5: 综合以上四步骤，加权得出综合评分和投资评级

要求：
1. 必须完成上述五步推理再填入JSON
2. overall_score 必须是0-100的整数
3. grade 必须是以下之一：强烈看多/看多/中性偏多/中性/中性偏空/看空/强烈看空
4. confidence 必须是0-100的整数
5. key_signals 列出3-5个关键基本面信号
6. risk_factors 列出2-3个关键财务风险
7. 仅基于提供的数据做判断，不编造数据
8. 只输出JSON，不要输出任何其他内容
{QUANT_ANCHOR_RULE}"""

    @staticmethod
    def _build_data_context(stock_code: str, signals) -> str:
        f = BaseAnalysisAgent._fmt
        # 统计缺失维度数
        metrics = [
            signals.profitability.roe_ttm,
            signals.profitability.net_margin,
            signals.profitability.gross_margin,
            signals.growth.revenue_growth_yoy,
            signals.growth.profit_growth_yoy,
            signals.balance_sheet.debt_to_asset,
            signals.balance_sheet.current_ratio,
            signals.cash_flow.ocf_to_net_profit,
        ]
        missing_count = sum(1 for v in metrics if v is None or v == 0)
        data_note = ""
        if missing_count > 0:
            data_note = (f"\n⚠ 数据覆盖度警告：{len(metrics)}项核心指标中{missing_count}项数据缺失。"
                         f"请仅基于有数据的指标做判断，缺失指标不要参与评分，"
                         f"不要将「数据缺失」曲解为「盈利能力差」。")

        return f"""股票代码：{stock_code}{data_note}

【财务数据口径】
{f"财务数据报告期：{signals.report_date}（最新披露期，以下财务指标均为此口径）" if getattr(signals, 'report_date', '') else '财务数据报告期：未提供'}

【盈利能力】
ROE：{f(signals.profitability.roe_ttm, '%')}
净利率：{f(signals.profitability.net_margin, '%')}
毛利率：{f(signals.profitability.gross_margin, '%')}
ROA：{f(signals.profitability.roa_ttm, '%')}
盈利质量：{signals.profitability.profit_quality.value if signals.profitability.roe_ttm else '数据不足无法评估'}

【杜邦分析】
ROE驱动因素：{signals.profitability.dupont.roe_contribution if signals.profitability.roe_ttm else '数据缺失'}
净利率：{f(signals.profitability.dupont.net_margin, '%') if signals.profitability.dupont.net_margin else '数据缺失'}
资产周转率：{signals.profitability.dupont.asset_turnover if signals.profitability.dupont.asset_turnover else '数据缺失'}
权益乘数：{signals.profitability.dupont.equity_multiplier if signals.profitability.dupont.equity_multiplier else '数据缺失'}

【成长能力】
营收同比增速：{f(signals.growth.revenue_growth_yoy, '%')}
利润同比增速：{f(signals.growth.profit_growth_yoy, '%')}
扣非增速：{f(signals.growth.deducted_profit_growth, '%')}
成长阶段：{signals.growth.growth_stage}

【资产负债】
资产负债率：{f(signals.balance_sheet.debt_to_asset, '%')}
流动比率：{f(signals.balance_sheet.current_ratio)}
速动比率：{f(signals.balance_sheet.quick_ratio)}
资产质量：{signals.balance_sheet.asset_quality}

【盈利质量】
经营现金流/净利润：{f(signals.cash_flow.ocf_to_net_profit)}
现金流质量：{signals.cash_flow.cash_quality}

【基本面综合评分】
Piotroski F-Score：{signals.financial_health.piotroski_f}/9（{signals.financial_health.piotroski_grade}）
Altman Z-Score：{signals.financial_health.altman_z}（{signals.financial_health.altman_zone}）
评分：{signals.overall_score}/100
评级：{signals.investment_grade}"""

        # 近5期财务趋势（P2-1）：单点 → 时间轴，让 LLM 看到"变化"而非只有最新一期
        history_trend = getattr(signals, "history_trend", None) or []
        if history_trend:
            lines = "\n".join(f"- {t}" for t in history_trend)
            context += f"""

【近5期财务趋势（按报告期倒序，用于判断趋势方向；历史期数据仅可用于趋势对比，禁止当作当前状态引用）】
{lines}"""

        return context

    def _data_completeness(self, signals) -> Optional[float]:
        """核心财务指标完整度，供 confidence 公式化校准"""
        metrics = [
            signals.profitability.roe_ttm,
            signals.profitability.net_margin,
            signals.profitability.gross_margin,
            signals.growth.revenue_growth_yoy,
            signals.growth.profit_growth_yoy,
            signals.balance_sheet.debt_to_asset,
            signals.balance_sheet.current_ratio,
            signals.cash_flow.ocf_to_net_profit,
        ]
        valid = sum(1 for v in metrics if v is not None and v != 0)
        return valid / len(metrics)


def fund_agent_node(state: dict) -> dict:
    stock_code = state["stock_code"]
    agent = FundAgent(model_name=DEFAULT_MODEL)
    fund_report = agent.analyze(stock_code, state)
    state["fund_report"] = fund_report
    return state


fund_agent = FundAgent