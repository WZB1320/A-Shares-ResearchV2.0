import sys
import logging
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, field
from enum import Enum

logger = logging.getLogger("FundSkill")


class ProfitQuality(Enum):
    EXCELLENT = "优秀"
    GOOD = "良好"
    FAIR = "一般"
    POOR = "较差"
    DANGER = "危险"


@dataclass
class DupontAnalysis:
    net_margin: float
    asset_turnover: float
    equity_multiplier: float
    roe: float
    roe_contribution: str


@dataclass
class ProfitabilityMetrics:
    roe_ttm: float
    roa_ttm: float
    gross_margin: float
    net_margin: float
    operating_margin: float
    ebitda_margin: float
    dupont: DupontAnalysis
    profit_quality: ProfitQuality
    earnings_quality_score: float
    score: int


@dataclass
class BalanceSheetStructure:
    current_ratio: float
    quick_ratio: float
    debt_to_asset: float
    debt_to_equity: float
    interest_coverage: float
    cash_ratio: float
    working_capital: float
    asset_quality: str
    score: int


@dataclass
class CashFlowMetrics:
    ocf_to_net_profit: float
    fcf_to_net_profit: float
    ocf_coverage_ratio: float
    capex_to_ocf: float
    dividend_payout: float
    cash_quality: str
    score: int


@dataclass
class GrowthMetrics:
    revenue_cagr_3y: float
    profit_cagr_3y: float
    roe_cagr_3y: float
    revenue_growth_yoy: float
    profit_growth_yoy: float
    deducted_profit_growth: float
    revenue_acceleration: bool
    profit_sustainability: str
    growth_stage: str
    score: int


@dataclass
class OperationalMetrics:
    inventory_turnover: float
    receivable_turnover: float
    payable_turnover: float
    cash_cycle: float
    asset_turnover: float
    efficiency_level: str
    score: int


@dataclass
class FinancialHealthScores:
    """Piotroski F-Score + Altman Z-Score 机构级财务健康评分"""
    piotroski_f: int               # 0-9，≥7 为优秀
    piotroski_grade: str           # "强(7-9)/中(4-6)/弱(0-3)"
    piotroski_details: List[str]   # 9项因子逐项结果
    altman_z: float                # >2.99 安全，<1.81 危险
    altman_zone: str               # "安全区/灰色区/危险区"
    data_available: bool


@dataclass
class FundSignals:
    profitability: ProfitabilityMetrics
    balance_sheet: BalanceSheetStructure
    cash_flow: CashFlowMetrics
    growth: GrowthMetrics
    operation: OperationalMetrics
    financial_health: FinancialHealthScores
    overall_score: int
    investment_grade: str
    research_advice: str
    risk_warnings: List[str]
    # 财务数据所属报告期（供 Agent 标注口径）
    report_date: str = ""
    # 近5期财务趋势（按报告期倒序，每期一条格式化摘要；P2-1 时间轴注入）
    history_trend: List[str] = field(default_factory=list)


class FundSkill:
    """
    机构级基本面技能层
    覆盖：杜邦分析/现金流质量/营运效率/成长持续性/资产负债结构
    标准：券商研究所财务分析框架 + CFA 财务报表分析标准
    """

    @staticmethod
    def _safe_float(value, default: float = 0.0) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def analyze_dupont(net_profit: float, revenue: float, total_assets: float, equity: float) -> DupontAnalysis:
        if revenue <= 0 or total_assets <= 0 or equity <= 0:
            return DupontAnalysis(0, 0, 0, 0, "数据异常")

        net_margin = net_profit / revenue
        asset_turnover = revenue / total_assets
        equity_multiplier = total_assets / equity
        roe = net_margin * asset_turnover * equity_multiplier

        contributions = []
        if net_margin > 0.15:
            contributions.append("高盈利驱动")
        elif asset_turnover > 1.0:
            contributions.append("高周转驱动")
        elif equity_multiplier > 3.0:
            contributions.append("高杠杆驱动")
        else:
            contributions.append("均衡驱动")

        return DupontAnalysis(
            net_margin=round(net_margin * 100, 2),
            asset_turnover=round(asset_turnover, 2),
            equity_multiplier=round(equity_multiplier, 2),
            roe=round(roe * 100, 2),
            roe_contribution=" | ".join(contributions)
        )

    @staticmethod
    def analyze_profitability(financial_data: Dict) -> ProfitabilityMetrics:
        roe = FundSkill._safe_float(financial_data.get("roe", financial_data.get("净资产收益率", 0)))
        roa = FundSkill._safe_float(financial_data.get("roa", financial_data.get("总资产收益率", 0)))
        gross = FundSkill._safe_float(financial_data.get("gross_profit_margin", financial_data.get("gross_margin_ttm", financial_data.get("毛利率", 0))))
        net = FundSkill._safe_float(financial_data.get("net_profit_margin", financial_data.get("净利率", 0)))
        operating = FundSkill._safe_float(financial_data.get("operating_margin", 0))
        ebitda = FundSkill._safe_float(financial_data.get("ebitda_margin", 0))

        net_profit = FundSkill._safe_float(financial_data.get("net_profit", financial_data.get("净利润", 0)))
        revenue = FundSkill._safe_float(financial_data.get("revenue", financial_data.get("营业收入", 0)))
        total_assets = FundSkill._safe_float(financial_data.get("total_assets", financial_data.get("总资产", 0)))
        equity = FundSkill._safe_float(financial_data.get("equity", financial_data.get("股东权益", 0)))

        dupont = FundSkill.analyze_dupont(net_profit, revenue, total_assets, equity)

        # 如果未直接提供ROE/ROA，使用杜邦分析计算值
        if roe <= 0 and dupont.roe > 0:
            roe = dupont.roe
        if roa <= 0 and total_assets > 0:
            roa = (net_profit / total_assets) * 100
        if gross <= 0 and revenue > 0:
            cogs = FundSkill._safe_float(financial_data.get("cogs", financial_data.get("营业成本", 0)))
            gross = ((revenue - cogs) / revenue) * 100
        if net <= 0 and revenue > 0:
            net = (net_profit / revenue) * 100

        score = 50
        if roe > 20:
            score += 20
        elif roe > 15:
            score += 15
        elif roe > 10:
            score += 10
        elif roe > 5:
            score += 5
        elif roe > 0:
            score += 0
        else:
            score -= 20

        if gross > 40:
            score += 10
        elif gross > 25:
            score += 5
        elif gross > 10:
            score += 0
        else:
            score -= 10

        if net > 15:
            score += 10
        elif net > 8:
            score += 5
        elif net > 0:
            score += 0
        else:
            score -= 15

        if roa > 10:
            score += 5
        elif roa > 5:
            score += 3

        if dupont.roe_contribution == "高杠杆驱动":
            score -= 5

        score = max(0, min(100, score))

        ocf = FundSkill._safe_float(financial_data.get("operating_cash_flow", financial_data.get("经营活动现金流", 0)))
        net_profit_for_quality = FundSkill._safe_float(financial_data.get("net_profit", financial_data.get("净利润", 0)))
        if net_profit_for_quality > 0:
            ocf_ratio = ocf / net_profit_for_quality
            if ocf_ratio > 1.2:
                earnings_quality = 100.0
            elif ocf_ratio > 1.0:
                earnings_quality = 90.0
            elif ocf_ratio > 0.8:
                earnings_quality = 75.0
            elif ocf_ratio > 0.5:
                earnings_quality = 60.0
            elif ocf_ratio > 0:
                earnings_quality = 40.0
            else:
                earnings_quality = 20.0
        else:
            earnings_quality = 0.0

        if score >= 80:
            quality = ProfitQuality.EXCELLENT
        elif score >= 65:
            quality = ProfitQuality.GOOD
        elif score >= 50:
            quality = ProfitQuality.FAIR
        elif score >= 30:
            quality = ProfitQuality.POOR
        else:
            quality = ProfitQuality.DANGER

        return ProfitabilityMetrics(
            roe_ttm=round(roe, 2),
            roa_ttm=round(roa, 2),
            gross_margin=round(gross, 2),
            net_margin=round(net, 2),
            operating_margin=round(operating, 2),
            ebitda_margin=round(ebitda, 2),
            dupont=dupont,
            profit_quality=quality,
            earnings_quality_score=round(earnings_quality, 2),
            score=score
        )

    @staticmethod
    def analyze_balance_sheet(financial_data: Dict) -> BalanceSheetStructure:
        current_assets = FundSkill._safe_float(financial_data.get("current_assets", financial_data.get("流动资产", 0)))
        current_liabilities = FundSkill._safe_float(financial_data.get("current_liabilities", financial_data.get("流动负债", 0)))
        total_assets = FundSkill._safe_float(financial_data.get("total_assets", financial_data.get("总资产", 0)))
        total_liabilities = FundSkill._safe_float(financial_data.get("total_liabilities", financial_data.get("总负债", 0)))
        equity = FundSkill._safe_float(financial_data.get("equity", financial_data.get("股东权益", 0)))
        cash = FundSkill._safe_float(financial_data.get("cash", financial_data.get("货币资金", 0)))
        inventory = FundSkill._safe_float(financial_data.get("inventory", financial_data.get("存货", 0)))
        receivables = FundSkill._safe_float(financial_data.get("receivables", financial_data.get("应收账款", 0)))
        ebit = FundSkill._safe_float(financial_data.get("ebit", financial_data.get("息税前利润", 0)))
        interest = FundSkill._safe_float(financial_data.get("interest_expense", financial_data.get("利息费用", 0.1)))

        current_ratio = current_assets / current_liabilities if current_liabilities > 0 else 0
        quick_ratio = (current_assets - inventory) / current_liabilities if current_liabilities > 0 else 0
        debt_to_asset = total_liabilities / total_assets if total_assets > 0 else 0
        debt_to_equity = total_liabilities / equity if equity > 0 else 0
        interest_coverage = ebit / interest if interest > 0 else 999
        cash_ratio = cash / current_liabilities if current_liabilities > 0 else 0
        working_capital = current_assets - current_liabilities

        score = 50
        if current_ratio > 2:
            score += 10
        elif current_ratio > 1.5:
            score += 5
        elif current_ratio < 1:
            score -= 10

        if quick_ratio > 1:
            score += 5
        elif quick_ratio < 0.5:
            score -= 5

        if debt_to_asset < 0.4:
            score += 10
        elif debt_to_asset < 0.6:
            score += 5
        elif debt_to_asset > 0.8:
            score -= 15

        if interest_coverage > 5:
            score += 5
        elif interest_coverage < 1:
            score -= 10

        if cash_ratio > 0.3:
            score += 5

        score = max(0, min(100, score))

        if debt_to_asset < 0.4 and current_ratio > 2:
            quality = "结构健康"
        elif debt_to_asset > 0.7 or current_ratio < 1:
            quality = "结构脆弱"
        else:
            quality = "结构一般"

        return BalanceSheetStructure(
            current_ratio=round(current_ratio, 2),
            quick_ratio=round(quick_ratio, 2),
            debt_to_asset=round(debt_to_asset * 100, 2),
            debt_to_equity=round(debt_to_equity, 2),
            interest_coverage=round(interest_coverage, 2),
            cash_ratio=round(cash_ratio, 2),
            working_capital=round(working_capital, 2),
            asset_quality=quality,
            score=score
        )

    @staticmethod
    def analyze_cash_flow(financial_data: Dict) -> CashFlowMetrics:
        ocf = FundSkill._safe_float(financial_data.get("operating_cash_flow", financial_data.get("经营活动现金流", 0)))
        net_profit = FundSkill._safe_float(financial_data.get("net_profit", financial_data.get("净利润", 0)))
        capex = FundSkill._safe_float(financial_data.get("capex", financial_data.get("资本支出", 0)))
        dividend = FundSkill._safe_float(financial_data.get("dividend", financial_data.get("分红", 0)))
        revenue = FundSkill._safe_float(financial_data.get("revenue", financial_data.get("营业收入", 0)))

        ocf_to_profit = ocf / net_profit if net_profit > 0 else 0
        fcf = ocf - capex
        fcf_to_profit = fcf / net_profit if net_profit > 0 else 0
        ocf_coverage = ocf / revenue if revenue > 0 else 0
        capex_ratio = capex / ocf if ocf > 0 else 0
        payout = dividend / net_profit if net_profit > 0 else 0

        score = 50
        if ocf_to_profit > 1:
            score += 15
        elif ocf_to_profit > 0.8:
            score += 10
        elif ocf_to_profit > 0.5:
            score += 5
        elif ocf_to_profit < 0:
            score -= 20

        if fcf_to_profit > 0.5:
            score += 10
        elif fcf_to_profit < 0:
            score -= 10

        if ocf_coverage > 0.15:
            score += 5

        if capex_ratio < 0.5:
            score += 5
        elif capex_ratio > 1:
            score -= 5

        score = max(0, min(100, score))

        if ocf_to_profit > 1 and fcf_to_profit > 0.5:
            quality = "现金创造能力极强"
        elif ocf_to_profit > 0.8:
            quality = "现金创造能力良好"
        elif ocf_to_profit > 0:
            quality = "现金创造能力一般"
        else:
            quality = "现金流紧张"

        return CashFlowMetrics(
            ocf_to_net_profit=round(ocf_to_profit, 2),
            fcf_to_net_profit=round(fcf_to_profit, 2),
            ocf_coverage_ratio=round(ocf_coverage, 2),
            capex_to_ocf=round(capex_ratio, 2),
            dividend_payout=round(payout * 100, 2),
            cash_quality=quality,
            score=score
        )

    @staticmethod
    def analyze_growth(financial_data: Dict) -> GrowthMetrics:
        revenue_history = financial_data.get("revenue_history", financial_data.get("收入历史", []))
        profit_history = financial_data.get("profit_history", financial_data.get("利润历史", []))
        roe_history = financial_data.get("roe_history", financial_data.get("ROE历史", []))
        deducted_profit_history = financial_data.get("deducted_profit_history", financial_data.get("扣非利润历史", []))

        def calc_cagr(data: List[float], years: int = 3) -> float:
            if len(data) < years or data[0] <= 0 or data[-1] <= 0:
                return 0
            return ((data[-1] / data[0]) ** (1 / years) - 1) * 100

        def calc_yoy(data: List[float]) -> float:
            if len(data) < 2 or data[-2] <= 0:
                return 0
            return ((data[-1] - data[-2]) / data[-2]) * 100

        revenue_cagr = calc_cagr(revenue_history)
        profit_cagr = calc_cagr(profit_history)
        roe_cagr = calc_cagr(roe_history)

        revenue_yoy = calc_yoy(revenue_history)
        profit_yoy = calc_yoy(profit_history)
        deducted_profit_yoy = calc_yoy(deducted_profit_history) if deducted_profit_history else 0

        acceleration = False
        if len(revenue_history) >= 3:
            recent_growth = (revenue_history[-1] - revenue_history[-2]) / revenue_history[-2] if revenue_history[-2] > 0 else 0
            previous_growth = (revenue_history[-2] - revenue_history[-3]) / revenue_history[-3] if revenue_history[-3] > 0 else 0
            acceleration = recent_growth > previous_growth

        if profit_cagr > 30 and revenue_cagr > 20:
            sustainability = "高增长可持续"
        elif profit_cagr > revenue_cagr:
            sustainability = "盈利增速快于收入，效率提升"
        elif profit_cagr < 0 and revenue_cagr > 0:
            sustainability = "增收不增利，警惕"
        else:
            sustainability = "增长平稳"

        if revenue_cagr > 30:
            stage = "高速成长期"
        elif revenue_cagr > 15:
            stage = "成长期"
        elif revenue_cagr > 5:
            stage = "成熟期"
        elif revenue_cagr > 0:
            stage = "衰退初期"
        else:
            stage = "衰退期"

        score = 50
        if revenue_cagr > 30:
            score += 20
        elif revenue_cagr > 20:
            score += 15
        elif revenue_cagr > 10:
            score += 10
        elif revenue_cagr > 0:
            score += 5
        else:
            score -= 15

        if profit_cagr > revenue_cagr:
            score += 10
        elif profit_cagr < 0:
            score -= 10

        if deducted_profit_yoy > 0 and deducted_profit_yoy < profit_yoy * 0.8:
            score -= 5

        score = max(0, min(100, score))

        return GrowthMetrics(
            revenue_cagr_3y=round(revenue_cagr, 2),
            profit_cagr_3y=round(profit_cagr, 2),
            roe_cagr_3y=round(roe_cagr, 2),
            revenue_growth_yoy=round(revenue_yoy, 2),
            profit_growth_yoy=round(profit_yoy, 2),
            deducted_profit_growth=round(deducted_profit_yoy, 2),
            revenue_acceleration=acceleration,
            profit_sustainability=sustainability,
            growth_stage=stage,
            score=score
        )

    @staticmethod
    def analyze_operation(financial_data: Dict) -> OperationalMetrics:
        revenue = FundSkill._safe_float(financial_data.get("revenue", financial_data.get("营业收入", 0)))
        cogs = FundSkill._safe_float(financial_data.get("cogs", financial_data.get("营业成本", 0)))
        inventory = FundSkill._safe_float(financial_data.get("inventory", financial_data.get("存货", 0)))
        receivables = FundSkill._safe_float(financial_data.get("receivables", financial_data.get("应收账款", 0)))
        payables = FundSkill._safe_float(financial_data.get("payables", financial_data.get("应付账款", 0)))
        total_assets = FundSkill._safe_float(financial_data.get("total_assets", financial_data.get("总资产", 0)))

        inventory_turnover = cogs / inventory if inventory > 0 else 0
        receivable_turnover = revenue / receivables if receivables > 0 else 0
        payable_turnover = cogs / payables if payables > 0 else 0
        cash_cycle = (365 / inventory_turnover if inventory_turnover > 0 else 0) + \
                     (365 / receivable_turnover if receivable_turnover > 0 else 0) - \
                     (365 / payable_turnover if payable_turnover > 0 else 0)
        asset_turnover = revenue / total_assets if total_assets > 0 else 0

        score = 50
        if inventory_turnover > 10:
            score += 10
        elif inventory_turnover < 3:
            score -= 5

        if receivable_turnover > 10:
            score += 10
        elif receivable_turnover < 5:
            score -= 5

        if cash_cycle < 30:
            score += 10
        elif cash_cycle > 90:
            score -= 10

        if asset_turnover > 1:
            score += 5

        score = max(0, min(100, score))

        if cash_cycle < 30 and inventory_turnover > 8:
            level = "运营效率极高"
        elif cash_cycle < 60:
            level = "运营效率良好"
        elif cash_cycle < 120:
            level = "运营效率一般"
        else:
            level = "运营效率低下"

        return OperationalMetrics(
            inventory_turnover=round(inventory_turnover, 2),
            receivable_turnover=round(receivable_turnover, 2),
            payable_turnover=round(payable_turnover, 2),
            cash_cycle=round(cash_cycle, 2),
            asset_turnover=round(asset_turnover, 2),
            efficiency_level=level,
            score=score
        )

    @staticmethod
    def calculate_piotroski_f_score(financial_data: Dict) -> FinancialHealthScores:
        """Piotroski F-Score: 9因子财务健康评分模型 (0-9分)
        
        参考: Piotroski, J. (2000) "Value Investing: The Use of Historical Financial
        Statement Information to Separate Winners from Losers"
        """
        details = []
        score = 0
        
        # ── 盈利能力 (4项) ──
        # 1. ROA > 0
        roa = FundSkill._safe_float(financial_data.get("roa", financial_data.get("ROA", 0)))
        if roa > 0:
            score += 1; details.append("✅ ROA为正")
        else:
            details.append("❌ ROA为负")
        
        # 2. 经营现金流 > 0
        ocf = FundSkill._safe_float(financial_data.get("operating_cash_flow", financial_data.get("经营活动现金流", 0)))
        if ocf > 0:
            score += 1; details.append("✅ 经营现金流为正")
        else:
            details.append("❌ 经营现金流为负")
        
        # 3. ROA 同比改善
        roa_prev = FundSkill._safe_float(financial_data.get("roa_prev", financial_data.get("roa_last_year", 0)))
        if roa_prev == 0:
            roe_history = financial_data.get("roe_history", financial_data.get("ROE历史", []))
            if len(roe_history) >= 2:
                roa_prev = roa * (roe_history[-2] / roe_history[-1]) if roe_history[-1] != 0 else 0
        if roa > roa_prev:
            score += 1; details.append("✅ ROA同比改善")
        else:
            details.append("❌ ROA未改善")
        
        # 4. 经营现金流 > 净利润 (应计利润检验)
        net_profit = FundSkill._safe_float(financial_data.get("net_profit", financial_data.get("净利润", 0)))
        if ocf > net_profit and net_profit > 0:
            score += 1; details.append("✅ 经营现金流 > 净利润(盈利质量好)")
        else:
            details.append("❌ 经营现金流 <= 净利润(盈利质量存疑)")
        
        # ── 财务健康/杠杆 (3项) ──
        # 5. 资产负债率同比下降
        debt_ratio = FundSkill._safe_float(financial_data.get("debt_to_asset", financial_data.get("资产负债率", 0)))
        debt_ratio_prev = FundSkill._safe_float(financial_data.get("debt_to_asset_prev", 0))
        if debt_ratio_prev == 0:
            debt_ratio_prev = debt_ratio
        if debt_ratio <= debt_ratio_prev:
            score += 1; details.append("✅ 资产负债率未上升")
        else:
            details.append("❌ 资产负债率上升")
        
        # 6. 流动比率同比改善
        current_ratio = FundSkill._safe_float(financial_data.get("current_ratio", financial_data.get("流动比率", 0)))
        current_ratio_prev = FundSkill._safe_float(financial_data.get("current_ratio_prev", 0))
        if current_ratio_prev == 0:
            current_ratio_prev = current_ratio
        if current_ratio >= current_ratio_prev:
            score += 1; details.append("✅ 流动比率未恶化")
        else:
            details.append("❌ 流动比率下降")
        
        # 7. 无增发新股 (总股本未增加)
        shares = FundSkill._safe_float(financial_data.get("total_shares", financial_data.get("总股本", 0)))
        shares_prev = FundSkill._safe_float(financial_data.get("total_shares_prev", 0))
        if shares_prev == 0 or shares <= shares_prev:
            score += 1; details.append("✅ 无增发稀释")
        else:
            details.append("❌ 股本扩张(稀释)")
        
        # ── 运营效率 (2项) ──
        # 8. 毛利率同比改善
        gross_margin = FundSkill._safe_float(financial_data.get("gross_profit_margin", financial_data.get("gross_margin_ttm", financial_data.get("毛利率", 0))))
        gross_margin_prev = FundSkill._safe_float(financial_data.get("gross_margin_prev", 0))
        if gross_margin_prev == 0:
            gross_margin_prev = gross_margin
        if gross_margin >= gross_margin_prev:
            score += 1; details.append("✅ 毛利率未下降")
        else:
            details.append("❌ 毛利率下降")
        
        # 9. 资产周转率同比改善
        asset_turnover = FundSkill._safe_float(financial_data.get("asset_turnover", financial_data.get("总资产周转率", 0)))
        asset_turnover_prev = FundSkill._safe_float(financial_data.get("asset_turnover_prev", 0))
        if asset_turnover_prev == 0:
            asset_turnover_prev = asset_turnover
        if asset_turnover >= asset_turnover_prev:
            score += 1; details.append("✅ 资产周转率未下降")
        else:
            details.append("❌ 资产周转率下降")
        
        if score >= 7:
            grade = "强(7-9)"
        elif score >= 4:
            grade = "中(4-6)"
        else:
            grade = "弱(0-3)"
        
        altman_z, altman_zone = FundSkill._calculate_altman_z(financial_data)
        
        return FinancialHealthScores(
            piotroski_f=score,
            piotroski_grade=grade,
            piotroski_details=details,
            altman_z=round(altman_z, 2),
            altman_zone=altman_zone,
            data_available=True
        )

    @staticmethod
    def _calculate_altman_z(financial_data: Dict):
        """Altman Z-Score: 破产风险预测模型
        
        Z = 1.2*X1 + 1.4*X2 + 3.3*X3 + 0.6*X4 + 1.0*X5
        阈值: >2.99安全 | 1.81-2.99灰色 | <1.81危险
        """
        total_assets = FundSkill._safe_float(financial_data.get("total_assets", financial_data.get("总资产", 0)))
        if total_assets <= 0:
            return 0.0, "数据不足"
        
        # X1: 营运资本 / 总资产
        current_assets = FundSkill._safe_float(financial_data.get("current_assets", financial_data.get("流动资产", 0)))
        current_liabilities = FundSkill._safe_float(financial_data.get("current_liabilities", financial_data.get("流动负债", 0)))
        x1 = (current_assets - current_liabilities) / total_assets
        
        # X2: 留存收益 / 总资产 (近似: 净资产 - 股本)
        equity = FundSkill._safe_float(financial_data.get("equity", financial_data.get("股东权益", 0)))
        paid_capital = FundSkill._safe_float(financial_data.get("paid_capital", financial_data.get("实收资本", 0)))
        retained_earnings = FundSkill._safe_float(financial_data.get("retained_earnings", financial_data.get("留存收益", 0)))
        if retained_earnings == 0:
            retained_earnings = equity - paid_capital
        x2 = retained_earnings / total_assets
        
        # X3: EBIT / 总资产
        ebit = FundSkill._safe_float(financial_data.get("ebit", financial_data.get("EBIT", 0)))
        if ebit == 0:
            net_profit = FundSkill._safe_float(financial_data.get("net_profit", financial_data.get("净利润", 0)))
            interest = FundSkill._safe_float(financial_data.get("interest_expense", financial_data.get("利息费用", 0)))
            tax = FundSkill._safe_float(financial_data.get("income_tax", financial_data.get("所得税", 0)))
            ebit = net_profit + interest + tax
        x3 = ebit / total_assets if ebit != 0 else 0
        
        # X4: 市值 / 总负债
        total_liabilities = FundSkill._safe_float(financial_data.get("total_liabilities", financial_data.get("总负债", 0)))
        market_cap = FundSkill._safe_float(financial_data.get("market_cap", financial_data.get("总市值", 0)))
        x4 = market_cap / total_liabilities if total_liabilities > 0 else 0
        
        # X5: 营业收入 / 总资产
        revenue = FundSkill._safe_float(financial_data.get("revenue", financial_data.get("营业收入", 0)))
        x5 = revenue / total_assets
        
        z = 1.2 * x1 + 1.4 * x2 + 3.3 * x3 + 0.6 * x4 + 1.0 * x5
        
        if z > 2.99:
            zone = "安全区"
        elif z > 1.81:
            zone = "灰色区"
        else:
            zone = "危险区"
        
        return z, zone

    @staticmethod
    def build_history_trend(financial_data: Dict, periods: int = 5) -> List[str]:
        """从 finance 多期列表提取近 N 期财务趋势（P2-1 单点→时间轴）。

        兼容 mock/真实连接器的键名（report_date/end_date、roe、revenue_yoy 等），
        按报告期倒序输出格式化摘要行；无多期数据时返回空列表。
        """
        finance = financial_data.get("finance", financial_data.get("financial_data", []))
        if not isinstance(finance, list):
            return []
        rows = [r for r in finance if isinstance(r, dict)]
        if len(rows) < 2:
            return []
        rows = sorted(rows, key=lambda r: str(r.get("report_date") or r.get("end_date") or ""), reverse=True)

        def _num(r: Dict, *keys) -> Optional[float]:
            for k in keys:
                v = r.get(k)
                if isinstance(v, (int, float)) and v != 0:
                    return float(v)
            return None

        def _pct(v: Optional[float]) -> str:
            return f"{v:.2f}%" if v is not None else "缺失"

        lines = []
        for r in rows[:periods]:
            date = str(r.get("report_date") or r.get("end_date") or "未知期")
            roe = _num(r, "roe", "净资产收益率")
            rev_yoy = _num(r, "revenue_yoy", "revenue_growth", "营业总收入同比增长率")
            profit_yoy = _num(r, "profit_dedt_yoy", "profit_yoy", "profit_growth", "净利润同比增长率")
            debt = _num(r, "debt_to_assets", "debt_to_asset", "资产负债率")
            gross = _num(r, "gross_margin_ttm", "gross_profit_margin", "销售毛利率")
            lines.append(
                f"{date[:10]}：ROE {_pct(roe)} | 营收同比 {_pct(rev_yoy)} | "
                f"利润同比 {_pct(profit_yoy)} | 资产负债率 {_pct(debt)} | 毛利率 {_pct(gross)}"
            )
        return lines

    @staticmethod
    def analyze(financial_data: Dict) -> FundSignals:
        logger.info("[FundSkill] 开始机构级基本面分析")

        def _extract_value(data_dict, *keys):
            for k in keys:
                v = data_dict.get(k, 0)
                if v not in (0, None, ""):
                    return v
            return 0

        # ── 数据正常化：嵌套 {valuation: {}} → 扁平 ──
        # AkShare/Sina 等外部源的 fundamental_data 是嵌套结构，
        # 把 valuation 子键提升到顶层 + 补充键名映射
        _KEY_ALIASES = {
            "营业总收入": ["revenue", "营业收入"],
            "归属净利润": ["net_profit", "净利润"],
            "营业收入": ["revenue", "营业总收入"],
            "净利润": ["net_profit", "归属净利润"],
            "股东权益": ["equity", "净资产"],
            "销售毛利率": ["gross_profit_margin", "gross_margin_ttm", "毛利率"],
            "毛利率": ["gross_profit_margin", "gross_margin_ttm", "销售毛利率"],
            "销售净利率": ["net_profit_margin", "净利率"],
            "净利率": ["net_profit_margin", "销售净利率"],
            "资产负债率": ["debt_to_asset", "负债率"],
            "净利润同比增长率": ["profit_growth", "利润增速"],
            "营业总收入同比增长率": ["revenue_growth", "营收增速"],
            "经营活动现金流": ["operating_cash_flow", "经营现金流"],
            "流动比率": ["current_ratio"],
        }
        if isinstance(financial_data, dict):
            valuation = financial_data.get("valuation", {})
            if isinstance(valuation, dict) and valuation:
                merged = dict(valuation)
                merged.update({k: v for k, v in financial_data.items() if k != "valuation"})
                for src_key, aliases in _KEY_ALIASES.items():
                    val = merged.get(src_key)
                    if val is not None and val != 0:
                        for alias in aliases:
                            if alias not in merged or merged.get(alias, 0) == 0:
                                merged[alias] = val
                financial_data = merged

        core_keys = [
            _extract_value(financial_data, "roe", "净资产收益率"),
            _extract_value(financial_data, "gross_profit_margin", "gross_margin_ttm", "毛利率"),
            _extract_value(financial_data, "debt_to_asset", "资产负债率"),
        ]
        if all(v == 0 for v in core_keys):
            logger.warning("[FundSkill] 核心财务数据不可用，返回空信号")
            return FundSignals(
                profitability=ProfitabilityMetrics(0, 0, 0, 0, 0, 0,
                    DupontAnalysis(0, 0, 0, 0, "数据不可用"), ProfitQuality.POOR, 0, 0),
                balance_sheet=BalanceSheetStructure(0, 0, 0, 0, 0, 0, 0, "数据不可用", 0),
                cash_flow=CashFlowMetrics(0, 0, 0, 0, 0, "数据不可用", 0),
                growth=GrowthMetrics(0, 0, 0, 0, 0, 0, False, "数据不可用", "数据不可用", 0),
                operation=OperationalMetrics(0, 0, 0, 0, 0, "数据不可用", 0),
                financial_health=FinancialHealthScores(0, "数据不足", [], 0, "数据不足", False),
                overall_score=0,
                investment_grade="数据不足-无法评级",
                research_advice="财务数据缺失，建议通过Finnhub或Yahoo Finance补充数据",
                risk_warnings=["核心财务数据不可用，无法进行有效基本面分析"],
            )

        profitability = FundSkill.analyze_profitability(financial_data)
        balance_sheet = FundSkill.analyze_balance_sheet(financial_data)
        cash_flow = FundSkill.analyze_cash_flow(financial_data)
        growth = FundSkill.analyze_growth(financial_data)
        operation = FundSkill.analyze_operation(financial_data)
        financial_health = FundSkill.calculate_piotroski_f_score(financial_data)

        # 综合评分: 5子系统 + F-Score映射(0-9 → 0-100)的加权平均
        f_score_normalized = financial_health.piotroski_f / 9 * 100
        overall_score = int((profitability.score + balance_sheet.score + cash_flow.score + growth.score + operation.score + f_score_normalized) / 6)

        if overall_score >= 80:
            grade = "A级-优质标的"
        elif overall_score >= 65:
            grade = "B级-良好标的"
        elif overall_score >= 50:
            grade = "C级-一般标的"
        elif overall_score >= 35:
            grade = "D级-谨慎标的"
        else:
            grade = "E级-高风险标的"

        warnings = []
        if profitability.roe_ttm < 5:
            warnings.append("ROE偏低，资本回报不足")
        if balance_sheet.debt_to_asset > 70:
            warnings.append("资产负债率过高")
        if cash_flow.ocf_to_net_profit < 0.5:
            warnings.append("现金流质量差，盈利含金量低")
        if growth.revenue_cagr_3y < 0:
            warnings.append("收入负增长")
        if operation.cash_cycle > 120:
            warnings.append("运营周期过长")
        if not warnings:
            warnings.append("暂无重大财务风险")

        advice_parts = []
        if profitability.dupont.roe_contribution == "高盈利驱动":
            advice_parts.append("高盈利质量，护城河深厚")
        if cash_flow.ocf_to_net_profit > 1:
            advice_parts.append("现金流充裕，内生增长能力强")
        if growth.revenue_acceleration:
            advice_parts.append("收入加速增长，景气度上行")
        if balance_sheet.asset_quality == "结构健康":
            advice_parts.append("财务结构稳健")
        if not advice_parts:
            advice_parts.append("基本面一般，需结合其他维度")

        advice = " | ".join(advice_parts)
        logger.info(f"[FundSkill] 分析完成 | 投资评级: {grade} | 综合评分: {overall_score}")

        # 报告期：合并后的 financial_data 已含连接器标注的 report_date（若有）
        report_date = str(financial_data.get("report_date") or "")

        # 近5期财务趋势（P2-1）：多期列表 → 时间轴摘要，供 Agent 注入"变化"维度
        history_trend = FundSkill.build_history_trend(financial_data)

        return FundSignals(
            profitability=profitability,
            balance_sheet=balance_sheet,
            cash_flow=cash_flow,
            growth=growth,
            operation=operation,
            financial_health=financial_health,
            overall_score=overall_score,
            investment_grade=grade,
            research_advice=advice,
            risk_warnings=warnings,
            report_date=report_date,
            history_trend=history_trend,
        )


fund_skill = FundSkill()
