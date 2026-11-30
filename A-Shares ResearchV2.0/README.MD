# AI A股多智能体智能投研报告系统

> 基于 **Anthropic Harness 三层架构** 的 A 股机构级投研系统
> —— 多 Agent 并行分析 → 数字幻觉校验 → 质量门禁 → 跨维度辩论 → 回测校准闭环

## 项目定位

本项目是一套面向 A 股单只股票的**多维度 AI 投研分析系统**，采用 Skills / Connectors / Agents 三层解耦架构，由 7 个专业 Agent（技术面、基本面、资金面、行业面、估值面、风险面 + 数据 Agent + 首席 Agent）协作生成机构级 Markdown 投研报告，并具备回测闭环实现"越用越准"的自我校准能力。

---

## 核心架构

### 执行流水线

```
股票代码输入
     │
     ▼
┌───────────────┐
│  Chief Agent  │◄────────────────────────────┐
│   统一编排    │                              │
└───────┬───────┘                              │
        │                                      │
        ▼                                      │
┌───────────────┐    数据接入 (Connector)      │
│ DataAgent     │──► 多源归一化 (normalize)    │
│ 数据获取      │──► 智能降级 (akshare/tushare)│
└───────┬───────┘                              │
        │ 原始数据上下文                        │
        ▼                                      │
┌────────────────────────────────────┐         │
│  专业 Agent 并行分析 (×6)            │         │
│  Tech / Fund / Capital / Industry / │         │
│  Valuation / Risk                   │         │
└─────────────────┬──────────────────┘         │
                  │ 结构化报告 (AgentReport)     │
                  ▼                             │
        ┌──────────────────┐                    │
        │ 数字幻觉校验     │──── 不通过 ──► 重试 │
        │ (Hallucination   │                    │
        │  Validator)      │                    │
        └────────┬─────────┘                    │
                 │ 通过                         │
                 ▼                              │
        ┌──────────────────┐                    │
        │ 质量门禁评分     │──── 低分(<60) ──► 重试│
        │ (QualityGate)    │      每Agent最多2次 │
        └────────┬─────────┘                    │
                 │ 通过                         │
                 ▼                              │
        ┌──────────────────┐                    │
        │ 跨维度辩论       │                    │
        │ (Debate)         │                    │
        └────────┬─────────┘                    │
                 │ 修订后报告                    │
                 ▼                              │
        ┌────────────────────────────┐          │
        │ 汇总 + 评分加权 + 综合评级 │          │
        │ ChiefAgent 生成最终报告    │          │
        └────────┬─────────────────┘          │
                 │                              │
                 ▼                              │
        ┌────────────────────────────┐          │
        │ 回测校准 (Backtest Runner) │          │
        │ 到期历史分析 → 取真实价格  │──────────┘
        │ → 方向准确率 → 校准提示   │    注入 ChiefAgent
        └────────────────────────────┘
```

### 三层架构职责

| 层级 | 目录 | 职责 |
|------|------|------|
| **Skills** | `layers/skills/` | 纯计算规则，不依赖 LLM，负责量化指标计算与信号识别 |
| **Connectors** | `layers/connectors/` | 唯一数据入口，统一管理多源获取、归一化与工具调用 |
| **Agents** | `layers/agents/` | 纯执行层，调用 Skill 和 Connector 驱动 LLM 生成结构化报告 |

### 质量保障矩阵

| 模块 | 位置 | 作用 |
|------|------|------|
| 数字幻觉校验 | `layers/validators/hallucination_validator.py` | 从 Skill 层数据池提取"合法数字"，匹配 Agent 报告中的数字，幻觉率 > 20% 触发修正重试；10^k 单位错位（亿/万换算错误）为 critical 级强制修正 |
| 质量门禁评分 | `harness/quality_gate.py` | 四维度 0-100 评分：长度(30) + 结构(25) + 数据引用(25) + 结论(20)；低于 60 分触发重试，每个 Agent 最多重试 2 次 |
| 跨维度辩论 | `layers/agents/debate.py` | 各 Agent 报告互相审阅、指出逻辑/数据矛盾并修订 |
| 回测校准闭环 | `layers/backtest/runner.py` | 对已到期的历史分析（20/60/120 天展望期）取真实价格验证方向准确率，生成校准提示注入 ChiefAgent |

---

## 目录结构

```
A-Shares ResearchV2.0/
│
├── main.py                  # CLI 主入口（交互式输入股票代码 → ChiefAgent 分析）
├── app.py                   # FastAPI Web 服务（三栏布局自选股分析界面）
├── start.bat                # Windows 一键启动脚本（打开浏览器 + 启动 app.py）
├── .env.example             # 环境变量模板（保存为 .env 并填入真实 Key）
├── requirements.txt         # Python 依赖
├── pytest.ini               # 测试配置（默认跳过 integration 标记）
│
├── db.py                    # SQLite 数据库层：自选股表 + analysis_records 单表
├── chart_builder.py         # ECharts 图表数据构建器
├── chat_engine.py           # 上下文对话引擎（分析完成后的追问）
│
├── config/                  # 配置
│   ├── env_config.py        # 环境变量加载
│   └── llm_config.py        # 多模型路由（DeepSeek / Qwen / Doubao / ERNIE / Hunyuan / Spark）
│
├── harness/                 # Harness 核心调度 + 质量保障
│   ├── state.py             # 任务状态持久化 + 断点续跑
│   ├── validator.py         # 输入校验（股票代码格式/数据完整性）
│   ├── scheduler.py         # 多 Agent 并行调度器 + 失败重试
│   └── quality_gate.py      # 四维度质量门禁评分
│
├── layers/
│   ├── connectors/          # Connector 层：唯一数据入口
│   │   ├── data_connector.py   # 统一数据获取（akshare + tushare，自动降级）
│   │   ├── market_data_sources.py # 多市场数据源封装（A/HK/US）
│   │   ├── normalize.py        # 不同数据源字段归一化
│   │   └── tool_connector.py   # 工具调用封装
│   │
│   ├── skills/              # Skill 层：机构级纯计算规则（6 个）
│   │   ├── tech_skill.py       # 技术面：MA/MACD/KDJ/布林带/成交量结构/趋势强度分级
│   │   ├── fund_skill.py       # 基本面：杜邦 ROE 拆解/盈利质量/现金流/营运效率/成长持续性
│   │   ├── capital_skill.py    # 资金面：北向/主力/融资融券/龙虎榜机构动向
│   │   ├── industry_skill.py   # 行业面：周期判断/产业链景气度/竞争格局/政策环境
│   │   ├── valuation_skill.py  # 估值面：PE/PB/PS/历史分位/相对估值/DCF/股息率
│   │   └── risk_skill.py       # 风险面：质押/减持/财务/经营/市场/治理风险
│   │
│   ├── agents/              # Agent 层：纯执行（9 个）
│   │   ├── base_agent.py       # 公共基类（幻觉校验 + 质量门禁 + grade 纠正）
│   │   ├── data_agent.py       # 数据 Agent（统一获取各维度数据）
│   │   ├── tech_agent.py       # 技术面 Agent
│   │   ├── fund_agent.py       # 基本面 Agent
│   │   ├── capital_agent.py    # 资金面 Agent
│   │   ├── industry_agent.py   # 行业面 Agent
│   │   ├── valuation_agent.py  # 估值面 Agent
│   │   ├── risk_agent.py       # 风险面 Agent
│   │   ├── chief_agent.py      # 首席 Agent（汇总 + chart_data + context_text）
│   │   ├── debate.py           # 多 Agent 跨维度辩论
│   │   └── report_schema.py    # AgentReport 结构化 Schema + 评分映射 + 聚合函数
│   │
│   ├── validators/          # 校验层
│   │   └── hallucination_validator.py # 数字幻觉校验（合法数字池 + 10^k 单位错位检测）
│   │
│   ├── memory/              # 知识库 + 研报
│   │   ├── knowledge_base.py   # SQLite 知识库（研报 / 事件时间线）
│   │   └── report_fetcher.py   # 研报获取（五层筛选漏斗 + A/HK/US 多市场）
│   │
│   └── backtest/            # 回测闭环
│       ├── engine.py           # 回测引擎（快照 / Outcome / 统计指标）
│       ├── price_fetcher.py    # 历史价格获取（懒加载 akshare）
│       └── runner.py           # 回测 Runner（验证到期分析 → 落库 → 生成校准提示）
│
├── scripts/                 # 命令行脚本
│   ├── run_report.py           # 运行单只股票完整分析并保存报告
│   ├── run_backtest.py         # 回测命令行（验证 + 出 Markdown 报告）
│   ├── run_eval.py             # 评估报告质量（Markdown + JSON）
│   └── run_mock_600519.py      # 贵州茅台 mock 演示
│
├── templates/               # FastAPI 前端模板
│   └── index.html             # 三栏布局 Web 页（自选股 / 分析区 / 对话面板）
│
├── tests/                   # 测试（23 个 .py）
│   ├── test_architecture.py    # 架构测试
│   ├── test_agent_standardization.py
│   ├── test_hallucination_validator.py
│   ├── test_backtest.py / test_backtest_real.py / test_backtest_calibration.py
│   ├── test_debate.py
│   ├── test_capital_upgrade.py / test_tech_upgrade.py / test_valuation_upgrade.py
│   ├── test_knowledge_base.py / test_memory.py
│   ├── test_market_data.py / test_data_normalization.py / test_filter_logic.py / test_pdf_filter.py / test_report_download.py
│   ├── test_grade_consistency.py / test_validator.py / test_skill_logic_upgrade.py
│   └── test_system.py / test_full_import.py
│
├── data/                    # SQLite 数据库
│   ├── harness.db             # 自选股 + analysis_records（每股票保留最近 30 条 / 超 180 天清理）
│   └── knowledge/
│       ├── stock_memory.db    # 机构研报 + 事件时间线
│       └── reports/           # 已下载研报原文（.txt）
│
└── reports/                 # 运行产出
    ├── *.txt / *.md           # 单票完整投研报告
    ├── eval/                  # run_eval.py 输出（Markdown + JSON）
    └── backtest/              # run_backtest.py 输出（Markdown）
```

---

## 快速开始

### 一、安装

```bash
# Python 3.10 ~ 3.13（推荐 3.11 / 3.12 / 3.13）
pip install -r requirements.txt
```

> Python 3.13 需要 numpy >= 2.1.0（已在 requirements.txt 锁定）。

### 二、配置环境变量

复制 `.env.example` 为 `.env`，填入你的 API Key：

| 变量 | 说明 | 是否必需 |
|------|------|----------|
| `DEEPSEEK_API_KEY` / `QWEN_API_KEY` / `DOUBAO_API_KEY` 等 | 至少配置一个 LLM Key | **必需** |
| `TUSHARE_TOKEN` | Tushare Pro Token | 可选（未配置时自动降级 AkShare） |
| `FINNHUB_API_KEY` | Finnhub 美股数据 | 可选 |

### 三、运行

#### 方式一：Web 网页端（推荐）

```bash
# 方式 A：直接双击 start.bat（Windows）
# 方式 B：手动启动
python app.py
```

浏览器访问 `http://127.0.0.1:8080`。

**Web 端功能**：
- **左侧自选股**：输入 6 位代码添加，支持删除和批量刷新快照
- **中间分析区**：开始分析 → 异步 AJAX → 评分徽章 + 8 种 ECharts 图表（K线 / MACD / KDJ / RSI / 雷达图 / 估值仪表 / 资金流向 / 杜邦） + Markdown 报告
- **右侧对话面板**：分析完成后自动激活，可基于报告继续追问
- **知识库自动积累**：每次分析自动保存快照 + 评分/结论/信号/风险，刷新自选股自动拉取机构研报

#### 方式二：CLI 控制台

```bash
python main.py
# 或
python scripts/run_report.py
```

#### 方式三：跑测试

```bash
# 只跑离线核心用例（默认）
pytest

# 跑全量（含需要网络 / LLM 的集成测试）
pytest -m integration

# 跑特定模块
pytest tests/test_backtest.py -v
pytest tests/test_hallucination_validator.py -v
```

#### 方式四：跑回测

```bash
# 验证到期历史分析 + 生成 Markdown 报告
python scripts/run_backtest.py

# 只读已有落库结果（不联网取新价格）
python scripts/run_backtest.py --no-verify

# 自定义展望期和股票
python scripts/run_backtest.py --horizons 20,60 --stocks 600519,300750
```

---

## API 接口

| 方法 | 路径 | 功能 |
|------|------|------|
| GET | `/` | Web 首页 |
| POST | `/generate` | 表单提交分析（兼容旧版） |
| GET | `/api/watchlist` | 查询自选股列表 |
| POST | `/api/watchlist` | 添加自选股 |
| DELETE | `/api/watchlist/{stock_code}` | 删除自选股 |
| POST | `/api/watchlist/refresh` | 批量刷新自选股快照 + 自动拉取研报 |
| POST | `/api/analyze` | AJAX 异步分析股票 |
| POST | `/api/chat` | 上下文对话追问 |

---

## Agent 分析维度

| Agent | 分析维度 | 核心能力 |
|-------|----------|----------|
| DataAgent | 数据获取 | 统一获取各维度原始数据，多源归一化 |
| TechAgent | 技术面 | MA 趋势系统 / MACD / KDJ / 布林带 / 成交量结构 / 趋势强度分级 / 背离识别 |
| FundAgent | 基本面 | 杜邦 ROE 拆解 / 盈利质量 / 现金流质量 / 营运效率 / 成长持续性 / 财务健康度 |
| CapitalAgent | 资金面 | 北向资金 / 主力资金 / 融资融券余额 / 龙虎榜机构席位动向 |
| IndustryAgent | 行业面 | 周期判断 / 产业链上下游景气度 / 竞争格局 (CR3/CR5) / 政策环境影响 |
| ValuationAgent | 估值面 | PE/PB/PS 绝对估值 / 历史十年分位 / 行业相对估值 / DCF 折现 / 股息率 |
| RiskAgent | 风险面 | 股权质押 / 大股东减持 / 财务风险 / 经营集中度 / 市场波动 / 公司治理 |
| ChiefAgent | 整合报告 | 编排全流程 + 综合评分加权 + 生成最终机构级报告 + 回测校准注入 |

---

## 关键设计约束

### 1. 数字幻觉校验约定

- 幻觉率阈值：**20%**，超过则判定不通过
- 报告中需要校验的自由文本字段：`thesis`、`recommendation`、`key_signals`、`risk_factors`
- 非数据数字（日期 / 时间段 / 股票代码 / 指标名 / 评分分母）自动屏蔽，避免误判
- **10^k 单位错位为 critical 级**：报告数字与数据池恰好差 10/100/1000 倍且紧跟金额单位（亿/万/元）时，无论总幻觉率多少都强制修正

### 2. 质量门禁评分

四维度评分（满分 100，阈值 **60 分**）：

| 维度 | 满分 | 评分规则 |
|------|------|----------|
| 长度 | 30 | ≥800 字 → 30 / ≥500 → 20 / ≥200 → 10 / 否则 5 |
| 结构 | 25 | 含标题/编号 → 25 / 仅换行 → 10 |
| 数据引用 | 25 | ≥5 个数字+单位 → 25 / ≥2 → 15 / ≥1 → 8 |
| 结论 | 20 | ≥4 个判断词 → 20 / ≥2 → 12 / ≥1 → 5 |

每个 Agent 最多重试 **2 次**。

### 3. 北向资金监管断更

**自 2024-08-16 起，因监管政策，北向资金个股每日持仓数据已停止更新**。系统在 CapitalAgent 中已做降级处理：北向相关数据缺失时，自动增加主力资金 / 融资融券 / 龙虎榜权重，并在报告中明确标注「因监管政策自 2024-08-16 停止更新」，不伪装成"数据缺失"。

### 4. 数据保留策略

- `analysis_records`（`data/harness.db`）：每股票最多保留 **30 条**最近分析记录，超 **180 天**的旧记录自动清理
- 知识库研报：五层筛选漏斗，每股票最多 **10 篇**（最新优先），发布时间 ≤ **180 天**

### 5. Skill / Agent 职责分离

- **Skill 层**纯计算、无 LLM 调用、无网络请求；只输出数值化指标和信号，不生成自然语言
- **Agent 层**只做 LLM 调用和编排，不写计算逻辑
- **Connector 层**是唯一允许发起网络请求的层

---

## 回测校准闭环（系统"越用越准"的关键）

```
1. 用户分析股票 → ChiefAgent 生成报告 + 写入 analysis_records（含评分/评级/信号快照）

2. 回测 Runner 定时 / 手动触发：
   ├── 查询 analysis_records 中"已到期"的历史分析（分析日 + 20/60/120 天 ≤ 今日）
   ├── 取历史价格验证方向（grade → bullish/neutral/bearish）
   ├── 统计各维度准确率、confidence 校准曲线、grade 与胜率的相关性
   └── 落库到 backtest_outcomes

3. 下一次 ChiefAgent 分析时：
   └── runner.get_calibration_context() 从已落库结果生成"历史校准提示"
       → 注入到各专业 Agent 的 system prompt 中
       → LLM 会参考自己在该维度上的历史准确率，修正判断
```

运行入口：`python scripts/run_backtest.py`，产出见 `reports/backtest/`。

---

## 研报五层筛选漏斗

| 层级 | 规则 |
|------|------|
| 1. 机构白名单 | Top 30 券商（中金 / 中信 / 华泰等） |
| 2. 深度报告 | 标题含"深度 / 首次覆盖 / 专题"，排除"晨会 / 日报 / 点评" |
| 3. 时效性 | 发布时间 ≤ 180 天 |
| 4. 自选股限定 | 仅拉取自选股列表中的股票 |
| 5. 数量上限 | 每股票最多 10 篇（最新优先） |

多市场支持：A 股（AkShare）/ 港股（AkShare）/ 美股（Finnhub，需 Key）。

---

## 风险与免责

本项目仅作 **个人学习、技术研究与架构实践** 使用，不构成任何投资建议。

- 金融数据来源于 AkShare / Tushare / Finnhub 等第三方公开接口，数据准确性、完整性以官方专业数据源为准
- AI 生成的投研分析内容基于算法与公开数据，不代表投资意见
- 北向资金个股持仓数据因监管政策自 2024-08-16 起停止更新，资金面分析已降级处理
- 股市有风险，投资需谨慎。所有交易决策与盈亏由使用者自行承担

---

## 作者

wangzongbao
