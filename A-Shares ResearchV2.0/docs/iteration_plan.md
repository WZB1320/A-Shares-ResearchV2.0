# A-Shares Research 迭代计划（基于五方向评审结论）

> 2026-11-30 生成。依据：五方向优化评审 + 代码现状核实。
> 原则：只列剩余增量，已落地能力（幻觉校验、评分-评级纠偏、回测引擎、历史反馈注入）不重复建设，只做串接。
>
> **执行状态（2026-11-30）**：批次一（P0）+ 批次二（P1/P2）已完成 ✅
> - P0-1 ✅ `scripts/golden_dataset.py`（capture/run/compare 三命令）
> - P0-2 ✅ `scripts/run_calibration.py`（10分位分桶 + 样本不足标注 + 系统性偏差结论）
> - P0-3 ✅ `scripts/run_kpi.py` + `db.get_recent_analysis_records`（幻觉率与质量分分开汇报）
> - P0-4 ✅ app.py 启动后台线程验证到期分析（24h 节流）
> - P1-1 ✅ base_agent.FEWSHOT_EXEMPLARS 注入 system prompt
> - P1-2 ✅ report_schema.invalidation_condition 字段 + 可证伪性规则进 QUANT_ANCHOR_RULE
> - P1-3 ✅ 各 Agent PROMPT_VERSION 常量，写入日志与报告元数据
> - P2-1 ✅ fund 近5期趋势（FundSkill.build_history_trend）、tech 近60日摘要（TechSkill.summarize_60d）
> - P2-2 ✅ validator 数据溯源档案（as-of/来源/缺失清单）
> - P2-3 ✅ base_agent confidence 公式化（final = 自报 × (0.5+0.5×完整度)，fund 已挂钩）
> - 全量测试 122 passed；首个 KPI 快照：平均幻觉率 3.9%（60样本）、质量分 100
> - P3（max_tokens 落地、方法论注入、分组差异化、多情景）未动，按批次三/四推进

## 已落地能力盘点（不再重建）

| 能力 | 位置 | 状态 |
|---|---|---|
| 数字幻觉校验 + 修正重试 | `layers/validators/hallucination_validator.py`、`base_agent.py` 重试循环 | ✅ 阈值 20%，结果写入 `data_verification` |
| 评分-评级一致性纠偏 | `base_agent.py` grade_score_gap 兜底 + prompt 映射表 | ✅ |
| 量化锚定规则 | `base_agent.py` QUANT_ANCHOR_RULE | ✅ |
| 方向准确率回测引擎 | `layers/backtest/engine.py` + `scripts/run_backtest.py` | ✅ 含 hit_rate、维度归因 |
| 历史反馈注入 | `knowledge_base.build_tracking_context` | ✅ |
| confidence 落库 | `db.py` overall_confidence / backtest_outcomes.predicted_confidence | ✅ 字段已预留 |

---

## P0 评测闭环补全（第一优先级）

### P0-1 Golden Dataset 回归基准
- **做什么**：固定股票池（建议覆盖三个组别各 1~2 只：消费 600519、科技 300750、周期 601086/600028）+ 固定日期的数据快照，落盘到 `data/golden/`；扩展 `scripts/run_mock_600519.py` 的 mock 思路为通用快照加载器。
- **为什么先做**：后续所有 prompt/skill 改动都需要它做回归对比，是 P1/P2/P3 的前置依赖。
- **验收**：同一快照连续运行两次（temperature=0），报告 JSON diff 仅含时间戳类字段；prompt 改动前后可出对比报告。

### P0-2 Confidence 校准曲线
- **做什么**：新增 `scripts/run_calibration.py`，聚合 `backtest_outcomes.predicted_confidence` 与实际结果，按 confidence 分桶（50/60/70/80/90）输出"自报置信度 vs 实际命中率"对照表。
- **验收**：输出分桶报告；样本 <10 的桶标注"样本不足"；能发现系统性高估/低估方向。
- **依赖**：需要已积累足够的 backtest_outcomes 记录；不足时先靠 P0-3 持续积累。

### P0-3 质量 KPI 持续统计
- **做什么**：将 `data_verification`（幻觉率、是否通过）与 quality_gate 评分随报告落库，新增聚合查询输出 KPI 趋势（幻觉率、质量均分、通过率）。
- **明确分工口径**：quality_gate 只管**格式完整性**（长度/结构/关键词），幻觉校验器管**数据真实性**——两套分数分开统计，不合并成一个总分。
- **验收**：任一次分析运行后可查询到当日 KPI；幻觉率可作为 prompt 迭代的核心回归指标。

### P0-4 回测调度常态化
- **做什么**：把 `run_backtest.py` 接入 `harness/scheduler.py` 定时任务（如每周跑一次 5/10/20 日窗口），结果写入 KPI。
- **验收**：无需手动触发即产生最新命中率与维度归因。

---

## P1 快速项（低成本、高确定性，可穿插执行）

### P1-1 Few-shot 金样例注入
- **做什么**：从 `reference_reports/` 提炼"高质量分析 vs 低质量分析"对照示例各 1 段（合计 ≤300 字），作为常量加入 `base_agent.py`（与 QUANT_ANCHOR_RULE 同级），注入各 Agent system prompt。
- **约束**：示例必须精简，避免挤占输出预算（见 max_tokens 方案）；优质样例要带分位数引用和数字锚定的正面示范。
- **验收**：600519 快照上对比注入前后的报告，key_signals 数字锚定率提升。

### P1-2 可证伪性字段（失效条件）
- **做什么**：`report_schema.AgentReport` 新增 `invalidation_condition: str` 字段；各 Agent prompt 加硬规则（"每个结论必须附失效条件：跌破 XX 价位 / 量能低于 XX / 数据证伪则本判断作废"）；chief 汇总展示。
- **验收**：JSON 解析不出错；报告可见失效条件；回测引擎后续可据此跟踪失效事件（暂不实现）。

### P1-3 Prompt 版本化
- **做什么**：各 Agent 增加 `PROMPT_VERSION` 常量，写入日志行与报告元数据；改动 prompt 必须递增版本号。
- **验收**：日志可按版本过滤；配合 P0-3 的 KPI 可做版本间幻觉率对比（A/B 的原始素材）。

---

## P2 中成本项

### P2-1 时间轴数据注入
- **做什么**：
  - fund：skill 输出近 5 期财务趋势（现有 `report_date` 单点口径扩展为序列），prompt 中历史期仅用于趋势对比；
  - tech：量价给近 60 日摘要（涨跌幅分布、量能区间、关键支撑/阻力位）。
- **验收**：prompt 数据上下文可见趋势序列；报告出现"连续 N 期"类表述且引用具体期数。
- **风险**：上下文变长挤占 token 预算，与 max_tokens 方案联动调整。

### P2-2 数据质量档案结构化
- **做什么**：quality_context 从字符串拼接升级为结构化档案（每数据块：as-of 日期 / 来源等级 实时|延迟|估算|静态 / 缺失清单），`chief_agent.py` 的 `to_context_string()` 负责序列化。
- **验收**：北向数据等受限数据显示"因监管政策自2024-08-16停止更新"而非泛化缺失；来源等级随报告可追溯。

### P2-3 Confidence 公式化
- **做什么**：confidence = 数据完整度 × 信号内部一致性（程序计算），LLM 只做微调并给理由；历史命中率因子等 P0-2 校准数据积累后再启用。
- **验收**：同一输入下 confidence 可复现；与自报值的偏差进入 P0-2 校准对比。

---

## P3 高成本项（依赖前置条件）

### P3-0 max_tokens 预算冲突 — 解决方案（本轮只出方案，不执行）

**现状**：`base_agent.py` 中 `DEFAULT_MAX_TOKENS = 1200`，Agent 可通过类属性 `MAX_TOKENS` 覆盖；temperature=0.0。多情景输出 + 事实/推断/观点三层分离预计使 JSON 膨胀 2~3 倍，1200 预算下会被截断导致 JSON 解析失败。

**推荐方案：差异化预算 + 输出结构瘦身（方案 A + C 组合）**

- **A. 差异化类级预算**：利用现有 `MAX_TOKENS` 覆盖机制，按维度设定——重维度（fund/valuation/tech，未来承载多情景）2500~3000；轻维度（risk/capital）保持 1200~1500。实现成本最低，不动架构。
- **C. 输出结构瘦身**（关键，避免单纯烧 token）：
  - key_signals / risk_factors 各限 ≤4 条，每条 ≤80 字（现有"每条至少 1 个数字"规则保留）；
  - 多情景用紧凑 schema：每情景仅 `direction + trigger + probability` 三字段，不写叙述段落；
  - 三层分离用 `signal_type: fact|inference|opinion` 单字段标注，不拆三个数组。
- **备选方案 B（不推荐）**：分两次调用（结构化信号一次 + 叙述一次）——成本翻倍、两次输出逻辑一致性无保障。
- **风险与对策**：
  - 截断风险：`parse_json_report` 已有 error_report 兜底，但需在 P3 落地时增加"截断检测 → 自动重试并提高预算"路径；
  - 成本：token 消耗 ×1.5~2，落地前先用 P0-1 Golden Dataset 估算单次分析成本增量；
  - 验收：600519 快照上多情景 JSON 完整解析，无截断重试。

### P3-1 专业方法论注入（Skill 层改造）
- tech：趋势结构（均线排列+斜率）→ 动能验证（MACD/KDJ+背离）→ 量价确认 → 多周期共振，各步骤权重写入 skill 输出；
- fund：杜邦拆解 ROE → 净利润 vs 经营现金流验证（应计利润识别）→ 成长驱动分解（量/价/利）→ 财务预警信号；
- valuation：历史估值 band 分位 + 可比公司 + 方法适用性判断（周期股用 PB-band）；
- capital：从描述资金数据升级为推断资金行为（吸筹/出货/接力特征匹配）。
- **顺序**：按项目惯例 sample first——先以 fund 单 Agent 试点，验证后再横向复制。

### P3-2 分组差异化方法论
- 按用户既有偏好：科技看研发投入/渗透率拐点，周期看产能周期/商品价格，消费看品牌力/渠道库存；
- 依赖 P2-2 的数据档案标记股票组别，按组别切换方法论段落。

### P3-3 多情景输出 + 三层分离 + 分歧指数
- bull/base/bear 三情景（紧凑 schema，见 P3-0）+ 各情景触发条件与概率；
- key_signals 强制标注 fact|inference|opinion；
- chief 层将 debate 多空分歧量化为"分歧指数"入报。
- **依赖**：P3-0 预算方案落地；P0-1 用于回归验证。

---

## 执行顺序与依赖

```
P0-1 Golden Dataset ──┬─→ P1-1 ─→ 所有后续项的回归验证
                      ├─→ P3-0 成本估算 ─→ P3-0 落地 ─→ P3-3
P0-3 KPI 统计 ────────┼─→ P1-3 版本对比 ─→ prompt A/B
                      └─→ P0-2 校准 ─→ P2-3 公式化 confidence
P0-4 回测常态化 ────────→ P0-2 数据积累
P1-2 / P1-3 相互独立，可随时插入
P2-1 / P2-2 → P3-1 方法论注入 → P3-2 分组差异化
```

**建议批次**：
1. 批次一（P0 全部 + P1-2/P1-3）：打通评测地基，让后续改动全部可度量；
2. 批次二（P1-1 + P2 全部）：数据上下文与 prompt 质量；
3. 批次三（P3-0 落地 + P3-1 fund 试点）；
4. 批次四（P3-1 横向复制 + P3-2 + P3-3）。

## 全局风险

- **上下文/输出预算联动**：P2-1 时间轴、P1-1 few-shot 都在挤压 1200 token 的输入输出空间，任何一项落地前先看 P3-0 方案是否已批准；
- **质量口径分裂**：quality_gate（格式）与幻觉校验（真实性）必须分开汇报，P0-3 落地时固化；
- **backtest 样本不足**：校准曲线在样本 <30 时只出方向性结论，不用于调参。
