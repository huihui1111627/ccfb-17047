# 中药煎药调用链关键路径分析服务

医院煎药房从开方到取药跨越十几个系统（审方、计价、调配、浸泡、煎煮、包装、
配送……），其中既有同步调用、并行分支，也有消息异步触发和失败重试。本服务读取
已采集的调用链数据，对每条链找出**真正决定总耗时的那一串片段（关键路径）**，
按服务/步骤汇总，并通过网页展示。

## 核心能力与需求对应

| # | 需求 | 实现方式 |
|---|------|----------|
| 1 | 并行分支只有最晚结束的一支计入关键路径 | DAG 最长路径（CPM），较早结束的分支即使自身很慢也不关键 |
| 2 | 同一服务多次调用只算真正挡路的几次 | 关键 span 集合逐片段标记，非关键调用计入 parallel |
| 3 | 异步消息接入同一条链，排队时间单列 | producer→consumer 消息边，排队区间切成独立 `queue` 块 |
| 4 | 失败重试识别，失败尝试单列为浪费 | 重试组识别失败 attempt，其耗时与退避间隙归为 `waste`，永不关键 |
| 5 | 片段缺失/未到要标出不完整与可信度 | 悬空引用、open span、消息对缺失、manifest 计数核对；high/medium/low 分级 |
| 6 | 汇总说明"快一倍整体能快多少" | `speedup_2x_ms` 只统计关键工作的一半，非关键服务提速无收益 |
| 7 | 按加急等级分组 | 按 `(period, urgency)` 分桶，急诊/普通各自排名 |
| 8 | 每天几百万链、内存不随链数增长 | 流式聚合，状态只随服务数增长；明细用有界蓄水池采样 |

## 架构

```
internal/
  model         采集数据模型（span / trace / 消息 / 重试字段）
  skew          时钟偏差：父子嵌套 + 消息先后的差分约束，Bellman-Ford 求解
  criticalpath  共享关键路径引擎（Kahn 拓扑 + 多源最长路径）   ← 生产与自测共用
  timeline      共享时间轴切块与关键块标记（服务/排队/浪费/空闲）← 生产与自测共用
  analyzer      单链分析流水线：纠偏 → 重试标记 → 关键路径 → 切块 → 服务归因
  aggregate     流式有界聚合：排名、快一倍反事实、加急分组、时段对比
  simulator     固定种子生成带并行/异步/偏差/丢片段的模拟链，并给出已知真值
  web           HTTP API + 内嵌单页应用（甘特图高亮关键路径）
  selftest      与已知答案逐条比对、手算例子核对、吞吐与内存测试
cmd/traceanalyzer  命令行入口
```

**为什么自测可信**：生产分析器和模拟器的"真值"调用的是**同一份** `criticalpath`
引擎和**同一份** `timeline` 切块代码。模拟器用独立的数据生成与已知答案构造，
但路径判定和耗时归因逻辑不重复实现，因此不存在"两套算法各写一遍、恰好都错"的
盲区。

## 关键路径算法

1. 每个 span 映射为 start/end 两个事件；
2. 叶子 span 有自身时长边；编排型 span 通过嵌套边
   （`parent.start→child.start`、`child.end→parent.end`）表达墙钟时间，避免重复计数；
3. 异步消息加 `producer.end→consumer.start` 边，权重即排队等待；
4. Kahn 拓扑排序（同刻 start 先于 end、确定 tie-break），多源最长路径 DP；
5. 从全局最晚结束事件回溯，得到关键 span 与关键消息集合。

并行分支天然由最长路径决出胜负；失败 attempt 不进关键集合，其时间由 timeline
归为浪费。

## 运行

```bash
# 生成 5 万条模拟链并启动网页（默认 :8080）
go run ./cmd/traceanalyzer -count 50000

# 时钟完全对齐，便于观察精确毫秒归因
go run ./cmd/traceanalyzer -count 50000 -zero-skew

# 接入真实采集数据（JSON Lines，每行一个 model.Trace）
go run ./cmd/traceanalyzer -input traces.jsonl -addr :8080
```

打开 `http://localhost:8080`：

- 左侧：服务拖后腿排名、排队/重试浪费、"快一倍可省"、两时间段对比、加急等级筛选；
- 右侧：单条链甘特图，**红框高亮关键路径片段**，颜色区分服务/排队/重试浪费/空闲，
  旁边是该链每个服务的关键工作、并行耗时、关键排队、重试浪费和调用次数；
- 不完整链顶部显示可信度横幅与具体数据问题。

## 自测

```bash
go test ./...
```

- `analyzer.TestHandCalculated`：手算小例子，逐服务核对每个毫秒的归因；
- `selftest.TestExactAttributionZeroSkew`：3000 条零偏差链，关键集合与精确毫秒
  归因与已知真值**逐条完全一致（总误差 0ms）**；
- `selftest.TestCriticalSetWithSkew`：3000 条带时钟偏差链，验证关键集合、不完整
  检测与可信度分级；
- `selftest.TestScaleThroughputAndMemory`：20 万条链全流程，约 7700 链/秒，
  聚合堆增长约 1MB（有界，不随链数增长）；
- `aggregate`：排名、快一倍反事实、加急分组、时段对比、蓄水池内存上限。

## 数据模型要点（JSONL 字段）

- `parent_id` 建立同步树；消息通过生产者/消费者 span 上相同的 `msg_id` +
  `msg_role` 连接，可跨根 span 把异步后续步骤接回同一条链；
- `retry_group` / `attempt_no` / `final` / `error` 描述重试；非 final 的 error
  attempt 即失败尝试；
- `open=true` 表示片段采集时仍在运行；`known_span_count` / `known_message_count`
  是采集端清单计数，用于判定丢片段（缺失时退化为结构启发式检测）。
