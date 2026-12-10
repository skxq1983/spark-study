# Spark 一周冲刺 · 可追踪清单

> 目标：一周内掌握 Spark 核心（SQL/DataFrame + RDD + 运行架构 + 调优 + Structured Streaming），能接住面试基础追问  
> 版本：Spark 3.5.1｜Scala 2.12｜JDK 11｜每天 2～3h  
> 开始日期：2026-12-07（周一）｜预计结束：2026-12-13（周日）  
> Day1 明细与笔记：`Day1-目标与笔记.md`  
> Day2 明细与笔记：`Day2-目标与笔记.md`  
> Day3 明细与笔记：`Day3-目标与笔记.md`  
> Day4 明细与笔记：`Day4-目标与笔记.md`  
> Day5 明细与笔记：`Day5-目标与笔记.md`  
> Day6 明细与笔记：`Day6-目标与笔记.md`  
> Day7 明细与笔记：`Day7-目标与笔记.md`  
> Scala 语法笔记（跟着代码记）：`Scala语法笔记.md`  
> Scala 语法不够用：`Scala-最小速查.md`

> 协作约定：每日练习由你本人完成；本文件只做勾选追踪。需要协助时再明确说「帮我做 DayN / 讲某概念 / 看代码」。
> 和 Flink 计划一样：**先跑通、再口述、最后落笔记**，不追求一次看懂源码。

---

## 总进度看板

| Day | 主题 | 状态 | 实际耗时 | 完成日 | 备注 |
|-----|------|------|----------|--------|------|
| 1 | 基础概念 + 环境 + 第一个 Demo | 🔵 进行中 |  |  | 2026-12-07 开始 |
| 2 | Spark SQL / DataFrame 为主 | ⬜ 未开始 |  |  |  |
| 3 | RDD + 宽窄依赖 + Shuffle + 缓存 | ⬜ 未开始 |  |  |  |
| 4 | Structured Streaming（对照 Flink） | ⬜ 未开始 |  |  |  |
| 5 | Debug 式看源码（4 条线） | ⬜ 未开始 |  |  |  |
| 6 | 调优 + 故障 + 高频口述 | ⬜ 未开始 |  |  |  |
| 7 | 复盘 + 面试话术 + 模拟追问 | ⬜ 未开始 |  |  |  |

状态写法：`⬜ 未开始` → `🔵 进行中` → `✅ 已完成` → `⏸️ 延期`

---

## 最终验收（Day7 勾选）

- [ ] 会写 DataFrame / Spark SQL / RDD 三类 Demo
- [ ] 能讲清 Job / Stage / Task、宽窄依赖、Shuffle、缓存与 Checkpoint
- [ ] 能讲清 Spark SQL 的 Catalyst 执行链路
- [ ] 能讲清 Structured Streaming 的 micro-batch、Watermark、输出模式、Exactly-Once
- [ ] 能按「现象 → 原因 → 处理」回答调优与数据倾斜问题
- [ ] 备好稳妥面试话术（不吹改内核）

---

## Day1｜基础概念 + 环境 + 第一个 Demo（2～3h）

**目标：** 搞清 Spark 是什么、和 MapReduce / Flink 怎么分工；本地跑通 DataFrame 与 RDD 两个 WordCount；能口述 Driver / Executor / Job / Stage / Task

### 任务清单

- [ ] 复盘：Spark 是什么、解决什么问题、典型链路
- [ ] 装好 JDK 11 + Spark 3.5.1 + Maven，IDEA 建 Scala 工程
- [ ] Demo1：DataFrame 版 WordCount（读本地文件 → 拆词 → 分组计数）
- [ ] Demo2：RDD 版 WordCount（flatMap → map → reduceByKey）
- [ ] 打开 Spark UI（4040），看懂一次 `show()` 触发了几个 Job / Stage / Task
- [ ] 熟记：SparkSession / Driver / Executor / Job / Stage / Task / RDD / DataFrame

### 今日验收

- [ ] 两个 WordCount 都能跑出结果
- [ ] 能口述：一段 Spark 代码从 `main` 到集群执行的大致路径
- [ ] 能说清 DataFrame 和 RDD 的区别（至少 3 点）

### 今日日志

- 完成情况：
- 卡住点：
- 明日注意：

---

## Day2｜Spark SQL / DataFrame 为主（2～3h）

**目标：** 独立写「读数据 → 清洗 → 聚合 → Join → 窗口函数 → 写出」的 DataFrame / SQL 程序，理解 Catalyst 做了什么

### 任务清单

- [ ] 读 CSV / JSON / Parquet，显式定义 Schema
- [ ] 临时视图 + `spark.sql(...)` 完成分组聚合
- [ ] DataFrame API 完成同样逻辑，对比可读性
- [ ] 两表 Join（普通 Join + Broadcast Join）
- [ ] 窗口函数：按城市取金额 TopN（`row_number() over`）
- [ ] 标量 UDF 一个，理解它为什么可能拖慢优化
- [ ] `df.explain(true)` 看逻辑计划 / 物理计划
- [ ] 结果写 Parquet，按日期分区

### 今日验收

- [ ] 能独立写出「CSV → 聚合 → Join → TopN → Parquet」整条链路
- [ ] 能口述 Catalyst 四步：解析 → 分析 → 优化 → 生成物理计划
- [ ] 能解释 DataFrame 为什么比裸 RDD 快

### 今日日志

- 完成情况：
- 卡住点：
- 明日注意：

---

## Day3｜RDD + 宽窄依赖 + Shuffle + 缓存（重中之重，2～3h）

**目标：** 吃透 RDD 的惰性、宽窄依赖如何切 Stage、Shuffle 到底写读什么、缓存和 Checkpoint 的区别  
**超时砍法：** 先保 1～4，广播变量 / 累加器能口述即可

### 任务清单

- [ ] Transformation vs Action：各写 5 个并说明是否触发 Job
- [ ] `reduceByKey` 与 `groupByKey` 各跑一遍，对比 Shuffle Read/Write 与耗时
- [ ] 画出 WordCount 的 DAG，标出宽依赖与 Stage 边界
- [ ] 在 Spark UI 的 Stage 详情里找到 Shuffle Write / Shuffle Read / Spill 指标
- [ ] `cache()` / `persist()` / `unpersist()`：同一 DataFrame 用两次，对比耗时
- [ ] `checkpoint()`：理解它切断血缘，和缓存的区别
- [ ] `repartition` vs `coalesce` 各跑一次，观察分区数变化
- [ ] （可选）Broadcast 变量做小表 Join；（可选）累加器计数

### 今日验收

- [ ] 能解释：为什么 `reduceByKey` 通常优于 `groupByKey`
- [ ] 能解释：Stage 为什么在宽依赖处切开
- [ ] 能解释：cache 与 checkpoint 各自解决什么问题
- [ ] 能对着 Spark UI 指出一次 Shuffle 的发生位置

### 今日日志

- 完成情况：
- 卡住点：
- 明日注意：

---

## Day4｜Structured Streaming（对照 Flink，2～3h）

**目标：** 会写「Source → 窗口聚合 → Sink」的流程序；理解 micro-batch、Watermark、输出模式、Checkpoint 与 Exactly-Once；能和 Flink 做对照

### 任务清单

- [ ] Rate Source → 10 秒滚动窗口计数 → console 输出
- [ ] 设置 `withWatermark`，理解它如何限制迟到数据与清理状态
- [ ] 三种输出模式各跑一次：append / update / complete
- [ ] 用 Socket 或文件 Source 写一个真正的 WordCount 流
- [ ] 配置 `checkpointLocation`，重启作业验证断点续跑
- [ ] （可选）`foreachBatch` 自定义 Sink；（可选）`Trigger.AvailableNow`
- [ ] 填完「Spark Structured Streaming vs Flink」对照表

### 今日验收

- [ ] 能独立写出「Rate/Socket → 窗口聚合 → console」并解释每行配置
- [ ] 能说清三种输出模式的差异与适用场景
- [ ] 能说清 Checkpoint 里存了什么，Exactly-Once 靠什么保证
- [ ] 能说出 Spark 微批与 Flink 原生流的至少 3 点差异

### 今日日志

- 完成情况：
- 卡住点：
- 明日注意：

---

## Day5｜Debug 式看源码（4 条线，2～3h）

**方式：** 在 Day1～Day4 自己的 Demo 上打断点跟踪，不硬读全目录

### 任务清单（只跟这 4 块）

- [ ] 提交链路：`spark-submit` → `SparkSubmit` → `SparkContext` → `DAGScheduler` / `TaskScheduler`
- [ ] Job 提交：Action → `runJob` → 切 Stage → `TaskSet` → `launchTask`
- [ ] Shuffle：`ShuffleMapTask` 写 data + index → 下游 fetch
- [ ] 内存：`UnifiedMemoryManager` 的 execution / storage 如何共享与借用

### 今日验收

- [ ] 不逐行懂代码，能按笔记模板口述「一个 Action 如何变成 Task 并执行」
- [ ] 能口述 Shuffle 写入与读取的大致过程
- [ ] 能说清 execution memory 与 storage memory 的关系

### 笔记模板（填空）

```
提交链路：spark-submit → SparkSubmit → ... → SparkContext → DAGScheduler + TaskScheduler
Job 提交：Action → SparkContext.runJob → DAGScheduler.submitJob → 按宽依赖切 Stage
          → submitMissingTasks → TaskSet → TaskScheduler → Executor.launchTask
Shuffle：ShuffleMapTask → ShuffleManager.getWriter → 写 data 文件 + index 文件
          → 下游 BlockStoreShuffleReader fetch
内存：UnifiedMemoryManager：execution 与 storage 共享一块内存，可互相借用
补充观察：
```

### 今日日志

- 完成情况：
- 卡住点：
- 明日注意：

---

## Day6｜调优 + 故障 + 面试高频题（2～3h）

**目标：** 每题准备 30～60 秒口述稿；看到现象能说出原因和处理

### 任务清单

- [ ] Spark UI 定位慢 Stage：Shuffle Read/Write、Spill、GC Time、Task 倾斜
- [ ] 并行度与分区：`spark.sql.shuffle.partitions`、AQE 合并小分区
- [ ] Join 策略：Broadcast / Shuffle Hash / Sort Merge，什么时候用哪个
- [ ] 数据倾斜：现象、原因、加盐 / 两阶段聚合 / AQE Skew Join
- [ ] 内存与 GC：统一内存模型、Executor OOM、`Task not serializable`
- [ ] 缓存策略：什么该缓存、StorageLevel 怎么选、什么时候 unpersist
- [ ] 小文件与存储：Parquet、分区裁剪、谓词下推、小文件合并
- [ ] 容错：血缘重算、Stage 重试、Fetch Failure、Checkpoint
- [ ] 三种部署模式：local / standalone / YARN（K8s 了解即可）

### 今日验收

- [ ] 合上笔记能按「现象 → 原因 → 处理」口述以上清单
- [ ] 能画出 Spark 内存分区示意图
- [ ] 能说清 Spark 和 Flink 在容错上的差异

### 口述稿存放

- 调优与倾斜：见 `Day6-目标与笔记.md` 第二、三节
- 内存与 GC：见第四节
- 容错与部署：见第五、六节

### 今日日志

- 完成情况：
- 卡住点：
- 明日注意：

---

## Day7｜复盘 + 话术 + 模拟自问自答（2h）

### 任务清单

- [ ] 30min：重跑前 6 天 Demo，确认都能跑
- [ ] 40min：背熟固定话术（见 Day7 笔记第二节）
- [ ] 50min：自问自答 5 题，录音或对着镜子说一遍
- [ ] 回写本清单：把总进度看板全部改成 `✅`

### 固定话术（初稿，Day7 校准）

> 我主要用 Spark SQL / DataFrame 做离线批处理，也用 RDD 写过底层的分组聚合和去重。SQL 侧写过 CSV / Parquet 接入、分组聚合、Join、窗口函数 TopN 和 UDF；RDD 侧写过 WordCount、宽窄依赖对比、Shuffle 指标观察、cache / checkpoint 和广播变量。流处理用 Structured Streaming 写过 Rate / Socket 接入、事件时间窗口、Watermark 和断点续跑。  
> Spark 内核源码没有通读，也没有改过内核。提交链路、Stage 切分、Shuffle 写读、统一内存管理这几块，我是对着自己的 Demo 打断点跟过一遍的。调优上做过分区数、广播 Join、缓存策略和倾斜处理的实践。

> ⚠️ 面试定位：**会用 + 跟过关键链路**，不吹「读过全部源码 / 改过内核」。

### 模拟追问（打勾 = 能流畅答完）

- [ ] Spark 提交流程？Job / Stage / Task 什么关系？
- [ ] 宽窄依赖是什么？为什么在宽依赖切 Stage？
- [ ] Shuffle 的过程？`reduceByKey` 和 `groupByKey` 区别？
- [ ] Spark SQL 底层怎么执行？Catalyst 做了什么？
- [ ] Spark 内存怎么管理？OOM 怎么排查？
- [ ] 数据倾斜怎么发现、怎么处理？
- [ ] Structured Streaming 的 Watermark / 输出模式 / Exactly-Once？
- [ ] Spark 和 Flink 的区别？

### 卡壳标准答法

> 这块底层细节我暂时没有深入阅读，目前重点在业务开发和核心执行流程，后续会继续深挖。

### 今日日志

- 完成情况：
- 仍薄弱点：
- 面试前再看：

---

## 重要取舍（全程遵守）

### 放弃

- Spark 内核全量源码、RPC / 网络栈、存储层细节
- MLlib、GraphX、SparkR
- 复杂集群部署（YARN 调参、K8s Operator）、源码编译发 PR
- 把 Structured Streaming 当 Flink 一样深挖（先会写、能讲清语义）

### 只抓

- 业务开发：DataFrame / SQL / RDD
- 4 个核心原理：宽窄依赖与 Stage、Shuffle、缓存与容错、统一内存管理
- 流处理：Structured Streaming 的 micro-batch / Watermark / 输出模式 / Exactly-Once
- 调优：分区、Join 策略、数据倾斜、OOM 排查

## 配套资料（不扩面）

- Apache Spark 3.5.1 官方文档（优先）
- Spark 官方 Examples（`examples/src/main/scala`）
- GitHub：`apache/spark` 3.5 分支（仅断点调试）
- 一个入门视频教程（跟敲 DataFrame + Streaming 即可）

---

## 使用方式

1. 每天开始：把总进度看板对应 Day 改为 `🔵 进行中`，勾任务清单
2. 每天结束：勾「今日验收」，写「今日日志」，看板改为 `✅` 或 `⏸️`
3. 和 AI 协作时：直接说「按学习计划推进 DayN」或「勾选 DayN 已完成项」
