# Day4｜目标 · 工作明细 · 学习笔记

> 日期：2026-12-10（周四）｜预计 2～3h｜今天做 Spark 的流，重点和 Flink 对照  
> 对应清单：`Spark一周冲刺-可追踪清单.md` → Day4

---

## 一、今天目标（一句话）

会写 **「Source → 窗口聚合 → Sink」** 的 Structured Streaming 程序，讲清 **micro-batch、Watermark、三种输出模式、Checkpoint 与 Exactly-Once**。

### 完成标准（今日验收）

- [ ] Rate Source → 10 秒窗口计数 → console 跑通
- [ ] 三种输出模式各跑一次，能说清差异
- [ ] 设置 `withWatermark`，能解释它限制了什么、清理了什么
- [ ] 配置 `checkpointLocation`，重启作业能续跑
- [ ] 能填完「Spark Structured Streaming vs Flink」对照表
- [ ] 能口述 Checkpoint 里存了什么、Exactly-Once 靠什么

---

## 二、Structured Streaming 核心（先建立心智模型）

### 1. 一句话理解

**把持续到来的数据看成一张不断追加的「无界表」，每批次只计算新增数据，结果写到另一张结果表。** 底层是**微批（micro-batch）**，不是 Flink 那种逐条的原生流。

```text
无界输入表（append）
  → 增量查询（每批只算新数据）
  → 结果表（append / update / complete）
  → Sink（console / file / Kafka / foreachBatch）
```

### 2. 和 Flink 的定位差异（先记结论）

| 维度 | Spark Structured Streaming | Flink |
|------|----------------------------|-------|
| 执行模型 | 微批（micro-batch） | 原生流（逐条 / 事件驱动） |
| 延迟 | 亚秒～秒级 | 毫秒～秒级 |
| 时间语义 | Event Time + Watermark | Event Time + Watermark |
| 状态 | State Store + Checkpoint | Keyed State + Checkpoint / Savepoint |
| 容错 | Checkpoint + 可重放 Source + 幂等 Sink | Checkpoint + 两阶段提交 |
| SQL | Spark SQL 同一套 | Flink SQL |
| 强项 | 批流统一、生态、数仓近实时 | 低延迟、复杂事件、状态计算 |
| 背压 | 微批天然按批拉取 | 基于 Credit 的网络背压 |

> 面试别说「Spark 流比 Flink 快」，正确说法是：**Spark 用微批换取统一性，延迟通常高于 Flink；Flink 用原生流换低延迟。**

### 3. 三种输出模式（必须脱口而出）

| 模式 | 输出什么 | 适用 | 限制 |
|------|----------|------|------|
| **Append** | 只输出本批次**新增**的行 | 明细追加、带 Watermark 的窗口最终结果 | 聚合必须有 Watermark，否则无法判断何时算「最终」 |
| **Update** | 只输出本批次**有变化**的行 | 聚合结果实时更新 | 只有聚合查询支持 |
| **Complete** | 每批次输出**全量**结果 | 结果集很小的聚合 | 状态会越来越大，不适合大结果集 |

> 记忆：**Append 只发新的，Update 只发变的，Complete 每次全发。**

### 4. Watermark 到底在干什么

```scala
df.withWatermark("event_time", "10 minutes")
```

- 引擎持续记录当前最大事件时间 `maxEventTime`
- 水位线 = `maxEventTime - delay`
- **窗口结束时间 ≤ 水位线** 的窗口会被判定为「不会再变」，可以输出并清理状态
- 事件时间早于水位线的数据视为**迟到数据**，聚合时默认丢弃（不报错）

**两个作用：**

1. 让 Append 模式知道「这个窗口可以定稿了」
2. 限制状态无限增长（过期窗口的状态被清理）

> 注意：Watermark 只对**事件时间 + 有状态算子**有意义；Socket Source 没有事件时间，用不上。

### 5. Checkpoint 里存了什么

| 内容 | 作用 |
|------|------|
| Source 偏移量 | 重启后从哪继续读（Kafka offset / 文件列表） |
| 聚合状态 | 窗口、去重、join 的中间状态 |
| 提交日志（commit log） | 哪些批次已经完成，保证不重复处理 |
| 查询元数据 | 查询 ID、schema 等 |

**结论：** 流查询必须配 `checkpointLocation`，且**一个查询一个目录**；换逻辑后复用旧 checkpoint 可能直接报错。

### 6. Exactly-Once 怎么来的

```text
可重放 Source（能按 offset 重读）
  + Checkpoint 记录 offset 与状态
  + 幂等 / 事务 Sink（重复写不产生重复结果）
  = 端到端 Exactly-Once
```

- Spark **内部**（Source → 状态 → 结果）可以做到 Exactly-Once
- **端到端**取决于 Sink：文件 Sink 依赖提交日志；Kafka Sink 默认至少一次，需要幂等/事务；`foreachBatch` 要自己做幂等（如按 `batchId` 去重 / upsert）

> 和 Flink 的两阶段提交不同：Spark 更多依赖 **checkpoint + 幂等写**。

### 7. Trigger（什么时候算一批）

| Trigger | 含义 |
|---------|------|
| 默认（不写） | 上一批做完立刻做下一批，尽可能快 |
| `Trigger.ProcessingTime("5 seconds")` | 每 5 秒触发一批 |
| `Trigger.AvailableNow()` | 把当前可用数据处理完就停（3.3+，替代 `Trigger.Once`） |
| `Trigger.Continuous("1 second")` | 连续处理模式（实验性，算子支持有限） |

---

## 三、今天要做的工作明细（按顺序做）

| 序号 | 工作项 | 做什么 | 产出 / 怎么算完成 | 建议耗时 |
|------|--------|--------|-------------------|----------|
| 1 | Rate 流 | `format("rate")` 生成数据，console 输出 | 每秒看到新行 | 20min |
| 2 | 窗口聚合 | 10 秒滚动窗口 + `count`，Update 模式 | 窗口结果持续更新 | 30min |
| 3 | Watermark | 加 `withWatermark`，改 Append 模式 | 窗口到点后只输出一次 | 30min |
| 4 | 输出模式 | Append / Update / Complete 各跑一次 | 能说清差异 | 25min |
| 5 | Socket 流 | Socket 接入 + WordCount | 输入单词能看到计数 | 25min |
| 6 | Checkpoint | 配 checkpoint，重启作业 | 不重复、不丢 | 20min |
| 7 | 对照表 | 填完 Spark SS vs Flink | 能口述 3 点差异 | 20min |
| 8 | 可选 | `foreachBatch` 自定义 Sink；`AvailableNow` | 能讲清用途 | 20min |

---

## 四、Demo 说明

### Demo1：Rate + 窗口聚合（Update 模式）

```scala
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

val spark = SparkSession.builder()
  .appName("RateWindow")
  .master("local[*]")
  .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

val rate = spark.readStream
  .format("rate")
  .option("rowsPerSecond", 10)
  .option("numPartitions", 2)
  .load()

val agg = rate
  .withWatermark("timestamp", "10 seconds")
  .groupBy(window(col("timestamp"), "10 seconds"))
  .count()

val query = agg.writeStream
  .outputMode("update")
  .format("console")
  .option("truncate", false)
  .option("checkpointLocation", "checkpoint/rate-update")
  .trigger(Trigger.ProcessingTime("5 seconds"))
  .start()

query.awaitTermination()
```

**预期输出（每 5 秒一批）：**

```text
-------------------------------------------
Batch: 1
-------------------------------------------
+------------------------------------------+-----+
|window                                    |count|
+------------------------------------------+-----+
|[2026-12-10 10:00:00, 2026-12-10 10:00:10]|   50|
+------------------------------------------+-----+
```

同一窗口在后续批次里可能继续更新（Update 模式只发变化行）。

### Demo2：Append 模式 + Watermark

把输出模式改成 `append`，窗口结果会在**水位线越过窗口结束时间后**只输出一次。

> 若不加 Watermark 直接 Append，聚合会报错：`Append output mode not supported when there are streaming aggregations ... without watermark`。

### Demo2.5：Complete 模式（结果集要小）

```scala
val q = agg.writeStream
  .outputMode("complete")
  .format("console")
  .option("truncate", false)
  .option("checkpointLocation", "checkpoint/rate-complete")
  .trigger(Trigger.ProcessingTime("5 seconds"))
  .start()
```

> Complete 每次把**全量结果**重新输出，结果集一大就会越来越慢，生产上很少用于大结果集。也可以用 `format("memory")` + `queryName` 后接 `spark.sql(...)` 观察。

### Demo3：Socket WordCount

```scala
import spark.implicits._

val lines = spark.readStream
  .format("socket")
  .option("host", "localhost")
  .option("port", 9999)
  .load()

val words = lines.as[String]
  .flatMap(_.split("\\s+"))
  .filter(_.nonEmpty)

val counts = words.groupBy("value").count()

val query = counts.writeStream
  .outputMode("update")
  .format("console")
  .option("checkpointLocation", "checkpoint/socket-wc")
  .trigger(Trigger.ProcessingTime("5 seconds"))
  .start()

query.awaitTermination()
```

**Windows 起 Socket 服务（PowerShell）：**

```powershell
$listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 9999)
$listener.Start()
while ($true) {
  $client = $listener.AcceptTcpClient()
  $stream = $client.GetStream()
  $writer = [System.IO.StreamWriter]::new($stream)
  while ($true) {
    $line = Read-Host "输入一行（回车发送）"
    $writer.WriteLine($line); $writer.Flush()
  }
}
```

### Demo4（可选）：`foreachBatch` 写 Parquet

```scala
val query2 = counts.writeStream
  .foreachBatch { (batchDF: org.apache.spark.sql.DataFrame, batchId: Long) =>
    batchDF.write
      .mode("append")
      .parquet(s"output/stream-batch-$batchId")
  }
  .option("checkpointLocation", "checkpoint/socket-foreach")
  .start()
```

> `foreachBatch` 是自定义 Sink 的入口，也是做幂等 upsert 的地方。

### 笔记（跑通后补）

| 项 | 记录 |
|----|------|
| Rate 每秒行数 |  |
| 窗口大小 / 触发间隔 |  |
| Update 与 Append 输出差异 |  |
| 水位线延迟 |  |
| checkpoint 目录 |  |
| 重启后是否重复输出 |  |
| Socket 测试输入 |  |

---

## 五、学习重点 · 笔记区（边学边填）

### A. 三种输出模式（口述稿）

> Append 只输出本批次新增的行，聚合场景必须配 Watermark 才能知道窗口何时定稿；Update 只输出本批次有变化的行，适合持续更新的聚合结果；Complete 每批次把全量结果重新输出一遍，只适合结果集很小的场景，否则状态和输出都会膨胀。

### B. Watermark（口述稿）

> Watermark 是事件时间上的一个阈值，等于当前观察到的最大事件时间减去允许延迟。窗口结束时间小于等于水位线时，引擎认为这个窗口不会再有新数据，可以输出结果并清理状态；比水位线还晚到的数据会被当作迟到数据丢弃。它同时解决「何时输出」和「状态无限增长」两个问题。

### C. Checkpoint 与 Exactly-Once（口述稿）

> Checkpoint 里存了 Source 的读取偏移、聚合状态、已完成批次的提交日志和查询元数据。重启时先恢复状态和偏移，再从上次位置继续读，所以不会丢；要保证不重复，Sink 必须幂等或支持事务，比如按 batchId 去重、按主键 upsert。Spark 内部能保证 Exactly-Once，端到端要看 Sink。

### D. Spark Structured Streaming vs Flink（填完）

| 维度 | Spark SS | Flink | 我的理解 |
|------|----------|-------|----------|
| 执行模型 |  |  |  |
| 延迟 |  |  |  |
| 状态管理 |  |  |  |
| 容错 |  |  |  |
| 背压 |  |  |  |
| 适合场景 |  |  |  |

### E. 今天观察到的现象

- 不加 Watermark 用 Append 报了什么错：
- Update 模式下同一窗口出现了几次：
- 重启后 offset 是否续上：
- checkpoint 目录里有哪些子目录：

### F. 今日卡住点 / 明日注意

- 卡住点：
- 解决办法：
- 明日注意：Day5 打断点看源码，先把 IDEA 的「Attach to Process / Debug」配置好；Spark 源码不用全下载，Maven 依赖里能直接看

---

## 六、今日收工检查

- [ ] Rate 窗口聚合跑通
- [ ] 三种输出模式都试过
- [ ] Watermark 生效，Append 能定稿输出
- [ ] Socket WordCount 跑通
- [ ] Checkpoint 重启验证通过
- [ ] 对照表填完，能口述 3 点差异
- [ ] 回写总清单：Day4 标 `✅ 已完成`

---

## 七、Day4 遗留 & 沉淀

**待补：**

- 用 Kafka 做一次真实 Source（有余力再做，依赖 `spark-sql-kafka-0-10_2.12`）
- 记录一次「改 SQL 逻辑后复用旧 checkpoint」的报错，理解 checkpoint 的绑定关系

**已沉淀的问答（后面会被追问）：**

- 为什么流查询必须指定 checkpointLocation：要存 offset + 状态，重启才能续
- Append 模式为什么要求 Watermark：否则聚合结果永远可能被更新，无法定稿
- `dropDuplicates` 在流里也需要 Watermark 才能清理状态
- 微批的「批」不是固定时间，而是 Trigger 决定；默认是上一批完成就下一批
