# Day1｜目标 · 工作明细 · 学习笔记

> 日期：2026-12-07（周一）｜预计 2～3h｜今天不碰源码  
> 对应清单：`Spark一周冲刺-可追踪清单.md` → Day1

---

## 一、今天目标（一句话）

搞清 **Spark 是什么、和 MapReduce / Flink 怎么分工**，本地跑通 **DataFrame 与 RDD 两个 WordCount**，并能口述 **一段代码从 main 到 Executor 执行**的大致路径。

### 完成标准（今日验收）

- [ ] 能用自己的话说清：Spark 干什么、典型链路是什么
- [ ] Demo1（DataFrame）能跑出词频
- [ ] Demo2（RDD）能跑出词频
- [ ] Spark UI（4040）能看到 Job / Stage / Task
- [ ] 能口述：SparkSession / Driver / Executor / Job / Stage / Task 各是什么

---

## 二、Spark 是干什么的？（先建立心智模型）

### 1. 一句话定义

**Apache Spark 是统一的大数据计算引擎**：以内存计算和 DAG 执行为核心，同一套引擎覆盖批处理（DataFrame / SQL / RDD）、流处理（Structured Streaming）和机器学习（MLlib）。

### 2. 和常见组件的分工（记链路，不背名词）

| 角色 | 典型组件 | 干什么 |
|------|----------|--------|
| 数据采集 / 缓冲 | Kafka / Flume / Sqoop | 把数据接进来、落地 |
| 存储 | HDFS / S3 / Hive / 本地文件 | 存原始数据与结果 |
| **离线计算** | **Spark** | 清洗、关联、聚合、跑批、特征加工 |
| 实时计算 | Flink / Spark Structured Streaming | 实时指标、告警 |
| 结果分析 | Hive / ClickHouse / MySQL / BI | 报表、即席查询 |

典型离线链路：

```text
业务库 / 日志 → HDFS / Hive（ODS）→ Spark（清洗 + 关联 + 聚合）→ Hive / ClickHouse / Parquet（ADS）
```

> 和 Flink 的分工：**Spark 的主战场是离线批处理与数仓 ETL**；Flink 的主战场是低延迟实时流。Spark 也能流，但底层是微批（micro-batch），延迟通常秒级起步。

### 3. 用在什么场景（面试常问）

| 场景 | 例子 |
|------|------|
| 离线数仓 ETL | ODS → DWD → DWS → ADS 分层加工 |
| 报表 / 指标 | 每日 GMV、留存、漏斗 |
| 数据清洗 | 日志解析、去重、脏数据过滤 |
| 特征工程 | 用户画像、推荐特征 |
| 即席分析 | 分析师写 Spark SQL 查大表 |
| 流处理 | Structured Streaming 做近实时聚合（秒级） |

### 4. 今天必须分清的 5 个概念

| 概念 | 一句话 |
|------|--------|
| **RDD** | 弹性分布式数据集：不可变、可分区、带血缘，最早的计算抽象 |
| **DataFrame** | 带 Schema 的分布式表，`Dataset[Row]`，走 Catalyst 优化 |
| **Dataset** | 带类型（case class）的分布式数据集，编译期类型安全 |
| **惰性求值** | Transformation 只记血缘，遇到 Action 才真正提交 Job |
| **DAG** | 有向无环图：把一串算子依赖画出来，再按宽依赖切 Stage |

### 5. Spark vs MapReduce vs Flink（先用大白话，Day7 再校准）

| 维度 | MapReduce | Spark | Flink |
|------|-----------|-------|-------|
| 执行模型 | 磁盘为主的批 | 内存 + DAG 的批/微批 | 原生流，批视为有界流 |
| 中间结果 | 落盘 | 尽量放内存，可溢写 | 网络传输 / 状态后端 |
| 延迟 | 分钟级 | 秒～分钟级（批） | 毫秒～秒级 |
| 迭代计算 | 差（反复落盘） | 好（cache 复用） | 好（状态） |
| 容错 | 任务重算 | 血缘重算 + checkpoint | Checkpoint / Savepoint |
| 典型场景 | 老 Hadoop 批任务 | 离线数仓、ETL、SQL | 实时风控、实时指标 |

**今天只要记住定位：** Spark 强在**批 + SQL + 生态**；Flink 强在**真正的流 + 状态 + 低延迟**。

---

## 三、今天要做的工作明细（按顺序做）

| 序号 | 工作项 | 做什么 | 产出 / 怎么算完成 | 建议耗时 |
|------|--------|--------|-------------------|----------|
| 1 | 概念复盘 | 读完第二节，填完 5 个概念 | 能口述 Spark 定位与链路 | 20～30min |
| 2 | 装环境 | JDK 11、Spark 3.5.1、Maven、IDEA Scala 插件 | `spark-shell` 能启动 | 30～50min |
| 3 | 建工程 | Maven + Scala 2.12 工程，引入 spark-sql 依赖 | 工程能编译 | 30～40min |
| 4 | Demo1 | DataFrame WordCount | 控制台输出词频 | 30～40min |
| 5 | Demo2 | RDD WordCount | 控制台输出词频 | 20～30min |
| 6 | 看 UI | 打开 4040，数 Job / Stage / Task | 笔记记下数字与截图 | 15～20min |

**今天不做：** 源码、集群部署、Structured Streaming、调优。

---

## 四、两个 Demo 完成了什么功能？

### Demo1：DataFrame WordCount

**业务功能（人话）：** 读一个本地文本文件，按空白拆词，统计每个单词出现次数，按次数倒序打印前 20 个。

**处理链路：**

```text
textFile（读文件，Dataset[String]）
  → flatMap（拆词）
  → filter（去空串）
  → groupBy("value")（分组）
  → count（计数）
  → orderBy（排序）
  → show（触发执行）
```

**代码骨架：**

```scala
package com.example

import org.apache.spark.sql.SparkSession

object WordCountDF {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("WordCountDF")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    val lines = spark.read.textFile("data/words.txt")

    val counts = lines
      .flatMap(_.split("\\s+"))
      .filter(_.nonEmpty)
      .groupBy("value")
      .count()
      .orderBy($"count".desc)

    counts.show(20, truncate = false)

    spark.stop()
  }
}
```

### Demo2：RDD WordCount

**处理链路：**

```text
textFile（HadoopRDD）
  → flatMap（拆词）
  → map(word => (word, 1))
  → reduceByKey(_ + _)（本地预聚合 + Shuffle 聚合）
  → sortBy（排序）
  → take / foreach（触发执行）
```

**代码骨架：**

```scala
val sc = spark.sparkContext
val top = sc.textFile("data/words.txt")
  .flatMap(_.split("\\s+"))
  .filter(_.nonEmpty)
  .map(word => (word, 1))
  .reduceByKey(_ + _)
  .sortBy(_._2, ascending = false)
  .take(20)

top.foreach(println)
```

### 这个 Demo 帮你验证什么

- [ ] 本地 Spark 作业能提交并运行
- [ ] 理解「Transformation 惰性 + Action 触发」
- [ ] 看到 `show()` / `take()` 背后的 Job
- [ ] 直观感受 DataFrame API 与 RDD API 的差别

### Demo 运行时你该看到的现象

1. 启动后日志先刷一堆 `WARN`（正常）
2. `show()` 时 Spark UI 出现一个 Job，通常 2 个 Stage（`reduceByKey` 处切一刀）
3. 控制台打印 `+-----+-----+` 形式的词频表
4. RDD 版输出的 `(hello,3)` 顺序可能与 DataFrame 不同（排序后应一致）

---

## 五、环境搭建要点（Windows）

### 版本组合（建议固定，不要追新）

| 组件 | 版本 | 说明 |
|------|------|------|
| JDK | 11 | Spark 3.5 支持 8/11/17；跟 Flink 环境保持一致 |
| Scala | 2.12.18 | Spark 3.5 预编译包就是 2.12 |
| Spark | 3.5.1 | 下载 `spark-3.5.1-bin-hadoop3` |
| Maven | 3.9.x | 打 jar 用 |
| Hadoop | 3.3.x（可选） | 只在读写 HDFS 时需要 |

### 关键环境变量

```powershell
# 示例，路径按自己机器改
$env:JAVA_HOME = "C:\Program Files\Java\jdk-11"
$env:SPARK_HOME = "C:\spark\spark-3.5.1-bin-hadoop3"
$env:HADOOP_HOME = "C:\hadoop"          # 可选
$env:Path += ";$env:JAVA_HOME\bin;$env:SPARK_HOME\bin;$env:HADOOP_HOME\bin"
```

验证：

```powershell
java -version
spark-shell --version
spark-submit --version
```

### Windows 常见坑

| 现象 | 原因 | 处理 |
|------|------|------|
| `HADOOP_HOME and hadoop.home.dir are unset` | 写文件时找 winutils | 装 winutils，配 `HADOOP_HOME`，或代码里 `System.setProperty("hadoop.home.dir", "C:\\hadoop")` |
| `Could not locate executable null\bin\winutils.exe` | 同上 | 同上；只读本地文件 + show 通常不影响 |
| `java.lang.NoClassDefFoundError: scala/...` | Scala 二进制版本不匹配 | Spark 3.5 用 Scala 2.12，别用 2.13 |
| `Access denied` / 端口占用 | 4040 被占 | UI 会自动换 4041，或关掉旧进程 |
| IDEA 里依赖全红 | `JAVA_HOME` / Maven 配置错 | 先修环境，再 reimport |

### Maven 依赖（最小集）

```xml
<properties>
  <scala.version>2.12.18</scala.version>
  <spark.version>3.5.1</spark.version>
</properties>

<dependencies>
  <dependency>
    <groupId>org.apache.spark</groupId>
    <artifactId>spark-sql_2.12</artifactId>
    <version>${spark.version}</version>
  </dependency>
  <dependency>
    <groupId>org.scala-lang</groupId>
    <artifactId>scala-library</artifactId>
    <version>${scala.version}</version>
  </dependency>
</dependencies>
```

> `spark-sql` 已包含 `spark-core`，不用重复引。打包时把 Spark 依赖设为 `provided`，用 `spark-submit` 提供运行时。

---

## 六、学习重点 · 笔记区（边学边填）

### A. 运行架构（必须能口述）

| 术语 | 是什么 | 用自己的话记 |
|------|--------|--------------|
| **SparkSession** | 2.0 后的统一入口：SQL、DataFrame、Streaming 都从它进 | 总开关：拿它建表、读数据、起流 |
| **Driver** | 跑 `main`、建 SparkContext、做 DAG 调度 | 指挥官：切 Stage、派 Task，不搬数据 |
| **Executor** | 真正跑 Task 的进程，有 CPU 核与内存 | 工人：一个 Executor 多个核，核数 = 并发 Task 数 |
| **Job** | 一个 Action 触发一次 Job | 一次 `show()` / `count()` 就是一个 Job |
| **Stage** | Job 按宽依赖切出来的阶段 | 遇到 Shuffle 就切一刀 |
| **Task** | Stage 里按分区拆出的最小执行单元 | 一个分区一个 Task |
| **RDD** | 不可变、可分区、带血缘的数据集 | 最早的计算抽象，DataFrame 底层也是它 |
| **DataFrame** | 带 Schema 的分布式表 | 像是「分布式的一张表」，能走 SQL 优化 |

### B. 一段代码从 main 到执行（今日口述稿，填空后朗读）

> 我在 `main` 里创建 **SparkSession**，它背后会建 **SparkContext**；Driver 端先记录 RDD / DataFrame 的**血缘**，不立刻算。遇到 `show()` 这种 **Action** 时，**DAGScheduler** 按**宽依赖**把作业切成 **Stage**，每个 Stage 按分区拆成 **Task**，交给 **TaskScheduler** 分发到 **Executor** 执行；Executor 把结果回传 Driver。

### C. 惰性求值（今日必须体会）

- 哪些是 Transformation：  
`map`、`flatMap`、`filter`、`select`、`groupBy`、`join`、`withColumn` …
- 哪些是 Action：  
`show`、`count`、`collect`、`take`、`write`、`foreach` …
- 今天验证到的现象：  
（例：加了一堆 `filter` 但没 Action，Spark UI 里没有 Job）

### D. DataFrame vs RDD（至少 3 点）

| 维度 | RDD | DataFrame |
|------|-----|-----------|
| Schema | 无，靠代码约定 | 有，列名 + 类型 |
| 优化 | 无，按算子直译 | Catalyst + Tungsten 优化 |
| API 风格 | 函数式、类型自由 | SQL / 列式，表达力强 |
| 序列化 | Java / Kryo 对象 | Tungsten 二进制 + 编码器 |
| 适用 | 非结构化、精细控制 | 结构化数据、数仓 ETL |

### E. 今日卡住点 / 明日注意

- 卡住点：
- 解决办法：
- 明日注意：Day2 用 CSV 建 Schema，先确认分隔符与表头；`spark.sql.shuffle.partitions` 默认 200，数据小会显得慢，属正常

---

## 七、今日收工检查

- [ ] 概念：Spark 定位 + 典型链路能讲清
- [ ] 环境：`spark-shell` 能启动，IDEA 工程能编译
- [ ] Demo1：DataFrame WordCount 跑通
- [ ] Demo2：RDD WordCount 跑通
- [ ] Spark UI：能看到 Job / Stage / Task，并记下数量
- [ ] 术语 + 执行路径：对着第六节 B 段口述一遍
- [ ] 回写总清单：Day1 标 `✅ 已完成`

---

## 八、Day1 遗留 & 沉淀

**待补：**

- 口述「一段代码从 main 到执行」一遍
- 记录两个 Demo 的 Job / Stage / Task 数量

**已沉淀的问答（后面会被追问）：**

- 为什么 Spark 比 MapReduce 快：内存复用 + DAG 合并 + 少落盘（不是单纯「内存计算」四个字）
- RDD 的五个特性：分区列表、计算函数、依赖关系、分区器（可选）、优先位置
- 一个 Action = 一个 Job；一个 Job 至少一个 Stage；一个 Stage 的 Task 数 = 分区数
