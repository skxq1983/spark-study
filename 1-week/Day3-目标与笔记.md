# Day3｜目标 · 工作明细 · 学习笔记

> 日期：2026-12-09（周三）｜预计 2～3h｜今天是 Spark Core 的重中之重  
> 对应清单：`Spark一周冲刺-可追踪清单.md` → Day3  
> 超时砍法：先保「算子分类 → 宽窄依赖 → Shuffle → 缓存」，广播变量 / 累加器能口述即可

---

## 一、今天目标（一句话）

吃透 **宽窄依赖如何切 Stage、Shuffle 到底写读什么、cache 与 checkpoint 的区别**，并能对着 Spark UI 指出一次 Shuffle 的发生位置。

### 完成标准（今日验收）

- [ ] 能列出 Transformation / Action，并说明是否触发 Job
- [ ] `reduceByKey` 与 `groupByKey` 都跑通，能对比 Shuffle 数据量
- [ ] 能画出 WordCount 的 DAG，标出宽依赖与 Stage 边界
- [ ] 能在 Stage 详情里找到 Shuffle Write / Read / Spill
- [ ] 能说清 cache / persist / checkpoint 的区别
- [ ] 能说清 `repartition` 与 `coalesce` 的区别

---

## 二、RDD 核心（先建立心智模型）

### 1. RDD 的五个特性

| 特性 | 含义 | 有什么用 |
|------|------|----------|
| 分区列表 | 数据被切成若干 partition | 一个分区一个 Task，决定并行度 |
| 计算函数 | 每个分区怎么算 | 惰性执行的基础 |
| 依赖关系 | 依赖父 RDD | 切 Stage、失败重算 |
| 分区器（可选） | Hash / Range | 决定 Shuffle 后数据落哪个分区 |
| 优先位置（可选） | 数据在哪个节点 | 移动计算而非移动数据 |

### 2. Transformation vs Action

| 类别 | 例子 | 是否触发 Job |
|------|------|--------------|
| Transformation | `map`、`flatMap`、`filter`、`mapPartitions`、`union`、`distinct`、`groupByKey`、`reduceByKey`、`join`、`repartition`、`coalesce` | 否（只记血缘） |
| Action | `count`、`collect`、`take`、`first`、`reduce`、`foreach`、`saveAsTextFile`、`show` | 是 |

> 记住一句话：**Transformation 是「计划」，Action 是「开工」。**

### 3. 宽依赖 vs 窄依赖（今日最核心）

| 依赖 | 定义 | 例子 | 是否 Shuffle |
|------|------|------|--------------|
| 窄依赖 | 父 RDD 的每个分区最多被一个子分区使用 | `map`、`flatMap`、`filter`、`union` | 否 |
| 宽依赖 | 父 RDD 的每个分区可能被多个子分区使用 | `groupByKey`、`reduceByKey`、`join`、`repartition` | 是 |

**Stage 切分规则：**

```text
一个 Job
  → 从最后一个 Action 倒推
  → 遇到宽依赖就切一刀
  → 每个 Stage 内部都是窄依赖，可以流水线执行
  → 最后一个 Stage 叫 ResultStage，前面的叫 ShuffleMapStage
```

**WordCount 的 DAG：**

```text
textFile（分区 1..N）
  → flatMap（窄）
  → map((word,1))（窄）
  → reduceByKey（宽，Shuffle）  ← 切 Stage
  → sortBy（宽，Range Shuffle） ← 再切 Stage
  → take（Action）

Stage 0: textFile → flatMap → map → reduceByKey 的 map 端
Stage 1: reduceByKey 的 reduce 端 → sortBy 的 map 端
Stage 2: sortBy 的 reduce 端 → take
```

> 实际 Stage 数会因算子融合情况变化，以 Spark UI 为准。

### 4. Shuffle 到底做了什么

**Map 端（Shuffle Write）：**

```text
每个 map Task 按目标分区号把 (key, value) 分组
  → 有聚合逻辑就先做 map-side combine（如 reduceByKey）
  → 排序后写成一个 data 文件 + 一个 index 文件
  → index 记录每个 reduce 分区在 data 文件里的偏移量
```

**Reduce 端（Shuffle Read）：**

```text
每个 reduce Task 根据 index 文件
  → 去各 map 端拉取属于自己的那一段数据
  → 边拉边合并（aggregator）
  → 交给下游算子
```

**Spark 3 的 Shuffle 实现：** `SortShuffleManager`，三种 writer：

| Writer | 触发条件（简版） | 特点 |
|--------|------------------|------|
| `BypassMergeSortShuffleWriter` | 不需要 map 端聚合，且分区数 ≤ 200（默认） | 每分区先写临时文件，再合并，省排序 |
| `UnsafeShuffleWriter` | 序列化支持重定位（Kryo / UnsafeRow），无聚合，分区数 ≤ 2^24 | 直接操作二进制，快 |
| `SortShuffleWriter` | 其他情况（含需要聚合） | 按分区排序，写 data + index，通用 |

> 面试只需要答：**Spark 3 默认 Sort Shuffle，map 端写 data + index，reduce 端按 index 拉取；能 map 端聚合的先聚合，减少网络传输。**

### 5. cache vs checkpoint（必须分清）

| 维度 | cache / persist | checkpoint |
|------|-----------------|------------|
| 存哪 | Executor 内存 / 磁盘 | 可靠存储（HDFS / 本地目录） |
| 是否保留血缘 | 保留 | **切断血缘** |
| 失败后 | 血缘重算 | 直接读 checkpoint |
| 是否立即执行 | 惰性，第一次 Action 时物化 | 需要额外触发计算（会跑一个 Job） |
| 典型用途 | 多次复用的中间结果 | 血缘太长 / 迭代计算 / 流处理状态 |

**StorageLevel 怎么选：**

| 级别 | 含义 | 场景 |
|------|------|------|
| `MEMORY_ONLY` | 只放内存，放不下分区丢弃 | 内存充足、可重算 |
| `MEMORY_AND_DISK` | 内存放不下溢写到磁盘 | 通用默认，稳 |
| `MEMORY_ONLY_SER` | 序列化后放内存 | 省内存，费 CPU |
| `DISK_ONLY` | 只放磁盘 | 内存紧张 |

> RDD 的 `cache()` = `MEMORY_ONLY`；DataFrame 的 `cache()` = `MEMORY_AND_DISK`。别记混。

### 6. repartition vs coalesce

| 算子 | 是否 Shuffle | 分区数变化 | 用途 |
|------|--------------|------------|------|
| `repartition(n)` | 是 | 可增可减 | 打散数据、解决倾斜 |
| `repartition(n, col)` | 是（Hash） | 可增可减 | 按列重分区 |
| `coalesce(n)` | 默认否 | 只能减少 | 合并小分区、减少小文件 |
| `coalesce(n, shuffle = true)` | 是 | 可增可减 | 需要增加分区时 |

---

## 三、今天要做的工作明细（按顺序做）

| 序号 | 工作项 | 做什么 | 产出 / 怎么算完成 | 建议耗时 |
|------|--------|--------|-------------------|----------|
| 1 | 算子分类 | 各列 5 个 Transformation / Action | 笔记填完 | 15min |
| 2 | 两种 WordCount | `reduceByKey` 与 `groupByKey` 各跑一遍 | 结果一致 | 30min |
| 3 | 看 Shuffle 指标 | Spark UI → Stage → Shuffle Write/Read | 记下两组数字 | 25min |
| 4 | 画 DAG | 手画 WordCount 的 Stage 切分 | 能讲清切点 | 20min |
| 5 | 缓存对比 | 同一 DataFrame 两次 Action，加/不加 cache | 第二次明显变快 | 25min |
| 6 | checkpoint | 设置 checkpoint 目录，跑一次 | 目录生成，血缘被切断 | 25min |
| 7 | 分区调整 | `repartition` / `coalesce` 各跑一次 | 观察分区数 | 15min |
| 8 | 可选 | Broadcast 变量做小表 Join；累加器统计脏行 | 能口述原理 | 20min |

---

## 四、Demo 说明

### Demo 名称

`RddCoreDemo`（可拆成多个 main）

### Demo1：`reduceByKey` vs `groupByKey`

```scala
val sc = spark.sparkContext
val pairs = sc.textFile("data/words.txt")
  .flatMap(_.split("\\s+"))
  .filter(_.nonEmpty)
  .map(word => (word, 1))
  .persist(StorageLevel.MEMORY_AND_DISK)

// 方式一：reduceByKey（map 端先聚合）
val t1 = System.nanoTime()
val c1 = pairs.reduceByKey(_ + _).count()
val cost1 = (System.nanoTime() - t1) / 1e6

// 方式二：groupByKey（把同 key 的所有 value 拉过来）
val t2 = System.nanoTime()
val c2 = pairs.groupByKey().mapValues(_.size.toLong).count()
val cost2 = (System.nanoTime() - t2) / 1e6

println(s"reduceByKey: count=$c1, cost=${cost1}ms")
println(s"groupByKey : count=$c2, cost=${cost2}ms")
```

**预期：** 结果条数一致；`reduceByKey` 的 Shuffle Write 更小、耗时更短。

> 小数据量下差距可能不明显，用 10 万行以上或人为 `repartition(20)` 放大效果。

### Demo2：缓存对比

```scala
val df = spark.read.parquet("output/sales_ads")

// 不加缓存
val a = System.nanoTime(); df.count(); val t1 = (System.nanoTime() - a) / 1e6
val b = System.nanoTime(); df.count(); val t2 = (System.nanoTime() - b) / 1e6

// 加缓存
df.cache()
val c = System.nanoTime(); df.count(); val t3 = (System.nanoTime() - c) / 1e6
val d = System.nanoTime(); df.count(); val t4 = (System.nanoTime() - d) / 1e6

println(s"no-cache: $t1 ms, $t2 ms")
println(s"cache   : $t3 ms, $t4 ms")
df.unpersist()
```

**预期：** 第一次 `count()` 触发缓存物化，第二次明显变快。

### Demo3：checkpoint 切断血缘

```scala
spark.sparkContext.setCheckpointDir("checkpoint/rdd")
val base = sc.textFile("data/words.txt").flatMap(_.split("\\s+"))
val longLineage = (1 to 20).foldLeft(base) { (rdd, _) => rdd.map(identity) }
val cp = longLineage.checkpoint()
println(cp.toDebugString)   // checkpoint 后血缘变短
cp.count()
```

### Demo4（可选）：广播变量 + 累加器

```scala
// 广播小表
val users = sc.textFile("data/users.csv")
  .filter(!_.startsWith("user_id"))
  .map { line =>
    val a = line.split(",")
    (a(0).toLong, a(1))
  }
val userMap = sc.broadcast(users.collectAsMap())

val orders = sc.textFile("data/sales.csv").filter(!_.startsWith("order_id"))
val joined = orders.map { line =>
  val a = line.split(",")
  (a(1).toLong, a(4).toDouble)
}.map { case (uid, amt) => (userMap.value.getOrElse(uid, "unknown"), amt) }

// 累加器统计脏行
val badLines = sc.longAccumulator("badLines")
orders.foreach(line => if (line.split(",").length != 5) badLines.add(1))
println(s"bad lines = ${badLines.value}")
```

> 累加器注意：只在 Driver 读；Task 重试可能重复累加，不适合做精确业务计数。

### Demo 运行时你该看到的现象

1. 两个 WordCount 的 Job 都出现 2 个以上 Stage
2. Stage 详情里 `Shuffle Write` / `Shuffle Read` 有具体字节数
3. `groupByKey` 的 Shuffle Read 通常明显大于 `reduceByKey`
4. 缓存后第二次 `count()` 的 Stage 显示 `skipped` 或耗时大幅下降
5. checkpoint 后 `toDebugString` 里血缘明显变短

### 笔记（跑通后补）

| 项 | reduceByKey | groupByKey |
|----|-------------|------------|
| 结果条数 |  |  |
| 耗时 |  |  |
| Shuffle Write |  |  |
| Shuffle Read |  |  |
| Spill |  |  |

| 项 | 记录 |
|----|------|
| 无缓存两次耗时 |  |
| 有缓存两次耗时 |  |
| checkpoint 目录 |  |
| repartition / coalesce 后分区数 |  |

---

## 五、学习重点 · 笔记区（边学边填）

### A. 为什么 `reduceByKey` 优于 `groupByKey`（口述稿）

> `reduceByKey` 会在 map 端先做一次局部聚合（类似 Combiner），同一个 key 的多条记录先合并成一条再参与 Shuffle，网络传输和磁盘 IO 都更少；`groupByKey` 则把同一个 key 的所有 value 原样拉到 reduce 端，数据量大时容易 OOM。所以能先聚合就不要先 group。

### B. Stage 为什么在宽依赖处切（口述稿）

> 窄依赖时父分区到子分区是一对一或一对少，可以流水线执行，不需要等全部数据；宽依赖需要父 RDD 的所有分区都算完才能确定每个 reduce 分区拿哪些数据，所以必须等上游 Stage 全部完成，天然就是一个同步点。Spark 就在这里切 Stage，也在这里做 Shuffle。

### C. cache 与 checkpoint（口述稿）

> cache 是把中间结果放到 Executor 内存或磁盘，**保留血缘**，丢了还能重算，适合多次复用；checkpoint 是把结果写到可靠存储并**切断血缘**，适合血缘太长、重算代价大或需要容错的场景。checkpoint 本身会触发一次计算，不是免费的。

### D. 今天观察到的 Shuffle 细节

- 哪几个算子触发了 Shuffle：
- `Exchange` 出现在物理计划的什么位置：
- 有没有发生 Spill（内存不够溢写磁盘）：
- Task 数是否等于分区数：

### E. 今日卡住点 / 明日注意

- 卡住点：
- 解决办法：
- 明日注意：Day4 进 Structured Streaming，先把 `checkpointLocation` 当成「流作业的存档点」理解，和今天的 RDD checkpoint 做类比

---

## 六、今日收工检查

- [ ] 能列出 5 个 Transformation / 5 个 Action
- [ ] 两种 WordCount 都跑通并记录 Shuffle 指标
- [ ] 能画出 WordCount 的 Stage 切分
- [ ] 缓存对比有数据
- [ ] checkpoint 跑通，能说清与 cache 的区别
- [ ] `repartition` / `coalesce` 区别能口述
- [ ] 回写总清单：Day3 标 `✅ 已完成`

---

## 七、Day3 遗留 & 沉淀

**待补：**

- 用 10 万行以上数据重跑 `reduceByKey` vs `groupByKey`，记录更明显的差距
- 截一张 Stage 详情图（Shuffle Read/Write）

**已沉淀的问答（后面会被追问）：**

- 一个分区一个 Task；Task 数不等于 CPU 核数，核数决定同时跑几个
- `sortBy` 是全局排序，会触发 Range Shuffle；`orderBy` 在 DataFrame 里同理
- `distinct` 本质是 `groupBy` + 去重，也会 Shuffle
- `coalesce` 减少分区不 Shuffle，但可能导致分区数据不均
