# Day6｜目标 · 工作明细 · 学习笔记

> 日期：2026-12-12（周六）｜预计 2～3h｜今天只做「能口述、能落地」的调优  
> 对应清单：`Spark一周冲刺-可追踪清单.md` → Day6

---

## 一、今天目标（一句话）

把 **Spark UI 定位、分区与并行度、Join 策略、数据倾斜、内存与 OOM、容错** 六块整理成 **「现象 → 原因 → 处理」** 的口述稿，每题 30～60 秒。

### 完成标准（今日验收）

- [ ] 能对着 Spark UI 指出慢在哪：Stage、Task、Shuffle、Spill、GC
- [ ] 能说清 `spark.sql.shuffle.partitions` 与 AQE 的作用
- [ ] 能说清三种 Join 策略的适用条件
- [ ] 能说清数据倾斜的发现方式与三种处理手段
- [ ] 能说清统一内存模型与常见 OOM 的排查顺序
- [ ] 能说清血缘重算、Stage 重试、Checkpoint 的关系
- [ ] 合上笔记能口述全部题

---

## 二、Spark UI：先学会看哪里

### 1. 入口

- 作业运行期间：`http://localhost:4040`（被占用会顺延 4041、4042）
- History Server：需要配置 `spark.eventLog.enabled=true` 和 `spark.eventLog.dir`

### 2. 六个常用页签

| 页签 | 看什么 | 能回答的问题 |
|------|--------|--------------|
| Jobs | Job 数、Stage 数、耗时 | 哪个 Action 慢 |
| Stages | Shuffle Write/Read、Spill、GC Time、Task 分布 | 慢在 Shuffle 还是计算 |
| Tasks | 每个 Task 的耗时、输入大小、是否失败 | 是否倾斜、是否重试 |
| SQL | 查询计划、每个节点的 metrics | Join 用了什么策略、哪步最贵 |
| Storage | 缓存的 RDD / DataFrame 占用 | cache 是否生效、是否放得下 |
| Executors | 每个 Executor 的内存、GC、Task 数 | 是否资源不均、是否 OOM |

### 3. 定位慢 Stage 的顺序

```text
1. 看 Stage 的 Duration 和 Task 耗时分布（max vs median）
2. 看 Shuffle Read / Write 是否远大于 Input
3. 看 Spill (memory / disk) 是否非 0
4. 看 GC Time 占比是否过高
5. 看 Task 输入大小是否严重不均 → 倾斜
6. 去 SQL 页签看物理计划，确认 Join / Exchange
```

---

## 三、分区与并行度

### 1. 两个容易混的参数

| 参数 | 作用域 | 默认 | 说明 |
|------|--------|------|------|
| `spark.default.parallelism` | RDD | 本地为核数；集群为 max(2, 总核数) | RDD 默认分区数 |
| `spark.sql.shuffle.partitions` | SQL / DataFrame | 200 | Shuffle 后的分区数 |

> 数据只有几十 MB 却 200 个分区，会有大量小 Task 和调度开销；数据几十 GB 却 200 个分区，单分区过大容易 spill / OOM。

### 2. 分区数怎么估

```text
目标：单个分区处理 64MB～128MB 左右（经验值，按集群调）
分区数 ≈ 输入数据量 / 128MB
再结合核数：分区数最好是总核数的 2～4 倍，便于利用 CPU
```

### 3. AQE（Adaptive Query Execution）

Spark 3.x 默认开启（`spark.sql.adaptive.enabled=true`），运行时根据统计信息调整：

| 能力 | 参数 | 作用 |
|------|------|------|
| 合并小分区 | `spark.sql.adaptive.coalescePartitions.enabled` | 把多个小 Shuffle 分区合成一个 |
| 切换 Join 策略 | `spark.sql.adaptive.localShuffleReader.enabled` | 小表广播、SortMerge → Broadcast |
| 处理倾斜 | `spark.sql.adaptive.skewJoin.enabled` | 把大分区拆开 |
| 优化空分区 | 内置 | 减少无效 Task |

> 注意：AQE 优化的是 **Shuffle 之后**；初始分区数仍由 `spark.sql.shuffle.partitions` 决定。

### 4. repartition / coalesce 的调优用法

| 场景 | 用法 |
|------|------|
| 写文件前减少小文件 | `coalesce(n)`（不 Shuffle） |
| 打散倾斜 key | `repartition(n, col)` 或加盐后 repartition |
| 提高并行度 | `repartition(n)`（会 Shuffle） |
| 按分区列写出 | `repartition(1, "dt")` 或 `partitionBy("dt")` |

---

## 四、Join 策略

### 1. 三种常见策略

| 策略 | 触发条件 | 优点 | 风险 |
|------|----------|------|------|
| **BroadcastHashJoin** | 小表 ≤ 10MB（`spark.sql.autoBroadcastJoinThreshold`） | 无 Shuffle，最快 | 小表太大撑爆 Driver / Executor |
| **ShuffleHashJoin** | 一表较小，分区后能建哈希表 | 比 SortMerge 少排序 | 内存压力大 |
| **SortMergeJoin** | 两表都大 | 稳定、可 spill | 要 Shuffle + 排序，成本高 |
| BroadcastNestedLoopJoin | 非等值 Join 且小表 | 能处理非等值 | 笛卡尔积，慎用 |

### 2. 怎么干预

```scala
// 方式一：hint
bigTable.join(broadcast(smallTable), Seq("id"))

// 方式二：调阈值（默认 10MB）
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)

// 方式三：关掉某策略（一般不建议）
spark.conf.set("spark.sql.join.preferSortMergeJoin", false)
```

### 3. 广播 Join 的边界

- 小表要能放进**每个 Executor 的堆内存**，不是 Driver 内存
- 广播变量会随 Task 分发，太大导致网络和内存压力
- 小表频繁变化不适合广播（每次都要重新广播）

---

## 五、数据倾斜

### 1. 怎么发现

| 现象 | 在哪看 |
|------|--------|
| 同一 Stage 里少数 Task 耗时远高于中位数 | Stages → Task 耗时分布 |
| 少数 Task 的 Shuffle Read 特别大 | Tasks → Shuffle Read Size |
| 少数 Task 频繁 Spill 或 OOM | Tasks → Spill / Failed |
| 整体卡在 99%，最后几个 Task 很慢 | Stage 进度 |

### 2. 常见原因

| 原因 | 例子 |
|------|------|
| 热点 key | 某个城市 / 某个大 V / 默认值 |
| 空 key | `null` 全落到同一个分区 |
| 分区函数不均 | `hash(key) % n` 本身倾斜 |
| Join 键分布不均 | 大表 Join 小表但小表没广播 |

### 3. 处理手段（按优先级）

| 手段 | 做法 | 适用 |
|------|------|------|
| **过滤空 key / 异常 key** | `where key is not null`，或给 null 加随机后缀 | 空值倾斜 |
| **广播小表** | `broadcast(small)` | 大表 Join 小表 |
| **加盐 + 两阶段聚合** | 热点 key 加随机前缀 → 局部聚合 → 去掉前缀 → 全局聚合 | 聚合倾斜 |
| **AQE Skew Join** | 开 `spark.sql.adaptive.skewJoin.enabled` | 运行时自动拆大分区 |
| **提高并行度** | 增大 shuffle partitions | 轻微倾斜 |
| **拆分热点单独处理** | 热点 key 走单独逻辑，其余正常处理 | 极端热点 |

### 4. 加盐两阶段聚合（口述版）

```text
阶段一：key 拼上 0~N 的随机前缀 → 按 (key, 前缀) 局部聚合
阶段二：去掉前缀 → 按 key 全局聚合
本质：把 1 个热点 key 拆成 N 个，先并行算局部结果，再合并
代价：多一次 Shuffle，N 太大会产生小分区
```

---

## 六、内存与 OOM

### 1. 内存分区（复习 Day5）

```text
Executor Heap
  ├─ Reserved 300MB
  ├─ User Memory
  └─ Unified Memory（默认 0.6）
        ├─ Execution（shuffle / join / sort / agg）
        └─ Storage（cache / broadcast）
```

### 2. 常见 OOM / 报错对照表

| 报错 | 大致原因 | 排查 / 处理 |
|------|----------|-------------|
| `java.lang.OutOfMemoryError: Java heap space` | Executor 堆不够：大分区、cache 太多、join 建表太大 | 降分区大小、减 cache、加内存、开 spill |
| `GC overhead limit exceeded` | 频繁 GC，内存几乎耗尽 | 同上 + 换 G1、减少对象创建 |
| `Container killed by YARN for exceeding memory limits` | 超出 container 总内存（含 overhead / off-heap / Python） | 调 `spark.executor.memoryOverhead`，查 PySpark / native |
| `Task not serializable` | 闭包捕获了不可序列化对象（如 SparkContext、连接池） | 用 `@transient`、在 executor 内创建、抽成 object |
| `FetchFailedException` | Shuffle 拉取失败：Executor 丢失、GC 卡住、网络 | 重试、加内存、查 Executor 日志、开 external shuffle service |
| `No space left on device` | 本地磁盘被 spill / shuffle 写满 | 清理磁盘、调 `spark.local.dir`、减少 spill |
| `Too many open files` | 分区/文件过多 | 减少分区、合并小文件、调 ulimit |

### 3. 排查顺序（口述稿）

> 先看 Spark UI 是 Driver OOM 还是 Executor OOM；再看是哪个 Stage、有没有 Spill、Task 输入是否倾斜；然后看 cache 占了多少、GC 时间高不高；最后才动参数：优先减少单分区数据量、减少 cache、能广播的广播，再考虑加内存。单纯加内存往往治标不治本。

### 4. 序列化

| 项 | 说明 |
|----|------|
| 默认 | Java 序列化，兼容好但慢、体积大 |
| 推荐 | Kryo：`spark.serializer=org.apache.spark.serializer.KryoSerializer` |
| 注意 | 自定义类建议 `registerKryoClasses`；DataFrame 内部多用 Tungsten / UnsafeRow，不走 Java 序列化 |
| 报错 | `Task not serializable` 是闭包问题，不是 Kryo 配置问题 |

---

## 七、缓存与存储

### 1. 什么该缓存

| 该缓存 | 不该缓存 |
|--------|----------|
| 多次复用的中间结果 | 只用一次的数据 |
| 迭代计算的基础数据 | 超大表（放不下会反复换入换出） |
| Join 前的小表（也可广播） | 已经能快速从 Parquet 读的数据 |

### 2. StorageLevel 选择

| 级别 | 适用 |
|------|------|
| `MEMORY_AND_DISK` | 通用默认（DataFrame `cache()`） |
| `MEMORY_ONLY` | 内存充足、可重算（RDD `cache()`） |
| `MEMORY_ONLY_SER` | 内存紧张、CPU 有余 |
| `DISK_ONLY` | 内存非常紧张 |

### 3. 小文件与文件格式

| 问题 | 处理 |
|------|------|
| 小文件多 | 写前 `coalesce` / `repartition`，或定期合并 |
| 读得慢 | 用 Parquet / ORC，列裁剪 + 谓词下推 |
| 分区太多 | 控制分区列基数，避免 `dt + hour + minute` 过细 |
| 压缩 | Snappy（默认，快）/ Zstd（压缩率高） |

---

## 八、容错与部署

### 1. 容错机制

| 机制 | 说明 |
|------|------|
| 血缘重算 | RDD 丢了按依赖重算，最基础 |
| Task 重试 | `spark.task.maxFailures` 默认 4 |
| Stage 重试 | 连续失败会重试 Stage |
| Fetch Failure | Shuffle 拉取失败会重跑 Map 阶段 |
| Checkpoint | 切断长血缘，避免重算代价过大 |
| 推测执行 | `spark.speculation=true`，慢 Task 另起一份 |

### 2. 部署模式

| 模式 | 特点 | 场景 |
|------|------|------|
| local | Driver + Executor 同 JVM | 学习、调试 |
| standalone | Spark 自带集群 | 小集群、测试 |
| YARN | 跑在 Hadoop 上，资源由 YARN 管 | 企业离线数仓主流 |
| Kubernetes | 容器化，资源隔离好 | 云原生 |

### 3. client vs cluster

| 模式 | Driver 在哪 | 适合 |
|------|-------------|------|
| client | 提交机 | 交互调试、看日志方便 |
| cluster | 集群内 | 生产，提交机断开不影响 |

### 4. `spark-submit` 示例

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --class com.example.SalesDailyTopN \
  --executor-memory 4g \
  --executor-cores 2 \
  --num-executors 10 \
  --conf spark.sql.shuffle.partitions=400 \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  spark-demo.jar
```

> YARN 上更常用 `--num-executors` + `--executor-cores`；K8s 用 `spark.kubernetes.*`。不要同时写死动态分配和固定 executor 数。

---

## 九、口述稿（30～60 秒版）

### 1. 怎么定位慢任务

> 先开 Spark UI，看是哪个 Job / Stage 慢；再看 Stage 里 Task 耗时的 max 和 median，差距大就是倾斜；然后看 Shuffle Read/Write 和 Spill，判断是 Shuffle 太重还是内存不够；最后看 GC 时间和 SQL 页签的物理计划，确认 Join 策略和 Exchange。

### 2. 分区怎么调

> 批处理一般让单分区处理 64～128MB，分区数取总核数的 2～4 倍；SQL 的 Shuffle 分区默认 200，数据大就调大，数据小就调小或靠 AQE 合并。写文件前用 coalesce 控制小文件。

### 3. Join 怎么选

> 小表能放进内存就走 BroadcastHashJoin，没有 Shuffle 最快；两表都大走 SortMergeJoin，稳定但要做 Shuffle 和排序；非等值 Join 且小表才考虑 BroadcastNestedLoopJoin。优先用 hint 或阈值控制，别让优化器猜错。

### 4. 数据倾斜怎么处理

> 先看 Task 耗时和 Shuffle Read 是否严重不均，确认是热点 key 还是空值。空值就过滤或加随机后缀；大表 Join 小表就广播；聚合倾斜就加盐做两阶段聚合；Spark 3 还可以开 AQE 的 Skew Join 自动拆大分区。

### 5. OOM 怎么排查

> 先分清 Driver 还是 Executor，再看 Stage 有没有 Spill、Task 输入是否过大、cache 占了多少。处理顺序是减少单分区数据量、减少 cache、能广播的广播，再考虑加内存和调 overhead。`Task not serializable` 不是内存问题，是闭包捕获了不可序列化对象。

### 6. 容错怎么保证

> RDD 靠血缘重算，Task 和 Stage 有重试；Shuffle 拉取失败会重跑 Map 阶段；血缘太长就用 checkpoint 切断。Spark 的批处理容错和 Flink 的 Checkpoint 不一样：Spark 更偏向失败重算，Flink 是周期性快照恢复。

---

## 十、今日卡住点 / 明日注意

- 卡住点：
- 解决办法：
- 明日注意：Day7 只复盘和口述，不再开新知识点；把今天 6 段口述稿各念一遍

---

## 十一、今日收工检查

- [ ] Spark UI 六个页签都知道看什么
- [ ] 分区数估算方法能口述
- [ ] 三种 Join 策略能口述
- [ ] 数据倾斜的发现与处理能口述
- [ ] OOM 对照表能说出至少 4 种
- [ ] 容错机制能口述
- [ ] 回写总清单：Day6 标 `✅ 已完成`

---

## 十二、Day6 遗留 & 沉淀

**待补：**

- 在自己的 Demo 上人为造一次倾斜（某个 key 占 80%），用 AQE 和加盐各处理一次
- 截一张有 Spill 的 Stage 图，记录处理前后对比

**已沉淀的问答（后面会被追问）：**

- 加内存不一定解决 OOM：分区太大、笛卡尔积、cache 过多都可能继续 OOM
- AQE 不是万能的：它优化 Shuffle 后，源端扫描和 UDF 它管不了
- 广播 Join 不是越大越好：要能放进每个 Executor 的堆
- 推测执行只适合幂等任务，写外部系统要谨慎
