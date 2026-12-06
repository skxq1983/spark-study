# Day5｜目标 · 工作明细 · 学习笔记

> 日期：2026-12-11（周五）｜预计 2～3h｜Debug 式看源码，不硬读全目录  
> 对应清单：`Spark一周冲刺-可追踪清单.md` → Day5

---

## 一、今天目标（一句话）

在 Day1～Day4 的 Demo 上打断点，跟通 **提交、Job → Stage → Task、Shuffle 写读、统一内存** 四条线，能按模板口述，不用逐行看懂。

### 完成标准（今日验收）

- [ ] 能口述 `spark-submit` 到 `SparkContext` 初始化的链路
- [ ] 能口述一个 Action 如何变成 TaskSet 并下发到 Executor
- [ ] 能口述 Shuffle Map 端写什么、Reduce 端读什么
- [ ] 能说清 execution memory 与 storage memory 的借用关系
- [ ] 至少实际打断点跟过 4 个关键方法
- [ ] 能诚实说明：没通读源码、没改内核

---

## 二、看源码的方法（先定规矩）

### 1. 不硬读，只跟一条调用链

- 从**自己写的 Demo** 出发，不从 `spark-core` 第一行读
- 每个断点只回答一个问题：**「谁调用了它、它往下调了谁」**
- 遇到不重要的分支直接跳过，不追求覆盖率

### 2. IDEA 准备

| 项 | 做法 |
|----|------|
| 源码 | IDEA 里对 `spark-sql` / `spark-core` 依赖右键 `Download Sources` |
| 断点 | 在 `SparkContext`、`DAGScheduler`、`TaskSchedulerImpl`、`Executor` 等类里下 |
| 启动 | 直接 Run 自己的 `main`（`local[*]`），不需要连集群 |
| 过滤 | 关掉 `WARN` 日志，避免断点被日志刷没 |
| 条件断点 | 在 `runJob` 上设条件，避免启动阶段的内部 Job 干扰 |

> 本地模式的一个好处：Driver 和 Executor 在同一个 JVM，断点能直接进 Task 执行代码。

### 3. 今天只跟这 4 条线

| 线 | 关键问题 | 关键类 |
|----|----------|--------|
| 1. 提交链路 | 从命令行到 SparkContext 发生了什么 | `SparkSubmit`、`SparkContext` |
| 2. Job 提交 | Action 如何切 Stage、发 Task | `DAGScheduler`、`TaskSchedulerImpl`、`Executor` |
| 3. Shuffle | Map 端写什么、Reduce 端怎么拉 | `ShuffleMapTask`、`SortShuffleWriter`、`BlockStoreShuffleReader` |
| 4. 内存 | 执行内存和存储内存怎么共享 | `UnifiedMemoryManager`、`TaskMemoryManager` |

---

## 三、线 1：提交链路

### 调用链（简版）

```text
spark-submit
  → SparkSubmit.main
  → SparkSubmit.prepareSubmitEnvironment（解析 --master / --class / jar）
  → SparkSubmit.doRunMain → runMain
  → 反射调用用户 main
  → SparkSession.builder().getOrCreate()
  → new SparkContext(config)
      → createSparkEnv（Driver 端环境）
      → createTaskScheduler（按 master 选 SchedulerBackend）
      → new DAGScheduler(this)
      → taskScheduler.start()
```

### 关键点

| 问题 | 答案 |
|------|------|
| `--master local[*]` 选了什么 | `LocalSchedulerBackend` + `TaskSchedulerImpl` |
| `--master yarn` 选了什么 | `YarnSchedulerBackend` + `TaskSchedulerImpl` |
| Driver 一定在集群里吗 | 不一定；client 模式在提交机，cluster 模式在集群 |
| SparkContext 做了什么 | 建 SparkEnv、TaskScheduler、DAGScheduler，启动 backend |
| 为什么 `SparkSession` 是入口 | 它封装了 `SparkContext` + `SparkSession` 的 SQL 能力 |

### 断点位置

- `org.apache.spark.deploy.SparkSubmit#main`
- `org.apache.spark.SparkContext#<init>`
- `org.apache.spark.SparkContext#createTaskScheduler`

---

## 四、线 2：Job → Stage → Task

### 调用链（简版）

```text
Action（如 count / show）
  → SparkContext.runJob
  → DAGScheduler.runJob
  → DAGScheduler.submitJob
  → DAGSchedulerEventProcessLoop 收到 JobSubmitted
  → handleJobSubmitted
      → createResultStage
          → getOrCreateParentStages
              → getShuffleDependencies（沿窄依赖向上找宽依赖）
          → 每个宽依赖建一个 ShuffleMapStage
  → submitStage(finalStage)
      → submitMissingTasks(stage)
          → 按分区生成 tasks
          → taskScheduler.submitTasks(new TaskSet(tasks))
  → TaskSchedulerImpl.submitTasks
      → backend.reviveOffers()
      → CoarseGrainedSchedulerBackend.launchTasks
      → Executor.launchTask
      → TaskRunner.run → task.run → runTask
```

### Stage 切分的关键代码

| 方法 | 作用 |
|------|------|
| `getShuffleDependencies` | 从当前 RDD 向上找最近的 ShuffleDependency |
| `getOrCreateParentStages` | 为每个 ShuffleDependency 建父 Stage |
| `createResultStage` | 最后一个 Stage 是 ResultStage |
| `submitMissingTasks` | 计算缺失分区，生成 Task |

> **一句话：宽依赖是 Stage 的边界，也是 Shuffle 的边界。**

### Job / Stage / Task 的关系（口述稿）

> 一个 Action 触发一个 Job；Job 从最后一个 RDD 倒推，遇到宽依赖切一个 Stage；每个 Stage 按分区数拆成 Task；Task 是真正在 Executor 上跑的最小单元。所以 **Job ⊃ Stage ⊃ Task**，Task 数一般等于该 Stage 的分区数。

### 断点位置

- `org.apache.spark.SparkContext#runJob`
- `org.apache.spark.scheduler.DAGScheduler#handleJobSubmitted`
- `org.apache.spark.scheduler.DAGScheduler#submitMissingTasks`
- `org.apache.spark.scheduler.TaskSchedulerImpl#submitTasks`
- `org.apache.spark.executor.Executor.TaskRunner#run`

### 观察记录

- 我的 Demo 触发了几个 Job：
- 第一个 Job 有几个 Stage：
- 每个 Stage 的 Task 数：
- 哪个 Stage 是 ShuffleMapStage：

---

## 五、线 3：Shuffle 写读

### Map 端（写）

```text
ShuffleMapTask.runTask
  → SparkEnv.get.shuffleManager.getWriter(...)
  → 根据 ShuffleHandle 选 Writer
  → writer.write(records)
      → 按 partitionId 分组
      → 有 aggregator 先 map 端聚合（reduceByKey）
      → 排序（需要时）
      → 写 data 文件 + index 文件
  → 返回 MapStatus（记录每个 reduce 分区的位置与大小）
```

### Reduce 端（读）

```text
ShuffledRowRDD.compute
  → BlockStoreShuffleReader.read
      → ShuffleBlockFetcherIterator 按 MapStatus 拉取远端/本地 block
      → 反序列化
      → 有 aggregator 就边拉边聚合（ExternalAppendOnlyMap / ExternalSorter）
      → 内存不够则 spill 到磁盘
  → 返回迭代器给下游算子
```

### 三种 Shuffle Writer（Spark 3）

| Writer | 触发条件（简版） | 写文件方式 |
|--------|------------------|------------|
| `BypassMergeSortShuffleWriter` | 无 map 端聚合，分区数 ≤ 200 | 每个分区一个临时文件，最后合并 |
| `UnsafeShuffleWriter` | 序列化可重定位，无聚合，分区数 ≤ 2^24 | 直接写二进制，按分区排序 |
| `SortShuffleWriter` | 其他（默认，含聚合） | 排序后写一个 data + 一个 index |

> 面试答法：**Spark 3 默认 Sort Shuffle；Map 端按分区写 data + index，Reduce 端按 index 拉取；能 map 端聚合的先聚合，减少网络传输。**

### 断点位置

- `org.apache.spark.shuffle.sort.SortShuffleWriter#write`
- `org.apache.spark.shuffle.IndexShuffleBlockResolver#writeIndexFileAndCommit`
- `org.apache.spark.shuffle.BlockStoreShuffleReader#read`

### 观察记录

- 我的 Demo 用了哪种 Writer：
- data 文件与 index 文件大小：
- 是否发生 spill：
- Reduce 端拉取了几次：

---

## 六、线 4：统一内存管理

### 内存划分（on-heap）

```text
Executor JVM Heap
  ├─ Reserved Memory（固定 300MB，留给系统）
  ├─ User Memory（(heap - 300MB) × (1 - spark.memory.fraction)）
  └─ Unified Memory（(heap - 300MB) × spark.memory.fraction，默认 0.6）
        ├─ Execution Memory（shuffle、join、sort、aggregation）
        └─ Storage Memory（cache、broadcast）
```

### 借用规则

| 方向 | 规则 |
|------|------|
| Storage 借 Execution 的空闲内存 | 可以 |
| Execution 借 Storage 的空闲内存 | 可以 |
| Execution 需要内存时 | 可以驱逐 Storage 的 block（因为 Execution 优先级更高） |
| Storage 需要内存时 | 不能驱逐正在用的 Execution 内存 |
| `spark.memory.storageFraction` | Storage 的「保底比例」，默认 0.5，保底部分不会被 Execution 驱逐 |

### 关键类

| 类 | 作用 |
|----|------|
| `UnifiedMemoryManager` | 统一管理 execution / storage，动态借用 |
| `TaskMemoryManager` | 单个 Task 的 execution 内存分配，超了 spill |
| `MemoryStore` | 管理 cached block |
| `UnsafeRow` | Tungsten 二进制行格式 |
| `WholeStageCodegenExec` | 全阶段代码生成，减少虚函数调用 |

### 口述稿

> Spark 1.6 之后默认统一内存管理：Executor 堆内划出一块 unified region，execution 和 storage 共享。Storage 可以借 execution 的空闲内存，execution 也可以借 storage 的空闲内存，但 execution 优先级更高，需要时会驱逐 storage 的 block；`storageFraction` 是 storage 的保底比例。Task 执行内存不够就 spill 到磁盘，所以调优时既要看 GC，也要看 spill。

### 断点位置

- `org.apache.spark.memory.UnifiedMemoryManager#acquireExecutionMemory`
- `org.apache.spark.memory.UnifiedMemoryManager#acquireStorageMemory`
- `org.apache.spark.memory.TaskMemoryManager#allocateExecutionMemory`

---

## 七、今日笔记模板（填空后朗读）

```text
【提交链路】
spark-submit → SparkSubmit.main → prepareSubmitEnvironment → 反射调用用户 main
→ SparkSession.getOrCreate → new SparkContext → SparkEnv + TaskScheduler + DAGScheduler
→ taskScheduler.start()

【Job 提交】
Action → SparkContext.runJob → DAGScheduler.submitJob → handleJobSubmitted
→ createResultStage → getShuffleDependencies 找宽依赖 → 建 ShuffleMapStage
→ submitStage → submitMissingTasks → 按分区生成 Task → TaskSet
→ TaskSchedulerImpl.submitTasks → backend.reviveOffers → Executor.launchTask
→ TaskRunner.run

【Shuffle】
Map：ShuffleMapTask → ShuffleManager.getWriter → 分区/聚合/排序
     → 写 data + index → MapStatus
Reduce：BlockStoreShuffleReader.read → ShuffleBlockFetcherIterator 拉取
        → 反序列化 → 聚合/spill → 交给下游

【内存】
UnifiedMemoryManager：execution + storage 共享 unified region
storage 可借 execution 空闲内存；execution 可借 storage 并驱逐其 block
storageFraction 是 storage 保底比例；不够就 spill
补充观察：
```

---

## 八、今日卡住点 / 明日注意

- 卡住点：
- 解决办法：
- 明日注意：Day6 调优题要能对着今天的 Shuffle / 内存链路解释，别把「调参」和「原理」割裂

---

## 九、今日收工检查

- [ ] 4 条线各至少跟到一个关键方法
- [ ] 能按第七节模板口述一遍
- [ ] 能说清 Job / Stage / Task 的包含关系
- [ ] 能说清 Shuffle Map 端与 Reduce 端各做什么
- [ ] 能说清 execution / storage 的借用规则
- [ ] 能诚实说明源码边界
- [ ] 回写总清单：Day5 标 `✅ 已完成`

---

## 十、Day5 遗留 & 沉淀

**待补：**

- 用条件断点跟一次 `submitMissingTasks`，记录 Task 数
- 找一次真实 spill，记录在哪个 Stage

**已沉淀的问答（后面会被追问）：**

- 为什么 Stage 按宽依赖切：宽依赖需要父 RDD 全部分区算完，是天然同步点
- 为什么 `sortBy` 会多一个 Stage：全局排序需要 Range Shuffle
- 为什么 Task 数不等于并行度：Task 数由分区数决定，同时跑几个由核数决定
- 为什么 Execution 内存优先级更高：Task 算不完会失败，cache 丢了可以重算
