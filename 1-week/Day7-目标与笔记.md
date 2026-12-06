# Day7｜目标 · 工作明细 · 学习笔记

> 日期：2026-12-13（周日）｜预计 2h｜今天不学新知识，只复盘 + 口述 + 校准话术  
> 对应清单：`Spark一周冲刺-可追踪清单.md` → Day7

---

## 一、今天目标（一句话）

把前 6 天的内容压缩成 **一套能稳住的基础话术**，8 道追问能流畅答完，并明确哪些是「会」，哪些是「只知道概念」。

### 完成标准（今日验收）

- [ ] 前 6 天 Demo 全部重跑通过
- [ ] 固定话术能不看稿说 2 分钟
- [ ] 8 道追问至少 6 道能流畅答
- [ ] 能诚实说出自己的边界（没通读源码、没改内核）
- [ ] 总清单全部回写为 `✅ 已完成`

---

## 二、固定话术（校准版）

> 我主要用 Spark SQL / DataFrame 做离线批处理和数仓 ETL，也用 RDD 写过底层的分组聚合、去重和缓存控制。  
> SQL 侧做过 CSV / Parquet 接入、显式 Schema、分组聚合、Join、窗口函数 TopN、UDF，也看过 `explain` 的逻辑计划和物理计划。RDD 侧写过 WordCount，对比过 `reduceByKey` 和 `groupByKey` 的 Shuffle 指标，做过 cache / checkpoint、广播变量和分区调整。流处理用 Structured Streaming 写过 Rate / Socket 接入、事件时间窗口、Watermark、三种输出模式和 checkpoint 续跑。  
> 调优上做过分区数调整、广播 Join、数据倾斜处理和 OOM 排查。Spark 内核源码没有通读，也没有改过内核；提交链路、Stage 切分、Shuffle 写读和统一内存这几块，我是对着自己的 Demo 打断点跟过一遍的。  
> 如果问更深的源码细节，我目前掌握到关键调用链和设计思想，还没有逐行读实现。

> ⚠️ 面试定位：**会用 + 跟过关键链路 + 能讲清原理**。不吹「读过全部源码」「改过 Spark 内核」「带过 PB 级集群」。

---

## 三、8 道追问（打勾 = 能流畅答完）

### 1. Spark 提交流程？Job / Stage / Task 什么关系？

**答题要点：**

```text
spark-submit → SparkSubmit → 反射调用 main → SparkSession → SparkContext
→ 建 SparkEnv / TaskScheduler / DAGScheduler → taskScheduler.start()

Action → SparkContext.runJob → DAGScheduler.submitJob → handleJobSubmitted
→ 按宽依赖切 Stage（createResultStage / getShuffleDependencies）
→ submitMissingTasks → TaskSet → TaskSchedulerImpl.submitTasks
→ Executor.launchTask → TaskRunner.run
```

- 一个 Action = 一个 Job
- 一个 Job 按宽依赖切多个 Stage
- 一个 Stage 按分区拆多个 Task
- Task 是最小执行单元，跑在 Executor 上

- [ ] 能流畅答完

### 2. 宽窄依赖是什么？为什么在宽依赖切 Stage？

**答题要点：**

- 窄依赖：父分区最多被一个子分区使用，可流水线
- 宽依赖：父分区可能被多个子分区使用，需要 Shuffle
- 宽依赖要等父 RDD 所有分区算完，是天然同步点，所以切 Stage
- 例：`map` / `filter` 窄；`groupByKey` / `reduceByKey` / `join` / `repartition` 宽

- [ ] 能流畅答完

### 3. Shuffle 的过程？`reduceByKey` 和 `groupByKey` 区别？

**答题要点：**

```text
Map 端：按目标分区写 data + index；有聚合就先 map 端聚合
Reduce 端：按 index 拉取自己的分区，边拉边聚合，内存不够 spill
Spark 3 默认 Sort Shuffle
```

- `reduceByKey` map 端先局部聚合，Shuffle 数据少
- `groupByKey` 把同 key 所有 value 原样拉过去，数据量大、易 OOM
- 结论：能先聚合就不要先 group

- [ ] 能流畅答完

### 4. Spark SQL 底层怎么执行？Catalyst 做了什么？

**答题要点：**

```text
SQL / DataFrame
→ Parser（未解析逻辑计划）
→ Analyzer（绑定表和列）
→ Optimizer（谓词下推、列裁剪、常量折叠）
→ Planner（选物理算子）
→ WholeStageCodegen → RDD
```

- `explain(true)` 四段：Parsed / Analyzed / Optimized / Physical
- 物理计划里的 `Exchange` 就是 Shuffle
- DataFrame 比 RDD 快：Schema + Catalyst + Tungsten

- [ ] 能流畅答完

### 5. Spark 内存怎么管理？OOM 怎么排查？

**答题要点：**

```text
Executor Heap
  ├─ Reserved 300MB
  ├─ User Memory
  └─ Unified Memory（0.6）
        ├─ Execution（shuffle/join/sort/agg）
        └─ Storage（cache/broadcast）
```

- execution 与 storage 共享，可互相借用
- execution 优先级更高，可驱逐 storage block
- `storageFraction` 是 storage 保底比例
- 排查：Driver/Executor → Stage Spill → Task 大小 → cache 占用 → GC → 再加内存
- `Task not serializable` 是闭包问题，不是内存问题

- [ ] 能流畅答完

### 6. 数据倾斜怎么发现、怎么处理？

**答题要点：**

- 发现：Task 耗时 max 远大于 median、Shuffle Read 不均、少数 Task spill/OOM
- 原因：热点 key、空 key、分区函数不均、Join 键不均
- 处理：
  1. 过滤空 key / 异常 key
  2. 大表 Join 小表 → broadcast
  3. 聚合倾斜 → 加盐两阶段聚合
  4. 开 AQE Skew Join
  5. 提高并行度 / 拆分热点

- [ ] 能流畅答完

### 7. Structured Streaming 的 Watermark / 输出模式 / Exactly-Once？

**答题要点：**

- 微批模型：无界表 + 增量查询
- Watermark = maxEventTime - delay；窗口结束 ≤ 水位线就定稿并清状态；迟到数据丢弃
- 输出模式：Append 只发新增（聚合需 watermark）、Update 只发变化、Complete 每次全量
- Exactly-Once：可重放 Source + checkpoint（offset + 状态 + commit log）+ 幂等/事务 Sink
- 和 Flink：Spark 微批、延迟高一些；Flink 原生流、低延迟

- [ ] 能流畅答完

### 8. Spark 和 Flink 的区别？

**答题要点：**

| 维度 | Spark | Flink |
|------|-------|-------|
| 模型 | 批 + 微批 | 原生流，批是有界流 |
| 延迟 | 秒级起 | 毫秒～秒级 |
| 状态 | State Store | Keyed State |
| 容错 | 血缘重算 + checkpoint | Checkpoint / Savepoint |
| SQL | Spark SQL | Flink SQL |
| 强项 | 离线数仓、生态、批流统一 | 低延迟实时、状态计算 |

- [ ] 能流畅答完

### 卡壳标准答法

> 这块底层细节我暂时没有深入阅读，目前重点在业务开发和核心执行流程，后续会继续深挖。

---

## 四、重跑验收（30min）

| Day | Demo | 是否跑通 | 备注 |
|-----|------|----------|------|
| 1 | DataFrame / RDD WordCount |  |  |
| 2 | SalesDailyTopN（SQL + Join + 窗口 + Parquet） |  |  |
| 3 | reduceByKey vs groupByKey / cache / checkpoint |  |  |
| 4 | Rate 窗口 / Socket WordCount / checkpoint 续跑 |  |  |
| 5 | 断点链路（能复现即可） |  |  |
| 6 | 倾斜 / OOM 观察（可选） |  |  |

> 跑不通的先记下来，不占用今天的口述时间；常见原因是路径、端口、checkpoint 目录残留。

---

## 五、自评表（诚实打勾）

| 能力 | 熟练 | 会用 | 只知道概念 | 不会 |
|------|------|------|------------|------|
| DataFrame / SQL |  |  |  |  |
| RDD 算子与分区 |  |  |  |  |
| 宽窄依赖 / Stage |  |  |  |  |
| Shuffle 写读 |  |  |  |  |
| cache / checkpoint |  |  |  |  |
| Spark SQL / Catalyst |  |  |  |  |
| 提交链路 / 源码 |  |  |  |  |
| 内存管理 |  |  |  |  |
| 调优 / 倾斜 |  |  |  |  |
| Structured Streaming |  |  |  |  |
| Spark vs Flink |  |  |  |  |

**规则：** 「只知道概念」的项，面试被追问就用卡壳标准答法，不硬编。

---

## 六、面试前 30 分钟看什么

1. 固定话术（第二节）念一遍
2. Job / Stage / Task 关系 + 宽窄依赖（第 1、2 题）
3. Shuffle 写读 + `reduceByKey` vs `groupByKey`（第 3 题）
4. Catalyst 四步（第 4 题）
5. 内存分区图 + OOM 排查顺序（第 5 题）
6. 倾斜三板斧：过滤空 key / 广播 / 加盐（第 6 题）
7. Watermark + 三种输出模式（第 7 题）
8. Spark vs Flink 三行结论（第 8 题）

---

## 七、今日日志

- 完成情况：
- 仍薄弱点：
- 面试前再看：
- 后续计划（一周后）：

---

## 八、一周复盘（写 5 条就够）

1. 最大的收获：
2. 最容易混的点：
3. 最需要补的：
4. 哪个 Demo 最有价值：
5. 下一周准备做什么（Kafka / Hive / 数仓 / Flink 深入）：

---

## 九、边界声明（务必诚实）

- 没有通读 Spark 源码，只跟过关键调用链
- 没有改过 Spark 内核，没有编译打包发版
- 没有生产级 PB 集群调优经验，调优结论来自本地 Demo 和公开资料
- Structured Streaming 只做过本地 Source / Sink，没上过 Kafka 生产集群（如果做了就如实更新）
- 面试时用「我做过 / 我跟过 / 我了解」区分程度，不把「了解」说成「精通」
