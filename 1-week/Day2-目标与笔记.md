# Day2｜目标 · 工作明细 · 学习笔记

> 日期：2026-12-08（周二）｜预计 2～3h｜今天以 DataFrame / SQL 为主  
> 对应清单：`Spark一周冲刺-可追踪清单.md` → Day2

---

## 一、今天目标（一句话）

能独立写出一条 **「读 CSV → 清洗 → 聚合 → Join → 窗口函数 TopN → 写 Parquet」** 的链路，并能口述 **Catalyst 把 SQL 变成物理计划**的大致过程。

### 完成标准（今日验收）

- [ ] 能用显式 Schema 读 CSV，不靠 `inferSchema` 猜
- [ ] 同一段逻辑用 SQL 和 DataFrame API 各写一遍
- [ ] 完成普通 Join + Broadcast Join
- [ ] 用 `row_number()` 完成「每个城市每天金额 Top3」
- [ ] 写出 Parquet 并按 `dt` 分区
- [ ] 能口述 Catalyst 四步 + `explain(true)` 四段计划

---

## 二、Spark SQL 核心（先建立心智模型）

### 1. 三个 API 层，一套引擎

| 层 | 写法 | 特点 |
|----|------|------|
| SQL | `spark.sql("select ...")` | 最贴近数仓开发，优化器友好 |
| DataFrame | `df.select(...).groupBy(...)` | 列式 API，可编程、可复用 |
| Dataset | `ds.map(x => ...)` | 带 case class 类型，编译期检查 |
| RDD | `rdd.map(...)` | 最底层，优化器帮不上忙 |

> DataFrame = `Dataset[Row]`。三者最终都落到 RDD 上执行，但 SQL / DataFrame 会先经过 Catalyst + Tungsten。

### 2. Catalyst 执行链路（今日重点）

```text
SQL / DataFrame
  → Parser（语法解析）        → Unresolved Logical Plan
  → Analyzer（查 Catalog）    → Analyzed Logical Plan（列、类型都确定了）
  → Optimizer（规则 + 代价）  → Optimized Logical Plan（谓词下推、列裁剪、常量折叠…）
  → Planner（选物理算子）     → Physical Plan（BroadcastHashJoin / SortMergeJoin…）
  → Codegen（全阶段代码生成） → RDD 执行
```

**四段计划对应 `explain(true)` 的输出：**

| 输出段 | 含义 |
|--------|------|
| `== Parsed Logical Plan ==` | 刚解析完，列还没绑定 |
| `== Analyzed Logical Plan ==` | 已解析表和列，类型确定 |
| `== Optimized Logical Plan ==` | 优化后，能看到谓词下推、列裁剪 |
| `== Physical Plan ==` | 真正执行的算子，含 `BroadcastHashJoin`、`Exchange`、`WholeStageCodegen` |

> `Exchange` 就是 Shuffle；物理计划里看到它，说明这里有一次宽依赖。

### 3. 常见优化规则（能举 4 个就够）

| 规则 | 作用 |
|------|------|
| 谓词下推（Predicate Pushdown） | 过滤尽早做，少读数据 |
| 列裁剪（Column Pruning） | 只读用到的列（Parquet 尤其有效） |
| 常量折叠（Constant Folding） | `1 + 2` 提前算成 `3` |
| 算子合并 / 下推 | `select`、`filter` 合并到扫描 |
| Join 策略选择 | 小表广播，大表 SortMerge |
| AQE（3.x） | 运行时合并小分区、处理倾斜、切换 Join |

### 4. UDF 的代价（面试常问）

- 内置函数：Catalyst 能看懂，可参与优化、可代码生成
- UDF：对优化器是**黑盒**，通常要序列化 → 调用 → 反序列化，性能差
- 结论：**能用内置函数就别写 UDF**；必须写时优先考虑 `pandas_udf`（Arrow）或降低调用频率

### 5. Parquet 为什么快（先记结论）

| 特性 | 好处 |
|------|------|
| 列式存储 | 只读需要的列 |
| 自带 Schema | 不用扫全表推断 |
| 压缩 + 编码 | IO 少 |
| 谓词下推 / 分区裁剪 | 少读文件、少读 Row Group |

---

## 三、今天要做的工作明细（按顺序做）

| 序号 | 工作项 | 做什么 | 产出 / 怎么算完成 | 建议耗时 |
|------|--------|--------|-------------------|----------|
| 1 | 准备数据 | 造 `sales.csv`（订单、用户、城市、金额、日期）+ `users.csv` | 两个文件可读 | 15min |
| 2 | 读数据 | 显式 Schema 读 CSV，打印 Schema 与前 5 行 | 不出现 `_c0` 这类脏列名 | 20min |
| 3 | SQL 聚合 | 临时视图 + 按 `dt, city` 算 GMV / UV | 结果正确 | 30min |
| 4 | DataFrame 版 | 用 API 重写同一逻辑 | 结果与 SQL 一致 | 30min |
| 5 | Join | 订单表 Join 用户维表；小表用 `broadcast()` | `explain` 看到 `BroadcastHashJoin` | 25min |
| 6 | 窗口 TopN | `row_number() over (partition by dt, city order by amt desc)` | 每城每天 Top3 | 30min |
| 7 | UDF | 写一个脱敏 UDF，并对比内置函数写法 | 能说清 UDF 代价 | 20min |
| 8 | 落盘 | 结果写 Parquet，按 `dt` 分区 | `output/sales_ads/dt=...` 目录生成 | 20min |

---

## 四、Demo 说明

### Demo 名称

`SalesDailyTopN`（名字可自定，功能如下即可）

### 输入数据（示例）

`sales.csv`：

```csv
order_id,user_id,dt,city,amount
1,1001,2026-12-01,北京,99.5
2,1002,2026-12-01,上海,120.0
3,1001,2026-12-01,北京,30.0
4,1003,2026-12-02,北京,200.0
5,1002,2026-12-02,上海,80.0
```

`users.csv`：

```csv
user_id,user_name,phone
1001,张三,13800001111
1002,李四,13900002222
1003,王五,13700003333
```

### 处理链路

```text
读 sales / users（显式 Schema）
  → 清洗（金额 > 0、城市非空）
  → 按 dt + city 聚合 GMV / UV
  → Join 用户维表（小表 broadcast）
  → 窗口函数取每城每天 Top3 用户
  → 脱敏 UDF 处理手机号
  → 写 Parquet，按 dt 分区
```

### 关键代码骨架

```scala
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

val spark = SparkSession.builder()
  .appName("SalesDailyTopN")
  .master("local[*]")
  .getOrCreate()

val salesSchema = "order_id long, user_id long, dt string, city string, amount double"
val userSchema  = "user_id long, user_name string, phone string"

val sales = spark.read.option("header", "true").schema(salesSchema).csv("data/sales.csv")
val users = spark.read.option("header", "true").schema(userSchema).csv("data/users.csv")

sales.createOrReplaceTempView("sales")
users.createOrReplaceTempView("users")

// 1）SQL：每日每城 GMV / UV
val daily = spark.sql("""
  select dt, city,
         round(sum(amount), 2) as gmv,
         count(distinct user_id) as uv
  from sales
  where amount > 0 and city is not null
  group by dt, city
""")
daily.show()

// 2）窗口 TopN：每城每天金额 Top3 用户
val topN = spark.sql("""
  select * from (
    select dt, city, user_id, round(sum(amount), 2) as amt,
           row_number() over (partition by dt, city order by sum(amount) desc) as rn
    from sales
    where amount > 0
    group by dt, city, user_id
  ) t
  where rn <= 3
""")
topN.show()

// 3）小表广播 Join + 脱敏 UDF
val maskPhone = udf((p: String) => if (p == null) null else p.take(3) + "****")

val result = topN
  .join(broadcast(users), Seq("user_id"), "left")
  .withColumn("phone_masked", maskPhone(col("phone")))
  .drop("phone")

result.explain(true)
result.show(false)

// 4）写 Parquet，按 dt 分区
result.write
  .mode("overwrite")
  .partitionBy("dt")
  .parquet("output/sales_ads")
```

### 你该看到的现象

1. `daily.show()` 输出每日每城 GMV / UV
2. `topN.show()` 每个 `(dt, city)` 最多 3 行，`rn` 从 1 开始
3. `explain(true)` 里能看到：
   - `Optimized Logical Plan` 的 `Filter` 被下推
   - `Physical Plan` 的 `BroadcastHashJoin`
   - 聚合前的 `Exchange`（Shuffle）
4. `output/sales_ads/` 下出现 `dt=2026-12-01/`、`dt=2026-12-02/` 目录

### 笔记（跑通后补）

| 项 | 记录 |
|----|------|
| SQL 与 DataFrame 结果是否一致 |  |
| Join 用了哪种物理算子 |  |
| `explain` 里 Exchange 出现几次 |  |
| 输出分区目录 |  |
| UDF 与内置函数的耗时差异（可选） |  |

---

## 五、学习重点 · 笔记区（边学边填）

### A. DataFrame / Dataset / RDD 对比

| 维度 | RDD | DataFrame | Dataset |
|------|-----|-----------|---------|
| 类型 | `RDD[T]` | `Dataset[Row]` | `Dataset[T]` |
| Schema | 无 | 有 | 有 |
| 类型安全 | 运行期 | 运行期 | 编译期 |
| 优化 | 无 | Catalyst + Tungsten | Catalyst + Tungsten |
| 适合 | 非结构化 / 精细控制 | SQL、数仓 ETL | 强类型领域对象 |

### B. Catalyst 四步（口述稿）

> Spark SQL 先把 SQL 或 DataFrame 解析成**未解析的逻辑计划**，再由 Analyzer 查 Catalog 绑定表和列，变成**已分析计划**；然后 Optimizer 做谓词下推、列裁剪、常量折叠等优化；最后 Planner 选物理算子（广播 Join / SortMerge Join），再经 WholeStageCodegen 生成可执行代码，落到 RDD 上跑。

### C. 什么时候会 Shuffle（今天观察到的）

- `group by`：需要按 key 重分布
- `join`：除非 broadcast 或已按 key 分桶
- `distinct` / `repartition` / `order by`（全局排序）
- 今天 Demo 里出现 Shuffle 的位置：  
（填：聚合前、Join 前、全局排序前）

### D. Join 策略（先记判断条件）

| 策略 | 触发条件 | 特点 |
|------|----------|------|
| BroadcastHashJoin | 小表小于 `spark.sql.autoBroadcastJoinThreshold`（默认 10MB） | 无 Shuffle，最快 |
| ShuffleHashJoin | 一表明显小于另一表，且分区后能放下 | 有 Shuffle，内存哈希表 |
| SortMergeJoin | 两表都大 | 有 Shuffle + 排序，稳定通用 |
| BroadcastNestedLoopJoin | 非等值 Join 且小表 | 笛卡尔式，尽量不用 |

> 3.x 默认开 AQE，运行时会根据统计信息调整；但**小表 broadcast 仍是最有效的手段**。

### E. 今日卡住点 / 明日注意

- 卡住点：
- 解决办法：
- 明日注意：Day3 要对比 `reduceByKey` 与 `groupByKey` 的 Shuffle 指标，先确保 Spark UI 的 Stage 详情能打开

---

## 六、今日收工检查

- [ ] 显式 Schema 读 CSV，没有脏列名
- [ ] SQL 与 DataFrame 两版结果一致
- [ ] 完成 Broadcast Join，`explain` 能看到
- [ ] 窗口 TopN 结果正确
- [ ] Parquet 分区目录生成
- [ ] 能口述 Catalyst 四步
- [ ] 回写总清单：Day2 标 `✅ 已完成`

---

## 七、Day2 遗留 & 沉淀

**待补：**

- 把 `explain(true)` 四段输出各截一段贴进笔记
- 记录 UDF 与内置函数写法的性能差异（可选）

**已沉淀的问答（后面会被追问）：**

- DataFrame 为什么比 RDD 快：Schema + Catalyst 优化 + Tungsten 二进制 + 代码生成
- `groupBy` 之后为什么慢：触发 Shuffle，数据要按 key 重分布
- 广播 Join 的边界：小表要能放进 Executor 内存，太大不能广播
- 分区裁剪 vs 谓词下推：前者少读目录/文件，后者少读文件内的数据
