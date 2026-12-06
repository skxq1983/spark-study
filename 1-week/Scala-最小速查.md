# Scala 最小速查（Spark 够用版）

> 目标：不从零学 Scala，只掌握写 Spark 作业需要的语法。遇到不会的再查，不系统背。
> Spark 3.5 使用 **Scala 2.12**，不要用 2.13 的写法/依赖。

---

## 1. 变量与类型

```scala
val a = 1              // 不可变，类型推断为 Int
var b = "hello"        // 可变
val c: Long = 100L     // 显式类型
val d: Double = 1.5
val e: String = null   // Scala 里也有 null，但更推荐 Option
```

- `val` 优先，`var` 尽量少用
- 类型写在变量名后面：`val name: String = "x"`
- 泛型用方括号：`List[Int]`、`Map[String, Long]`

---

## 2. 函数与方法

```scala
// 方法
def add(x: Int, y: Int): Int = x + y

// 无返回值（Unit 类似 void）
def log(msg: String): Unit = println(msg)

// 默认参数
def greet(name: String = "world"): String = s"hello, $name"

// 匿名函数
val inc = (x: Int) => x + 1
val inc2: Int => Int = _ + 1        // 下划线占位

// 高阶函数
def applyTwice(f: Int => Int, x: Int): Int = f(f(x))
applyTwice(_ * 2, 3)                // 12
```

- 最后一行表达式的值就是返回值，不用写 `return`
- 块用 `{}`，里面可以写多行
- 字符串插值：`s"count=$n"`，格式化：`f"$x%.2f"`

---

## 3. case class 与模式匹配

```scala
case class User(id: Long, name: String, age: Int)

val u = User(1L, "张三", 20)
println(u.name)                     // 自动 getter

// 模式匹配
u match {
  case User(_, name, age) if age >= 18 => println(s"adult: $name")
  case _ => println("other")
}

// 元组
val pair = (1L, "a")
println(pair._1)
val (id, name) = pair
```

Spark 里常见：

```scala
val ds = spark.read.textFile("data/words.txt").as[String]
val users = spark.read.parquet("...").as[User]
```

---

## 4. 集合操作（Spark 里最常用）

```scala
val xs = List(1, 2, 3, 4)

xs.map(_ * 2)                 // List(2,4,6,8)
xs.filter(_ % 2 == 0)         // List(2,4)
xs.flatMap(x => List(x, x))   // List(1,1,2,2,...)
xs.reduce(_ + _)              // 10
xs.foldLeft(0)(_ + _)         // 10
xs.groupBy(_ % 2)             // Map(1 -> List(1,3), 0 -> List(2,4))
xs.sortBy(x => -x)            // List(4,3,2,1)

val m = Map("a" -> 1, "b" -> 2)
m.get("a")                    // Option[Int]
m.getOrElse("c", 0)           // 0
```

> RDD / DataFrame 的算子名和这些高度相似，集合练熟就够用。

---

## 5. Option（替代 null）

```scala
val maybe: Option[String] = Some("x")
val none: Option[String] = None

maybe.getOrElse("default")
maybe.map(_.toUpperCase)
maybe.filter(_.nonEmpty)
maybe match {
  case Some(v) => println(v)
  case None    => println("empty")
}
```

> UDF 里遇到可能为 null 的字段，先判空或返回 `Option`，别直接 `.length`。

---

## 6. 面向对象与入口

```scala
object MyJob {                 // object = 单例，main 放这里
  def main(args: Array[String]): Unit = {
    println("run")
  }
}
```

- `object` 里的方法可以直接调：`MyJob.main(...)`
- `class` 需要 `new`
- 伴生对象：`object User` 和 `case class User` 同名，可放工具方法

---

## 7. 隐式转换（Spark 必用）

```scala
import spark.implicits._

val df = Seq((1L, "a"), (2L, "b")).toDF("id", "name")
val ds = df.as[(Long, String)]
```

- `spark.implicits._` 提供 `toDF`、`as[T]`、`$"col"` 等
- `$"amount"` 等价于 `col("amount")`，需要 `import spark.implicits._`
- 不要同时 import 两个 SparkSession 的 implicits，会冲突

---

## 8. Spark 常用写法

```scala
import org.apache.spark.sql.functions._

// 列引用
df.select("id", "name")
df.select(col("id"), $"name", col("amount") * 2 as "double_amount")
df.filter($"amount" > 100 && $"city" === "北京")

// 条件
df.withColumn("level",
  when($"amount" > 1000, "high")
    .when($"amount" > 100, "mid")
    .otherwise("low"))

// 聚合
df.groupBy("city").agg(
  sum("amount").as("gmv"),
  countDistinct("user_id").as("uv"),
  avg("amount").as("avg_amt")
)

// 窗口
import org.apache.spark.sql.expressions.Window
val w = Window.partitionBy("city").orderBy($"amount".desc)
df.withColumn("rn", row_number().over(w)).filter($"rn" <= 3)

// UDF
val mask = udf((p: String) => if (p == null) null else p.take(3) + "****")
df.withColumn("phone_masked", mask($"phone"))

// SQL
df.createOrReplaceTempView("t")
spark.sql("select city, sum(amount) from t group by city").show()
```

---

## 9. 常见坑

| 坑 | 说明 |
|----|------|
| `def f() = {}` 返回 Unit | 空块是 Unit，不是 null；需要返回值就别留空块 |
| `==` vs `===` | Scala 的 `==` 是值比较；Spark Column 比较用 `===` |
| `_` 占位符 | 只在参数类型能推断时可用，嵌套时容易歧义 |
| `until` vs `to` | `1 until 5` 是 1,2,3,4；`1 to 5` 含 5 |
| `null` 参与计算 | 结果可能变 null，聚合前先 `filter(col.isNotNull)` |
| `Task not serializable` | 闭包里别捕获 Driver 端的连接、SparkContext、大对象 |
| `import spark.implicits._` 冲突 | 只保留一个 SparkSession 的隐式转换 |
| Scala 2.13 依赖 | Spark 3.5 是 2.12，版本必须对齐 |

---

## 10. 够用判断标准

能独立写出下面这段，Scala 语法就够本计划用了：

```scala
case class Order(id: Long, userId: Long, city: String, amount: Double)

val orders = spark.read
  .schema("id long, user_id long, city string, amount double")
  .csv("data/sales.csv")
  .as[Order]

val top = orders
  .filter(o => o.amount > 0 && o.city != null)
  .groupBy("city")
  .agg(sum("amount").as("gmv"))
  .orderBy($"gmv".desc)
  .limit(10)

top.show()
```

> 写不出来时，回到第 2、3、4、8 节查，不用从头学函数式编程。
