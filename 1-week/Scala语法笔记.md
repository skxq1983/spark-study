# Scala 语法笔记

> 只记 Scala 语法，不记 Spark 概念。Spark 仍写在 `DayN-目标与笔记.md`。  
> 对照代码：`spark-day1/src/main/scala/com/example/WordCountDF.scala`  
> 速查表：`Scala-最小速查.md`（以后要查写法时用；本文件是跟着代码记下来的）

---

## 1. `package`：声明这个文件属于哪个包

```scala
package com.example
```

和 Java 一样，文件必须放在对应目录 `com/example/` 下。运行时的全名是 `com.example.WordCountDF`。

---

## 2. `import`：把别的类引进来用

```scala
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
```

- 第一行：只引入 `SparkSession` 这一个名字。
- 第二行末尾的 `_`：引入 `functions` 这个 `object` 里的全部成员（`desc`、`col`、`sum` 等）。`_` 在 `import` 里就是「全部」。
- 所以第 49 行能直接写 `desc("count")`，不用写 `functions.desc("count")`。
- 这更接近 Java 的静态导入 `import static org.apache.spark.sql.functions.*;`，不是普通的 `import 某个包.*`。普通包导入引进的是类名；这里引进的是对象上的方法名。
- 只在 `import` 里，`_` 才相当于 Java 的 `*`。别的位置不是这个意思，例如匿名函数里的 `_` 是占位符：`_ + 1`。

`import` 也可以写在方法内部，只在那一块生效：

```scala
import spark.implicits._
```

---

## 3. `object`：定义一个单例，方法挂在这个名字上

```scala
object WordCountDF {
  def main(args: Array[String]): Unit = { }
}
```

`object` 是 Scala 特有的。它表示「整个程序只有这一份」，不需要 `new`。

Java 里方法要挂在「类本身」上，写成 `static`。Scala 没有 `static`，改用 `object`。所以启动命令直接写类名 `com.example.WordCountDF`，不会出现 `new WordCountDF()`。

| | `class` | `object` |
|---|---|---|
| 实例 | 每次 `new` 出一个新的 | 编译器只生成一个 |
| 调用 | `new Order(100).discounted()` | `WordCountDF.main(args)` |
| 方法属于 | 这一份数据 | 这个名字本身 |

`class` 用来表示可以有很多份的数据（一张订单、一个用户）。`object` 用来放程序入口和工具方法。

---

## 4. `def`：定义方法

```scala
def main(args: Array[String]): Unit = {
  // 方法体
}
```

读法从左到右：

| 片段 | 含义 |
|---|---|
| `def` | 定义一个方法 |
| `main` | 方法名。这个名字是程序入口，JVM 会来调它 |
| `(args: Array[String])` | 参数。名字在前，类型在后：`args` 的类型是 `Array[String]` |
| `: Unit` | 返回类型。`Unit` 相当于 Java 的 `void`，表示没有返回值 |
| `=` | 把右边的方法体赋给这个方法。Scala 的方法定义要写 `=` |
| `{ ... }` | 方法体。最后一行表达式的值就是返回值；`Unit` 方法通常不写 `return` |

类型参数用方括号，不用 Java 的尖括号：

```text
Java:  Array<String>     List<Integer>
Scala: Array[String]     List[Int]
```

---

## 5. `val`：定义一个不能改指向的变量

```scala
val spark = SparkSession.builder()
  .appName("WordCountDF")
  .master("local[*]")
  .getOrCreate()
```

`val spark = ...` 定义变量 `spark`，把右边算出来的结果存进去。

`val` 绑定之后不能再让这个名字指向别的东西：

```scala
val spark = SparkSession.builder().getOrCreate()
spark = 别的东西   // 编译错误
```

相当于 Java 的 `final`：

```java
final SparkSession spark = SparkSession.builder().getOrCreate();
```

需要中途改值才用 `var`：

```scala
var n = 1
n = n + 1    // 可以，var 允许重新赋值
```

写 Spark 时优先用 `val`。类型一般不用写，编译器能从右边推出来。要写就放在名字后面：`val n: Int = 1`。

---

## 6. 点号调用可以换行

```scala
val spark = SparkSession.builder()
  .appName("WordCountDF")
  .master("local[*]")
  .getOrCreate()
```

每一行开头的 `.` 都是在调用上一个结果的方法，和写成一行等价：

```scala
SparkSession.builder().appName("WordCountDF").master("local[*]").getOrCreate()
```

换行只是为了好读。`val counts = lines` 后面那一串 `.flatMap`、`.filter`、`.groupBy` 也是同一种写法。

---

## 7. 匿名函数：`(参数: 类型) => 表达式`

```scala
.flatMap((line: String) => line.split("\\s+"))
.filter((w: String) => w.nonEmpty)
```

`=>` 左边是参数，右边是用这个参数算出的结果。它没有方法名，直接交给 `flatMap` / `filter` 去调用。

对应 Java 8 的 lambda：

```java
line -> line.split("\\s+")
w -> !w.isEmpty()
```

Scala 里 `非空` 写成 `w.nonEmpty`，不写 `!w.isEmpty`。

参数类型能推断时可以省略，只留名字：

```scala
.filter(w => w.nonEmpty)
```

---

## 8. 调用方法时用名字传参

```scala
counts.show(20, truncate = false)
```

`truncate = false` 不是在给变量赋值，而是在说：参数 `truncate` 传 `false`。这样不用记住它是第几个参数。

Java 没有这种写法，只能按位置传：`show(20, false)`。

---

## 本文件目前出现过的语法

- [x] `package`
- [x] `import`，以及 `_` 表示全部
- [x] `object` 与 `class` 的差别
- [x] `def`、参数「名字: 类型」、返回类型 `Unit`、方法体前的 `=`
- [x] 泛型用 `[]`：`Array[String]`
- [x] `val` 与 `var`
- [x] 点号调用换行
- [x] `(参数: 类型) => 表达式`
- [x] 具名参数 `truncate = false`
