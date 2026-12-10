package com.example

// SparkSession：Spark 2.0 之后的统一入口，SQL / DataFrame / Streaming 都从它进
import org.apache.spark.sql.SparkSession
// functions 里是内置函数：col、desc、sum、count 等
import org.apache.spark.sql.functions._

/**
 * DataFrame 版 WordCount
 * 数据流：读文件 → 拆词 → 去空 → 按单词分组 → 计数 → 按次数排序 → 打印
 */
object WordCountDF {

  def main(args: Array[String]): Unit = {

    // ---------- 1. 创建入口 ----------
    // builder() 是建造者模式，.appName 是作业名（会显示在 Spark UI 上）
    // local[*] 表示本地模式，用满本机所有 CPU 核
    // getOrCreate：已有就复用，没有才新建
    val spark = SparkSession.builder()
      .appName("WordCountDF")
      .master("local[*]")
      .getOrCreate()

    // 默认日志太吵（一堆 INFO），调到 WARN 才看得清自己的输出
    spark.sparkContext.setLogLevel("WARN")

    // 这个 import 提供 toDF / as[T] / $"列名" 等隐式转换，DataFrame 编程必加
    import spark.implicits._

    // ---------- 2. 读数据 ----------
    // textFile 读出来是 Dataset[String]，每一行是一条 String
    // 注意：路径是相对的，所以运行时的“当前目录”必须是 spark-day1
    val lines = spark.read.textFile("data/words.txt")

    // ---------- 3. 计算（全部是 Transformation，此时还没真正执行）----------
    val counts = lines
      // flatMap：一行拆成多个词，返回的是数组，Spark 会自动摊平
      // "\\s+" 是正则，表示一个或多个空白字符（空格、Tab 都算）
      // 这里显式写 (line: String) 是因为 Scala 的 _ 占位符在嵌套时容易歧义
      .flatMap((line: String) => line.split("\\s+"))
      // 去掉空串：连续空格会 split 出空字符串，不去掉会多出一个 key
      .filter((w: String) => w.nonEmpty)
      // 按 value 列（Dataset[String] 的列名就叫 value）分组
      .groupBy("value")
      // 计数，结果多出一列叫 count
      .count()
      // 按次数倒序。desc 来自 functions，参数是列名字符串
      .orderBy(desc("count"))

    // ---------- 4. 触发执行 ----------
    // show 是 Action，到这一行 Spark 才真正提交 Job 开始算
    // truncate = false 表示不截断过长的字符串
    counts.show(20, truncate = false)

    // 想停下来看 Spark UI（http://localhost:4040）就临时加这一行：
    // Thread.sleep(60000)

    // 关闭 SparkSession，释放资源
    spark.stop()
  }
}