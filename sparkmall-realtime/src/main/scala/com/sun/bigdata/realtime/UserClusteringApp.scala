package com.sun.bigdata.realtime

import com.sun.bigdata.sparkmall.common.util.KafkaUtil
import org.apache.spark.SparkConf
import org.apache.spark.mllib.clustering.StreamingKMeans
import org.apache.spark.mllib.linalg.{Vector, Vectors}
import org.apache.spark.streaming.dstream.DStream
import org.apache.spark.streaming.{Seconds, StreamingContext}

object UserClusteringApp {

  // 定义用户状态类：(上次点击时间戳, 累计点击次数, 累计间隔时长)
  case class UserState(lastTimestamp: Long, clickCount: Int, totalInterval: Long)

  def main(args: Array[String]): Unit = {

    // 1. 初始化环境
    val sparkConf = new SparkConf().setAppName("UserClustering").setMaster("local[*]")
    val ssc = new StreamingContext(sparkConf, Seconds(2)) // 建议改成2秒或3秒，观察更流畅
    ssc.sparkContext.setCheckpointDir("cp-cluster")

    // 2. 获取 Kafka 数据流
    val kafkaStream = KafkaUtil.getKafkaStream("ads_log", ssc)

    // 3. 数据预处理
    // (UserID, Timestamp)
    val userStream = kafkaStream.map(record => {
      val datas = record.value().split(" ")
      val userid = datas(3)
      val timestamp = datas(0).toLong
      (userid, timestamp)
    })

    // === 修改点 1: 捕获当前批次活跃的用户ID (去重) ===
    // 这一步是为了后面过滤使用，只看当前谁来了
    val currentActiveUsersDStream = userStream.map { case (uid, _) => (uid, 1) }
      .reduceByKey(_ + _) // 去重，只保留ID

    // 4. 特征工程：维护全量历史状态 (这步不能变，因为分类依赖历史累积数据)
    val fullStateVectorStream: DStream[(String, Vector)] = userStream.updateStateByKey {
      (timestamps: Seq[Long], state: Option[UserState]) => {
        val currentState = state.getOrElse(UserState(0L, 0, 0L))
        var newClickCount = currentState.clickCount
        var newTotalInterval = currentState.totalInterval
        var lastTs = currentState.lastTimestamp

        timestamps.sorted.foreach(ts => {
          if (lastTs != 0) {
            newTotalInterval += (ts - lastTs)
          }
          lastTs = ts
          newClickCount += 1
        })
        Option(UserState(lastTs, newClickCount, newTotalInterval))
      }
    }.map { case (userid, state) =>
      // 为了防止初始数据除以0或过小，做一点平滑处理
      val count = if (state.clickCount > 0) state.clickCount else 1
      val avgIntervalSec = state.totalInterval / 1000.0 / (if (count > 1) count - 1 else 1)
      
      // 特征向量: [点击次数, 平均间隔秒数]
      val features = Vectors.dense(state.clickCount.toDouble, avgIntervalSec)
      (userid, features)
    }

    // === 修改点 2: 过滤流 ===
    // 将“全量状态” join “当前活跃用户”，只保留当前有操作的用户
    // input: fullState=(uid, vector), active=(uid, 1)
    // join result: (uid, (vector, 1)) -> map -> (uid, vector)
    val activeUserVectorStream = fullStateVectorStream.transformWith(currentActiveUsersDStream,
      (stateRDD: org.apache.spark.rdd.RDD[(String, Vector)], activeRDD: org.apache.spark.rdd.RDD[(String, Int)]) => {
        stateRDD.join(activeRDD).map { case (uid, (vector, _)) => (uid, vector) }
      }
    )

    // 5. 模型构建
    val kMeans = new StreamingKMeans()
      .setK(3)
      .setDecayFactor(1.0) // 1.0 代表不遗忘旧数据，0.0 代表只看当前。根据需求调整，通常 0.9 左右
      .setRandomCenters(2, 0.0)

    // 6. 训练与预测
    // 注意：训练通常可以用全量数据或者活跃数据，这里为了模型稳定，继续用 activeUserVectorStream 训练
    // 这样模型会随着活跃用户的最新行为不断调整中心点
    kMeans.trainOn(activeUserVectorStream.map(_._2))

    // === 修改点 3: 只预测当前活跃用户 ===
    val resultStream = kMeans.predictOnValues(activeUserVectorStream)

    // 7. 结果展示 (只展示当前正在点击的用户)
    resultStream.foreachRDD((rdd, time) => {
      if (!rdd.isEmpty()) {
        val batchTime = time.toString().split(" ")(0)
        
        // 收集结果到 Driver 端
        val results = rdd.collect()
        // 获取当前模型中心
        val centers = kMeans.latestModel().clusterCenters
        
        // 动态判断哪个 Cluster ID 是“刷单/高频”，哪个是“低频”
        // 依据：Feature 0 是点击次数。点击次数最大的中心点索引，就是“高活用户组”
        val sortedCenters = centers.zipWithIndex.sortBy(_._1(0)) // 按点击次数升序排
        
        // 建立映射: ClusterID -> 描述
        // sortedCenters(0) -> 低频, (1) -> 中等, (2) -> 高频
        val labelMap = Map(
          sortedCenters(0)._2 -> "【低活跃/新用户】",
          sortedCenters(1)._2 -> "【普通用户】",
          sortedCenters(2)._2 -> "【高价值/刷单党】"
        )

        println(s"\n====== 实时监控批次 [$batchTime] (当前活跃人数: ${results.length}) ======")

        // 打印模型当前的中心点位置（调试用）
        println("--- 当前聚类中心 (动态进化中) ---")
        sortedCenters.foreach { case (vec, id) =>
           println(s"  Cluster $id (${labelMap(id)}): 点击数≈${vec(0).formatted("%.1f")}, 间隔≈${vec(1).formatted("%.1f")}s")
        }

        println("--- 当前时刻活跃用户归类 ---")
        // 按类别分组打印
        results.groupBy(_._2).foreach { case (clusterId, users) =>
          val label = labelMap.getOrElse(clusterId, "未知")
          val userIds = users.map(_._1).mkString(", ")
          println(s"  $label (ID: $clusterId) -> 此时此刻有 ${users.length} 人操作: $userIds")
        }
        println("======================================================================")
      }
    })

    ssc.start()
    ssc.awaitTermination()
  }
}