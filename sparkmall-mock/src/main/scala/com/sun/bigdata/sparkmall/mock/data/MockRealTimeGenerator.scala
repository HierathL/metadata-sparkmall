package com.sun.bigdata.sparkmall.mock.data

import java.util.Properties

import com.sun.bigdata.sparkmall.common.model.CityInfo
import com.sun.bigdata.sparkmall.common.util.ConfigUtils
import com.sun.bigdata.sparkmall.mock.date.{RanOpt, RandomOptions}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}

import scala.collection.mutable.ArrayBuffer
import scala.util.Random

/**
  * title: MockRealTimeGenerator 
  * projectName sparkmall 
  * description: 模拟产生实时数据
  * author Sun-Smile 
  * create 2019-06-21 14:31 
  */
object MockRealTimeGenerator {
  /**
    * 模拟的数据
    * 格式 ：timestamp area city userid adid
    * 某个时间点 某个地区 某个城市 某个用户 某个广告
    */
  /**
    * 升级版：模拟带有“用户偏好”的数据，支持推荐系统算法
    */
  def generateMockData(): Array[String] = {
    val array = ArrayBuffer[String]()
    val random = new Random()

    // 1. 定义更丰富的城市分布 (保持原有逻辑)
    val CityRandomOpt = RandomOptions(
      RanOpt(CityInfo(1, "北京", "华北"), 30),
      RanOpt(CityInfo(2, "上海", "华东"), 30),
      RanOpt(CityInfo(3, "广州", "华南"), 10),
      RanOpt(CityInfo(4, "深圳", "华南"), 20),
      RanOpt(CityInfo(5, "天津", "华北"), 10)
    )

    // 2. 模拟广告分类 (为了让数据有规律)
    // 假设有 30 个广告 (ID: 1-30)
    // 1-10: 电子产品类, 11-20: 服装类, 21-30: 食品类
    
    // 3. 模拟用户群体 (为了产生聚类)
    // 假设有 100 个用户 (ID: 1-100)
    
    // 在 generateMockData 方法内部

for (i <- 0 to 50) {
  val timestamp = System.currentTimeMillis()
  val cityInfo = CityRandomOpt.getRandomOpt()
  
  // ================= 修改核心 =================
  // 我们人为制造三种用户行为模式
  
  var userid = 0
  
  // 产生一个 1-100 的随机基数
  val baseRandom = random.nextInt(100) + 1

  // 模式 A: 疯狂刷单用户 (ID 1-10)
  // 特点：出现的概率极高 (让这 10 个人占据 60% 的数据量)
  if (baseRandom <= 60) {
     userid = 1 + random.nextInt(10) 
  } 
  // 模式 B: 正常活跃用户 (ID 11-50)
  // 特点：概率适中 (30% 的数据量)
  else if (baseRandom <= 90) {
     userid = 11 + random.nextInt(40)
  } 
  // 模式 C: 懒惰用户 (ID 51-100)
  // 特点：概率极低 (10% 的数据量，分给 50 个人，导致他们点击数极低)
  else {
     userid = 51 + random.nextInt(50)
  }
  // ===========================================

  val adid = 1 + random.nextInt(6)
  array += timestamp + " " + cityInfo.area + " " + cityInfo.city_name + " " + userid + " " + adid
}
    array.toArray
  }

  def createKafkaProducer(broker: String): KafkaProducer[String, String] = {
    // 创建配置对象
    val prop = new Properties()
    // 添加配置
    prop.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker)
    prop.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
    prop.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
    // 根据配置创建Kafka生产者
    new KafkaProducer[String, String](prop)
  }

  def main(args: Array[String]): Unit = {
    // 获取配置文件commerce.properties中的Kafka配置参数
    val broker = ConfigUtils.getValueConfig("kafka.broker.list")
    //val topic = "ads_log"
    val topic = ConfigUtils.getValueConfig("kafka.topic")
    // 创建Kafka消费者
    val kafkaProducer = createKafkaProducer(broker)
    while (true) {
      // 随机产生实时数据并通过Kafka生产者发送到Kafka集群中
      for (line <- generateMockData()) {
        kafkaProducer.send(new ProducerRecord[String, String](topic, line))
        println(line)
      }
      Thread.sleep(2000)
    }
  }
}
