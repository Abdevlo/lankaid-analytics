package gov.lk.lankaid.kafka

import akka.actor.ActorSystem
import akka.testkit.TestKit
import gov.lk.lankaid.config.{AppConfig, KafkaConfig, SecurityConfig, SparkConfig, StorageConfig}
import gov.lk.lankaid.models.CitizenEvent
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.funsuite.AnyFunSuiteLike
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import scala.concurrent.duration._

class KafkaProducerServiceSpec extends TestKit(ActorSystem("test-system"))
  with AnyFunSuiteLike
  with Matchers
  with ScalaFutures
  with BeforeAndAfterAll {

  implicit val defaultPatience = PatienceConfig(
    timeout = Span(5, Seconds),
    interval = Span(500, Millis)
  )

  implicit val ec = system.dispatcher

  // Test configuration (using embedded Kafka would be ideal for real tests)
  val testConfig = AppConfig(
    kafka = KafkaConfig(
      bootstrapServers = "localhost:9092",
      groupId = "test-group"
    ),
    spark = SparkConfig("test-app", "local[*]", "/tmp/test-checkpoints"),
    storage = StorageConfig("test-bucket", "s3a://test/path"),
    security = SecurityConfig("test-salt", "test-jwt", "test-key-16-char")
  )

  override def afterAll(): Unit = {
    TestKit.shutdownActorSystem(system)
  }

  test("should determine correct topic for service") {
    val producer = new KafkaProducerService(testConfig)
    
    // Use reflection to access private method for testing
    val getTopicMethod = producer.getClass.getDeclaredMethod("getTopicForService", classOf[String])
    getTopicMethod.setAccessible(true)
    
    getTopicMethod.invoke(producer, "passport_renewal") shouldBe "citizen.events.raw.immigration"
    getTopicMethod.invoke(producer, "nic_update") shouldBe "citizen.events.raw.identity"
    getTopicMethod.invoke(producer, "tax_filing") shouldBe "citizen.events.raw.tax"
    getTopicMethod.invoke(producer, "driving_license") shouldBe "citizen.events.raw.transport"
    getTopicMethod.invoke(producer, "business_registration") shouldBe "citizen.events.raw.business"
    getTopicMethod.invoke(producer, "police_clearance") shouldBe "citizen.events.raw.security"
    getTopicMethod.invoke(producer, "unknown_service") shouldBe "citizen.events.raw.general"
  }

  test("should generate partition key correctly") {
    val producer = new KafkaProducerService(testConfig)
    val event = CitizenEvent(
      nic = "199812345678",
      service = "passport_renewal", 
      timestamp = System.currentTimeMillis(),
      location = "Colombo",
      device = "mobile"
    )
    
    // Use reflection to access private method
    val generateKeyMethod = producer.getClass.getDeclaredMethod("generatePartitionKey", classOf[CitizenEvent])
    generateKeyMethod.setAccessible(true)
    
    val key = generateKeyMethod.invoke(producer, event).asInstanceOf[String]
    key shouldBe "passport_renewal_Col"
  }

  // Note: Integration tests would require embedded Kafka
  // For now, we test the service creation and method logic
  test("should create producer service successfully") {
    val producer = new KafkaProducerService(testConfig)
    producer should not be null
  }
}