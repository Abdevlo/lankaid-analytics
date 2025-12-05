package gov.lk.lankaid.kafka

import akka.Done
import akka.actor.ActorSystem
import akka.kafka.ProducerSettings
import akka.kafka.scaladsl.Producer
import akka.stream.scaladsl.Source
import com.typesafe.scalalogging.LazyLogging
import gov.lk.lankaid.config.AppConfig
import gov.lk.lankaid.models.CitizenEvent
import io.circe.syntax._
import org.apache.kafka.clients.producer.{ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.{ByteArraySerializer, StringSerializer}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/**
 * Kafka Producer Service for publishing citizen events
 * Handles batching, error recovery, and monitoring
 */
class KafkaProducerService(config: AppConfig)(implicit system: ActorSystem, ec: ExecutionContext) 
  extends LazyLogging {

  private val producerSettings = ProducerSettings(system, new StringSerializer, new StringSerializer)
    .withBootstrapServers(config.kafka.bootstrapServers)
    .withProperty("acks", "all") // Wait for all replicas
    .withProperty("retries", "3")
    .withProperty("batch.size", "16384") // 16KB batches
    .withProperty("linger.ms", "10") // 10ms batching window
    .withProperty("compression.type", "snappy")
    .withProperty("max.in.flight.requests.per.connection", "1") // Ensure ordering
    .withProperty("enable.idempotence", "true") // Exactly-once semantics

  /**
   * Publish a single citizen event to the appropriate topic
   * @param event The citizen event to publish
   * @return Future with record metadata or failure
   */
  def publishEvent(event: CitizenEvent): Future[RecordMetadata] = {
    val topic = getTopicForService(event.service)
    val key = generatePartitionKey(event)
    val value = event.asJson.noSpaces
    
    logger.debug(s"Publishing event for service=${event.service} to topic=$topic")
    
    val record = new ProducerRecord[String, String](topic, key, value)
    
    Source.single(record)
      .runWith(Producer.plainSink(producerSettings))
      .andThen {
        case Success(metadata) =>
          logger.info(s"Event published successfully: topic=${metadata.topic()}, partition=${metadata.partition()}, offset=${metadata.offset()}")
        case Failure(exception) =>
          logger.error(s"Failed to publish event for service=${event.service}", exception)
      }
  }

  /**
   * Publish multiple events as a batch for better throughput
   * @param events Sequence of events to publish
   * @return Future with sequence of record metadata
   */
  def publishEventsBatch(events: Seq[CitizenEvent]): Future[Seq[RecordMetadata]] = {
    logger.info(s"Publishing batch of ${events.size} events")
    
    val records = events.map { event =>
      val topic = getTopicForService(event.service)
      val key = generatePartitionKey(event)
      val value = event.asJson.noSpaces
      new ProducerRecord[String, String](topic, key, value)
    }
    
    Source(records)
      .runWith(Producer.plainSink(producerSettings))
      .andThen {
        case Success(results) =>
          logger.info(s"Batch published successfully: ${results.size} events")
        case Failure(exception) =>
          logger.error(s"Failed to publish event batch", exception)
      }
  }

  /**
   * Determine Kafka topic based on service type
   * Enables per-service scaling and processing
   */
  private def getTopicForService(service: String): String = {
    service match {
      case s if s.contains("passport") || s.contains("visa") => "citizen.events.raw.immigration"
      case s if s.contains("nic") || s.contains("identity") => "citizen.events.raw.identity"
      case s if s.contains("tax") || s.contains("revenue") => "citizen.events.raw.tax"
      case s if s.contains("license") || s.contains("driving") => "citizen.events.raw.transport"
      case s if s.contains("business") || s.contains("company") => "citizen.events.raw.business"
      case s if s.contains("police") || s.contains("clearance") => "citizen.events.raw.security"
      case _ => "citizen.events.raw.general"
    }
  }

  /**
   * Generate partition key for load balancing
   * Uses service + location hash for even distribution
   */
  private def generatePartitionKey(event: CitizenEvent): String = {
    s"${event.service}_${event.location.take(3)}"
  }

  /**
   * Health check method to verify Kafka connectivity
   */
  def healthCheck(): Future[Boolean] = {
    val testRecord = new ProducerRecord[String, String]("health-check", "ping")
    
    Source.single(testRecord)
      .runWith(Producer.plainSink(producerSettings))
      .map(_ => true)
      .recover {
        case ex =>
          logger.warn(s"Kafka health check failed: ${ex.getMessage}")
          false
      }
  }

  /**
   * Graceful shutdown of producer
   */
  def shutdown(): Future[Done] = {
    logger.info("Shutting down Kafka producer")
    Future.successful(Done)
  }
}