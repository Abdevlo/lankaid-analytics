package gov.lk.lankaid.streaming

import gov.lk.lankaid.config.AppConfig
import gov.lk.lankaid.models.{CitizenEvent, CleanedEvent}
import gov.lk.lankaid.security.PIIMasker
import io.circe.parser._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}
import com.typesafe.scalalogging.LazyLogging

/**
 * Spark Streaming processor for citizen events
 * Consumes from Kafka, applies transformations, and publishes cleaned events
 */
class EventProcessor(spark: SparkSession, config: AppConfig) extends LazyLogging {

  import spark.implicits._

  // Schema for incoming citizen events
  private val citizenEventSchema = StructType(Array(
    StructField("nic", StringType, nullable = false),
    StructField("service", StringType, nullable = false), 
    StructField("timestamp", LongType, nullable = false),
    StructField("location", StringType, nullable = false),
    StructField("device", StringType, nullable = false),
    StructField("metadata", MapType(StringType, StringType), nullable = true)
  ))

  /**
   * Start the streaming process
   * Consumes from raw event topics and produces cleaned events
   */
  def startProcessing(): Unit = {
    logger.info("Starting LANKA-ID event processing stream")

    // Read from multiple Kafka topics (all raw event topics)
    val rawEvents = readFromKafka()
    
    // Transform and clean the events
    val cleanedEvents = transformEvents(rawEvents)
    
    // Write to cleaned events topic and Delta Lake
    writeCleanedEvents(cleanedEvents)
    
    logger.info("Event processing stream started successfully")
  }

  /**
   * Read raw events from Kafka topics
   */
  private def readFromKafka(): DataFrame = {
    val kafkaTopics = "citizen.events.raw.immigration,citizen.events.raw.identity,citizen.events.raw.tax,citizen.events.raw.transport,citizen.events.raw.business,citizen.events.raw.security,citizen.events.raw.general"
    
    spark
      .readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.kafka.bootstrapServers)
      .option("subscribe", kafkaTopics)
      .option("startingOffsets", "latest") // Start from latest for production
      .option("failOnDataLoss", "false") // Handle topic recreation gracefully
      .option("maxOffsetsPerTrigger", "10000") // Limit batch size for stability
      .load()
  }

  /**
   * Transform raw events into cleaned, anonymized events
   */
  private def transformEvents(rawEvents: DataFrame): DataFrame = {
    // Parse JSON events from Kafka value
    val parsedEvents = rawEvents
      .select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        from_json(col("value").cast("string"), citizenEventSchema).alias("event")
      )
      .select(
        col("topic"),
        col("partition"), 
        col("offset"),
        col("kafka_timestamp"),
        col("event.*")
      )
      .filter(col("event").isNotNull) // Filter out invalid JSON

    // Apply transformations using UDFs
    val transformedEvents = parsedEvents
      .withColumn("user_hash", maskNICUDF(col("nic")))
      .withColumn("district", maskLocationUDF(col("location")))
      .withColumn("device_type", classifyDeviceUDF(col("device")))
      .withColumn("event_time", formatTimestampUDF(col("timestamp")))
      .withColumn("session_id", generateSessionIdUDF(maskNICUDF(col("nic")), col("timestamp")))
      .withColumn("source", lit("citizen-service-api"))
      .withColumn("processed_at", current_timestamp())

    // Select final cleaned event structure
    transformedEvents.select(
      col("user_hash"),
      col("service"),
      col("district"),
      col("event_time"),
      col("source"),
      col("device_type"),
      col("session_id"),
      col("processed_at"),
      col("topic").alias("source_topic"),
      col("offset").alias("kafka_offset")
    )
  }

  /**
   * Write cleaned events to Kafka and Delta Lake
   */
  private def writeCleanedEvents(cleanedEvents: DataFrame): Unit = {
    // Convert to JSON for Kafka
    val kafkaOutput = cleanedEvents
      .select(
        col("user_hash").alias("key"), // Use user_hash as Kafka key for partitioning
        to_json(struct(
          col("user_hash"),
          col("service"), 
          col("district"),
          col("event_time"),
          col("source"),
          col("device_type"),
          col("session_id")
        )).alias("value")
      )

    // Write to Kafka cleaned events topic
    val kafkaWriter = kafkaOutput
      .writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", config.kafka.bootstrapServers)
      .option("topic", "citizen.events.cleaned")
      .option("checkpointLocation", s"${config.spark.checkpointLocation}/kafka-cleaned")
      .trigger(Trigger.ProcessingTime("30 seconds")) // Process every 30 seconds
      .start()

    // Write to Delta Lake (Bronze layer)
    val deltaWriter = cleanedEvents
      .writeStream
      .format("delta")
      .option("checkpointLocation", s"${config.spark.checkpointLocation}/delta-bronze")
      .option("path", s"${config.storage.basePath}/bronze/citizen_events")
      .partitionBy("service", "district") // Partition for efficient querying
      .trigger(Trigger.ProcessingTime("60 seconds")) // Write to storage every minute
      .start()

    // Wait for streams to complete
    kafkaWriter.awaitTermination()
    deltaWriter.awaitTermination()
  }

  // User Defined Functions (UDFs) for transformations
  private val maskNICUDF = udf { (nic: String) =>
    PIIMasker.hashNIC(nic, config.security.saltKey)
  }

  private val maskLocationUDF = udf { (location: String) =>
    PIIMasker.maskLocation(location)
  }

  private val classifyDeviceUDF = udf { (device: String) =>
    PIIMasker.classifyDevice(device)
  }

  private val formatTimestampUDF = udf { (timestamp: Long) =>
    new java.text.SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'")
      .format(new java.util.Date(timestamp))
  }

  private val generateSessionIdUDF = udf { (userHash: String, timestamp: Long) =>
    PIIMasker.generateSessionId(userHash, timestamp)
  }

  /**
   * Stop all streaming queries gracefully
   */
  def stopProcessing(): Unit = {
    logger.info("Stopping event processing streams")
    spark.streams.active.foreach { query =>
      logger.info(s"Stopping query: ${query.name}")
      query.stop()
    }
    logger.info("All streaming queries stopped")
  }
}