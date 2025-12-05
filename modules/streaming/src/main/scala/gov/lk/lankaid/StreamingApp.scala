package gov.lk.lankaid

import com.typesafe.scalalogging.LazyLogging
import gov.lk.lankaid.config.AppConfig
import gov.lk.lankaid.streaming.EventProcessor
import org.apache.spark.sql.SparkSession

/**
 * Main application for LANKA-ID Streaming Processing
 * Runs Spark Structured Streaming for real-time event processing
 */
object StreamingApp extends App with LazyLogging {

  logger.info("Starting LANKA-ID Streaming Application")

  // Load configuration
  val config = AppConfig.load()

  // Create Spark session with Delta Lake support
  val spark = SparkSession
    .builder()
    .appName(config.spark.appName)
    .master(config.spark.master)
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.streaming.checkpointLocation", config.spark.checkpointLocation)
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    // Configure for object storage
    .config("spark.hadoop.fs.s3a.access.key", config.storage.accessKey.getOrElse(""))
    .config("spark.hadoop.fs.s3a.secret.key", config.storage.secretKey.getOrElse(""))
    .config("spark.hadoop.fs.s3a.endpoint", config.storage.endpoint.getOrElse(""))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") // For MinIO local development
    .config("spark.sql.streaming.metricsEnabled", "true")
    .getOrCreate()

  // Set log level
  spark.sparkContext.setLogLevel("WARN")

  logger.info(s"Spark session created: ${spark.version}")
  logger.info(s"Checkpoint location: ${config.spark.checkpointLocation}")
  logger.info(s"Storage path: ${config.storage.basePath}")

  // Initialize event processor
  val eventProcessor = new EventProcessor(spark, config)

  // Graceful shutdown hook
  sys.addShutdownHook {
    logger.info("Shutting down LANKA-ID Streaming Application...")
    try {
      eventProcessor.stopProcessing()
      spark.stop()
      logger.info("Streaming application terminated successfully")
    } catch {
      case ex: Exception =>
        logger.error("Error during shutdown", ex)
    }
  }

  try {
    // Start processing
    eventProcessor.startProcessing()
    
    logger.info("LANKA-ID Streaming Application started successfully")
    logger.info("Processing citizen events in real-time...")
    
    // Keep the application running
    spark.streams.awaitAnyTermination()
    
  } catch {
    case ex: Exception =>
      logger.error("Error in streaming application", ex)
      eventProcessor.stopProcessing()
      spark.stop()
      sys.exit(1)
  }
}