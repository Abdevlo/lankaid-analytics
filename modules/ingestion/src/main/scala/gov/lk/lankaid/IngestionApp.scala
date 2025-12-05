package gov.lk.lankaid

import akka.actor.ActorSystem
import akka.http.scaladsl.Http
import akka.http.scaladsl.model.StatusCodes
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.Route
import com.typesafe.scalalogging.LazyLogging
import gov.lk.lankaid.api.EventIngestionRoutes
import gov.lk.lankaid.config.AppConfig
import gov.lk.lankaid.kafka.KafkaProducerService
import gov.lk.lankaid.validation.EventValidator

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/**
 * Main application for LANKA-ID Event Ingestion Service
 * Starts HTTP server with Kafka producer for receiving citizen events
 */
object IngestionApp extends App with LazyLogging {

  implicit val system: ActorSystem = ActorSystem("lankaid-ingestion")
  implicit val ec: ExecutionContext = system.dispatcher

  // Load configuration
  val config = AppConfig.load()
  
  // Initialize services
  val kafkaProducer = new KafkaProducerService(config)
  val validator = new EventValidator()
  val ingestionRoutes = new EventIngestionRoutes(kafkaProducer, validator)
  
  // Define routes
  val routes: Route = 
    // CORS handling for web dashboards
    respondWithHeaders(
      akka.http.scaladsl.model.headers.`Access-Control-Allow-Origin`.*,
      akka.http.scaladsl.model.headers.`Access-Control-Allow-Methods`(
        akka.http.scaladsl.model.HttpMethods.GET,
        akka.http.scaladsl.model.HttpMethods.POST,
        akka.http.scaladsl.model.HttpMethods.OPTIONS
      ),
      akka.http.scaladsl.model.headers.`Access-Control-Allow-Headers`("Content-Type", "Authorization")
    ) {
      // API routes
      ingestionRoutes.routes ~
      
      // Root health check
      path("health") {
        get {
          complete(StatusCodes.OK -> Map(
            "service" -> "lankaid-ingestion", 
            "status" -> "healthy",
            "version" -> "1.0.0"
          ))
        }
      } ~
      
      // Service info
      path("info") {
        get {
          complete(StatusCodes.OK -> Map(
            "service" -> "LANKA-ID Event Ingestion Service",
            "description" -> "Receives citizen service events from government systems",
            "version" -> "1.0.0",
            "kafka_bootstrap_servers" -> config.kafka.bootstrapServers,
            "endpoints" -> Seq(
              "/api/v1/events/submit",
              "/api/v1/events/submit-batch", 
              "/api/v1/events/health",
              "/health",
              "/info"
            )
          ))
        }
      }
    }

  // Start HTTP server
  val bindingFuture = Http().newServerAt("0.0.0.0", 8080).bind(routes)

  bindingFuture.onComplete {
    case Success(binding) =>
      val address = binding.localAddress
      logger.info(s"LANKA-ID Ingestion Service online at http://${address.getHostString}:${address.getPort}/")
      logger.info(s"Kafka bootstrap servers: ${config.kafka.bootstrapServers}")
      logger.info("Ready to receive citizen events from government services")
      
    case Failure(ex) =>
      logger.error("Failed to bind HTTP server", ex)
      system.terminate()
  }

  // Graceful shutdown
  sys.addShutdownHook {
    logger.info("Shutting down LANKA-ID Ingestion Service...")
    
    bindingFuture
      .flatMap(_.unbind()) // Unbind from the port
      .flatMap(_ => kafkaProducer.shutdown()) // Shutdown Kafka producer
      .onComplete { _ =>
        system.terminate() // Shutdown actor system
        logger.info("LANKA-ID Ingestion Service terminated")
      }
  }
}