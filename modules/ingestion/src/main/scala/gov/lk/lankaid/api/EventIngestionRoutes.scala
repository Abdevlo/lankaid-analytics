package gov.lk.lankaid.api

import akka.http.scaladsl.model.StatusCodes._
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.Route
import akka.util.Timeout
import com.typesafe.scalalogging.LazyLogging
import de.heikoseeberger.akkahttpcirce.FailFastCirceSupport._
import gov.lk.lankaid.kafka.KafkaProducerService
import gov.lk.lankaid.models.CitizenEvent
import gov.lk.lankaid.validation.EventValidator

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/**
 * HTTP routes for citizen event ingestion
 * Provides REST endpoints for government services to submit events
 */
class EventIngestionRoutes(
  kafkaProducer: KafkaProducerService,
  validator: EventValidator
)(implicit ec: ExecutionContext) extends LazyLogging {

  implicit val timeout: Timeout = Timeout(30.seconds)

  val routes: Route = pathPrefix("api" / "v1" / "events") {
    
    // Single event submission
    path("submit") {
      post {
        entity(as[CitizenEvent]) { event =>
          logger.debug(s"Received event submission for service=${event.service}")
          
          onComplete(processEvent(event)) {
            case Success(metadata) =>
              logger.info(s"Event processed successfully: offset=${metadata.offset()}")
              complete(OK -> Map(
                "status" -> "accepted",
                "message" -> "Event submitted successfully",
                "offset" -> metadata.offset()
              ))
              
            case Failure(exception) =>
              logger.error(s"Failed to process event for service=${event.service}", exception)
              complete(InternalServerError -> Map(
                "status" -> "error", 
                "message" -> s"Event processing failed: ${exception.getMessage}"
              ))
          }
        }
      }
    } ~
    
    // Batch event submission for high-volume services
    path("submit-batch") {
      post {
        entity(as[Seq[CitizenEvent]]) { events =>
          logger.info(s"Received batch submission: ${events.size} events")
          
          // Validate batch size
          if (events.size > 1000) {
            complete(BadRequest -> Map(
              "status" -> "error",
              "message" -> "Batch size exceeds maximum of 1000 events"
            ))
          } else {
            onComplete(processBatchEvents(events)) {
              case Success(results) =>
                logger.info(s"Batch processed successfully: ${results.size} events")
                complete(OK -> Map(
                  "status" -> "accepted",
                  "message" -> s"Batch of ${results.size} events submitted successfully",
                  "processed_count" -> results.size
                ))
                
              case Failure(exception) =>
                logger.error(s"Failed to process event batch", exception)
                complete(InternalServerError -> Map(
                  "status" -> "error",
                  "message" -> s"Batch processing failed: ${exception.getMessage}"
                ))
            }
          }
        }
      }
    } ~
    
    // Health check endpoint
    path("health") {
      get {
        onComplete(kafkaProducer.healthCheck()) {
          case Success(true) =>
            complete(OK -> Map("status" -> "healthy", "kafka" -> "connected"))
          case Success(false) =>
            complete(ServiceUnavailable -> Map("status" -> "unhealthy", "kafka" -> "disconnected"))
          case Failure(exception) =>
            complete(ServiceUnavailable -> Map("status" -> "error", "message" -> exception.getMessage))
        }
      }
    } ~
    
    // Metrics endpoint for monitoring
    path("metrics") {
      get {
        complete(OK -> Map(
          "producer_metrics" -> "TODO: Implement producer metrics",
          "queue_depth" -> 0,
          "success_rate" -> "99.9%"
        ))
      }
    }
  }

  /**
   * Process a single event with validation and publishing
   */
  private def processEvent(event: CitizenEvent) = {
    for {
      validatedEvent <- validator.validate(event)
      metadata <- kafkaProducer.publishEvent(validatedEvent)
    } yield metadata
  }

  /**
   * Process multiple events with validation and batch publishing
   */
  private def processBatchEvents(events: Seq[CitizenEvent]) = {
    for {
      validatedEvents <- validator.validateBatch(events)
      results <- kafkaProducer.publishEventsBatch(validatedEvents)
    } yield results
  }
}