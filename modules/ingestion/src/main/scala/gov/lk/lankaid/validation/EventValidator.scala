package gov.lk.lankaid.validation

import com.typesafe.scalalogging.LazyLogging
import gov.lk.lankaid.models.CitizenEvent

import scala.concurrent.{ExecutionContext, Future}
import scala.util.matching.Regex

/**
 * Validates citizen events before Kafka publishing
 * Ensures data quality and prevents processing of invalid events
 */
class EventValidator(implicit ec: ExecutionContext) extends LazyLogging {

  // Sri Lankan NIC format: YYMMDDXXXV (10 digits) or YYYYMMDDXXXV (12 digits)
  private val nicPattern: Regex = """^(\d{10}|\d{12})$""".r
  
  // Known government services
  private val validServices = Set(
    "passport_renewal", "passport_application",
    "nic_update", "nic_replacement", "nic_first_time",
    "driving_license_renewal", "driving_license_application",
    "tax_filing", "tax_payment", "tax_inquiry",
    "business_registration", "business_renewal",
    "marriage_certificate", "birth_certificate", "death_certificate",
    "police_clearance", "character_certificate",
    "land_registration", "land_transfer",
    "visa_application", "visa_extension"
  )
  
  // Sri Lankan districts for location validation
  private val validDistricts = Set(
    "colombo", "gampaha", "kalutara", "kandy", "matale", "nuwara eliya",
    "galle", "matara", "hambantota", "jaffna", "kilinochchi", "mannar",
    "mullaitivu", "vavuniya", "anuradhapura", "polonnaruwa", "kurunegala",
    "puttalam", "ratnapura", "kegalle", "badulla", "monaragala",
    "batticaloa", "ampara", "trincomalee"
  )

  /**
   * Validate a single citizen event
   * @param event The event to validate
   * @return Future with validated event or validation failure
   */
  def validate(event: CitizenEvent): Future[CitizenEvent] = {
    logger.debug(s"Validating event for service=${event.service}")
    
    val validationErrors = validateEventFields(event)
    
    if (validationErrors.isEmpty) {
      logger.debug(s"Event validation passed for service=${event.service}")
      Future.successful(event)
    } else {
      val errorMessage = s"Event validation failed: ${validationErrors.mkString(", ")}"
      logger.warn(errorMessage)
      Future.failed(new ValidationException(errorMessage, validationErrors))
    }
  }

  /**
   * Validate a batch of events
   * @param events Sequence of events to validate
   * @return Future with validated events or validation failures
   */
  def validateBatch(events: Seq[CitizenEvent]): Future[Seq[CitizenEvent]] = {
    logger.info(s"Validating batch of ${events.size} events")
    
    val validationResults = events.zipWithIndex.map { case (event, index) =>
      val errors = validateEventFields(event)
      if (errors.isEmpty) {
        Right(event)
      } else {
        Left(s"Event $index: ${errors.mkString(", ")}")
      }
    }
    
    val failures = validationResults.collect { case Left(error) => error }
    
    if (failures.isEmpty) {
      val validEvents = validationResults.collect { case Right(event) => event }
      logger.info(s"Batch validation passed: ${validEvents.size} events")
      Future.successful(validEvents)
    } else {
      val errorMessage = s"Batch validation failed: ${failures.mkString("; ")}"
      logger.warn(errorMessage)
      Future.failed(new ValidationException(errorMessage, failures.toList))
    }
  }

  /**
   * Perform field-level validation on an event
   * @param event The event to validate
   * @return List of validation error messages
   */
  private def validateEventFields(event: CitizenEvent): List[String] = {
    val errors = scala.collection.mutable.ListBuffer[String]()

    // NIC validation
    if (!isValidNIC(event.nic)) {
      errors += s"Invalid NIC format: ${event.nic}"
    }

    // Service validation
    if (!validServices.contains(event.service)) {
      errors += s"Unknown service: ${event.service}"
    }

    // Timestamp validation (should be within reasonable range)
    val currentTime = System.currentTimeMillis()
    val oneYearAgo = currentTime - (365L * 24 * 60 * 60 * 1000)
    val oneHourFuture = currentTime + (60 * 60 * 1000)
    
    if (event.timestamp < oneYearAgo || event.timestamp > oneHourFuture) {
      errors += s"Invalid timestamp: ${event.timestamp} (outside acceptable range)"
    }

    // Location validation
    if (!isValidLocation(event.location)) {
      errors += s"Invalid or unknown location: ${event.location}"
    }

    // Device validation
    if (event.device.trim.isEmpty) {
      errors += "Device information is required"
    }

    // Check for required metadata based on service type
    validateServiceSpecificFields(event) match {
      case Some(error) => errors += error
      case None => // No service-specific validation errors
    }

    errors.toList
  }

  /**
   * Validate NIC format (10 or 12 digits)
   */
  private def isValidNIC(nic: String): Boolean = {
    nicPattern.matches(nic.trim)
  }

  /**
   * Validate location (should contain a known district)
   */
  private def isValidLocation(location: String): Boolean = {
    val locationLower = location.toLowerCase.trim
    validDistricts.exists(district => locationLower.contains(district))
  }

  /**
   * Perform service-specific validation
   */
  private def validateServiceSpecificFields(event: CitizenEvent): Option[String] = {
    event.service match {
      case s if s.contains("passport") =>
        // Passport services might require additional metadata
        if (!event.metadata.contains("passport_type")) {
          Some("Passport services require passport_type in metadata")
        } else None
        
      case s if s.contains("driving_license") =>
        // License services might require license class
        if (!event.metadata.contains("license_class")) {
          Some("Driving license services require license_class in metadata")
        } else None
        
      case s if s.contains("tax") =>
        // Tax services might require tax year
        if (!event.metadata.contains("tax_year")) {
          Some("Tax services require tax_year in metadata")
        } else None
        
      case _ => None // No specific validation for other services
    }
  }
}

/**
 * Custom exception for validation failures
 */
class ValidationException(message: String, val errors: List[String]) 
  extends RuntimeException(message)