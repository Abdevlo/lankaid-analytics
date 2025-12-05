package gov.lk.lankaid.models

import io.circe.{Decoder, Encoder}
import io.circe.generic.semiauto.{deriveDecoder, deriveEncoder}
import org.joda.time.DateTime

/**
 * Raw citizen event from government services
 */
case class CitizenEvent(
  nic: String,
  service: String,
  timestamp: Long,
  location: String,
  device: String,
  metadata: Map[String, String] = Map.empty
)

object CitizenEvent {
  implicit val citizenEventDecoder: Decoder[CitizenEvent] = deriveDecoder[CitizenEvent]
  implicit val citizenEventEncoder: Encoder[CitizenEvent] = deriveEncoder[CitizenEvent]
}

/**
 * Cleaned and anonymized event for processing
 */
case class CleanedEvent(
  userHash: String,
  service: String,
  district: String,
  eventTime: String,
  source: String,
  deviceType: String,
  sessionId: Option[String] = None
)

object CleanedEvent {
  implicit val cleanedEventDecoder: Decoder[CleanedEvent] = deriveDecoder[CleanedEvent]
  implicit val cleanedEventEncoder: Encoder[CleanedEvent] = deriveEncoder[CleanedEvent]
}

/**
 * Fraud detection alert
 */
case class FraudAlert(
  userHash: String,
  alertType: String,
  severity: Int,
  description: String,
  timestamp: DateTime,
  metadata: Map[String, String] = Map.empty
)

object FraudAlert {
  implicit val fraudAlertDecoder: Decoder[FraudAlert] = deriveDecoder[FraudAlert]
  implicit val fraudAlertEncoder: Encoder[FraudAlert] = deriveEncoder[FraudAlert]
}

/**
 * Service usage metrics
 */
case class UsageMetrics(
  service: String,
  district: String,
  date: String,
  totalRequests: Long,
  uniqueUsers: Long,
  averageResponseTime: Double,
  errorRate: Double
)

object UsageMetrics {
  implicit val usageMetricsDecoder: Decoder[UsageMetrics] = deriveDecoder[UsageMetrics]
  implicit val usageMetricsEncoder: Encoder[UsageMetrics] = deriveEncoder[UsageMetrics]
}