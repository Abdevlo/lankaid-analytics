package gov.lk.lankaid.config

import com.typesafe.config.{Config, ConfigFactory}
import scala.util.Try

case class KafkaConfig(
  bootstrapServers: String,
  groupId: String,
  autoOffsetReset: String = "latest",
  enableAutoCommit: Boolean = false
)

case class SparkConfig(
  appName: String,
  master: String,
  checkpointLocation: String
)

case class StorageConfig(
  bucketName: String,
  basePath: String,
  accessKey: Option[String] = None,
  secretKey: Option[String] = None,
  endpoint: Option[String] = None
)

case class SecurityConfig(
  saltKey: String,
  jwtSecret: String,
  encryptionKey: String
)

case class AppConfig(
  kafka: KafkaConfig,
  spark: SparkConfig,
  storage: StorageConfig,
  security: SecurityConfig
)

object AppConfig {
  def load(): AppConfig = {
    val config = ConfigFactory.load()
    
    AppConfig(
      kafka = loadKafkaConfig(config),
      spark = loadSparkConfig(config),
      storage = loadStorageConfig(config),
      security = loadSecurityConfig(config)
    )
  }
  
  private def loadKafkaConfig(config: Config): KafkaConfig = {
    val kafkaConfig = config.getConfig("kafka")
    KafkaConfig(
      bootstrapServers = kafkaConfig.getString("bootstrap-servers"),
      groupId = kafkaConfig.getString("group-id"),
      autoOffsetReset = Try(kafkaConfig.getString("auto-offset-reset")).getOrElse("latest"),
      enableAutoCommit = Try(kafkaConfig.getBoolean("enable-auto-commit")).getOrElse(false)
    )
  }
  
  private def loadSparkConfig(config: Config): SparkConfig = {
    val sparkConfig = config.getConfig("spark")
    SparkConfig(
      appName = sparkConfig.getString("app-name"),
      master = sparkConfig.getString("master"),
      checkpointLocation = sparkConfig.getString("checkpoint-location")
    )
  }
  
  private def loadStorageConfig(config: Config): StorageConfig = {
    val storageConfig = config.getConfig("storage")
    StorageConfig(
      bucketName = storageConfig.getString("bucket-name"),
      basePath = storageConfig.getString("base-path"),
      accessKey = Try(Some(storageConfig.getString("access-key"))).getOrElse(None),
      secretKey = Try(Some(storageConfig.getString("secret-key"))).getOrElse(None),
      endpoint = Try(Some(storageConfig.getString("endpoint"))).getOrElse(None)
    )
  }
  
  private def loadSecurityConfig(config: Config): SecurityConfig = {
    val securityConfig = config.getConfig("security")
    SecurityConfig(
      saltKey = securityConfig.getString("salt-key"),
      jwtSecret = securityConfig.getString("jwt-secret"),
      encryptionKey = securityConfig.getString("encryption-key")
    )
  }
}