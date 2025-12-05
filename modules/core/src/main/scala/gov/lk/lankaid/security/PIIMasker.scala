package gov.lk.lankaid.security

import java.security.MessageDigest
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.spec.SecretKeySpec
import scala.util.{Try, Success, Failure}
import com.typesafe.scalalogging.LazyLogging

/**
 * Utilities for masking personally identifiable information (PII)
 * according to Sri Lankan government data protection requirements
 */
object PIIMasker extends LazyLogging {
  
  private val HASH_ALGORITHM = "SHA-256"
  private val ENCRYPTION_ALGORITHM = "AES"
  
  /**
   * Hash National Identity Card (NIC) number irreversibly
   * @param nic The NIC number to hash
   * @param saltKey Secret salt for hashing
   * @return SHA-256 hash of NIC + salt
   */
  def hashNIC(nic: String, saltKey: String): String = {
    try {
      val digest = MessageDigest.getInstance(HASH_ALGORITHM)
      val saltedNIC = s"${nic.trim}$saltKey"
      val hashBytes = digest.digest(saltedNIC.getBytes("UTF-8"))
      hashBytes.map("%02x".format(_)).mkString
    } catch {
      case e: Exception =>
        logger.error(s"Failed to hash NIC: ${e.getMessage}")
        throw new RuntimeException("NIC hashing failed", e)
    }
  }
  
  /**
   * Convert precise location to district level only
   * @param location Full location string
   * @return District name only
   */
  def maskLocation(location: String): String = {
    val locationMap = Map(
      "colombo" -> "Colombo",
      "kandy" -> "Kandy", 
      "galle" -> "Galle",
      "jaffna" -> "Jaffna",
      "kurunegala" -> "Kurunegala",
      "anuradhapura" -> "Anuradhapura",
      "ratnapura" -> "Ratnapura",
      "batticaloa" -> "Batticaloa",
      "badulla" -> "Badulla",
      "kalutara" -> "Kalutara",
      "gampaha" -> "Gampaha",
      "matara" -> "Matara",
      "hambantota" -> "Hambantota",
      "polonnaruwa" -> "Polonnaruwa",
      "matale" -> "Matale",
      "kegalle" -> "Kegalle",
      "nuwara eliya" -> "Nuwara Eliya",
      "trincomalee" -> "Trincomalee",
      "mannar" -> "Mannar",
      "vavuniya" -> "Vavuniya",
      "mullaitivu" -> "Mullaitivu",
      "kilinochchi" -> "Kilinochchi",
      "puttalam" -> "Puttalam",
      "monaragala" -> "Monaragala",
      "ampara" -> "Ampara"
    )
    
    val normalizedLocation = location.toLowerCase.trim
    
    // Find district by checking if location contains district name
    locationMap.find { case (key, _) => normalizedLocation.contains(key) }
      .map(_._2)
      .getOrElse("Unknown")
  }
  
  /**
   * Classify device type from user agent or device string
   * @param device Raw device information
   * @return Classified device type (mobile, desktop, tablet, kiosk)
   */
  def classifyDevice(device: String): String = {
    val deviceLower = device.toLowerCase
    
    if (deviceLower.contains("mobile") || deviceLower.contains("android") || deviceLower.contains("iphone")) {
      "mobile"
    } else if (deviceLower.contains("tablet") || deviceLower.contains("ipad")) {
      "tablet"  
    } else if (deviceLower.contains("kiosk") || deviceLower.contains("government")) {
      "kiosk"
    } else {
      "desktop"
    }
  }
  
  /**
   * Encrypt sensitive metadata that needs to be reversible
   * @param data Data to encrypt
   * @param encryptionKey Secret key for encryption
   * @return Base64 encoded encrypted data
   */
  def encryptData(data: String, encryptionKey: String): Try[String] = {
    Try {
      val cipher = Cipher.getInstance(ENCRYPTION_ALGORITHM)
      val secretKey = new SecretKeySpec(encryptionKey.getBytes("UTF-8").take(16), ENCRYPTION_ALGORITHM)
      cipher.init(Cipher.ENCRYPT_MODE, secretKey)
      val encrypted = cipher.doFinal(data.getBytes("UTF-8"))
      Base64.getEncoder.encodeToString(encrypted)
    }
  }
  
  /**
   * Decrypt previously encrypted data
   * @param encryptedData Base64 encoded encrypted data
   * @param encryptionKey Secret key for decryption
   * @return Decrypted original data
   */
  def decryptData(encryptedData: String, encryptionKey: String): Try[String] = {
    Try {
      val cipher = Cipher.getInstance(ENCRYPTION_ALGORITHM)
      val secretKey = new SecretKeySpec(encryptionKey.getBytes("UTF-8").take(16), ENCRYPTION_ALGORITHM)
      cipher.init(Cipher.DECRYPT_MODE, secretKey)
      val decoded = Base64.getDecoder.decode(encryptedData)
      val decrypted = cipher.doFinal(decoded)
      new String(decrypted, "UTF-8")
    }
  }
  
  /**
   * Generate session ID for tracking user journey without PII
   * @param userHash Hashed user identifier
   * @param timestamp Event timestamp
   * @return Session ID for analytics
   */
  def generateSessionId(userHash: String, timestamp: Long): String = {
    // Create session ID that expires every 30 minutes
    val sessionWindow = timestamp / (30 * 60 * 1000) // 30 minutes in milliseconds
    hashNIC(s"$userHash$sessionWindow", "session")
  }
}