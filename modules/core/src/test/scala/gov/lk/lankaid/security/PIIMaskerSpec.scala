package gov.lk.lankaid.security

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class PIIMaskerSpec extends AnyFunSuite with Matchers {
  
  private val testSaltKey = "test-salt-key-2025"
  private val testEncryptionKey = "test-key-16-char" // 16 chars for AES
  
  test("should hash NIC correctly") {
    val nic = "199812345678"
    val hash = PIIMasker.hashNIC(nic, testSaltKey)
    
    hash should have length 64 // SHA-256 produces 64-char hex string
    hash should not contain nic
    hash should be (PIIMasker.hashNIC(nic, testSaltKey)) // Should be deterministic
  }
  
  test("should produce different hashes for different NICs") {
    val nic1 = "199812345678"
    val nic2 = "199912345679"
    
    val hash1 = PIIMasker.hashNIC(nic1, testSaltKey)
    val hash2 = PIIMasker.hashNIC(nic2, testSaltKey)
    
    hash1 should not equal hash2
  }
  
  test("should mask location to district level") {
    PIIMasker.maskLocation("Colombo 07") shouldBe "Colombo"
    PIIMasker.maskLocation("Kandy Road, Matale") shouldBe "Matale"
    PIIMasker.maskLocation("Galle Face, Colombo") shouldBe "Colombo"
    PIIMasker.maskLocation("Unknown Location") shouldBe "Unknown"
  }
  
  test("should classify device types correctly") {
    PIIMasker.classifyDevice("Mozilla/5.0 (iPhone; CPU iPhone OS)") shouldBe "mobile"
    PIIMasker.classifyDevice("Android Mobile Browser") shouldBe "mobile"
    PIIMasker.classifyDevice("iPad Safari") shouldBe "tablet"
    PIIMasker.classifyDevice("Government Kiosk Terminal") shouldBe "kiosk"
    PIIMasker.classifyDevice("Windows Chrome Desktop") shouldBe "desktop"
  }
  
  test("should encrypt and decrypt data successfully") {
    val originalData = "sensitive-citizen-data"
    
    val encrypted = PIIMasker.encryptData(originalData, testEncryptionKey)
    encrypted.isSuccess shouldBe true
    
    val decrypted = PIIMasker.decryptData(encrypted.get, testEncryptionKey)
    decrypted.isSuccess shouldBe true
    decrypted.get shouldBe originalData
  }
  
  test("should generate consistent session IDs within same time window") {
    val userHash = "user123hash"
    val timestamp1 = 1733400000000L // 2025-12-05 12:00:00
    val timestamp2 = 1733401200000L // 2025-12-05 12:20:00 (within 30min window)
    
    val sessionId1 = PIIMasker.generateSessionId(userHash, timestamp1)
    val sessionId2 = PIIMasker.generateSessionId(userHash, timestamp2)
    
    sessionId1 shouldBe sessionId2 // Same 30-minute window
  }
  
  test("should generate different session IDs across different time windows") {
    val userHash = "user123hash"
    val timestamp1 = 1733400000000L // 2025-12-05 12:00:00
    val timestamp2 = 1733402400000L // 2025-12-05 12:40:00 (different 30min window)
    
    val sessionId1 = PIIMasker.generateSessionId(userHash, timestamp1)
    val sessionId2 = PIIMasker.generateSessionId(userHash, timestamp2)
    
    sessionId1 should not equal sessionId2
  }
}