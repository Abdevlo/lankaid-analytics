#!/bin/bash

# Test script to submit sample citizen events to the ingestion API

set -e

API_URL=${API_URL:-http://localhost:8080}

echo "Testing LANKA-ID Event Submission API..."

# Test 1: Health check
echo "1. Testing health check..."
curl -s "$API_URL/health" | jq .
echo -e "\n"

# Test 2: Submit passport renewal event
echo "2. Submitting passport renewal event..."
curl -X POST "$API_URL/api/v1/events/submit" \
     -H "Content-Type: application/json" \
     -d '{
       "nic": "199812345678",
       "service": "passport_renewal",
       "timestamp": '$(date +%s000)',
       "location": "Colombo",
       "device": "mobile",
       "metadata": {
         "passport_type": "ordinary",
         "application_id": "PP2025001234"
       }
     }' | jq .
echo -e "\n"

# Test 3: Submit NIC update event  
echo "3. Submitting NIC update event..."
curl -X POST "$API_URL/api/v1/events/submit" \
     -H "Content-Type: application/json" \
     -d '{
       "nic": "200156789012",
       "service": "nic_update",
       "timestamp": '$(date +%s000)',
       "location": "Kandy",
       "device": "desktop",
       "metadata": {
         "update_type": "address_change",
         "reference_number": "NIC2025005678"
       }
     }' | jq .
echo -e "\n"

# Test 4: Submit tax filing event
echo "4. Submitting tax filing event..."
curl -X POST "$API_URL/api/v1/events/submit" \
     -H "Content-Type: application/json" \
     -d '{
       "nic": "198745612398",
       "service": "tax_filing",
       "timestamp": '$(date +%s000)',
       "location": "Galle",
       "device": "tablet",
       "metadata": {
         "tax_year": "2024",
         "filing_type": "individual",
         "return_id": "TAX2025789123"
       }
     }' | jq .
echo -e "\n"

# Test 5: Submit batch of events
echo "5. Submitting batch of events..."
curl -X POST "$API_URL/api/v1/events/submit-batch" \
     -H "Content-Type: application/json" \
     -d '[
       {
         "nic": "199912345679",
         "service": "driving_license_renewal",
         "timestamp": '$(date +%s000)',
         "location": "Matara",
         "device": "mobile",
         "metadata": {
           "license_class": "B1",
           "renewal_id": "DL2025001111"
         }
       },
       {
         "nic": "200034567890",
         "service": "business_registration",
         "timestamp": '$(date +%s000)',
         "location": "Kurunegala",
         "device": "kiosk",
         "metadata": {
           "business_type": "sole_proprietorship",
           "registration_id": "BIZ2025002222"
         }
       }
     ]' | jq .
echo -e "\n"

# Test 6: Test invalid event (should fail validation)
echo "6. Testing invalid event (should fail)..."
curl -X POST "$API_URL/api/v1/events/submit" \
     -H "Content-Type: application/json" \
     -d '{
       "nic": "invalid-nic",
       "service": "unknown_service",
       "timestamp": 0,
       "location": "Unknown",
       "device": ""
     }' | jq .
echo -e "\n"

echo "Event submission tests completed!"
echo "Check Kafka topics to see published events:"
echo "  kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic citizen.events.raw.immigration --from-beginning"
echo "  kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic citizen.events.cleaned --from-beginning"