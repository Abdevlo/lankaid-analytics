# LANKA-ID Citizen Service Analytics System

A cloud-agnostic, real-time analytics platform for Sri Lankan government services built with Scala.

## Architecture

```
Citizen Services → Kafka → Spark Streaming → Delta Lake → Analytics/Dashboards
                     ↓
                Fraud Detection → Alerts
```

## Quick Start

### Prerequisites
- Java 11+
- SBT 1.9+
- Docker & Docker Compose

### 1. Start Infrastructure
```bash
cd docker
docker-compose up -d
```

This starts:
- Kafka (localhost:9092)
- MinIO (localhost:9000) 
- PostgreSQL (localhost:5432)
- Redis (localhost:6379)
- Kafka UI (localhost:8090)

### 2. Build Project
```bash
sbt compile
sbt test
```

### 3. Run Tests
```bash
sbt "project core" test
```

## Project Structure

```
lankaid-analytics/
├── modules/
│   ├── core/           # Data models, config, security
│   ├── ingestion/      # Kafka producers/consumers  
│   ├── streaming/      # Spark Streaming jobs
│   ├── storage/        # Delta Lake integration
│   └── api/            # REST API & dashboards
├── docker/             # Local development setup
└── scripts/            # Deployment scripts
```

## Development Workflow

### 1. Core Models (✅ Complete)
Data models and PII masking are implemented in `modules/core`.

### 2. Next Steps
1. **Event Ingestion**: Implement Kafka producers in `modules/ingestion`
2. **Stream Processing**: Build Spark jobs in `modules/streaming` 
3. **Storage Layer**: Set up Delta Lake in `modules/storage`
4. **API Layer**: Create REST endpoints in `modules/api`

## Configuration

Environment variables:
```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export STORAGE_BUCKET_NAME=lankaid-analytics
export SECURITY_SALT_KEY=your-salt-key
export JWT_SECRET=your-jwt-secret
```

## Testing

```bash
# Run all tests
sbt test

# Run specific module tests
sbt "project core" test
sbt "project ingestion" test
```

## Security Features

- ✅ NIC hashing with salt
- ✅ Location masking to district level
- ✅ Device classification
- ✅ AES encryption for reversible data
- ✅ Session ID generation for tracking

## Next Development Tasks

1. **Kafka Integration** (`modules/ingestion`)
   - Event producers for government services
   - Consumer for stream processing

2. **Spark Streaming** (`modules/streaming`)
   - Real-time data transformation
   - PII masking pipeline
   - Fraud detection

3. **Delta Lake Setup** (`modules/storage`) 
   - Bronze/Silver/Gold layers
   - Schema evolution
   - Time travel queries

4. **REST API** (`modules/api`)
   - Analytics endpoints
   - Real-time dashboards
   - Health checks

## Monitoring

- **Kafka UI**: http://localhost:8090
- **MinIO Console**: http://localhost:9001 (admin/minioadmin123)
- **Health Checks**: Built-in system monitoring

## Production Deployment

See `LANKAID-SCALA-ROADMAP.md` for complete deployment guide.