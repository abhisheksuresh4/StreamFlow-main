# Real-Time Data Streaming Platform

A high-performance, production-grade data streaming platform built in Go that demonstrates advanced concurrency patterns and distributed systems design.

## Features

- **High-Throughput Event Ingestion**: HTTP API accepting 10,000+ events/second
- **Concurrent Stream Processing**: Worker pools with configurable concurrency
- **Real-Time Delivery**: WebSocket-based consumer connections
- **Backpressure Management**: Multiple strategies for handling system overload
- **Metrics & Observability**: Prometheus-compatible metrics endpoint
- **Graceful Shutdown**: Clean resource cleanup and zero data loss

## Architecture
```
HTTP Ingestion → Stream Broker → Worker Pools → Consumer Delivery
       ↓              ↓               ↓              ↓
   Validation     Routing      Processing      WebSocket
```

## Quick Start

### Prerequisites

- Go 1.21 or higher
- Make (optional, for using Makefile)

### Installation
```bash
# Clone repository
git clone https://github.com/yourusername/streaming-platform
cd streaming-platform

# Install dependencies
go mod download

# Build
make build

# Run
make run
```

### Configuration

Edit `configs/config.yaml` to customize:
```yaml
server:
  port: 8080
broker:
  buffer_size: 1000
workers:
  pool_size: 10
```

## Usage

### Send an Event
```bash
curl -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -d '{
    "type": "user.signup",
    "stream_id": "users",
    "payload": {
      "user_id": "123",
      "email": "user@example.com"
    }
  }'
```

### Check Health
```bash
curl http://localhost:8080/health
```

## 🧪 Testing
```bash
# Run all tests
make test

# Run with race detector
make test-race

# Generate coverage report
make test-coverage
```

## 📊 Project Status

- [x] Phase 1: Foundation & Project Setup
- [x] Phase 2: Event Ingestion Module
- [x] Phase 3: Stream Broker
- [x] Phase 4: Concurrent Processing
- [x] Phase 5: Consumer Delivery
- [x] Phase 6: Metrics & Observability
- [x] Phase 7: Backpressure & Stability
- [x] Phase 8: Innovation Feature
- [x] Phase 9: Graceful Shutdown
- [ ] Phase 10: Testing & Documentation

## 🤝 Contributing

Contributions welcome! Please open an issue or submit a pull request.

## 📄 License

MIT License - see LICENSE file for details

## 👤 Authors

Anirudh G - [@anirudh-gonnuri](https://github.com/anirudh-gonnuri)
Abhishek Suresh - [@abhisheksuresh4](https://github.com/abhisheksuresh4)

---

**Built using Go**
