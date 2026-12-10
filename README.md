# MarketFlow

Real-time market data platform written in Go, designed to ingest, process, store and distribute cryptocurrency market data from multiple exchanges.

![Go](https://img.shields.io/badge/Go-00ADD8?logo=go&logoColor=white) ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?logo=postgresql&logoColor=white) ![Redis](https://img.shields.io/badge/Redis-DC382D?logo=redis&logoColor=white) ![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)

## Overview

MarketFlow is an independent backend engineering project built around a production-oriented market data platform scenario. Its goal is to provide reliable, low-latency access to market prices while handling concurrent data streams, persistence and real-time delivery.

The project emphasizes Clean Architecture, concurrency, observability, automated testing and measurable performance.

## Features

- Exchange adapter architecture and TCP-based exchange simulators.
- Concurrent market data ingestion using goroutines and channels.
- Market data validation, normalization and deduplication.
- Thread-safe in-memory storage for latest market prices.
- PostgreSQL persistence and Redis caching.
- REST API for market price retrieval.
- Arbitrage detection and price alerts.
- WebSocket infrastructure for real-time delivery (in development).
- Unit, integration, race and load testing.

## Architecture

```mermaid
flowchart LR
    A[Exchange adapters / simulators] --> B[Exchange manager]
    B --> C[Market data processor]
    C --> D[In-memory store]
    C --> E[Persistence layer]
    E --> F[(PostgreSQL)]
    C --> G[(Redis cache)]
    D --> H[REST API]
    C -. Real-time delivery .-> I[WebSocket layer]
    C --> J[Arbitrage and alerts]
```

*Conceptual architecture; the WebSocket delivery pipeline is under development.*

The domain and processing logic are separated from infrastructure concerns. Dependencies are wired at the application level, allowing exchange adapters and storage components to evolve independently.

## Technology stack

| Area | Technologies |
| --- | --- |
| Language | Go |
| Networking | TCP, HTTP, REST, WebSocket |
| Concurrency | Goroutines, channels, sync.RWMutex, context |
| Storage | PostgreSQL, Redis, in-memory store |
| Infrastructure | Docker, Docker Compose |
| Observability stack | Prometheus, Grafana, structured logging (slog) |
| Quality | Go testing, race detector, go vet, gofumpt |
| CI | GitHub Actions |

## Getting started

### Prerequisites

- Go (check `go.mod` for the required version)
- Docker and Docker Compose
- Git

### Clone and prepare

```bash
git clone https://github.com/autalipovdaryn/marketflow.git
cd marketflow
go mod download
```

### Local infrastructure

Use the repository's Docker Compose configuration to start the required local services:

```bash
docker compose up -d
```

Check the repository configuration for required environment variables, service addresses and simulator images before starting the application. Simulator images may need to be loaded locally.

### Build

```bash
go build ./...
```

Use the application entry point and configuration provided in the repository to launch MarketFlow.

## Exchange simulators

Test Mode allows development and testing without relying on external exchange connectivity.

| Simulator | TCP port |
| --- | ---: |
| exchange1 | 40101 |
| exchange2 | 40102 |
| exchange3 | 40103 |

Example supported symbols: `BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `DOGEUSDT`, `TONUSDT`.

Live exchange integration is part of the platform's broader roadmap; this README does not claim verified live exchange coverage.

## REST API

Example market price lookup:

```http
GET /api/v1/prices/exchange1/BTCUSDT
```

This endpoint represents retrieval of the latest price for a specific exchange and trading pair. Refer to the current HTTP handlers for the complete API contract.

## Testing

```bash
go test ./...
go test -race ./...
go vet ./...
go build ./...
```

## Performance

Recorded development load-test baseline (Epic 24):

| Target update rate | Achieved share of target |
| ---: | ---: |
| 20,000 updates/s | ~99.8% |
| 50,000 updates/s | ~99.3% |
| 70,000 updates/s | ~97.8% |

Observed processor p99 latency: approximately **28–31 µs**. Persistence p99 latency: approximately **11–26 ms**.

These are historical development benchmark results, not production SLAs. Results depend on hardware, configuration and workload. See the project's load-test implementation for reproducibility.

## Development status

MarketFlow is actively evolving toward a production-oriented architecture.

- [x] Market data ingestion and processing foundation
- [x] In-memory market data storage
- [x] Arbitrage detector (Epic 16)
- [x] Price alerts (Epic 17)
- [x] Initial load-test baseline (Epic 24)
- [ ] Complete WebSocket real-time delivery (Epic 23)
- [ ] Further reliability, integration and deployment validation

The WebSocket Hub, connection handler and client read pump have been implemented and tested in the last recorded development milestone. The remaining delivery pipeline is not presented as complete.

## Author

**Daryn Autalipov** — Go Backend Developer

GitHub: [autalipovdaryn](https://github.com/autalipovdaryn)
