# Retail Merchandising System

> A production-grade, event-driven merchandising platform designed to serve **15,000 stores**
> with **5–10 million transactions/day**, ensuring the right products are available in each store,
> minimising stockouts, powering promotions, and integrating in real time with POS and supply
> chain systems.

---

## Key Requirements

| Dimension | Requirement |
|---|---|
| Scale | 15,000 stores · 5–10M transactions/day |
| Latency | < 2s dashboard reads (P95) |
| Availability | 99.9% (≤ 8.76 hrs downtime/year) |
| Delivery | Event-driven; inventory updates < 5s end-to-end |
| Deployment | AWS (hybrid cloud, EKS + managed services) |

---

## System Capabilities

- **Store-level assortment** — products assigned per store cluster via rule engine
- **Real-time inventory visibility** — WebSocket feeds from CQRS inventory service
- **Auto-replenishment** — demand-forecast-driven reorder with vendor PO saga
- **Pricing & promotions engine** — time-bound, store-specific, blue-green rollout
- **Vendor integration** — EDI 850/855/856/810 + REST API with circuit breaker
- **Demand forecasting** — Prophet + gradient boosting (nightly batch + incremental)
- **Analytics platform** — CDC pipeline to Snowflake; KPI dashboards < 2s

---

## Architecture Documentation

All architecture documents are in [`docs/architecture/`](./docs/architecture/).

| Document | Contents |
|---|---|
| [Solution Architecture](./docs/architecture/SOLUTION_ARCHITECTURE.md) | C4 Context, Container map, AWS infrastructure, Multi-region DR |
| [Application Architecture](./docs/architecture/APPLICATION_ARCHITECTURE.md) | Service interactions, CQRS pattern, component diagrams per service |
| [Data Architecture](./docs/architecture/DATA_ARCHITECTURE.md) | OLTP ER schema, Redis cache strategy, CDC pipeline, Snowflake OLAP |
| [Event Architecture](./docs/architecture/EVENT_ARCHITECTURE.md) | Kafka topology, event flows, Replenishment Saga, DLQ handling, offline mode |

---

## Technology Stack

| Layer | Technology |
|---|---|
| Container Orchestration | AWS EKS (Kubernetes, Graviton3 nodes) |
| Event Streaming | Amazon MSK (Apache Kafka 3.5, 120 partitions) |
| OLTP Database | Amazon Aurora PostgreSQL 15 (Multi-AZ, partitioned by `store_id`) |
| Cache | Amazon ElastiCache Redis 7 (Cluster mode, 3 shards) |
| OLAP / Analytics | Snowflake (multi-cluster warehouse, dbt models) |
| CDC Pipeline | Debezium → Kafka → Kafka Connect Snowflake Sink |
| Object Storage | Amazon S3 (forecast models, EDI files, planograms) |
| API Gateway | Kong (rate limiting, JWT auth, routing) |
| Observability | OpenTelemetry → Prometheus + Grafana + Grafana Tempo |
| Secrets | AWS Secrets Manager |

---

## High-Level Event Flow

```
POS Terminal (15K stores)
      │  HTTPS POST /sale
      ▼
API Gateway → POS Ingest Service
      │  SaleEvent → Kafka [sale-events, 120 partitions, key=store_id]
      ├──────────────────────────────────────┐
      ▼                                      ▼
Inventory Service (CQRS)            Analytics Platform
  │ Deducts stock (idempotent)         │ CDC → Snowflake
  │ Updates Redis cache                └──────────────────
  │ Publishes InventoryUpdated
      │
      ▼  Kafka [inventory-updated]
Replenishment Service
  │ Checks qty < reorder_point
  │ Calculates EOQ + forecast
  │ Runs Replenishment Saga:
  │   ① Reserve inventory slot
  │   ② Create Purchase Order
  │   ③ Send PO to Vendor (EDI/REST)
  │   ④ Mark PO Sent
      │
      ▼
Vendor Integration Service
  │ Circuit breaker + retry
  │ EDI 850 → Vendor ERP
  └─ EDI 855 ACK → Kafka [vendor-ack]
```

---

## Repository Structure

```
retail-merchandising-system/
├── README.md
└── docs/
    └── architecture/
        ├── README.md                        # Navigation index & colour legend
        ├── SOLUTION_ARCHITECTURE.md         # C4 diagrams + AWS infra
        ├── APPLICATION_ARCHITECTURE.md      # Service & component diagrams
        ├── DATA_ARCHITECTURE.md             # Schemas, CDC, OLAP
        └── EVENT_ARCHITECTURE.md            # Kafka, sequences, saga, DLQ
```

> **Note:** Service implementation code (Go, Java, Python microservices) will be added
> in subsequent phases following the architecture defined in `docs/architecture/`.

---

## SRE Targets

| Metric | Target | Alert Threshold |
|---|---|---|
| Kafka consumer lag (`sale-events`) | < 1,000 messages | > 5,000 messages |
| Inventory mismatch % | < 0.1% | > 0.5% |
| PO failure rate (DLQ depth) | < 1% | > 5% |
| Dashboard read latency P95 | < 500ms | > 2,000ms |
| Stockout rate | < 2% of active SKUs | > 5% |
| Vendor fill rate | > 95% | < 90% |

---

## Licence

MIT
