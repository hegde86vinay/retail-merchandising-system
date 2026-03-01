# Merchandising Platform — Architecture Documentation

> Event-driven, cloud-native retail merchandising system serving **15K stores**
> with **5–10M transactions/day**, <2s dashboard latency, and 99.9% availability.

---

## Document Index

| Document | Description |
|---|---|
| [SOLUTION_ARCHITECTURE.md](./SOLUTION_ARCHITECTURE.md) | System context, service container map, and AWS infrastructure layout |
| [APPLICATION_ARCHITECTURE.md](./APPLICATION_ARCHITECTURE.md) | Service interactions, CQRS patterns, and per-service component diagrams |
| [DATA_ARCHITECTURE.md](./DATA_ARCHITECTURE.md) | OLTP schema, caching strategy, CDC pipeline, and OLAP star schema |
| [EVENT_ARCHITECTURE.md](./EVENT_ARCHITECTURE.md) | Kafka topology, full event flows, replenishment saga, and DLQ handling |

---

## Visual Colour Legend

All diagrams share a consistent colour scheme:

| Colour | Meaning |
|---|---|
| ![Blue](https://via.placeholder.com/12/1e40af/1e40af) **Deep Blue** `#1e40af` | Core microservices |
| ![Green](https://via.placeholder.com/12/059669/059669) **Emerald** `#059669` | Data stores (OLTP, Cache, OLAP) |
| ![Amber](https://via.placeholder.com/12/d97706/d97706) **Amber** `#d97706` | Event streaming (Kafka topics) |
| ![Violet](https://via.placeholder.com/12/7c3aed/7c3aed) **Violet** `#7c3aed` | Analytics platform |
| ![Red](https://via.placeholder.com/12/dc2626/dc2626) **Red** `#dc2626` | External systems (POS, Vendors, BI) |
| ![Cyan](https://via.placeholder.com/12/0891b2/0891b2) **Cyan** `#0891b2` | Cloud infrastructure / AWS services |

---

## System at a Glance

```
POS Terminals (15K stores)
        │  SaleEvent
        ▼
  POS Ingest Service
        │  Kafka: sale-events
        ▼
  ┌─────┴──────┐
  │            │
Inventory   Analytics
Service     Platform
  │            │
  │  Kafka:    │  CDC → Snowflake
  │  inventory-updated
  ▼
Replenishment Service
  │  Saga: Reserve → PO → Vendor
  ▼
Vendor Integration Service
  │  EDI 850 / REST
  ▼
Vendor ERP
```

---

## Key Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Messaging | Apache Kafka (MSK) | At-least-once delivery, replay, store-level partitioning |
| OLTP | Aurora PostgreSQL | ACID, partitioned by `store_id`, familiar tooling |
| Caching | Redis Cluster (ElastiCache) | Sub-millisecond reads for hot inventory + pricing |
| OLAP | Snowflake | Elastic compute, near real-time via CDC, SQL-native BI |
| Deployment | AWS EKS (Graviton3) | Container isolation, cost-efficient ARM compute |
| Saga pattern | Choreography-based | Loose coupling; each service owns its compensation |
| Exactly-once | Idempotent consumer + dedupe key | Simpler than distributed transactions; proven at scale |

---

## Non-Functional Targets

| Metric | Target |
|---|---|
| Stores | 15,000 |
| Transactions/day | 5–10 million |
| Dashboard latency (P95) | < 2 seconds |
| Availability | 99.9% (≤8.76 hrs downtime/year) |
| Inventory update lag | < 5 seconds end-to-end |
| PO generation lag | < 60 seconds after stockout threshold |
