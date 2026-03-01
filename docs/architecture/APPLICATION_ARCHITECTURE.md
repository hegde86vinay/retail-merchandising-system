# Application Architecture

> Detailed service interactions, internal component patterns, and API routing
> for the Merchandising Platform.

---

## 1. Service Overview

### 1a. Service Groups & Ownership

The eight microservices grouped by domain responsibility.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#dbeafe'}}}%%
graph TD
    classDef ingestion fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px
    classDef core fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef supply fill:#065f46,color:#fff,stroke:#047857,stroke-width:2px
    classDef intelligence fill:#7c3aed,color:#fff,stroke:#6d28d9,stroke-width:2px
    classDef platform fill:#92400e,color:#fff,stroke:#b45309,stroke-width:2px

    subgraph ING ["📥  Ingestion"]
        INGEST["POS Ingest Service\ndedup · validate · publish"]
    end

    subgraph CORE ["🏬  Core Commerce"]
        INV["Inventory Service\nCQRS · event-sourced"]
        MERCH["Merchandising Service\nclustering · assortment"]
        PRICE["Pricing & Promotion\nrule engine · blue-green"]
    end

    subgraph SUPPLY ["🔁  Supply Chain"]
        REPLEN["Replenishment Service\nEOQ · Saga"]
        VENDOR["Vendor Integration\nEDI · REST · circuit breaker"]
    end

    subgraph INTEL ["🧠  Intelligence"]
        FORECAST["Forecasting Engine\nProphet · batch + streaming"]
    end

    subgraph ANALYTICS ["📊  Analytics"]
        ANLT["Analytics Platform\nKafka Connect · dbt"]
    end

    ING --> CORE
    CORE --> SUPPLY
    INTEL -.->|"demand signals"| SUPPLY
    CORE -.->|"sales data"| ANALYTICS

    class INGEST ingestion
    class INV,MERCH,PRICE core
    class REPLEN,VENDOR supply
    class FORECAST intelligence
    class ANLT analytics
```

---

### 1b. Event-Driven Communication

Which service publishes each Kafka topic and which services consume it.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#92400e', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#fef3c7'}}}%%
graph LR
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef topic fill:#92400e,color:#fff,stroke:#b45309,stroke-width:2px
    classDef analytics fill:#7c3aed,color:#fff,stroke:#6d28d9,stroke-width:2px

    INGEST["POS Ingest"]
    INV["Inventory Svc"]
    REPLEN["Replenishment Svc"]
    VENDOR["Vendor Integration"]

    T1[["sale-events\n120 partitions"]]
    T2[["inventory-updated\n120 partitions"]]
    T3[["po-events\n30 partitions"]]
    T4[["vendor-ack\n30 partitions"]]

    INV_C["Inventory Svc\n(consumer)"]
    ANL["Analytics Platform\n(consumer)"]
    FORE["Forecasting Engine\n(consumer)"]
    REPLEN_C["Replenishment Svc\n(consumer)"]

    INGEST -->|"publishes"| T1
    INV -->|"publishes"| T2
    REPLEN -->|"publishes"| T3
    VENDOR -->|"publishes"| T4

    T1 --> INV_C
    T1 --> ANL
    T2 --> FORE
    T2 --> REPLEN_C
    T4 --> REPLEN_C

    class INGEST,INV,REPLEN,VENDOR service
    class T1,T2,T3,T4 topic
    class INV_C,ANL,FORE,REPLEN_C analytics
```

---

### 1c. Synchronous Service Calls

REST and gRPC calls between services (non-Kafka paths).

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#dbeafe'}}}%%
graph LR
    classDef client fill:#7f1d1d,color:#fff,stroke:#b91c1c,stroke-width:2px
    classDef gateway fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef external fill:#7f1d1d,color:#fff,stroke:#b91c1c,stroke-width:2px

    POS["🖥️ POS"]
    ADMIN["📋 Admin UI"]
    GW["API Gateway"]

    INGEST["POS Ingest"]
    INV["Inventory Svc"]
    MERCH["Merchandising"]
    PRICE["Pricing"]
    REPLEN["Replenishment"]
    VENDOR["Vendor Integration"]
    VENDOR_ERP["🏭 Vendor ERP"]

    POS -->|"POST /v1/sale"| GW
    ADMIN -->|"REST admin APIs"| GW
    GW -->|"ingest"| INGEST
    GW -->|"read APIs"| INV
    GW -->|"assortment"| MERCH
    GW -->|"pricing"| PRICE
    GW -->|"PO mgmt"| REPLEN
    REPLEN -->|"gRPC · SendPO"| VENDOR
    VENDOR -->|"EDI 850 / REST"| VENDOR_ERP
    VENDOR_ERP -->|"EDI 855 ACK"| VENDOR

    class POS,ADMIN,VENDOR_ERP client
    class GW gateway
    class INGEST,INV,MERCH,PRICE,REPLEN,VENDOR service
```

---

## 2. API Gateway — Request Routing

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#374151', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph TD
    classDef client fill:#dc2626,color:#fff,stroke:#b91c1c
    classDef gw fill:#374151,color:#fff,stroke:#1f2937
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef auth fill:#059669,color:#fff,stroke:#047857

    CLIENT_POS["POS Terminal"]
    CLIENT_ADMIN["Admin / Manager UI"]
    CLIENT_STORE["Store Dashboard\nWebSocket Client"]
    CLIENT_BI["Internal BI\nServices"]

    GW["API Gateway\nKong\n— Rate Limiting\n— JWT Auth\n— TLS Termination\n— Request Logging"]

    AUTH["Auth Service\n(JWT validation)"]

    INV_SVC["Inventory Service\nGET /v1/inventory/...\nWS /v1/inventory/.../stream"]
    MERCH_SVC["Merchandising Service\nGET /v1/assortment/...\nPOST /v1/assortment/rules\nGET /v1/planogram/..."]
    PRICE_SVC["Pricing Service\nGET /v1/price/...\nPOST /v1/promotions\nGET /v1/promotions/.../active"]
    REPLEN_SVC["Replenishment Service\nGET /v1/purchase-orders\nPOST /v1/replenishment/trigger\nGET /v1/replenishment/forecast/..."]
    INGEST_SVC["POS Ingest Service\nPOST /v1/sale"]

    CLIENT_POS -->|"POST /v1/sale"| GW
    CLIENT_ADMIN -->|"GET/POST /v1/..."| GW
    CLIENT_STORE -->|"WS /v1/inventory/.../stream"| GW
    CLIENT_BI -->|"GET /v1/..."| GW

    GW -->|"Validate JWT"| AUTH
    AUTH -->|"Claims OK"| GW

    GW -->|"/v1/sale → "| INGEST_SVC
    GW -->|"/v1/inventory → "| INV_SVC
    GW -->|"/v1/assortment\n/v1/planogram → "| MERCH_SVC
    GW -->|"/v1/price\n/v1/promotions → "| PRICE_SVC
    GW -->|"/v1/purchase-orders\n/v1/replenishment → "| REPLEN_SVC

    class CLIENT_POS,CLIENT_ADMIN,CLIENT_STORE,CLIENT_BI client
    class GW gw
    class AUTH auth
    class INGEST_SVC,INV_SVC,MERCH_SVC,PRICE_SVC,REPLEN_SVC service
```

---

## 3. Inventory Service — CQRS & Event-Sourcing Pattern

The Inventory Service is the most critical write path. It uses Command/Query Responsibility Segregation (CQRS) with an event-sourced write side.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'lineColor': '#64748b', 'secondaryColor': '#dbeafe'}}}%%
graph TD
    classDef command fill:#dc2626,color:#fff,stroke:#b91c1c
    classDef query fill:#059669,color:#fff,stroke:#047857
    classDef event fill:#d97706,color:#fff,stroke:#b45309
    classDef store fill:#059669,color:#fff,stroke:#047857
    classDef internal fill:#1e40af,color:#fff,stroke:#1e3a8a

    subgraph EXTERNAL_IN ["Inbound"]
        KAFKA_IN["Kafka: sale-events\n(partitioned by store_id)"]
        REST_ADJUST["REST POST /v1/inventory/adjust\n(Manual adjustment)"]
    end

    subgraph COMMAND_SIDE ["✍️  Command Side (Write Path)"]
        CMD_HANDLER["Command Handler\nDeduplicates by event_id\nApplies business rules"]
        IDEMPOTENCY["Idempotency Check\nSELECT WHERE last_event_id = ?"]
        WRITE_DB["Aurora PostgreSQL\n(Primary)\nInventory table\nPartitioned HASH(store_id)"]
        EVENT_PUB["Event Publisher\nKafka Transactional\nInventoryUpdated"]
    end

    subgraph QUERY_SIDE ["🔍  Query Side (Read Path)"]
        READ_CACHE["Redis Cache\ninv:{store_id}:{sku_id}\nTTL: 5 seconds"]
        READ_REPLICA["Aurora Read Replica\n(Fallback on cache miss)"]
        WS_STREAM["WebSocket Handler\n/v1/inventory/{store_id}/stream\nPush on InventoryUpdated"]
        REST_READ["REST Handler\nGET /v1/inventory/{store_id}/{sku_id}"]
    end

    subgraph OUTBOUND ["Outbound"]
        KAFKA_OUT["Kafka: inventory-updated\n→ Replenishment Service\n→ Forecasting Engine"]
        DASHBOARD["Store Dashboard\nReal-time stock view"]
    end

    %% Command flow
    KAFKA_IN -->|"SaleEvent{event_id, store_id, sku_id, qty}"| CMD_HANDLER
    REST_ADJUST --> CMD_HANDLER
    CMD_HANDLER --> IDEMPOTENCY
    IDEMPOTENCY -->|"New event"| WRITE_DB
    IDEMPOTENCY -->|"Duplicate → skip"| EVENT_PUB
    WRITE_DB -->|"Update success"| EVENT_PUB
    WRITE_DB -->|"Invalidate cache"| READ_CACHE
    EVENT_PUB --> KAFKA_OUT

    %% Query flow
    REST_READ -->|"Cache hit (< 5ms)"| READ_CACHE
    READ_CACHE -->|"Cache miss → fallback"| READ_REPLICA
    WS_STREAM -->|"Subscribes to"| KAFKA_OUT
    KAFKA_OUT --> WS_STREAM
    WS_STREAM --> DASHBOARD

    class CMD_HANDLER,IDEMPOTENCY,EVENT_PUB internal
    class WRITE_DB,READ_CACHE,READ_REPLICA store
    class KAFKA_IN,KAFKA_OUT event
    class REST_ADJUST,REST_READ query
    class DASHBOARD query
```

---

## 4. Pricing & Promotion Engine — Rule Priority Stack

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph TD
    classDef input fill:#dc2626,color:#fff,stroke:#b91c1c
    classDef rule fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef cache fill:#059669,color:#fff,stroke:#047857
    classDef output fill:#d97706,color:#fff,stroke:#b45309
    classDef decision fill:#7c3aed,color:#fff,stroke:#6d28d9

    REQUEST["Price Request\nGET /v1/price/{store_id}/{sku_id}"]

    CACHE_CHECK{"Redis Cache\nprice:{store_id}:{sku_id}\nTTL: 60s"}

    subgraph RULE_ENGINE ["Promotion Rule Evaluation (Priority Order)"]
        R1["① Store-Level Override\nHighest priority\nStore-specific price floor/ceiling"]
        R2["② Active Store Promotions\nTime-bound: valid_from ≤ NOW ≤ valid_to\nTypes: % off, BOGO, bundle, spend-threshold"]
        R3["③ Regional Promotions\nApplied to store's region"]
        R4["④ National Promotions\nLowest priority\nApplied to all stores"]
        R5["⑤ Base Price\nFrom SKU master price table"]
    end

    EVAL["Evaluate Rules\nShort-circuit on first match\nApply discount to base price"]
    VALIDATE["Validate Result\nMin price floor check\nMax discount cap check"]
    CACHE_WRITE["Write to Redis\nprice:{store_id}:{sku_id}\nTTL until next promo expiry"]

    RESPONSE["Price Response\n{ base_price, effective_price,\n  discount_pct, promo_id,\n  promo_name, valid_until }"]

    FALLBACK["⚠️ Fallback Cache\nStore-level static prices\nActivated on DB outage"]

    REQUEST --> CACHE_CHECK
    CACHE_CHECK -->|"Cache HIT"| RESPONSE
    CACHE_CHECK -->|"Cache MISS"| R1
    R1 -->|"No match"| R2
    R2 -->|"No match"| R3
    R3 -->|"No match"| R4
    R4 -->|"No match"| R5
    R1 -->|"Match found"| EVAL
    R2 -->|"Match found"| EVAL
    R3 -->|"Match found"| EVAL
    R4 -->|"Match found"| EVAL
    R5 --> EVAL
    EVAL --> VALIDATE
    VALIDATE --> CACHE_WRITE
    CACHE_WRITE --> RESPONSE
    CACHE_CHECK -->|"Redis down"| FALLBACK
    FALLBACK --> RESPONSE

    class REQUEST input
    class R1,R2,R3,R4,R5,EVAL,VALIDATE rule
    class CACHE_CHECK,CACHE_WRITE cache
    class RESPONSE,FALLBACK output
```

---

## 5. Merchandising Service — Store Clustering & Assortment Engine

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph TD
    classDef input fill:#dc2626,color:#fff,stroke:#b91c1c
    classDef process fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef store fill:#059669,color:#fff,stroke:#047857
    classDef output fill:#d97706,color:#fff,stroke:#b45309

    subgraph OFFLINE ["Offline (Weekly Batch — Clustering)"]
        STORE_DATA["Store Attributes\nRegion · Format · Demographics\nHistorical Sales Patterns"]
        CLUSTER_JOB["K-Means Clustering Job\n(Python / scikit-learn)\nProduces N store clusters"]
        CLUSTER_DB["Store Cluster Table\nstores.cluster_id updated"]
    end

    subgraph RULE_MGMT ["Rule Management (Admin API)"]
        ADMIN_UI["Merchandising Manager\nAdmin UI / REST API"]
        RULE_STORE["Assortment Rules\nassortments table\n(cluster_id → SKU list + min/max)"]
        PLANOGRAM["Planogram Store\nS3: spatial shelf layouts\nper store format"]
    end

    subgraph RUNTIME ["Runtime (Request-time)"]
        ASSORTMENT_API["GET /v1/assortment/{store_id}"]
        CLUSTER_LOOKUP["Lookup store.cluster_id\n(Redis cache, TTL 1h)"]
        RULE_EVAL["Apply Assortment Rules\nfor cluster_id"]
        SEASONAL_OVERRIDE["Seasonal Override Check\ntime-bound additions/removals"]
        ASSORTMENT_RESP["Assortment Response\n{ sku_list, min_stock, max_stock }"]
    end

    STORE_DATA --> CLUSTER_JOB
    CLUSTER_JOB --> CLUSTER_DB
    ADMIN_UI --> RULE_STORE
    ADMIN_UI --> PLANOGRAM
    CLUSTER_DB --> CLUSTER_LOOKUP

    ASSORTMENT_API --> CLUSTER_LOOKUP
    CLUSTER_LOOKUP --> RULE_EVAL
    RULE_EVAL --> SEASONAL_OVERRIDE
    RULE_STORE --> RULE_EVAL
    SEASONAL_OVERRIDE --> ASSORTMENT_RESP

    class STORE_DATA,ADMIN_UI input
    class CLUSTER_JOB,RULE_EVAL,SEASONAL_OVERRIDE,CLUSTER_LOOKUP process
    class CLUSTER_DB,RULE_STORE,PLANOGRAM store
    class ASSORTMENT_RESP output
```

---

## 6. Replenishment Service — Decision Flow

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
flowchart TD
    classDef trigger fill:#d97706,color:#fff,stroke:#b45309
    classDef decision fill:#7c3aed,color:#fff,stroke:#6d28d9
    classDef action fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef success fill:#059669,color:#fff,stroke:#047857
    classDef failure fill:#dc2626,color:#fff,stroke:#b91c1c

    INV_EVT["📨 InventoryUpdated Event\n{store_id, sku_id, qty_available}"]

    GET_TARGET["Fetch Assortment Target\nmin_stock, max_stock\nfrom assortments table"]

    CHECK_REORDER{"qty_available\n<\nreorder_point?"}

    CALC_REORDER["Calculate Reorder Point\nreorder_point =\nsafety_stock +\n(avg_daily_demand × lead_time_days)"]

    GET_FORECAST["Fetch 30-day Forecast\nRedis: forecast:{store_id}:{sku_id}\nor Snowflake fallback"]

    CALC_EOQ["Calculate Order Quantity (EOQ)\nEOQ = √(2 × demand × order_cost / holding_cost)\nCap at max_stock − qty_available"]

    CHECK_VENDOR{"Vendor available\n& within capacity?"}

    SPLIT_ORDER["Split Order Across\nMultiple Vendors\n(capacity constraint)"]

    START_SAGA["Start Replenishment Saga\n① Reserve inventory slot\n② Create Purchase Order\n③ Send PO to Vendor\n④ Mark PO Sent"]

    SAGA_OK{"Saga\ncompleted?"}

    PO_CONFIRMED["✅ PO Sent\nPublish POCreated event\nUpdate PO status = SENT"]

    SAGA_ROLLBACK["↩️ Saga Compensate\nRelease slot → Cancel PO\n→ Cancel Vendor PO"]

    DLQ["📥 DLQ + Alert\nManual review required\nSLA: 4 hours"]

    SKIP["⏭️ Skip\nStock sufficient\nNo action"]

    INV_EVT --> GET_TARGET
    GET_TARGET --> CALC_REORDER
    CALC_REORDER --> CHECK_REORDER
    CHECK_REORDER -->|"No — stock OK"| SKIP
    CHECK_REORDER -->|"Yes — below reorder point"| GET_FORECAST
    GET_FORECAST --> CALC_EOQ
    CALC_EOQ --> CHECK_VENDOR
    CHECK_VENDOR -->|"Single vendor"| START_SAGA
    CHECK_VENDOR -->|"Capacity exceeded"| SPLIT_ORDER
    SPLIT_ORDER --> START_SAGA
    START_SAGA --> SAGA_OK
    SAGA_OK -->|"Success"| PO_CONFIRMED
    SAGA_OK -->|"Step failed"| SAGA_ROLLBACK
    SAGA_ROLLBACK -->|"After 3 retries"| DLQ

    class INV_EVT trigger
    class CHECK_REORDER,CHECK_VENDOR,SAGA_OK decision
    class GET_TARGET,CALC_REORDER,GET_FORECAST,CALC_EOQ,SPLIT_ORDER,START_SAGA,SAGA_ROLLBACK action
    class PO_CONFIRMED,SKIP success
    class DLQ failure
```

---

## 7. Vendor Integration Service — Circuit Breaker & Adapter

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph LR
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef circuit fill:#7c3aed,color:#fff,stroke:#6d28d9
    classDef adapter fill:#059669,color:#fff,stroke:#047857
    classDef external fill:#dc2626,color:#fff,stroke:#b91c1c
    classDef queue fill:#d97706,color:#fff,stroke:#b45309

    REPLEN["Replenishment\nService\ngRPC: SendPO"]

    subgraph CIRCUIT_BREAKER ["Circuit Breaker (Resilience4j)"]
        CB_STATE{"CB State?\nCLOSED / OPEN / HALF-OPEN"}
        CB_CLOSED["CLOSED\nNormal operation\n< 50% failure rate"]
        CB_OPEN["OPEN\nFast fail for 30s\n→ DLQ route"]
        CB_HALF["HALF-OPEN\nProbe with 1 request\nif OK → CLOSED"]
    end

    subgraph ADAPTERS ["Vendor Protocol Adapters"]
        EDI_ADAPTER["EDI Adapter\n850 PO → X12 format\n855/856/810 inbound parse"]
        REST_ADAPTER["REST Adapter\nOpenAPI vendor contracts\nOAuth2 / API Key auth"]
        RETRY["Retry Handler\n3 attempts\nExponential backoff\n1s → 4s → 16s"]
    end

    subgraph VENDORS ["Vendor Systems"]
        VENDOR_EDI["Legacy Vendor\nEDI via AS2 / SFTP"]
        VENDOR_REST["Modern Vendor\nREST API"]
    end

    subgraph FAILURE_PATH ["Failure Handling"]
        DLQ_VENDOR["DLQ\ndlq.po-events topic\nRetention: 30 days"]
        MANUAL_Q["Manual Review UI\nOps team resolves\nSLA: 4 hours"]
        ACK_HANDLER["Webhook / Polling\nACK Handler\nEDI 855 / REST callback"]
    end

    KAFKA_OUT["Kafka\nvendor-ack topic"]

    REPLEN --> CB_STATE
    CB_STATE -->|"CLOSED"| RETRY
    CB_STATE -->|"OPEN"| DLQ_VENDOR
    CB_STATE -->|"HALF-OPEN"| RETRY
    CB_CLOSED --- CB_STATE
    CB_OPEN --- CB_STATE
    CB_HALF --- CB_STATE

    RETRY -->|"Attempt 1/2/3"| EDI_ADAPTER
    RETRY -->|"Attempt 1/2/3"| REST_ADAPTER
    RETRY -->|"All attempts failed"| DLQ_VENDOR

    EDI_ADAPTER -->|"EDI 850 via AS2"| VENDOR_EDI
    REST_ADAPTER -->|"POST /orders"| VENDOR_REST

    VENDOR_EDI -->|"EDI 855 ACK"| ACK_HANDLER
    VENDOR_REST -->|"Webhook callback"| ACK_HANDLER
    ACK_HANDLER --> KAFKA_OUT

    DLQ_VENDOR --> MANUAL_Q

    class REPLEN service
    class CB_STATE,CB_CLOSED,CB_OPEN,CB_HALF circuit
    class EDI_ADAPTER,REST_ADAPTER,RETRY adapter
    class VENDOR_EDI,VENDOR_REST external
    class DLQ_VENDOR,MANUAL_Q,ACK_HANDLER,KAFKA_OUT queue
```

---

## 8. Forecasting Engine — Data Pipeline

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph TD
    classDef input fill:#dc2626,color:#fff,stroke:#b91c1c
    classDef process fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef store fill:#059669,color:#fff,stroke:#047857
    classDef output fill:#d97706,color:#fff,stroke:#b45309

    subgraph BATCH ["Nightly Batch Job (02:00 UTC)"]
        HIST_SALES["Historical Sales\n2 years from Snowflake\nfact_sales"]
        PROMO_SCHED["Promotion Schedule\nUpcoming promotions\nfrom Aurora"]
        HOLIDAY_CAL["Holiday Calendar\nNational + regional\npublic holidays"]
        WEATHER["Weather Forecast\nExternal API\n14-day outlook"]

        FEATURE_ENG["Feature Engineering\nDay-of-week · Week-of-year\nPromo flag · Holiday flag\nRolling avg (7/30/90 day)\nSeasonality index"]

        MODEL_TRAIN["Prophet + Gradient Boosting\nPer SKU × Per Store\n~15K × 10K top SKUs\n= 150M model instances\n(hierarchical + grouped)"]

        MODEL_STORE["Model Artefacts → S3\nVersioned by date"]

        BATCH_OUT["Forecast Output\nfact_forecast in Snowflake\n30-day demand per SKU/store"]
    end

    subgraph INCREMENTAL ["Incremental Update (Streaming — every 4h)"]
        INV_STREAM["Kafka: inventory-updated\nSignificant deviation trigger\n(actual vs forecast > 20%)"]
        ADJUST_JOB["Lightweight Adjustment\nProphet changepoint update\nNo full retrain"]
        REDIS_UPDATE["Update Redis Cache\nforecast:{store_id}:{sku_id}\nTTL: 6 hours"]
    end

    subgraph SERVING ["Forecast Serving"]
        REPLEN_READ["Replenishment Service\nReads forecast for reorder calc"]
        SNOW_READ["Snowflake Dashboard\nForecast vs Actual KPI"]
    end

    HIST_SALES --> FEATURE_ENG
    PROMO_SCHED --> FEATURE_ENG
    HOLIDAY_CAL --> FEATURE_ENG
    WEATHER --> FEATURE_ENG
    FEATURE_ENG --> MODEL_TRAIN
    MODEL_TRAIN --> MODEL_STORE
    MODEL_TRAIN --> BATCH_OUT
    BATCH_OUT --> REDIS_UPDATE

    INV_STREAM --> ADJUST_JOB
    ADJUST_JOB --> REDIS_UPDATE

    REDIS_UPDATE --> REPLEN_READ
    BATCH_OUT --> SNOW_READ

    class HIST_SALES,PROMO_SCHED,HOLIDAY_CAL,WEATHER,INV_STREAM input
    class FEATURE_ENG,MODEL_TRAIN,ADJUST_JOB process
    class MODEL_STORE,BATCH_OUT store
    class REDIS_UPDATE,REPLEN_READ,SNOW_READ output
```

---

## 9. Service API Reference Summary

### Inventory Service
| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/inventory/{store_id}/{sku_id}` | Real-time stock level |
| `GET` | `/v1/inventory/{store_id}` | All SKUs for a store (paginated) |
| `POST` | `/v1/inventory/adjust` | Manual shrinkage / receiving adjustment |
| `WebSocket` | `/v1/inventory/{store_id}/stream` | Real-time push on stock changes |

### Merchandising Service
| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/assortment/{store_id}` | SKU eligibility list with stock targets |
| `POST` | `/v1/assortment/rules` | Create / update cluster-level rule |
| `GET` | `/v1/planogram/{store_id}` | Shelf layout JSON |
| `GET` | `/v1/clusters/{cluster_id}/stores` | Stores within a cluster |

### Pricing Service
| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/price/{store_id}/{sku_id}` | Effective price with promo details |
| `GET` | `/v1/promotions/{store_id}/active` | Active promos for a store |
| `POST` | `/v1/promotions` | Create a new promotion |
| `POST` | `/v1/promotions/{promo_id}/rollout` | Trigger blue-green rollout |

### Replenishment Service
| Method | Path | Description |
|---|---|---|
| `GET` | `/v1/purchase-orders` | PO list (filter by store, status) |
| `GET` | `/v1/purchase-orders/{po_id}` | PO detail with line items |
| `POST` | `/v1/replenishment/trigger` | Manual replenishment trigger |
| `GET` | `/v1/replenishment/forecast/{store_id}` | 30-day demand forecast |
