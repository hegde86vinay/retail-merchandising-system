# Solution Architecture

> **Merchandising Platform** — System Context, Service Map, and AWS Infrastructure

---

## 1. System Context

### 1a. User Roles

Who interacts with the platform and what they do.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#dbeafe'}}}%%
graph TD
    classDef person fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef platform fill:#065f46,color:#fff,stroke:#047857,stroke-width:3px
    classDef action fill:#f1f5f9,color:#1e293b,stroke:#cbd5e1,stroke-width:1px

    STAFF["🖥️ Store Staff"]
    MANAGER["📋 Merch Manager"]
    ANALYST["📊 BI Analyst"]
    VENDOR_P["📦 Vendor Rep"]

    PLATFORM(["⚙️ Merchandising Platform\n15K stores · 5–10M tx/day"])

    A1["Processes sales at POS"]
    A2["Configures assortments & promos"]
    A3["Views KPI dashboards"]
    A4["Receives POs & confirms fulfilment"]

    STAFF --> A1 --> PLATFORM
    MANAGER --> A2 --> PLATFORM
    ANALYST --> A3 --> PLATFORM
    VENDOR_P --> A4 --> PLATFORM

    class STAFF,MANAGER,ANALYST,VENDOR_P person
    class PLATFORM platform
    class A1,A2,A3,A4 action
```

---

### 1b. External System Integrations

What the platform connects to and the direction of data flow.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#065f46', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#f0fdf4'}}}%%
graph LR
    classDef platform fill:#065f46,color:#fff,stroke:#047857,stroke-width:3px
    classDef external fill:#7f1d1d,color:#fff,stroke:#b91c1c,stroke-width:2px

    PLATFORM(["⚙️ Merchandising\nPlatform"])

    POS["🖥️ POS Terminals\n15K stores"]
    VENDOR["🏭 Vendor ERP"]
    BI["📊 BI Tools\nTableau / Looker"]
    WEATHER["🌤️ Weather &\nCalendar API"]

    POS -->|"SaleEvents · HTTPS + Kafka"| PLATFORM
    PLATFORM -->|"Purchase Orders · EDI 850"| VENDOR
    VENDOR -->|"ACK / ASN / Invoice · EDI 855/856/810"| PLATFORM
    PLATFORM -->|"Analytics · CDC → Snowpipe"| BI
    PLATFORM -->|"Seasonal signals · REST"| WEATHER

    class PLATFORM platform
    class POS,VENDOR,BI,WEATHER external
```

---

## 2. Service Map

### 2a. Ingestion & Event Fan-out

How a POS sale enters the platform and is distributed to consumers.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#dbeafe'}}}%%
graph LR
    classDef external fill:#7f1d1d,color:#fff,stroke:#b91c1c,stroke-width:2px
    classDef gateway fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef kafka fill:#92400e,color:#fff,stroke:#b45309,stroke-width:3px
    classDef consumer fill:#312e81,color:#fff,stroke:#4338ca,stroke-width:2px

    POS["🖥️ POS Terminal"]
    GW["API Gateway\nKong"]
    INGEST["POS Ingest Service\ndedup · validate · enrich"]

    KAFKA[["⚡ Kafka — sale-events\n120 partitions · key = store_id"]]

    INV_C["inventory-consumer\nInventory Service"]
    ANL_C["analytics-consumer\nAnalytics Platform"]
    FORE_C["forecast-consumer\nForecasting Engine"]

    POS -->|"POST /v1/sale"| GW
    GW --> INGEST
    INGEST -->|"SaleEvent · exactly-once"| KAFKA
    KAFKA -->|"fan-out"| INV_C
    KAFKA -->|"fan-out"| ANL_C
    KAFKA -->|"fan-out"| FORE_C

    class POS external
    class GW gateway
    class INGEST service
    class KAFKA kafka
    class INV_C,ANL_C,FORE_C consumer
```

---

### 2b. Inventory → Replenishment → Vendor

How a stock deduction triggers automated replenishment and vendor ordering.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#dbeafe'}}}%%
graph TD
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef kafka fill:#92400e,color:#fff,stroke:#b45309,stroke-width:2px
    classDef datastore fill:#065f46,color:#fff,stroke:#047857,stroke-width:2px
    classDef external fill:#7f1d1d,color:#fff,stroke:#b91c1c,stroke-width:2px

    INV["Inventory Service\nCQRS · event-sourced"]
    K_INV[["⚡ Kafka\ninventory-updated"]]
    REPLEN["Replenishment Service\nEOQ · Saga"]
    VENDOR_SVC["Vendor Integration\nEDI · REST · circuit breaker"]
    K_PO[["⚡ Kafka\npo-events · vendor-ack"]]
    AURORA[("Aurora PostgreSQL")]
    REDIS[("Redis Cluster")]
    VENDOR_ERP["🏭 Vendor ERP"]

    INV -->|"InventoryUpdated"| K_INV
    INV --> AURORA
    INV --> REDIS

    K_INV -->|"stock check"| REPLEN
    REPLEN --> AURORA
    REPLEN -->|"gRPC · SendPO"| VENDOR_SVC
    REPLEN -->|"POCreated"| K_PO

    VENDOR_SVC -->|"EDI 850 / REST POST"| VENDOR_ERP
    VENDOR_ERP -->|"EDI 855 ACK"| VENDOR_SVC
    VENDOR_SVC -->|"VendorAck"| K_PO

    class INV,REPLEN,VENDOR_SVC service
    class K_INV,K_PO kafka
    class AURORA,REDIS datastore
    class VENDOR_ERP external
```

---

### 2c. Merchandising & Pricing Read Path

How store-facing services serve assortment and price lookups.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#dbeafe'}}}%%
graph LR
    classDef client fill:#7f1d1d,color:#fff,stroke:#b91c1c,stroke-width:2px
    classDef gateway fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef cache fill:#0891b2,color:#fff,stroke:#0e7490,stroke-width:2px
    classDef db fill:#065f46,color:#fff,stroke:#047857,stroke-width:2px

    GW["API Gateway\nKong"]
    ADMIN["📋 Admin UI"]
    POS_READ["🖥️ POS\n(price lookup)"]

    MERCH["Merchandising Service\nclustering · assortment rules"]
    PRICE["Pricing &\nPromotion Engine\nrule stack · blue-green"]

    REDIS[("Redis Cluster\npromo · price · assortment\ncache TTL: 5s – 1h")]
    AURORA[("Aurora PostgreSQL\npromotions · assortments")]

    POS_READ -->|"GET /v1/price/{store}/{sku}"| GW
    ADMIN -->|"POST /v1/promotions"| GW
    GW --> MERCH
    GW --> PRICE
    PRICE -->|"cache-first read"| REDIS
    PRICE --> AURORA
    MERCH -->|"cache-first read"| REDIS
    MERCH --> AURORA

    class ADMIN,POS_READ client
    class GW gateway
    class MERCH,PRICE service
    class REDIS cache
    class AURORA db
```

---

### 2d. Analytics & Forecasting Path

How sales data reaches Snowflake and feeds back into demand forecasting.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#7c3aed', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#ede9fe'}}}%%
graph LR
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef kafka fill:#92400e,color:#fff,stroke:#b45309,stroke-width:2px
    classDef analytics fill:#7c3aed,color:#fff,stroke:#6d28d9,stroke-width:2px
    classDef db fill:#065f46,color:#fff,stroke:#047857,stroke-width:2px
    classDef external fill:#7f1d1d,color:#fff,stroke:#b91c1c,stroke-width:2px

    AURORA[("Aurora PostgreSQL")]
    DEBEZIUM["Debezium CDC\nWAL capture"]
    K_CDC[["⚡ Kafka\ncdc.* topics"]]
    ANALYTICS["Analytics Platform\nKafka Connect Sink"]
    SNOW[("❄️ Snowflake\nfact_sales\nfact_inventory")]
    DBT["dbt Models\nKPIs & aggregates"]
    BI["📊 BI Tools\n< 2s latency"]

    FORECAST["Forecasting Engine\nProphet · nightly + incremental"]
    S3[("🪣 S3\nmodel artefacts")]
    REDIS[("Redis Cluster\nforecast · 6h TTL")]
    REPLEN["Replenishment Service"]

    AURORA -->|"WAL → logical replication"| DEBEZIUM
    DEBEZIUM --> K_CDC
    K_CDC --> ANALYTICS
    ANALYTICS -->|"Snowpipe · ~60s lag"| SNOW
    SNOW --> DBT --> BI

    SNOW -->|"2-year history"| FORECAST
    FORECAST --> S3
    FORECAST -->|"30-day demand"| REDIS
    REDIS -->|"forecast for EOQ"| REPLEN

    class ANALYTICS,DBT analytics
    class FORECAST,REPLEN service
    class K_CDC kafka
    class AURORA,SNOW,S3,REDIS db
    class DEBEZIUM external
    class BI external
```

---

## 3. AWS Infrastructure

Three availability zones with fully managed services.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#0891b2', 'primaryTextColor': '#ffffff', 'lineColor': '#475569', 'secondaryColor': '#ecfeff'}}}%%
graph TD
    classDef edge fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px
    classDef eks fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef kafka fill:#92400e,color:#fff,stroke:#b45309,stroke-width:2px
    classDef db fill:#065f46,color:#fff,stroke:#047857,stroke-width:2px
    classDef olap fill:#7c3aed,color:#fff,stroke:#6d28d9,stroke-width:2px
    classDef external fill:#7f1d1d,color:#fff,stroke:#b91c1c,stroke-width:2px
    classDef dr fill:#0c4a6e,color:#fff,stroke:#075985,stroke-width:2px
    classDef store fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px

    POS_EXT["🖥️ POS (15K stores)"]

    subgraph EDGE ["Edge Layer"]
        WAF["AWS WAF\n+ Shield"]
        NLB["Network\nLoad Balancer"]
    end

    subgraph EKS_CLUSTER ["EKS Cluster — Graviton3"]
        KONG["API Gateway · Kong"]
        SVC["8 Microservices\n(stateless pods · HPA)"]
        OBS["OpenTelemetry\n→ Prometheus + Grafana"]
    end

    subgraph MSK_CLUSTER ["Amazon MSK — 3 AZ"]
        MB1["Broker\nAZ-A"]
        MB2["Broker\nAZ-B"]
        MB3["Broker\nAZ-C"]
    end

    subgraph AURORA_CLUSTER ["Aurora PostgreSQL — Multi-AZ"]
        PG_P["Primary\nAZ-A · R/W"]
        PG_R["Read Replicas\nAZ-B + AZ-C"]
    end

    subgraph REDIS_CLUSTER ["ElastiCache Redis — Cluster mode"]
        RD_P["3 Primary Shards"]
        RD_R["3 Replica Shards"]
    end

    SNOW[("❄️ Snowflake")]
    S3[("🪣 S3")]
    SM["AWS Secrets\nManager"]

    subgraph DR_REGION ["us-west-2 — Warm Standby"]
        DR_EKS["EKS\n(scaled-down)"]
        DR_MSK["MSK\nMirror Maker 2"]
        DR_AURORA["Aurora\nGlobal Replica"]
    end

    POS_EXT --> WAF --> NLB --> KONG --> SVC
    SVC <-->|"produce / consume"| MB1
    MB1 <--> MB2 <--> MB3
    SVC <--> PG_P
    PG_P --> PG_R
    SVC <--> RD_P
    RD_P --> RD_R
    SVC -->|"Snowpipe"| SNOW
    SVC --> S3
    SVC --- SM

    PG_P -->|"async"| DR_AURORA
    MB1 -->|"mirror"| DR_MSK
    DR_EKS -.->|"Route 53 failover"| EKS_CLUSTER

    class WAF,NLB,SM edge
    class KONG,SVC,OBS eks
    class MB1,MB2,MB3,DR_MSK kafka
    class PG_P,PG_R,RD_P,RD_R,DR_AURORA db
    class SNOW,S3 olap
    class POS_EXT external
    class DR_EKS dr
```

---

## 4. Multi-Region DR Strategy

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#475569'}}}%%
graph LR
    classDef primary fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef dr fill:#0c4a6e,color:#fff,stroke:#075985,stroke-width:2px
    classDef dns fill:#92400e,color:#fff,stroke:#b45309,stroke-width:2px

    subgraph PRIMARY ["us-east-1 — Active (100% traffic)"]
        P1["EKS · Active"]
        P2["MSK · Active"]
        P3["Aurora Primary\nRead + Write"]
        P4["Redis · Active"]
    end

    subgraph STANDBY ["us-west-2 — Warm Standby"]
        D1["EKS · Scaled-down"]
        D2["MSK Mirror Maker 2\nlag < 60s"]
        D3["Aurora Global Replica\nlag < 1s · Read-only"]
        D4["Redis · Passive"]
    end

    R53["Route 53\nHealth Check\n+ DNS Failover"]

    P3 -->|"< 1s replication"| D3
    P2 -->|"< 60s lag"| D2

    R53 -->|"primary healthy"| P1
    R53 -->|"primary down → RTO < 30 min"| D1

    class P1,P2,P3,P4 primary
    class D1,D2,D3,D4 dr
    class R53 dns
```

---

## 5. Scale at a Glance

| Component | Sizing | Scaling lever |
|---|---|---|
| Kafka `sale-events` | 120 partitions · ~17 msg/s/partition at peak | Add brokers · increase partitions |
| EKS pods | HPA on CPU + Kafka consumer-lag metric | Graviton3 node auto-scaling groups |
| Aurora | 64 hash partitions by `store_id` · 2 read replicas | Add replicas; promote for writes |
| Redis Cluster | 3 primary shards · ~150M hot keys | Add shards; vertical scale |
| Snowflake | Multi-cluster warehouse · auto-suspend/resume | Query concurrency auto-scales |
| POS Ingest | Target **2,100 TPS** (3× peak) | Stateless pods scale 1:1 with partitions |
