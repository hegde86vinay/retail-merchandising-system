# Solution Architecture

> **Merchandising Platform** — System Context, Container Map, and AWS Infrastructure

---

## 1. System Context (C4 Level 1)

Who interacts with the platform and how it connects to the outside world.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#1e3a8a', 'lineColor': '#64748b', 'secondaryColor': '#dbeafe', 'tertiaryColor': '#fef3c7'}}}%%
C4Context
    title Merchandising Platform — System Context

    Person(storeStaff, "Store Staff", "Processes sales, returns, and manual stock adjustments at in-store POS terminals")
    Person(merchManager, "Merchandising Manager", "Configures product assortments, promotions, pricing rules, and planograms")
    Person(biAnalyst, "BI / Planning Analyst", "Views KPI dashboards: stockout rates, sell-through, margin, vendor fill rate")
    Person(vendorRep, "Vendor Representative", "Receives purchase orders and sends fulfilment confirmations")

    System(platform, "Merchandising Platform", "Event-driven system managing real-time inventory, pricing, auto-replenishment, and analytics across 15K stores")

    System_Ext(posSystems, "POS Systems", "In-store point-of-sale terminals across 15,000 stores")
    System_Ext(vendorErp, "Vendor ERP / Order Mgmt", "Supplier systems receiving EDI or REST purchase orders")
    System_Ext(biTools, "BI Tools", "Tableau / Looker / Power BI for executive and operational reporting")
    System_Ext(weatherApi, "Weather & Calendar API", "External seasonality signals used by the Forecasting Engine")

    Rel(storeStaff, posSystems, "Processes sales and returns")
    Rel(posSystems, platform, "Streams SaleEvents", "HTTPS / Kafka")
    Rel(platform, vendorErp, "Sends Purchase Orders", "EDI 850 / REST API")
    Rel(vendorErp, platform, "Sends ACK, ASN, Invoice", "EDI 855/856/810 / Webhook")
    Rel(platform, biTools, "Streams analytics data", "CDC → Snowpipe")
    Rel(biAnalyst, biTools, "Views dashboards and exports reports")
    Rel(vendorRep, vendorErp, "Manages fulfilment and inventory")
    Rel(merchManager, platform, "Configures rules and promotions", "Admin UI / REST API")
    Rel(platform, weatherApi, "Fetches forecast signals", "REST API")

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="1")
```

---

## 2. Container Map (C4 Level 2)

All microservices, messaging infrastructure, and data stores within the platform boundary.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#1e3a8a', 'lineColor': '#64748b', 'secondaryColor': '#dbeafe'}}}%%
C4Container
    title Merchandising Platform — Container Map

    Person(storeStaff, "Store Staff")
    Person(merchManager, "Merchandising Manager")
    Person(biAnalyst, "BI Analyst")
    System_Ext(posSystems, "POS Terminals", "15K stores")
    System_Ext(vendorErp, "Vendor ERP", "EDI / REST")
    System_Ext(biTools, "BI Tools", "Tableau / Looker")

    Container_Boundary(platform, "Merchandising Platform (AWS)") {

        Container(apiGw, "API Gateway", "Kong / AWS API GW", "Auth, rate limiting, routing, TLS termination")

        Container(posIngest, "POS Ingest Service", "Go", "Validates and publishes SaleEvents with exactly-once Kafka producer")
        Container(inventorySvc, "Inventory Service", "Java / Spring Boot", "CQRS: deducts stock on sale, exposes real-time REST + WebSocket APIs")
        Container(merchandisingSvc, "Merchandising Service", "Python / FastAPI", "Store clustering, assortment rules, planogram management")
        Container(pricingSvc, "Pricing & Promotion Engine", "Java / Spring Boot", "Rule-based pricing, time-bound promotions, blue-green rollout")
        Container(forecastingEngine, "Forecasting Engine", "Python / Prophet", "Nightly batch + incremental demand forecasting per SKU per store")
        Container(replenishmentSvc, "Replenishment Service", "Go", "Reorder-point checks, EOQ calculation, Saga orchestration for POs")
        Container(vendorIntegration, "Vendor Integration Service", "Java", "EDI 850/855/856/810 + REST adapter, circuit breaker, DLQ")
        Container(analyticsPlatform, "Analytics Platform", "Kafka Connect + dbt", "CDC pipeline from OLTP to Snowflake; pre-built KPI materialisations")

        ContainerQueue(kafka, "Apache Kafka", "Amazon MSK 3.5", "Event backbone — 120 partitions, RF=3, partitioned by store_id")

        ContainerDb(aurora, "Aurora PostgreSQL 15", "Amazon Aurora", "OLTP: inventory, assortments, promotions, POs — partitioned by store_id")
        ContainerDb(redis, "Redis Cluster", "ElastiCache Redis 7", "Hot-path cache: inventory, active promotions, prices, forecasts")
        ContainerDb(snowflake, "Snowflake", "Snowflake Cloud", "OLAP: sales facts, inventory snapshots, vendor fill-rate analytics")
        ContainerDb(s3, "Amazon S3", "AWS S3", "Forecast model artefacts, EDI files, audit logs, planogram assets")
    }

    Rel(posSystems, apiGw, "POST /sale", "HTTPS")
    Rel(apiGw, posIngest, "Forward sale request", "HTTP")
    Rel(posIngest, kafka, "Publish SaleEvent", "Kafka producer (transactional)")

    Rel(kafka, inventorySvc, "sale-events topic", "Consumer group")
    Rel(kafka, analyticsPlatform, "sale-events topic", "Consumer group")
    Rel(kafka, replenishmentSvc, "inventory-updated topic", "Consumer group")
    Rel(kafka, forecastingEngine, "inventory-updated topic", "Consumer group")

    Rel(inventorySvc, aurora, "Read/write inventory", "JDBC")
    Rel(inventorySvc, redis, "Cache stock levels", "Redis client")
    Rel(inventorySvc, kafka, "Publish InventoryUpdated", "Kafka producer")

    Rel(pricingSvc, aurora, "Read promotions and prices", "JDBC")
    Rel(pricingSvc, redis, "Cache active promos and prices", "Redis client")

    Rel(merchandisingSvc, aurora, "Read/write assortments and clusters", "JDBC")
    Rel(merchandisingSvc, redis, "Cache assortment rules", "Redis client")

    Rel(forecastingEngine, s3, "Store model artefacts", "S3 SDK")
    Rel(forecastingEngine, redis, "Cache 30-day forecasts", "Redis client")

    Rel(replenishmentSvc, aurora, "Create and track POs", "JDBC")
    Rel(replenishmentSvc, redis, "Read forecasts", "Redis client")
    Rel(replenishmentSvc, vendorIntegration, "Trigger PO send", "gRPC / HTTP")
    Rel(replenishmentSvc, kafka, "Publish po-events", "Kafka producer")

    Rel(vendorIntegration, vendorErp, "Send POs, receive ACK/ASN", "EDI / REST")
    Rel(vendorIntegration, kafka, "Publish vendor-ack events", "Kafka producer")

    Rel(analyticsPlatform, snowflake, "Load via Snowpipe", "Kafka Connect Snowflake Sink")

    Rel(biTools, snowflake, "Query analytics", "SQL / JDBC")
    Rel(biAnalyst, biTools, "View dashboards")
    Rel(merchManager, apiGw, "Admin UI / REST API", "HTTPS")
    Rel(storeStaff, posSystems, "Process sales")

    UpdateLayoutConfig($c4ShapeInRow="4", $c4BoundaryInRow="1")
```

---

## 3. AWS Infrastructure Layout

Physical deployment across AWS availability zones with network segmentation.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#0891b2', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#0e7490', 'lineColor': '#64748b', 'secondaryColor': '#ecfeff', 'tertiaryColor': '#f0fdf4'}}}%%
graph TD
    classDef aws fill:#0891b2,color:#fff,stroke:#0e7490,stroke-width:2px
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef datastore fill:#059669,color:#fff,stroke:#047857,stroke-width:2px
    classDef kafka fill:#d97706,color:#fff,stroke:#b45309,stroke-width:2px
    classDef analytics fill:#7c3aed,color:#fff,stroke:#6d28d9,stroke-width:2px
    classDef external fill:#dc2626,color:#fff,stroke:#b91c1c,stroke-width:2px
    classDef security fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px

    subgraph INTERNET ["☁️  Public Internet"]
        POS_TERM["🖥️ POS Terminals\n15K Stores"]
        VENDOR_EXT["📦 Vendor ERP\nEDI / REST"]
        BI_EXT["📊 BI Tools\nTableau / Looker"]
    end

    subgraph AWS_PRIMARY ["AWS us-east-1 (Primary Region)"]

        subgraph EDGE ["Edge / Ingress"]
            CF["CloudFront CDN\nPlanogram Assets"]
            WAF["AWS WAF\nDDoS Protection"]
            NLB["Network Load Balancer"]
        end

        subgraph EKS_CLUSTER ["EKS Cluster (Graviton3 Nodes)"]
            subgraph INGRESS_TIER ["Ingress Tier"]
                APIGW["API Gateway\nKong"]
            end

            subgraph SERVICE_TIER ["Service Tier (Stateless Pods)"]
                INGEST_POD["POS Ingest\nService"]
                INV_POD["Inventory\nService"]
                MERCH_POD["Merchandising\nService"]
                PRICE_POD["Pricing &\nPromotion Engine"]
                REPLEN_POD["Replenishment\nService"]
                VENDOR_POD["Vendor Integration\nService"]
                FORECAST_POD["Forecasting\nEngine"]
                ANALYTICS_POD["Analytics\nPlatform"]
            end
        end

        subgraph DATA_TIER ["Data Tier (Managed Services)"]
            subgraph AZ_A ["Availability Zone A"]
                AURORA_P["Aurora PostgreSQL\nPrimary\n(64 partitions)"]
                REDIS_P1["Redis Shard 1\nPrimary"]
                REDIS_P2["Redis Shard 2\nPrimary"]
                REDIS_P3["Redis Shard 3\nPrimary"]
            end
            subgraph AZ_B ["Availability Zone B"]
                AURORA_R1["Aurora\nRead Replica 1"]
                REDIS_R1["Redis Shard 1\nReplica"]
                REDIS_R2["Redis Shard 2\nReplica"]
            end
            subgraph AZ_C ["Availability Zone C"]
                AURORA_R2["Aurora\nRead Replica 2"]
                REDIS_R3["Redis Shard 3\nReplica"]
            end
        end

        subgraph KAFKA_TIER ["Event Streaming (Amazon MSK)"]
            MSK_B1["Kafka Broker 1\nAZ-A"]
            MSK_B2["Kafka Broker 2\nAZ-B"]
            MSK_B3["Kafka Broker 3\nAZ-C"]
        end

        subgraph STORAGE ["Object Storage & Secrets"]
            S3_STORE["Amazon S3\nModels · EDI · Logs"]
            SECRETS["AWS Secrets Manager\nDB Creds · API Keys"]
        end

        subgraph OBSERVABILITY ["Observability Stack"]
            PROM["Prometheus\n+ Grafana"]
            TEMPO["Grafana Tempo\nDistributed Tracing"]
            CW["CloudWatch\nLogs & Alarms"]
        end

    end

    subgraph AWS_DR ["AWS us-west-2 (Disaster Recovery)"]
        AURORA_DR["Aurora Global DB\nReplica"]
        MSK_DR["MSK Mirror Maker 2\nTopic Replication"]
    end

    subgraph SNOWFLAKE_CLOUD ["Snowflake Cloud (Multi-cluster)"]
        SNOW_WH["Snowflake Warehouse\nOLAP Analytics"]
    end

    %% External flows
    POS_TERM -->|"HTTPS POST /sale"| WAF
    WAF --> NLB
    NLB --> APIGW
    APIGW --> INGEST_POD
    INGEST_POD -->|"SaleEvent"| MSK_B1
    MSK_B1 <-->|"RF=3 replication"| MSK_B2
    MSK_B2 <-->|"RF=3 replication"| MSK_B3

    MSK_B1 --> INV_POD
    MSK_B1 --> REPLEN_POD
    MSK_B1 --> ANALYTICS_POD
    MSK_B1 --> FORECAST_POD

    INV_POD --> AURORA_P
    INV_POD --> REDIS_P1
    REPLEN_POD --> AURORA_P
    REPLEN_POD --> VENDOR_POD
    VENDOR_POD -->|"EDI / REST"| VENDOR_EXT
    VENDOR_EXT -->|"ACK / ASN"| VENDOR_POD

    ANALYTICS_POD -->|"Snowpipe"| SNOW_WH
    SNOW_WH -->|"SQL"| BI_EXT

    CF --> BI_EXT
    FORECAST_POD --> S3_STORE

    AURORA_P -->|"Async replication"| AURORA_DR
    MSK_B1 -->|"Mirror Maker 2"| MSK_DR

    class POS_TERM,VENDOR_EXT,BI_EXT external
    class INGEST_POD,INV_POD,MERCH_POD,PRICE_POD,REPLEN_POD,VENDOR_POD,FORECAST_POD,ANALYTICS_POD service
    class AURORA_P,AURORA_R1,AURORA_R2,AURORA_DR,REDIS_P1,REDIS_P2,REDIS_P3,REDIS_R1,REDIS_R2,REDIS_R3 datastore
    class MSK_B1,MSK_B2,MSK_B3,MSK_DR kafka
    class SNOW_WH analytics
    class CF,WAF,NLB,APIGW,S3_STORE,SECRETS,PROM,TEMPO,CW aws
```

---

## 4. Multi-Region Resilience Strategy

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph LR
    classDef primary fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef dr fill:#0891b2,color:#fff,stroke:#0e7490
    classDef failover fill:#d97706,color:#fff,stroke:#b45309

    subgraph PRIMARY ["us-east-1 — Active (100% traffic)"]
        P_EKS["EKS Cluster\n(Active)"]
        P_MSK["MSK Kafka\n(Active)"]
        P_AURORA["Aurora Primary\n(Read + Write)"]
        P_REDIS["Redis Cluster\n(Active)"]
    end

    subgraph DR ["us-west-2 — Standby (warm)"]
        DR_EKS["EKS Cluster\n(Scaled-down)"]
        DR_MSK["MSK Mirror Maker 2\n(Lag < 60s)"]
        DR_AURORA["Aurora Global Replica\n(Read-only)"]
        DR_REDIS["Redis Replica\n(Passive)"]
    end

    subgraph FAILOVER ["Failover Trigger"]
        R53["Route 53\nHealth Check + DNS Failover"]
        RUNBOOK["DR Runbook\n(RTO < 30 min)"]
    end

    P_AURORA -->|"Async replication\n< 1s lag"| DR_AURORA
    P_MSK -->|"Mirror Maker 2\n< 60s lag"| DR_MSK
    P_REDIS -->|"Passive replication"| DR_REDIS

    R53 -->|"Healthy"| P_EKS
    R53 -->|"Primary unhealthy → failover"| DR_EKS
    RUNBOOK --> DR_EKS

    class P_EKS,P_MSK,P_AURORA,P_REDIS primary
    class DR_EKS,DR_MSK,DR_AURORA,DR_REDIS dr
    class R53,RUNBOOK failover
```

---

## 5. Key Scalability Numbers

| Component | Capacity | Scaling Mechanism |
|---|---|---|
| Kafka (MSK) | 120 partitions · ~17 msg/s/partition at peak | Add brokers; increase partitions |
| EKS pods | HPA: CPU + Kafka consumer-lag metric | Graviton3 node auto-scaling groups |
| Aurora PostgreSQL | 64 hash partitions by `store_id` | Add read replicas; promote for writes |
| Redis Cluster | 3 primary shards · ~150M hot keys | Add shards; vertical scaling |
| Snowflake | Multi-cluster warehouse | Auto-suspend/resume per query load |
| POS Ingest | Target 2,100 TPS (3× peak) | Stateless pods; scale with Kafka partitions |
