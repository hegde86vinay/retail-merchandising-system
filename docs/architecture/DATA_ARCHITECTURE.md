# Data Architecture

> OLTP schema, caching strategy, CDC pipeline, and OLAP analytics layer
> for the Merchandising Platform.

---

## 1. Data Store Overview

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#059669', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#047857', 'lineColor': '#64748b', 'secondaryColor': '#f0fdf4'}}}%%
graph TD
    classDef service fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef oltp fill:#059669,color:#fff,stroke:#047857,stroke-width:2px
    classDef cache fill:#0891b2,color:#fff,stroke:#0e7490,stroke-width:2px
    classDef streaming fill:#d97706,color:#fff,stroke:#b45309,stroke-width:2px
    classDef olap fill:#7c3aed,color:#fff,stroke:#6d28d9,stroke-width:2px
    classDef object fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px

    subgraph SERVICES ["Microservices"]
        INV["Inventory Service"]
        MERCH["Merchandising Service"]
        PRICE["Pricing Engine"]
        REPLEN["Replenishment Service"]
        FORECAST["Forecasting Engine"]
        VENDOR["Vendor Integration"]
        ANALYTICS["Analytics Platform"]
    end

    subgraph OLTP ["🗄️  OLTP — Aurora PostgreSQL 15"]
        INV_TBL["inventory\n(64 hash partitions)"]
        ASSORT_TBL["assortments"]
        PROMO_TBL["promotions\nstore_promotions"]
        PO_TBL["purchase_orders\npo_line_items"]
        STORE_TBL["stores · skus · vendors"]
        SALE_TBL["sale_events\n(monthly partitions, 90d TTL)"]
    end

    subgraph CACHE ["⚡  Cache — Redis Cluster (ElastiCache)"]
        INV_CACHE["inv:{store_id}:{sku_id}\nTTL: 5s"]
        PROMO_CACHE["promo:{store_id}\nTTL: until expiry"]
        PRICE_CACHE["price:{store_id}:{sku_id}\nTTL: 60s"]
        FORECAST_CACHE["forecast:{store_id}:{sku_id}\nTTL: 6h"]
        CIRCUIT_CACHE["circuit:{vendor_id}\nCircuit breaker state"]
        DEDUPE_CACHE["dedupe:{pos_txn_id}\nTTL: 24h (NX flag)"]
    end

    subgraph STREAMING ["⚡  Event Streaming — Apache Kafka (MSK)"]
        KAFKA_TOPICS["sale-events\ninventory-updated\npo-events · vendor-ack\ndlq.*"]
    end

    subgraph OLAP_LAYER ["❄️  OLAP — Snowflake"]
        FACT_TBL["fact_sales\nfact_inventory_snapshots\nfact_replenishments"]
        DIM_TBL["dim_stores · dim_skus\ndim_time · dim_vendors"]
        MATVIEW["Materialised Views\nstockout_rate · sell_through\nvendor_fill_rate · margin"]
    end

    subgraph OBJECT ["🪣  Object Storage — Amazon S3"]
        MODELS["Forecast Model Artefacts\n(versioned by date)"]
        EDI_FILES["EDI Transaction Files\nAudit Archive"]
        PLANOGRAMS["Planogram Assets\n(served via CloudFront)"]
    end

    INV --> INV_TBL
    INV --> INV_CACHE
    INV --> KAFKA_TOPICS
    MERCH --> ASSORT_TBL
    PRICE --> PROMO_TBL
    PRICE --> PROMO_CACHE
    PRICE --> PRICE_CACHE
    REPLEN --> PO_TBL
    REPLEN --> FORECAST_CACHE
    FORECAST --> MODELS
    FORECAST --> FORECAST_CACHE
    VENDOR --> EDI_FILES
    VENDOR --> CIRCUIT_CACHE
    ANALYTICS --> KAFKA_TOPICS
    ANALYTICS --> FACT_TBL

    KAFKA_TOPICS -->|"CDC + Snowpipe"| FACT_TBL

    class INV,MERCH,PRICE,REPLEN,FORECAST,VENDOR,ANALYTICS service
    class INV_TBL,ASSORT_TBL,PROMO_TBL,PO_TBL,STORE_TBL,SALE_TBL oltp
    class INV_CACHE,PROMO_CACHE,PRICE_CACHE,FORECAST_CACHE,CIRCUIT_CACHE,DEDUPE_CACHE cache
    class KAFKA_TOPICS streaming
    class FACT_TBL,DIM_TBL,MATVIEW olap
    class MODELS,EDI_FILES,PLANOGRAMS object
```

---

## 2. OLTP Entity-Relationship Diagram

Full relational schema for Aurora PostgreSQL (partitioned OLTP store).

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#059669', 'primaryTextColor': '#ffffff', 'lineColor': '#064e3b'}}}%%
erDiagram
    stores {
        uuid store_id PK
        uuid cluster_id FK
        varchar region
        varchar format
        varchar timezone
        jsonb attributes
        timestamp created_at
    }

    store_clusters {
        uuid cluster_id PK
        varchar cluster_name
        text description
        timestamp last_updated
    }

    skus {
        uuid sku_id PK
        uuid vendor_id FK
        varchar name
        varchar category
        varchar subcategory
        varchar brand
        numeric base_price
        jsonb attributes
        boolean active
    }

    vendors {
        uuid vendor_id PK
        varchar name
        varchar contact_email
        varchar edi_partner_id
        varchar api_base_url
        integer lead_time_days
        numeric reliability_score
        timestamp created_at
    }

    inventory {
        uuid store_id PK
        uuid sku_id PK
        integer qty_available
        integer qty_reserved
        integer qty_in_transit
        uuid last_event_id
        timestamp updated_at
    }

    assortments {
        uuid store_id PK
        uuid sku_id PK
        integer min_stock
        integer max_stock
        integer safety_stock
        boolean active
        timestamp effective_from
        timestamp effective_to
    }

    promotions {
        uuid promo_id PK
        varchar promo_type
        jsonb rule_dsl
        numeric discount_value
        varchar discount_type
        timestamp valid_from
        timestamp valid_to
        boolean active
        timestamp created_at
    }

    store_promotions {
        uuid store_id PK
        uuid promo_id PK
        numeric override_price
        boolean enabled
    }

    purchase_orders {
        uuid po_id PK
        uuid vendor_id FK
        uuid store_id FK
        varchar status
        varchar saga_step
        timestamp created_at
        timestamp expected_at
        timestamp confirmed_at
    }

    po_line_items {
        uuid po_id PK
        uuid sku_id PK
        integer quantity_ordered
        integer quantity_received
        numeric unit_cost
    }

    sale_events {
        uuid event_id PK
        varchar pos_txn_id
        uuid store_id FK
        uuid sku_id FK
        integer qty
        numeric price
        timestamp ts
    }

    stores ||--o{ inventory : "has stock for"
    skus ||--o{ inventory : "tracked in"
    stores ||--o{ assortments : "has assortment"
    skus ||--o{ assortments : "included in"
    store_clusters ||--o{ stores : "groups"
    vendors ||--o{ skus : "supplies"
    vendors ||--o{ purchase_orders : "fulfils"
    stores ||--o{ purchase_orders : "receives"
    purchase_orders ||--o{ po_line_items : "contains"
    skus ||--o{ po_line_items : "ordered as"
    promotions ||--o{ store_promotions : "applied via"
    stores ||--o{ store_promotions : "participates in"
    stores ||--o{ sale_events : "generates"
    skus ||--o{ sale_events : "sold via"
```

---

## 3. Aurora Partitioning Strategy

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#059669', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph LR
    classDef parent fill:#059669,color:#fff,stroke:#047857
    classDef partition fill:#0891b2,color:#fff,stroke:#0e7490
    classDef index fill:#d97706,color:#fff,stroke:#b45309

    INV_PARENT["inventory\n(parent table)\nPARTITION BY HASH(store_id)"]

    P0["Partition 0\nstore_id % 64 = 0"]
    P1["Partition 1\nstore_id % 64 = 1"]
    PDOT["..."]
    P63["Partition 63\nstore_id % 64 = 63"]

    IDX1["INDEX ON (store_id, sku_id)\nCovering: qty_available"]
    IDX2["INDEX ON (store_id)\nWHERE qty_available = 0\n(Stockout detection)"]

    SALE_PARENT["sale_events\n(parent table)\nPARTITION BY RANGE(ts)"]
    S_JAN["sale_events_2025_01\nJanuary 2025"]
    S_FEB["sale_events_2025_02\nFebruary 2025"]
    S_DOT["..."]
    S_ARCH["Archived partitions\nDETACHED after 90 days\n→ S3 Parquet"]

    INV_PARENT --> P0
    INV_PARENT --> P1
    INV_PARENT --> PDOT
    INV_PARENT --> P63
    INV_PARENT --- IDX1
    INV_PARENT --- IDX2

    SALE_PARENT --> S_JAN
    SALE_PARENT --> S_FEB
    SALE_PARENT --> S_DOT
    SALE_PARENT --> S_ARCH

    class INV_PARENT,SALE_PARENT parent
    class P0,P1,P63,S_JAN,S_FEB partition
    class IDX1,IDX2 index
```

---

## 4. Redis Cache Key Hierarchy & TTL Strategy

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#0891b2', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph LR
    classDef root fill:#374151,color:#fff,stroke:#1f2937
    classDef namespace fill:#0891b2,color:#fff,stroke:#0e7490
    classDef key fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef ttl fill:#059669,color:#fff,stroke:#047857

    ROOT["Redis Cluster\n3 primary shards\nSharded by {store_id} prefix"]

    subgraph INVENTORY_NS ["Inventory Namespace"]
        INV_KEY["inv:{store_id}:{sku_id}\nValue: integer (qty_available)\nTTL: 5 seconds\nInvalidated on write"]
    end

    subgraph PRICING_NS ["Pricing Namespace"]
        PRICE_KEY["price:{store_id}:{sku_id}\nValue: JSON {base, effective, promo_id}\nTTL: 60 seconds"]
        PROMO_KEY["promo:{store_id}\nValue: JSON array of active promos\nTTL: set to promo.valid_to timestamp\n(SET ... EXAT)"]
        FALLBACK_KEY["fallback_price:{store_id}:{sku_id}\nValue: base price float\nTTL: 24 hours\nWritten on promo publish"]
    end

    subgraph FORECAST_NS ["Forecast Namespace"]
        FORECAST_KEY["forecast:{store_id}:{sku_id}\nValue: JSON [{date, units, ci_low, ci_high}]\nTTL: 6 hours\nRefreshed by Forecasting Engine"]
    end

    subgraph OPS_NS ["Operational Namespace"]
        DEDUPE_KEY["dedupe:{pos_txn_id}\nValue: 1\nTTL: 24 hours\nSET NX (atomic)"]
        CIRCUIT_KEY["circuit:{vendor_id}\nValue: CLOSED|OPEN|HALF_OPEN\nTTL: rolling 30s window"]
        ASSORT_KEY["assort:{store_id}\nValue: JSON SKU list\nTTL: 1 hour"]
    end

    ROOT --> INVENTORY_NS
    ROOT --> PRICING_NS
    ROOT --> FORECAST_NS
    ROOT --> OPS_NS

    class ROOT root
    class INV_KEY,PRICE_KEY,PROMO_KEY,FALLBACK_KEY,FORECAST_KEY,DEDUPE_KEY,CIRCUIT_KEY,ASSORT_KEY key
```

### Cache Miss Fallback Chain

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#0891b2', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
flowchart LR
    classDef fast fill:#059669,color:#fff,stroke:#047857
    classDef medium fill:#d97706,color:#fff,stroke:#b45309
    classDef slow fill:#dc2626,color:#fff,stroke:#b91c1c

    REQ["Read Request"] --> L1["L1: Redis Cache\n< 1ms"]
    L1 -->|"HIT"| RESP["Response"]
    L1 -->|"MISS"| L2["L2: Aurora Read Replica\n< 10ms"]
    L2 -->|"HIT + populate cache"| RESP
    L2 -->|"DB unavailable"| L3["L3: Stale Cache\n(stale-while-revalidate)\nor Fallback static price"]
    L3 --> RESP

    class L1 fast
    class L2 medium
    class L3 slow
```

---

## 5. CDC Pipeline — Aurora to Snowflake

Change Data Capture pipeline for near-real-time OLAP ingestion (~60 second lag).

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#059669', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph LR
    classDef oltp fill:#059669,color:#fff,stroke:#047857
    classDef cdc fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef kafka fill:#d97706,color:#fff,stroke:#b45309
    classDef transform fill:#7c3aed,color:#fff,stroke:#6d28d9
    classDef olap fill:#0891b2,color:#fff,stroke:#0e7490

    subgraph SOURCE ["Source — Aurora PostgreSQL"]
        WAL["PostgreSQL WAL\n(Write-Ahead Log)\nLogical replication slot"]
        TABLES["Tables: inventory\nsale_events\npurchase_orders\npromotions\nstores · skus"]
    end

    subgraph CAPTURE ["CDC Capture — Debezium"]
        DEBEZIUM["Debezium Connector\n(EKS pod)\nConnects via replication slot\nEmits row-level change events"]
    end

    subgraph STREAMING ["Event Streaming — Kafka (MSK)"]
        CDC_TOPIC_INV["cdc.inventory\nPartitions: 60"]
        CDC_TOPIC_SALES["cdc.sale_events\nPartitions: 120"]
        CDC_TOPIC_PO["cdc.purchase_orders\nPartitions: 30"]
        CDC_TOPIC_OTHER["cdc.stores\ncdc.skus\ncdc.promotions"]
    end

    subgraph TRANSFORM ["Transform — dbt / Kafka Streams"]
        DEDUP_JOB["Deduplication\n(idempotent by event_id)"]
        SCHEMA_MAP["Schema Mapping\nAurora types → Snowflake types\nNested → flattened JSON"]
        ENRICH["Enrichment\nJoin dim lookups\nAdd partition columns"]
    end

    subgraph SINK ["Sink — Snowflake"]
        SNOWPIPE["Snowflake Snowpipe\n(Kafka Connect Sink)\nAuto-ingest ~60s lag"]
        STAGE["Snowflake Internal Stage\nS3-backed staging area"]
        FACT_TABLES["fact_sales\nfact_inventory_snapshots\nfact_replenishments"]
        DBT["dbt Models\nIncremental materialisation\nKPI views + aggregates"]
    end

    WAL --> DEBEZIUM
    TABLES --> WAL
    DEBEZIUM --> CDC_TOPIC_INV
    DEBEZIUM --> CDC_TOPIC_SALES
    DEBEZIUM --> CDC_TOPIC_PO
    DEBEZIUM --> CDC_TOPIC_OTHER

    CDC_TOPIC_INV --> DEDUP_JOB
    CDC_TOPIC_SALES --> DEDUP_JOB
    CDC_TOPIC_PO --> DEDUP_JOB
    CDC_TOPIC_OTHER --> SCHEMA_MAP

    DEDUP_JOB --> SCHEMA_MAP
    SCHEMA_MAP --> ENRICH
    ENRICH --> SNOWPIPE
    SNOWPIPE --> STAGE
    STAGE --> FACT_TABLES
    FACT_TABLES --> DBT

    class WAL,TABLES oltp
    class DEBEZIUM cdc
    class CDC_TOPIC_INV,CDC_TOPIC_SALES,CDC_TOPIC_PO,CDC_TOPIC_OTHER kafka
    class DEDUP_JOB,SCHEMA_MAP,ENRICH transform
    class SNOWPIPE,STAGE,FACT_TABLES,DBT olap
```

---

## 6. Snowflake OLAP — Star Schema

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#7c3aed', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#6d28d9', 'lineColor': '#64748b'}}}%%
erDiagram
    fact_sales {
        uuid sale_id PK
        uuid store_id FK
        uuid sku_id FK
        date date_key FK
        uuid vendor_id FK
        integer quantity
        numeric price
        numeric revenue
        numeric cost
        numeric margin
        timestamp ts
    }

    fact_inventory_snapshots {
        uuid snapshot_id PK
        uuid store_id FK
        uuid sku_id FK
        date date_key FK
        timestamp snapshot_ts
        integer qty_available
        integer qty_reserved
        integer qty_in_transit
        boolean is_stockout
        boolean is_overstocked
    }

    fact_replenishments {
        uuid po_id PK
        uuid vendor_id FK
        uuid store_id FK
        uuid sku_id FK
        date order_date FK
        integer qty_ordered
        integer qty_received
        numeric fill_rate
        integer lead_time_actual
        varchar status
    }

    dim_stores {
        uuid store_id PK
        varchar region
        varchar cluster_id
        varchar format
        varchar timezone
        varchar country
        boolean active
    }

    dim_skus {
        uuid sku_id PK
        varchar name
        varchar category
        varchar subcategory
        varchar brand
        numeric base_price
        boolean active
    }

    dim_time {
        date date_key PK
        integer year
        integer quarter
        integer month
        integer week
        integer day_of_week
        boolean is_weekend
        boolean is_holiday
        varchar season
        varchar holiday_name
    }

    dim_vendors {
        uuid vendor_id PK
        varchar name
        integer lead_time_days
        numeric reliability_score
        varchar integration_type
        boolean active
    }

    dim_promotions {
        uuid promo_id PK
        varchar promo_type
        numeric discount_value
        varchar discount_type
        boolean is_national
        varchar region
    }

    fact_sales }o--|| dim_stores : "sold at"
    fact_sales }o--|| dim_skus : "sold item"
    fact_sales }o--|| dim_time : "on date"
    fact_sales }o--|| dim_vendors : "supplied by"
    fact_inventory_snapshots }o--|| dim_stores : "at store"
    fact_inventory_snapshots }o--|| dim_skus : "for sku"
    fact_inventory_snapshots }o--|| dim_time : "on date"
    fact_replenishments }o--|| dim_vendors : "from vendor"
    fact_replenishments }o--|| dim_stores : "to store"
    fact_replenishments }o--|| dim_skus : "for sku"
    fact_replenishments }o--|| dim_time : "ordered on"
```

---

## 7. Key KPI Materialisations (dbt Models)

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#7c3aed', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph TD
    classDef fact fill:#059669,color:#fff,stroke:#047857
    classDef model fill:#7c3aed,color:#fff,stroke:#6d28d9
    classDef output fill:#d97706,color:#fff,stroke:#b45309

    FS["fact_sales"]
    FI["fact_inventory_snapshots"]
    FR["fact_replenishments"]

    subgraph DBT_MODELS ["dbt Incremental Models (run every 30 min)"]
        STOCKOUT["stockout_by_store_sku\nstockout_rate = count(is_stockout) / count(*)\nRolling 7-day window"]
        SELLTHRU["sell_through_rate\nSold / (Opening stock + Received)\nBy store, category, week"]
        MARGIN["margin_by_sku_store\n(Revenue - Cost) / Revenue\nWith promo impact split"]
        FILL["vendor_fill_rate\nqty_received / qty_ordered\nBy vendor, lead time bucket"]
        FORECAST_ACC["forecast_accuracy\nMAPS, RMSE vs actuals\nBy SKU cluster, season"]
    end

    FS --> SELLTHRU
    FS --> MARGIN
    FS --> FORECAST_ACC
    FI --> STOCKOUT
    FR --> FILL
    FR --> FORECAST_ACC

    STOCKOUT --> BI["BI Dashboard\nTableau / Looker\n(< 2s query via result cache)"]
    SELLTHRU --> BI
    MARGIN --> BI
    FILL --> BI
    FORECAST_ACC --> BI

    class FS,FI,FR fact
    class STOCKOUT,SELLTHRU,MARGIN,FILL,FORECAST_ACC model
    class BI output
```

---

## 8. Data Retention & Archival Policy

| Data | Hot Store | Retention | Archive |
|---|---|---|---|
| `sale_events` | Aurora (monthly partitions) | 90 days | S3 Parquet (7 years) |
| `inventory` snapshots | Aurora | Current state only | Snowflake hourly snapshots (2 years) |
| `purchase_orders` | Aurora | 2 years | S3 / Snowflake (7 years) |
| Kafka topics | MSK | 7 days (`sale-events`) | DLQ: 30 days |
| Forecast models | S3 | Latest 10 versions | Glacier after 1 year |
| EDI transaction files | S3 | 7 years | Glacier after 90 days |
| Redis cache | ElastiCache | TTL per key | No archive (ephemeral) |
| Snowflake facts | Snowflake | 2 years warm | Time-travel 90 days |
