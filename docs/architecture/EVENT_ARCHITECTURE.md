# Event Architecture

> Kafka topology, full event flows, saga state machine, DLQ handling,
> and store offline mode for the Merchandising Platform.

---

## 1. Kafka Topic Topology

All topics, partition strategy, consumer groups, and retention settings.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#d97706', 'primaryTextColor': '#ffffff', 'primaryBorderColor': '#b45309', 'lineColor': '#64748b', 'secondaryColor': '#fef3c7'}}}%%
graph LR
    classDef producer fill:#dc2626,color:#fff,stroke:#b91c1c,stroke-width:2px
    classDef topic fill:#d97706,color:#fff,stroke:#b45309,stroke-width:2px
    classDef consumer fill:#1e40af,color:#fff,stroke:#1e3a8a,stroke-width:2px
    classDef dlq fill:#374151,color:#fff,stroke:#1f2937,stroke-width:2px

    %% Producers
    P_INGEST["POS Ingest Service\n(Producer)"]
    P_INV["Inventory Service\n(Producer)"]
    P_REPLEN["Replenishment Service\n(Producer)"]
    P_VENDOR["Vendor Integration\n(Producer)"]
    P_DEBEZIUM["Debezium\nCDC Connector"]

    %% Topics
    subgraph KAFKA ["Apache Kafka — Amazon MSK (RF=3)"]
        T_SALE["sale-events\n120 partitions\nKey: store_id\nRetention: 7 days"]
        T_INV["inventory-updated\n120 partitions\nKey: store_id\nRetention: 7 days"]
        T_PO["po-events\n30 partitions\nKey: po_id\nRetention: 14 days"]
        T_VENDOR["vendor-ack\n30 partitions\nKey: vendor_id\nRetention: 14 days"]
        T_CDC_INV["cdc.inventory\n60 partitions\nKey: store_id\nRetention: 3 days"]
        T_CDC_SALES["cdc.sale_events\n120 partitions\nKey: store_id\nRetention: 3 days"]
        T_DLQ_SALE["dlq.sale-events\n30 partitions\nRetention: 30 days"]
        T_DLQ_INV["dlq.inventory-updated\n30 partitions\nRetention: 30 days"]
        T_DLQ_PO["dlq.po-events\n30 partitions\nRetention: 30 days"]
    end

    %% Consumer Groups
    CG_INV["inventory-consumer\ngroup\n(Inventory Service)"]
    CG_ANALYTICS["analytics-consumer\ngroup\n(Analytics Platform)"]
    CG_FORECAST["forecast-consumer\ngroup\n(Forecasting Engine)"]
    CG_REPLEN["replenishment-consumer\ngroup\n(Replenishment Service)"]
    CG_SNOW["snowflake-sink\ngroup\n(Kafka Connect)"]
    CG_DLQ["dlq-processor\ngroup\n(Ops / Manual Review)"]

    %% Producer → Topic
    P_INGEST -->|"exactly-once\ntransactional"| T_SALE
    P_INV --> T_INV
    P_REPLEN --> T_PO
    P_VENDOR --> T_VENDOR
    P_DEBEZIUM --> T_CDC_INV
    P_DEBEZIUM --> T_CDC_SALES

    %% Topic → Consumer Group
    T_SALE --> CG_INV
    T_SALE --> CG_ANALYTICS
    T_INV --> CG_FORECAST
    T_INV --> CG_REPLEN
    T_CDC_INV --> CG_SNOW
    T_CDC_SALES --> CG_SNOW

    %% DLQ flows
    CG_INV -->|"after 3 retries"| T_DLQ_SALE
    CG_REPLEN -->|"after 3 retries"| T_DLQ_INV
    T_DLQ_SALE --> CG_DLQ
    T_DLQ_INV --> CG_DLQ
    T_DLQ_PO --> CG_DLQ

    class P_INGEST,P_INV,P_REPLEN,P_VENDOR,P_DEBEZIUM producer
    class T_SALE,T_INV,T_PO,T_VENDOR,T_CDC_INV,T_CDC_SALES topic
    class T_DLQ_SALE,T_DLQ_INV,T_DLQ_PO dlq
    class CG_INV,CG_ANALYTICS,CG_FORECAST,CG_REPLEN,CG_SNOW consumer
    class CG_DLQ dlq
```

---

## 2. Happy-Path Event Flow — Full Sequence

End-to-end sequence from POS sale through to vendor purchase order confirmation.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'actorBkg': '#1e40af', 'actorTextColor': '#ffffff', 'actorBorderColor': '#1e3a8a', 'signalColor': '#64748b', 'signalTextColor': '#1e293b', 'labelBoxBkgColor': '#dbeafe', 'labelTextColor': '#1e293b', 'loopTextColor': '#1e293b'}}}%%
sequenceDiagram
    autonumber
    participant POS as 🖥️ POS Terminal
    participant GW as API Gateway
    participant INGEST as POS Ingest Svc
    participant REDIS as Redis Cache
    participant KAFKA as Kafka (MSK)
    participant INV as Inventory Svc
    participant AURORA as Aurora PostgreSQL
    participant REPLEN as Replenishment Svc
    participant VENDOR as Vendor Integration
    participant ERP as Vendor ERP

    Note over POS,GW: ① Sale Transaction
    POS->>GW: POST /v1/sale {store_id, sku_id, qty, price, pos_txn_id}
    GW->>GW: Validate JWT, rate limit check
    GW->>INGEST: Forward validated request

    Note over INGEST,REDIS: ② Deduplication
    INGEST->>REDIS: SET NX dedupe:{pos_txn_id} EX 86400
    REDIS-->>INGEST: OK (first time seen)

    Note over INGEST,KAFKA: ③ Publish SaleEvent (Exactly-Once)
    INGEST->>KAFKA: BEGIN TRANSACTION
    INGEST->>KAFKA: Publish SaleEvent {event_id, store_id, sku_id, qty, ts}
    KAFKA-->>INGEST: ACK (offset committed)
    INGEST->>KAFKA: COMMIT TRANSACTION
    INGEST-->>GW: 202 Accepted
    GW-->>POS: 202 Accepted

    Note over KAFKA,INV: ④ Inventory Update (Parallel consumers)
    par Inventory Consumer Group
        KAFKA->>INV: SaleEvent (inventory-consumer group)
        INV->>AURORA: SELECT last_event_id WHERE store_id=X AND sku_id=Y
        AURORA-->>INV: last_event_id (idempotency check)
        INV->>AURORA: UPDATE inventory SET qty_available = qty_available - sale.qty,<br/>last_event_id = sale.event_id WHERE store_id=X AND sku_id=Y
        AURORA-->>INV: 1 row updated
        INV->>REDIS: SET inv:{store_id}:{sku_id} {new_qty} EX 5
        INV->>KAFKA: Publish InventoryUpdated {store_id, sku_id, qty_available}
    and Analytics Consumer Group
        KAFKA->>ANALYTICS: SaleEvent → Snowflake CDC pipeline
    end

    Note over KAFKA,REPLEN: ⑤ Replenishment Check
    KAFKA->>REPLEN: InventoryUpdated event (replenishment-consumer group)
    REPLEN->>REDIS: GET forecast:{store_id}:{sku_id}
    REDIS-->>REPLEN: 30-day demand forecast
    REPLEN->>REPLEN: Calculate reorder_point =<br/>safety_stock + (avg_demand × lead_time)
    REPLEN->>REPLEN: Check qty_available < reorder_point

    alt Stock below reorder point
        Note over REPLEN,ERP: ⑥ Replenishment Saga
        REPLEN->>AURORA: INSERT INTO purchase_orders {po_id, store_id, vendor_id, status=CREATED}
        AURORA-->>REPLEN: PO created
        REPLEN->>AURORA: UPDATE inventory SET qty_reserved = qty_reserved + order_qty
        AURORA-->>REPLEN: Slot reserved
        REPLEN->>VENDOR: gRPC SendPO {po_id, vendor_id, line_items}
        VENDOR->>VENDOR: Select adapter (EDI vs REST)
        VENDOR->>ERP: EDI 850 PO / REST POST /orders
        ERP-->>VENDOR: EDI 855 ACK / HTTP 201 Created
        VENDOR->>KAFKA: Publish VendorAck {po_id, vendor_id, status=CONFIRMED}
        KAFKA->>REPLEN: VendorAck event
        REPLEN->>AURORA: UPDATE purchase_orders SET status=SENT, confirmed_at=NOW()
        Note over AURORA: PO fully committed
    else Stock sufficient
        Note over REPLEN: No action — stock level OK
    end
```

---

## 3. Replenishment Saga — State Machine

Choreography-based saga with compensating transactions at each step.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b', 'edgeLabelBackground': '#fff'}}}%%
stateDiagram-v2
    [*] --> ReplenishmentTriggered : InventoryUpdated event received\nqty < reorder_point

    ReplenishmentTriggered --> ReservingInventorySlot : Start Saga\nCalculate EOQ

    state ReservingInventorySlot {
        [*] --> SlotReserving
        SlotReserving --> SlotReserved : UPDATE inventory\nqty_reserved += order_qty
        SlotReserving --> SlotReserveFailed : DB error / constraint violation
    }

    ReservingInventorySlot --> CreatingPurchaseOrder : Slot reserved OK
    ReservingInventorySlot --> SagaFailed : Reservation failed\n(no compensation needed)

    state CreatingPurchaseOrder {
        [*] --> POInserting
        POInserting --> POCreated : INSERT purchase_orders\nstatus = CREATED
        POInserting --> POCreateFailed : DB error
    }

    CreatingPurchaseOrder --> SendingToVendor : PO created OK
    CreatingPurchaseOrder --> CompensatingSlot : PO create failed\n↩ Release slot

    state SendingToVendor {
        [*] --> POTransmitting
        POTransmitting --> VendorACKReceived : EDI 855 / Webhook\nVendor confirmed
        POTransmitting --> VendorRejected : EDI rejection / HTTP error\nAfter 3 retries
    }

    SendingToVendor --> MarkingPOSent : Vendor ACK received
    SendingToVendor --> CompensatingPO : Vendor rejected\n↩ Cancel PO + Release slot

    state MarkingPOSent {
        [*] --> POUpdating
        POUpdating --> POMarkedSent : UPDATE status = SENT\nconfirmed_at = NOW()
    }

    MarkingPOSent --> SagaCompleted : PO fully committed

    state CompensatingSlot {
        [*] --> SlotReleasing
        SlotReleasing --> SlotReleased : UPDATE inventory\nqty_reserved -= order_qty
    }

    state CompensatingPO {
        [*] --> POCancelling
        POCancelling --> VendorCancelSent : EDI 850 void / DELETE /orders
        VendorCancelSent --> POCancelled : Vendor acknowledged cancel
        POCancelling --> POCancelFailed : Vendor unreachable\n→ Manual review
    }

    CompensatingPO --> CompensatingSlot : PO cancelled
    CompensatingSlot --> SagaFailed : Compensation complete

    SagaCompleted --> [*] : ✅ Success\nPublish POConfirmed event
    SagaFailed --> DLQRouted : Publish to dlq.po-events\nAlert Ops team (SLA: 4h)
    DLQRouted --> [*] : Awaiting manual resolution
```

---

## 4. DLQ Handling — Retry & Dead Letter Flow

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#374151', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
flowchart TD
    classDef event fill:#d97706,color:#fff,stroke:#b45309
    classDef process fill:#1e40af,color:#fff,stroke:#1e3a8a
    classDef decision fill:#7c3aed,color:#fff,stroke:#6d28d9
    classDef success fill:#059669,color:#fff,stroke:#047857
    classDef failure fill:#dc2626,color:#fff,stroke:#b91c1c
    classDef ops fill:#374151,color:#fff,stroke:#1f2937

    EVT["📨 Event from Kafka Topic\n{event_id, payload, attempt_count}"]

    CONSUME["Consumer Processes Event\n(inventory-consumer, replenishment-consumer, etc.)"]

    SUCCESS{"Processing\nSucceeded?"}

    COMMIT["✅ Commit Offset\nEvent fully processed"]

    RETRY_WAIT["Exponential Backoff\nAttempt 1: wait 1s\nAttempt 2: wait 4s\nAttempt 3: wait 16s"]

    RETRY_CHECK{"attempt_count\n< 3?"}

    INCR["Increment attempt_count\nLog transient error\n+ correlation_id"]

    ENRICH_DLQ["Enrich DLQ Payload\n+ original_topic\n+ original_partition\n+ original_offset\n+ error_message\n+ stack_trace\n+ timestamp"]

    PUBLISH_DLQ["Publish to DLQ Topic\ndlq.{original_topic}\nRetention: 30 days"]

    ALERT["🔔 PagerDuty Alert\n+ Slack #ops-dlq channel\nInclude store_id + event_id"]

    OPS_REVIEW["👤 Ops Manual Review UI\nSLA: 4 hours\nView payload + error"]

    OPS_DECISION{"Ops Decision"}

    REPLAY["♻️ Replay Event\nRe-publish to original topic\nwith attempt_count reset"]

    DISCARD["🗑️ Discard\nMark as resolved\nAudit log entry"]

    ESCALATE["📋 Escalate\nJira ticket\nEngineering investigation"]

    METRIC["📊 Metrics\ndlq_depth gauge\nretry_rate counter\nresolution_time histogram"]

    EVT --> CONSUME
    CONSUME --> SUCCESS
    SUCCESS -->|"Yes"| COMMIT
    SUCCESS -->|"No"| RETRY_CHECK
    RETRY_CHECK -->|"Yes (< 3 attempts)"| INCR
    INCR --> RETRY_WAIT
    RETRY_WAIT --> CONSUME
    RETRY_CHECK -->|"No (exhausted)"| ENRICH_DLQ
    ENRICH_DLQ --> PUBLISH_DLQ
    PUBLISH_DLQ --> ALERT
    PUBLISH_DLQ --> METRIC
    ALERT --> OPS_REVIEW
    OPS_REVIEW --> OPS_DECISION
    OPS_DECISION -->|"Transient error\nfixed"| REPLAY
    OPS_DECISION -->|"Data invalid\nor expected"| DISCARD
    OPS_DECISION -->|"Bug found"| ESCALATE
    REPLAY --> CONSUME

    class EVT event
    class CONSUME,RETRY_WAIT,INCR,ENRICH_DLQ,PUBLISH_DLQ process
    class SUCCESS,RETRY_CHECK,OPS_DECISION decision
    class COMMIT,REPLAY,DISCARD success
    class ALERT,OPS_REVIEW,ESCALATE ops
    class METRIC failure
```

---

## 5. Store Offline Mode — Disconnect, Transact, Reconnect

How a store continues operating when connectivity to the platform is lost.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'actorBkg': '#1e40af', 'actorTextColor': '#ffffff', 'actorBorderColor': '#1e3a8a', 'signalColor': '#64748b', 'signalTextColor': '#1e293b', 'labelBoxBkgColor': '#fef3c7', 'noteBkgColor': '#fef3c7', 'noteTextColor': '#92400e'}}}%%
sequenceDiagram
    autonumber
    participant POS as 🖥️ POS Terminal\n(Local SQLite cache)
    participant NET as Network / VPN
    participant GW as API Gateway\n(Platform)
    participant INGEST as POS Ingest Svc
    participant REDIS as Redis Cache
    participant KAFKA as Kafka

    Note over POS,KAFKA: ─── ONLINE: Pre-cache loaded on startup ───
    GW->>POS: Sync active promotions → promo_cache.db
    GW->>POS: Sync current prices → price_cache.db
    GW->>POS: Sync basic stock levels → inv_cache.db

    Note over POS,NET: ─── NETWORK OUTAGE ───
    NET->>NET: ⚠️ Connection lost\n(detected via heartbeat timeout)
    POS->>POS: Switch to OFFLINE MODE\nUse local SQLite caches

    Note over POS: ─── OFFLINE TRANSACTIONS ───
    loop Offline sales (can be many hours)
        POS->>POS: Process sale using local price_cache.db
        POS->>POS: Queue SaleEvent to offline_queue.db\nWith unique pos_txn_id + timestamp
        POS->>POS: Update local inv_cache.db\n(local deduction only)
        POS-->>POS: Issue receipt to customer
    end

    Note over POS,KAFKA: ─── RECONNECTION & REPLAY ───
    NET->>NET: ✅ Connection restored
    POS->>GW: POST /v1/store/reconnect {store_id, last_sync_ts}
    GW-->>POS: 200 OK + current inventory snapshot

    POS->>POS: Order offline_queue.db by timestamp ASC
    loop Replay each queued SaleEvent (in order)
        POS->>GW: POST /v1/sale {store_id, sku_id, qty, price,\npos_txn_id, offline_ts}
        GW->>INGEST: Forward
        INGEST->>REDIS: SET NX dedupe:{pos_txn_id} EX 86400
        Note over INGEST,REDIS: Idempotency key prevents double-processing\nif POS retransmits already-seen txn
        alt First time seen
            REDIS-->>INGEST: OK — new event
            INGEST->>KAFKA: Publish SaleEvent
            KAFKA-->>INGEST: ACK
            INGEST-->>GW: 202 Accepted
            GW-->>POS: 202 Accepted\nPOS removes from offline_queue.db
        else Already processed (duplicate)
            REDIS-->>INGEST: nil — already exists
            INGEST-->>GW: 200 OK (idempotent)
            GW-->>POS: 200 OK\nPOS removes from offline_queue.db
        end
    end

    POS->>GW: GET /v1/inventory/{store_id} (full sync)
    GW-->>POS: Current inventory snapshot
    POS->>POS: Update local inv_cache.db\nwith authoritative platform values
    Note over POS: ✅ Back to ONLINE MODE\nOffline queue empty
```

---

## 6. Blue-Green Promotion Rollout — Event Flow

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
sequenceDiagram
    autonumber
    participant ADMIN as Merchandising Manager
    participant PRICE_API as Pricing Service API
    participant AURORA as Aurora PostgreSQL
    participant FF as Feature Flag Store\n(LaunchDarkly / Redis)
    participant REDIS as Redis Cache\n(per-store promo keys)
    participant POS as POS Terminals
    participant MONITOR as Monitoring\n(Grafana / Alerts)

    Note over ADMIN,REDIS: Phase 1 — Create & Shadow Test (5% stores)
    ADMIN->>PRICE_API: POST /v1/promotions {type, discount, valid_from, valid_to}
    PRICE_API->>AURORA: INSERT promotions record
    AURORA-->>PRICE_API: promo_id
    PRICE_API->>FF: Create flag promo:{promo_id} = {rollout_pct: 5, shadow_stores: [...]}
    PRICE_API-->>ADMIN: {promo_id, status: SHADOW}

    Note over FF,REDIS: Activate for 5% shadow stores
    FF->>REDIS: SET promo:{store_id} [promo_obj] for shadow stores only

    loop Monitor shadow stores (30 min window)
        MONITOR->>MONITOR: Check: error_rate < 0.1%\nrevenue_delta within ±2%\nprice_complaints = 0
    end

    alt Shadow stores healthy
        Note over ADMIN,POS: Phase 2 — Progressive Rollout
        ADMIN->>PRICE_API: POST /v1/promotions/{promo_id}/rollout {target_pct: 25}
        PRICE_API->>FF: Update flag rollout_pct = 25
        FF->>REDIS: SET promo:{store_id} for 25% of stores
        MONITOR->>MONITOR: Continue monitoring (15 min)

        ADMIN->>PRICE_API: POST /v1/promotions/{promo_id}/rollout {target_pct: 50}
        PRICE_API->>FF: Update flag rollout_pct = 50
        FF->>REDIS: SET promo:{store_id} for 50% of stores

        ADMIN->>PRICE_API: POST /v1/promotions/{promo_id}/rollout {target_pct: 100}
        PRICE_API->>FF: Update flag rollout_pct = 100
        FF->>REDIS: SET promo:{store_id} for ALL stores
        Note over POS: ✅ Full rollout — all 15K stores live
    else Issues detected
        Note over ADMIN,REDIS: Emergency Kill-Switch
        ADMIN->>PRICE_API: POST /v1/promotions/{promo_id}/rollout {target_pct: 0}
        PRICE_API->>FF: Set flag DISABLED
        FF->>REDIS: DEL promo:{store_id} for all stores (pipeline batch)
        Note over REDIS: Stores revert to fallback_price cache\n< 1 second propagation
        PRICE_API-->>ADMIN: {status: ROLLED_BACK}
    end
```

---

## 7. Event Schema Reference

### SaleEvent
```json
{
  "event_id":    "uuid",
  "pos_txn_id":  "string (POS-side idempotency key)",
  "store_id":    "uuid",
  "sku_id":      "uuid",
  "qty":         "integer",
  "price":       "decimal",
  "ts":          "ISO-8601 timestamp",
  "schema_version": "1"
}
```

### InventoryUpdated
```json
{
  "event_id":       "uuid",
  "sale_event_id":  "uuid (causation chain)",
  "store_id":       "uuid",
  "sku_id":         "uuid",
  "qty_available":  "integer",
  "qty_reserved":   "integer",
  "qty_in_transit": "integer",
  "ts":             "ISO-8601 timestamp",
  "schema_version": "1"
}
```

### POCreated
```json
{
  "event_id":      "uuid",
  "po_id":         "uuid",
  "store_id":      "uuid",
  "vendor_id":     "uuid",
  "status":        "CREATED | SENT | CONFIRMED | CANCELLED",
  "line_items": [
    { "sku_id": "uuid", "quantity": "integer", "unit_cost": "decimal" }
  ],
  "ts":            "ISO-8601 timestamp",
  "schema_version": "1"
}
```

### VendorAck
```json
{
  "event_id":       "uuid",
  "po_id":          "uuid",
  "vendor_id":      "uuid",
  "ack_type":       "CONFIRMED | REJECTED | PARTIAL",
  "edi_type":       "855 | WEBHOOK",
  "expected_at":    "ISO-8601 timestamp",
  "ts":             "ISO-8601 timestamp",
  "schema_version": "1"
}
```

---

## 8. Exactly-Once & Idempotency Strategy

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#1e40af', 'primaryTextColor': '#fff', 'lineColor': '#64748b'}}}%%
graph TD
    classDef problem fill:#dc2626,color:#fff,stroke:#b91c1c
    classDef solution fill:#059669,color:#fff,stroke:#047857
    classDef mechanism fill:#1e40af,color:#fff,stroke:#1e3a8a

    subgraph PRODUCER_SIDE ["Producer-Side Guarantees"]
        P1["Kafka Idempotent Producer\nenable.idempotence = true\nPrevents duplicate records on retry"]
        P2["Kafka Transactional API\nAtomic multi-topic writes\nExactly-once across topics"]
        P3["POS Dedupe Key\nRedis SET NX dedupe:{pos_txn_id}\nTTL: 24h\nPrevents replay attacks"]
    end

    subgraph CONSUMER_SIDE ["Consumer-Side Guarantees"]
        C1["Idempotent DB Update\nUPDATE ... WHERE last_event_id != event_id\nSafe to re-consume"]
        C2["At-Least-Once Consumption\nCommit offset AFTER processing\nRetry on failure → idempotency handles dupes"]
        C3["Saga Idempotency\npo_id as idempotency key\nInsert ON CONFLICT DO NOTHING"]
    end

    subgraph OUTCOME ["Practical Result"]
        O1["✅ No inventory double-deductions\n✅ No duplicate POs sent to vendors\n✅ No revenue loss from replay\n✅ Safe offline event replay"]
    end

    P1 --> O1
    P2 --> O1
    P3 --> O1
    C1 --> O1
    C2 --> O1
    C3 --> O1

    class P1,P2,P3 mechanism
    class C1,C2,C3 mechanism
    class O1 solution
```

---

## 9. SRE — Kafka Monitoring Targets

| Metric | Tool | Alert Threshold | Runbook |
|---|---|---|---|
| Consumer lag: `sale-events` | Kafka consumer lag metric → Prometheus | > 5,000 messages | Scale inventory-consumer pods |
| Consumer lag: `inventory-updated` | Prometheus | > 2,000 messages | Scale replenishment-consumer pods |
| DLQ topic depth (`dlq.*`) | CloudWatch → PagerDuty | > 0 messages | Manual review within 4 hours |
| MSK broker disk usage | CloudWatch | > 80% | Increase retention or add storage |
| Kafka producer error rate | APM (OpenTelemetry) | > 0.1% | Check broker health + network |
| CDC pipeline lag (Debezium) | Kafka Connect metrics | > 120 seconds | Restart Debezium connector |
| Snowflake Snowpipe backlog | Snowflake PIPE_STATUS | > 500 files | Scale Kafka Connect workers |
