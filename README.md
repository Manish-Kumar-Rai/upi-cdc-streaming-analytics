# UPI Transactions CDC Streaming Analytics

An end-to-end, production-grade streaming data engineering pipeline built to process high-throughput Unified Payments Interface (UPI) transaction streams. Leveraging **PySpark Structured Streaming** and **Delta Lake Change Data Feed (CDF)**, this project demonstrates how to capture low-latency data mutations (INSERTS, UPDATES, DELETES) and perform idempotent, real-time hourly merchant financial aggregations under Unity Catalog governance.

## 📌 Architecture & Data Flow

Plaintext
```
┌────────────────────────┐
│   Mock CDC Generator   │
└───────────┬────────────┘
            │
            │ (Inserts, Updates, Deletes)
            ▼
┌──────────────────────────────────────┐
│       raw_upi_transactions        │◄── [ Delta Change Data Feed Enabled ]
└──────────────────┬───────────────────┘
                   │
                   │ (Streaming Micro-Batches)
                   ▼
┌──────────────────────────────────────┐
│     CDC-Aware Processing Engine      │◄── [ Structured Streaming + Multiplier Logic ]
└──────────────────┬───────────────────┘
                   │
                   │ (Idempotent MERGE on Composite Key)
                   ▼
┌──────────────────────────────────────┐
│        merchant_aggregations         │◄── [ Ready for BI Dashboards & KPIs ]
└──────────────────────────────────────┘
```


1\. **Mock CDC Generation Engine**: Simulates a live production transactional stream by emitting randomized batch mutations over pre-defined time blocks.

2\. **Raw Layer (Bronze)**: Transaction logs are securely ingested into `raw_upi_transactions`. This table is Delta CDF-enabled to natively track row-level operational flags (`_change_type`).

3\. **Stream Aggregation & Multiplier Logic**: A PySpark Structured Streaming query reads the raw change feed. To avoid costly table scans during state mutations (like updates or refunds), a mathematical multiplier logic ($+1$ for inserts/updates, $-1$ for deletes/refund corrections) is applied to handle metrics statefully and correctly.

4\. **Curated Serving Layer (Silver/Gold)**: Results are upserted into `merchant_aggregations` using an idempotent `MERGE INTO` operation over a composite key (`merchant_id`, `aggregation_date`, `aggregation_hour`).

---

## 🗂️ Data Catalog & Schema Definition

Managed under Databricks Unity Catalog within the `upi_transaction_catalog.default` schema structure:

### 1. `raw_upi_transactions_v1`
Captures granular, atomic transaction details including device, demographic, geo-location, and audit properties. It features automatic optimization and file compaction to prevent the "small file problem" in streaming environments.

* **Partitioned by**: `merchant_category`
* **Table Properties**: `delta.enableChangeDataFeed = true`, `delta.autoOptimize.optimizeWrite = true`, `delta.autoOptimize.autoCompact = true`

| Column | Type | Description |
| :--- | :--- | :--- |
| `transaction_id` | `string` | **PK**. Unique transaction identifier |
| `upi_id` | `string` | UPI ID of the payer (VPA) |
| `merchant_id` | `string` | Unique target merchant identifier |
| `merchant_name` | `string` | Display name of the business entity |
| `merchant_category` | `string` | **Partition Key**. Industry vertical (e.g., E-commerce, Food Delivery) |
| `transaction_amount` | `double` | Gross transaction value |
| `transaction_currency` | `string` | Transaction currency denomination (INR) |
| `transaction_timestamp`| `timestamp` | Exact wall-clock time of the event |
| `transaction_status` | `string` | Status (`completed`, `failed`, `initiated`, `refunded`) |
| `payment_method` | `string` | Payment channel used (e.g., UPI, QR Code) |
| `device_type` / `device_os` | `string` | Hardware profile and underlying operating system |
| `app_version` | `string` | Consumer-facing UPI app version string |
| `latitude` / `longitude` | `double` | Spatial geospatial coordinates for security profiling |
| `city` / `state` / `country`| `string` | Geographic lookup hierarchy paths |
| `customer_id` | `string` | Unique customer identifier |
| `age_group` / `gender` | `string` | Customer demographical classification groupings |
| `processing_fee` / `commission`| `double` | Operational overhead financial calculations |
| `created_at` / `updated_at` | `timestamp` | Audit fields mapping transactional processing ingestion |

### 2. `merchant_aggregations` (Hourly)
A highly optimized serving table tailored for low-latency BI tools and downstream operational analytics.

* **Grain**: `merchant_id` + `aggregation_date` + `aggregation_hour`
* **Partitioned by**: `merchant_category`
* **Key Fields**:
    * **Volume Metrics**: `total_transactions`, `successful_transactions`, `failed_transactions`, `refunded_transactions`
    * **Financial Metrics**: `total_transaction_amount`, `successful_transaction_amount`, `failed_transaction_amount`, `refunded_transaction_amount`, `net_transaction_amount`
    * **Operational Health**: `total_processing_fee`, `total_commission`, `success_rate`
    * **Customer Insights**: `unique_customers`, `first_transaction_timestamp`, `last_transaction_timestamp`

---

## 🚀 Key Engineering Implementations

### Delta Change Data Feed (CDF)
Instead of processing full table snapshots over fixed intervals, the pipeline configures:
```sql
ALTER TABLE upi_transaction_catalog.default.raw_upi_transactions
SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

```

This isolates changes ( `insert`, `update`, `preimage`, `delete`) per micro-batch, greatly slashing memory compute footprints.

### Multiplier Logic & Idempotency

To dynamically handle `DELETE`and `UPDATE`records smoothly inside streaming aggregations, records are mapped with financial sign corrections:

-   `insert`/`update_postimage` $\rightarrow$Multiplier:`+1`

-   `delete`/`update_preimage` $\rightarrow$Multiplier:`-1`

The pipeline uses `foreachBatch`to issue targeted `MERGE`commands against the target tables, ensuring exactly-once processing guarantees and preventing duplicates on job restarts.

### Fault Tolerance & Operational Storage

State tracking is isolated into cloud-native structured storage namespaces (** Volumes **):

-   `upi_transaction_catalog.default.volumes.checkpointlocation_upi`: Holds persistent stream query WAL states for rapid failure recovery.

-   `upi_transaction_catalog.default.volumes.upi_transaction_vol`: Stores auxiliary metadata manifests.

📈 Monitoring & Performance
---------------------------

The pipeline exhibits consistent execution intervals with minimal processing lag. Micro-batch intervals adapt dynamically based on source throughput fluctuations.

-   **Average Batch Duration** : ~1,000ms to 2,100ms during typical peak burst intervals.

-   **Input vs Processing Rate Balanced** : The consumer framework matches data generator outputs seamlessly with 0 rec/s residual queues upon stream convergence.

🛠️ Repository Directory Layout
-------------------------------

```
upi-cdc-streaming-analytics/
├── Notebooks/
│   ├── 01_Data_Generation.py         # Mock CDC Stream Driver Engine
│   └── 02_Streaming_Pipeline.py      # Core PySpark Structured Streaming Workload
├── Images/                           # Databricks UI & Performance Metric Snapshots
├── .gitignore
├── projectStructure.txt
└── README.md                         # Documentation

```

🏁 Deployment & Run Order
-------------------------

To run this pipeline in your own Databricks Workspace environment:

1.  **Prerequisites** : Ensure you have a cluster running Spark 3.x+ with a Unity Catalog metastore attached. Create a catalog named `upi_transaction_catalog`and a schema database called `default`.

2.  **Step 1: Deploy Tables** : Execute the DDL setup queries or let the streaming job infer schemas using the initial initialization blocks.

3.  **Step 2: Start Pipeline** : Run the `02_Streaming_Pipeline`notebook. It will transition to a waiting state, listening for stream checkpoints.

4.  **Step 3: Trigger CDC Engine** : Execute `01_Data_Generation.py`. It initializes a sample set of 20 transactions and continues mutating data inside 2-minute loops to mimic transaction processing lifecycles.
