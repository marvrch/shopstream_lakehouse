# ShopStream Lakehouse

**Sales analytics with batch and event ingestion**

ShopStream processes historical sales records and simulated order events on Databricks and Delta Lake. Its batch pipeline prepares revenue, category, and customer analytics through Bronze, Silver, and Gold tables. A separate Lakeflow pipeline ingests event files and maintains a daily revenue materialized view.

[Sales dashboard](https://dbc-0496d6d7-cd08.cloud.databricks.com/dashboardsv3/01f1fb5338791c61bc8a2fba59c95eb6/published?o=2478764564945084) · [Dashboard PDF](Shopstream%20Lakehouse%20-%20Sales%20Overview%20Dashboard.pdf) · [Getting started](#getting-started)

## Architecture

Both processing paths store their tables in the `shopstream.core` Unity Catalog namespace. Each path retains its own Bronze tables and reporting outputs to preserve the record definitions of its source.

```mermaid
flowchart TB
    subgraph batch["BATCH · HISTORICAL SALES"]
        CSV["CSV files · raw volume"] -->|COPY INTO| BB["Bronze tables"]
        BB --> BS["Silver tables"]
        BS --> BG["Gold tables"]
        BG --> DASH["Sales dashboard"]
    end

    subgraph events["EVENTS · LAKEFLOW"]
        GEN["Event generator"] --> EV["JSON files · events volume"]
        EV -->|Auto Loader| PB["pipe_events_bronze"]
        PB -->|Materialized view| PR["pipe_daily_revenue"]
    end

    classDef default fill:#ffffff,stroke:#cbd5e1,color:#1f2937,stroke-width:1px;
    classDef output fill:#0f172a,stroke:#0f172a,color:#ffffff;
    class DASH,PR output;
    style batch fill:#f8fafc,stroke:#e2e8f0,color:#475569;
    style events fill:#f8fafc,stroke:#e2e8f0,color:#475569;
    linkStyle default stroke:#94a3b8,stroke-width:1px;
```

| Source | Record key | Time field | Reporting output |
| --- | --- | --- | --- |
| Historical order lines | `order_line_id` | `order_ts` | Batch Gold tables and sales dashboard |
| Generated order events | `event_id` | `event_ts` | Lakeflow daily event revenue view |

The event workflow calculates revenue from its Bronze table. Historical sales and event revenue remain separate analytical outputs.

## Sales Dashboard

The published dashboard reports on the historical batch Gold tables. It covers total revenue, orders, units sold, and purchasing customers, with revenue trends, category revenue and gross margin, and customer lifetime revenue by signup channel.

A customer detail table ranks the top 10 customers by lifetime revenue within the available order history. The repository includes the [dashboard definition](ShopStream%20Sales.lvdash.json) for import into another Databricks workspace.

## Technology Stack

| Component | Application |
| --- | --- |
| Python and PySpark | Data generation and streaming ingestion |
| Databricks SQL | Batch ingestion, data validation, and analytical transformations |
| Unity Catalog and Volumes | Table namespace and source file storage |
| Delta Lake | Transactional tables, row-level DML, and time travel |
| Auto Loader | Incremental ingestion of JSON files |
| Lakeflow pipelines (`pyspark.pipelines`) | Declarative streaming tables and materialized views |
| Lakeflow Jobs | Batch task dependencies and file arrival triggers |
| Databricks dashboard | Sales reporting and visualization |

## Batch Processing

### Bronze: Source Ingestion

The three synthetic datasets in [data/](data/) contain customer and product records alongside orders from January–June 2026. `COPY INTO` loads these files from `/Volumes/shopstream/core/raw/` into Delta tables.

| Source file | Target table |
| --- | --- |
| `orders_2026_h1.csv` | `shopstream.core.bronze_orders` |
| `customers.csv` | `shopstream.core.bronze_customers` |
| `products.csv` | `shopstream.core.bronze_products` |

`COPY INTO` skips files already loaded into the target by default, providing file-level idempotency across repeated ingestion runs. Silver processing handles duplicate records within the source data.

### Silver: Data Quality and Standardization

The historical order data includes duplicate order lines, non-positive quantities, and inconsistent status casing.

| Table | Transformations |
| --- | --- |
| `silver_orders` | Retain the latest row per source `order_line_id`, filter for positive quantities, standardize IDs and statuses, cast numeric/timestamp fields, and calculate line revenue |
| `silver_customers` | Standardize customer details and convert signup dates |
| `silver_products` | Standardize product details, cast prices/costs, and calculate unit margin |

String transformations trim whitespace and convert empty strings to `NULL`. The notebook also includes Delta history inspection, deletion of cancelled orders, and a time travel query against the initial table version.

### Gold: Analytical Tables

Gold calculations use completed orders.

| Table | Grain | Measures |
| --- | --- | --- |
| `gold_daily_revenue` | Order date | Distinct orders, units sold, revenue |
| `gold_category_performance` | Product category | Distinct orders, units sold, revenue, gross margin |
| `gold_customer_ltv` | Customer | Lifetime orders and revenue within the available history |

## Event Processing

### Event Feed

[04_stream_events.ipynb](04_stream_events.ipynb) generates newline-delimited JSON files in `/Volumes/shopstream/core/events/orders_stream/`. The default run produces **60 files of 25 events**, spaced approximately **5 seconds** apart, for 1,500 events over roughly five minutes plus file-writing time.

Each record contains a UUID `event_id`, order/customer/product identifiers, quantity, unit price, status, and a UTC `event_ts`. The generator supplies positive quantities, random prices, and weighted completed/cancelled statuses. It stops after the configured batches; another run adds a new set of events.

This feed represents a file-based application export using synthetic order data.

### Lakeflow Transformations

The `shopstream_lakeflow` pipeline uses `from pyspark import pipelines as dp` to declare its datasets and dependencies.

| Dataset | Definition | Processing |
| --- | --- | --- |
| `pipe_events_bronze` | `@dp.table` + `spark.readStream.format("cloudFiles")` | Ingest JSON files into a Bronze streaming table |
| `pipe_daily_revenue` | `@dp.materialized_view` + `spark.read.table(...)` | Filter completed events and aggregate event count and revenue by `to_date(event_ts)` |

Lakeflow manages dataset execution order and Auto Loader schema/checkpoint state. Auto Loader resumes from the retained checkpoint and provides exactly-once file-processing semantics when writing to Delta Lake. Business-key deduplication across different source files requires separate rules.

The materialized view calculates revenue as `SUM(quantity * unit_price)`. Its `events` measure counts completed event rows.

### Explicit Checkpointing

[05_streaming_bronze.ipynb](05_streaming_bronze.ipynb) provides a Structured Streaming implementation outside Lakeflow. It configures schema and checkpoint locations, uses `availableNow=True`, and writes available events to `shopstream.core.bronze_orders_stream` before stopping. This implementation uses its own target table and checkpoint.

## Orchestration

| Workload | Execution configuration | Operational status |
| --- | --- | --- |
| `shopstream_daily_batch` | Dependent notebook tasks: `bronze_ingestion` → `silver_layer` → `gold_layer`; daily schedule at 01:00 Asia/Makassar | Manual execution verified; schedule paused to limit compute usage |
| `shopstream_lakeflow` | Triggered pipeline updates on file arrival in the events location | File arrival trigger configured; execution verified |

Each file arrival-triggered update ingests available event files and refreshes the dependent revenue view, then stops after completing the update.

### Workspace Configuration

The repository tracks notebooks and transformation source code. Databricks workspace settings define job tasks, pipeline source selection, and triggers. Recreate these execution settings when deploying to another workspace.

The `.gitignore` excludes workspace job and pipeline configuration exports:

```gitignore
*.dbjob.json
*.dbpipeline.json
```

## Repository Structure

| Path | Contents |
| --- | --- |
| [data/](data/) | Historical customer, product, and order CSV files |
| [script/generate_seed_data.py](script/generate_seed_data.py) | Reproducible historical dataset generator |
| [script/stream_events_notebook.py](script/stream_events_notebook.py) | Databricks source version of the event generator |
| [01_bronze_batch_ingestion.ipynb](01_bronze_batch_ingestion.ipynb) | Batch ingestion and row count checks |
| [02_silver_layer.ipynb](02_silver_layer.ipynb) | Data quality transformations, Delta DML, and time travel |
| [03_gold_layer.ipynb](03_gold_layer.ipynb) | Revenue, category, and customer analytical tables |
| [04_stream_events.ipynb](04_stream_events.ipynb) | Synthetic event file generation |
| [05_streaming_bronze.ipynb](05_streaming_bronze.ipynb) | Auto Loader ingestion with explicit checkpointing |
| [shopstream_lakeflow/transformations/pipe_events_bronze.py](shopstream_lakeflow/transformations/pipe_events_bronze.py) | Lakeflow Bronze streaming table |
| [shopstream_lakeflow/transformations/pipe_daily_revenue.py](shopstream_lakeflow/transformations/pipe_daily_revenue.py) | Lakeflow daily revenue materialized view |
| [.gitignore](.gitignore) | Git exclusions for workspace configuration exports |

## Getting Started

Use a Databricks workspace with Unity Catalog access and compute for SQL notebooks and Lakeflow pipelines.

### Batch Analytics

1. Import or clone the repository into the workspace.
2. Create the `shopstream` catalog, `core` schema, and `raw` volume.
3. Upload the three CSV files from `data/` to `/Volumes/shopstream/core/raw/`.
4. Run notebooks `01` → `02` → `03`, or configure the dependent notebook tasks listed under Orchestration.
5. Import `ShopStream Sales.lvdash.json` and select the Gold tables and an appropriate SQL warehouse.

### Event Pipeline

1. Create the `events` volume under `shopstream.core` and the `orders_stream/` directory.
2. Create a Lakeflow pipeline named `shopstream_lakeflow` with `shopstream.core` as its target namespace.
3. Add both Python files from `shopstream_lakeflow/transformations/` as pipeline source files.
4. Configure triggered execution with an **On file arrival** trigger monitoring `/Volumes/shopstream/core/events/orders_stream/`.
5. Run `04_stream_events.ipynb`, then inspect `pipe_events_bronze` and `pipe_daily_revenue` in the pipeline graph or Catalog Explorer.

For the explicit checkpointing implementation, run notebook `05` after generating events and inspect `bronze_orders_stream`.

## References

- [Databricks: COPY INTO](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/copy-into/)
- [Databricks: Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader)
- [Databricks: Pipeline execution modes](https://docs.databricks.com/aws/en/ldp/concepts/pipeline-mode)

**Acknowledgments:** Based on DataVidhya course material, with adaptations for Unity Catalog Volumes and the `pyspark.pipelines` API.
