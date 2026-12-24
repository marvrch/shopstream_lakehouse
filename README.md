# ShopStream Lakehouse

**Sales analytics with batch and event ingestion**

ShopStream processes historical sales records and simulated order events on Databricks and Delta Lake. Its batch pipeline prepares revenue, category, and customer analytics through Bronze, Silver, and Gold tables. A separate Lakeflow pipeline ingests event files and maintains a daily revenue materialized view.

[Sales dashboard](https://dbc-0496d6d7-cd08.cloud.databricks.com/dashboardsv3/01f1fb5338791c61bc8a2fba59c95eb6/published?o=2478764564945084) · [Dashboard PDF](Shopstream%20Lakehouse%20-%20Sales%20Overview%20Dashboard.pdf) · [Setup](#running-the-project)

## Architecture

Both processing paths store their tables in the `shopstream.core` Unity Catalog namespace. Each path retains its own Bronze tables and reporting outputs to preserve the record definitions of its source.

```mermaid
flowchart TB
    CSV("Historical CSV datasets")

    subgraph WORKSPACE["Databricks workspace"]
        direction TB

        JOBS("Lakeflow Jobs | Workspace orchestration")

        subgraph BATCH["Historical batch analytics"]
            direction TB
            RAW[("raw Volume | CSV files")]
            BB("Bronze tables")
            BS("Silver | Clean and deduplicate")
            BG("Gold | Revenue, categories, customers")
            DASH("Sales dashboard")

            RAW -->|"COPY INTO"| BB
            BB -->|"Notebook 02"| BS
            BS -->|"Notebook 03"| BG
            BG -->|"SQL queries"| DASH
        end

        subgraph EVENTS["File-based order events"]
            direction TB
            GEN("Event generator | Notebook 04")
            EV[("events Volume | orders_stream JSON")]

            subgraph LAKEFLOW["Lakeflow declarative pipeline"]
                direction TB
                PB("pipe_events_bronze | Auto Loader")
                PR("pipe_daily_revenue | Materialized view")
                PB -->|"Filter + daily aggregation"| PR
            end

            subgraph ALTERNATIVE["Alternative ingestion | Notebook 05"]
                direction TB
                AUTO("Auto Loader | availableNow")
                SB[("bronze_orders_stream")]
                AUTO --> SB
            end

            GEN -->|"JSON batches"| EV
            EV --> PB
            EV --> AUTO
        end

        JOBS -.->|"Batch notebook tasks"| BB
        JOBS -.->|"File arrival updates"| LAKEFLOW
    end

    CSV -->|"Upload source files"| RAW

    classDef source fill:#182b44,stroke:#5594cb,color:#e6edf3
    classDef process fill:#153d48,stroke:#56d4dd,color:#e6edf3
    classDef storage fill:#1b2230,stroke:#8b949e,color:#e6edf3
    classDef bronze fill:#3a271b,stroke:#c99765,color:#f2d4b5
    classDef silver fill:#25303c,stroke:#9ba9ba,color:#e6edf3
    classDef gold fill:#3f3217,stroke:#d4b04c,color:#f6e3a3
    classDef output fill:#382955,stroke:#bc8cff,color:#e6edf3

    class CSV source
    class JOBS,GEN,AUTO process
    class RAW,EV,SB storage
    class BB,PB bronze
    class BS silver
    class BG gold
    class DASH,PR output

    style WORKSPACE fill:#121b28,stroke:#58a6ff,stroke-width:2px,color:#e6edf3,rx:14px,ry:14px
    style BATCH fill:#252117,stroke:#c3a441,color:#e6edf3,rx:14px,ry:14px
    style EVENTS fill:#13262e,stroke:#56a9b5,color:#e6edf3,rx:14px,ry:14px
    style LAKEFLOW fill:#1c2338,stroke:#8b9fe0,color:#e6edf3,rx:14px,ry:14px
    style ALTERNATIVE fill:#22252b,stroke:#8b949e,color:#e6edf3,rx:14px,ry:14px

    linkStyle default stroke:#8b949e,stroke-width:1.5px
```

All processing shown runs in Databricks. Solid arrows show data movement; dashed arrows show workspace orchestration. Batch Gold tables feed the sales dashboard. The Lakeflow materialized view reads `pipe_events_bronze`, while notebook `05` writes its own independent `bronze_orders_stream` table.

| Source | Record key | Time field | Reporting output |
| --- | --- | --- | --- |
| Historical order lines | `order_line_id` | `order_ts` | Batch Gold tables and sales dashboard |
| Generated order events | `event_id` | `event_ts` | Lakeflow daily event revenue view |

The event workflow calculates revenue from its Bronze table. Historical sales and event revenue remain separate analytical outputs.

## Data Pipeline

### 1. Batch Processing

#### Bronze: Source Ingestion

The three synthetic datasets in [data/](data/) contain customer and product records alongside orders from January–June 2026. `COPY INTO` loads these files from `/Volumes/shopstream/core/raw/` into Delta tables.

| Source file | Target table |
| --- | --- |
| `orders_2026_h1.csv` | `shopstream.core.bronze_orders` |
| `customers.csv` | `shopstream.core.bronze_customers` |
| `products.csv` | `shopstream.core.bronze_products` |

`COPY INTO` skips files already loaded into the target by default, providing file-level idempotency across repeated ingestion runs. Silver processing handles duplicate records within the source data.

#### Silver: Data Quality and Standardization

The historical order data includes duplicate order lines, non-positive quantities, and inconsistent status casing.

| Table | Transformations |
| --- | --- |
| `silver_orders` | Retain the latest row per source `order_line_id`, filter for positive quantities, standardize IDs and statuses, cast numeric/timestamp fields, and calculate line revenue |
| `silver_customers` | Standardize customer details and convert signup dates |
| `silver_products` | Standardize product details, cast prices/costs, and calculate unit margin |

String transformations trim whitespace and convert empty strings to `NULL`. The notebook also includes Delta history inspection, deletion of cancelled orders, and a time travel query against the initial table version.

#### Gold: Analytical Tables

Gold calculations use completed orders.

| Table | Grain | Measures |
| --- | --- | --- |
| `gold_daily_revenue` | Order date | Distinct orders, units sold, revenue |
| `gold_category_performance` | Product category | Distinct orders, units sold, revenue, gross margin |
| `gold_customer_ltv` | Customer | Lifetime orders and revenue within the available history |

### 2. Event Processing

#### Event Feed

[04_stream_events.ipynb](04_stream_events.ipynb) generates newline-delimited JSON files in `/Volumes/shopstream/core/events/orders_stream/`. The default run produces **60 files of 25 events**, spaced approximately **5 seconds** apart, for 1,500 events over roughly five minutes plus file-writing time.

Each record contains a UUID `event_id`, order/customer/product identifiers, quantity, unit price, status, and a UTC `event_ts`. The generator supplies positive quantities, random prices, and weighted completed/cancelled statuses. It stops after the configured batches; another run adds a new set of events.

This feed represents a file-based application export using synthetic order data.

#### Lakeflow Transformations

The `shopstream_lakeflow` pipeline uses `from pyspark import pipelines as dp` to declare its datasets and dependencies.

| Dataset | Definition | Processing |
| --- | --- | --- |
| `pipe_events_bronze` | `@dp.table` + `spark.readStream.format("cloudFiles")` | Ingest JSON files into a Bronze streaming table |
| `pipe_daily_revenue` | `@dp.materialized_view` + `spark.read.table(...)` | Filter completed events and aggregate event count and revenue by `to_date(event_ts)` |

Lakeflow manages dataset execution order and Auto Loader schema/checkpoint state. Auto Loader resumes from the retained checkpoint and provides exactly-once file-processing semantics when writing to Delta Lake. Business-key deduplication across different source files requires separate rules.

The materialized view calculates revenue as `SUM(quantity * unit_price)`. Its `events` measure counts completed event rows.

#### Explicit Checkpointing

[05_streaming_bronze.ipynb](05_streaming_bronze.ipynb) provides a Structured Streaming implementation outside Lakeflow. It configures schema and checkpoint locations, uses `availableNow=True`, and writes available events to `shopstream.core.bronze_orders_stream` before stopping. This implementation uses its own target table and checkpoint.

## Orchestration

| Workload | Execution configuration | Operational status |
| --- | --- | --- |
| `shopstream_daily_batch` | Dependent notebook tasks: `bronze_ingestion` → `silver_layer` → `gold_layer`; daily schedule at 01:00 Asia/Makassar | Manual execution verified; schedule paused to limit compute usage |
| `shopstream_lakeflow` | Triggered pipeline updates on file arrival in the events location | File arrival trigger configured; execution verified |

Each file arrival-triggered update ingests available event files and refreshes the dependent revenue view, then stops after completing the update.

## Sales Dashboard

The published dashboard reports on the historical batch Gold tables. It covers total revenue, orders, units sold, and purchasing customers, with revenue trends, category revenue and gross margin, and customer lifetime revenue by signup channel.

A customer detail table ranks the top 10 customers by lifetime revenue within the available order history. The repository includes the [dashboard definition](ShopStream%20Sales.lvdash.json) for import into another Databricks workspace.

## Engineering Value

- **Repeatable file ingestion:** COPY INTO and Auto Loader track the source files already processed.
- **Data quality before reporting:** Silver deduplicates order lines, filters non-positive quantities, and standardizes fields before Gold calculations.
- **Explicit reporting grains:** historical order lines and generated events retain separate keys, timestamps, and analytical outputs.
- **Managed dependencies:** notebook tasks and Lakeflow dataset definitions make processing order explicit.

## Running the Project

<details>
<summary>Setup and execution</summary>

Use a Databricks workspace with Unity Catalog access and compute for SQL notebooks and Lakeflow pipelines.

### Workspace Configuration

The repository tracks notebooks and transformation source code. Databricks workspace settings define job tasks, pipeline source selection, and triggers. Recreate these execution settings when deploying to another workspace.

The `.gitignore` excludes workspace job and pipeline configuration exports:

```gitignore
*.dbjob.json
*.dbpipeline.json
```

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

</details>

<details>
<summary>Repository guide</summary>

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

</details>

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

**Acknowledgments:** Based on DataVidhya course material, with adaptations for Unity Catalog Volumes and the `pyspark.pipelines` API.
