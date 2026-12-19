# ShopStream Lakehouse

A Databricks lakehouse project that transforms e-commerce orders, customers, and products into sales analytics using Bronze, Silver, and Gold Delta tables.

**Status: In progress.** The batch pipeline and Gold layer dashboard are implemented. The next phase is streaming order events with Auto Loader and Spark Structured Streaming (`readStream`).

## Data Flow

The design brings historical CSV files and future live order events into the same governed lakehouse. The streaming branch below is planned.

```mermaid
flowchart TB
    subgraph batch["Batch ingestion - implemented"]
        CSV["Historical CSVs: 3 files, 6 months of orders"]
        RAW["Raw volume"]
        CSV --> RAW
    end

    subgraph streaming["Streaming ingestion - planned"]
        EVENTS["Live order events: JSON every few seconds"]
        EVOL["Events volume"]
        AUTO["Auto Loader with readStream"]
        EVENTS -.-> EVOL
        EVOL -.-> AUTO
    end

    subgraph lakehouse["Shared lakehouse: shopstream.core"]
        BRONZE["Bronze Delta tables"]
        SILVER["Silver Delta tables"]
        GOLD["Gold analytics tables"]
        BRONZE --> SILVER --> GOLD
    end

    RAW -->|COPY INTO| BRONZE
    AUTO -.->|Planned: same Bronze orders table| BRONZE
    GOLD --> DASH["Sales dashboard"]

    classDef source fill:#f3f4f6,stroke:#374151,color:#111827;
    classDef layer fill:#eff6ff,stroke:#2563eb,color:#1e40af;
    classDef gold fill:#dcfce7,stroke:#16a34a,color:#14532d;
    classDef planned fill:#fff7ed,stroke:#ea580c,color:#9a3412,stroke-dasharray:5 5;
    class CSV,RAW source;
    class BRONZE,SILVER layer;
    class GOLD,DASH gold;
    class EVENTS,EVOL,AUTO planned;
```

Solid arrows show the implemented batch flow. Dashed arrows show the planned streaming flow. Both ingestion paths are intended to share the catalog, Bronze orders table, and downstream Silver and Gold layers.

## Technology

| Component | Use |
| --- | --- |
| Databricks SQL notebooks | Batch ingestion, transformations, and aggregations |
| Unity Catalog and Volumes | Table namespace and source file storage |
| Delta Lake | Bronze, Silver, and Gold tables; DML and time travel |
| Databricks dashboard | Sales reporting from Gold tables |
| Auto Loader and Structured Streaming | Planned JSON event ingestion with `readStream` |

## Implemented Batch Pipeline

### 1. Bronze: Ingest Historical Data

Load three CSV files from `/Volumes/shopstream/core/raw/` using `COPY INTO`:

| Source file | Bronze table |
| --- | --- |
| `orders_2026_h1.csv` | `shopstream.core.bronze_orders` |
| `customers.csv` | `shopstream.core.bronze_customers` |
| `products.csv` | `shopstream.core.bronze_products` |

The notebook previews raw orders and checks row counts after ingestion.

### 2. Silver: Clean and Standardize

| Table | Transformations |
| --- | --- |
| `silver_orders` | Keep the latest row per source `order_line_id`; remove non-positive quantities; standardize IDs and statuses; cast numeric and timestamp fields; calculate line revenue |
| `silver_customers` | Standardize IDs, names, emails, locations, and signup channels; convert signup dates |
| `silver_products` | Standardize IDs and categories; cast prices and costs; calculate unit margin |

Text fields are trimmed, and empty strings become `NULL`. The notebook also demonstrates Delta table history, deletion of cancelled orders, and time travel to version 0.

### 3. Gold: Build Analytics Tables

All Gold tables use orders with `status = 'completed'`.

| Table | Grain | Measures |
| --- | --- | --- |
| `gold_daily_revenue` | Order date | Distinct orders, units sold, revenue |
| `gold_category_performance` | Product category | Distinct orders, units sold, revenue, gross margin |
| `gold_customer_ltv` | Customer | Lifetime orders and revenue within the available order history |

## Gold Layer Dashboard

[Open the Gold Layer Sales Dashboard](https://dbc-0496d6d7-cd08.cloud.databricks.com/dashboardsv3/01f1fb5338791c61bc8a2fba59c95eb6/published?o=2478764564945084)

The Sales Overview dashboard includes revenue, orders, units sold, purchasing customers, revenue trends, category performance, lifetime revenue by signup channel, and the top 10 customers by lifetime revenue.

- [Dashboard PDF](Shopstream%20Lakehouse%20-%20Sales%20Overview%20Dashboard.pdf)
- [Databricks dashboard definition](ShopStream%20Sales.lvdash.json)

## Repository Contents

| File | Purpose |
| --- | --- |
| [01_bronze_batch_ingestion.ipynb](01_bronze_batch_ingestion.ipynb) | Preview CSV files, ingest Bronze tables, and check row counts |
| [02_silver_layer.ipynb](02_silver_layer.ipynb) | Inspect data quality, build Silver tables, and demonstrate Delta DML and time travel |
| [03_gold_layer.ipynb](03_gold_layer.ipynb) | Build daily revenue, category performance, and customer lifetime revenue tables |
| [ShopStream Sales.lvdash.json](ShopStream%20Sales.lvdash.json) | Exported Databricks dashboard definition |
| [Shopstream Lakehouse - Sales Overview Dashboard.pdf](Shopstream%20Lakehouse%20-%20Sales%20Overview%20Dashboard.pdf) | PDF export of the Sales Overview dashboard |

## Run the Batch Pipeline

1. Import the three notebooks into a Databricks workspace with SQL compute and access to Unity Catalog.
2. Create or use the `shopstream` catalog, `core` schema, and `raw` volume.
3. Upload `orders_2026_h1.csv`, `customers.csv`, and `products.csv` to `/Volumes/shopstream/core/raw/`. Source CSV files are not included in this repository.
4. Run notebooks in order: `01_bronze_batch_ingestion` → `02_silver_layer` → `03_gold_layer`.
5. Import the dashboard definition and connect it to the Gold tables, or use the published dashboard link above.

## Next Phase: Streaming Order Events

- [ ] Land live order events as JSON files in an events volume.
- [ ] Use Auto Loader through `spark.readStream` to incrementally ingest events into Bronze.
- [ ] Configure schema tracking and checkpoints for the streaming ingestion.
- [ ] Extend the Silver and Gold processing to include incoming events.
- [ ] Validate the combined batch and streaming flow through the sales dashboard.
