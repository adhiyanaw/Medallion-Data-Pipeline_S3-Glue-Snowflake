# Medallion Data Pipeline: S3 → AWS Glue → Snowflake

A small end-to-end data engineering portfolio project demonstrating a medallion architecture (bronze/silver/gold) using AWS Glue for extraction and cleansing, and Snowflake for dimensional modeling.

## Architecture

```
S3 (raw)  →  AWS Glue (PySpark)  →  S3 (processed, Parquet)  →  Snowflake external stage  →  Snowflake (silver/gold)
```

| Layer | Tool | Responsibility |
|---|---|---|
| Raw / Bronze | S3 | Landing zone — vendor files stored as delivered, untouched |
| Cleansing | AWS Glue (PySpark) | Deduplication, data quality filtering, type casting |
| Processed | S3 (Parquet) | Clean, deduplicated files ready for warehouse load |
| Silver | Snowflake staging tables | 1:1 load of clean data via external stage + `COPY INTO` |
| Gold | Snowflake dimensional model | Star schema — joins, business rules, aggregates |

The design deliberately separates **technical cleanup** (Glue: dedup, DQ, typing) from **business modeling** (Snowflake: joins, dimensional modeling, business rules like excluding cancelled orders from revenue) — mirroring an ELT pattern where transformation-with-business-logic happens inside the warehouse rather than upstream.

## Source data

Three sample CSVs simulating a vendor delivery, intentionally including data quality issues to exercise the cleansing logic:

- `orders.csv` — fact-like data. Includes an exact duplicate row and a negative-quantity row.
- `customers.csv` — customer dimension.
- `products.csv` — product dimension.

## AWS Glue job (bronze → silver)

The PySpark job (`glue_job.py`):

- Deduplicates each table using `Window.partitionBy(...).orderBy(...)` + `row_number()` — equivalent to `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` in SQL.
- Applies a data quality filter on `orders`: rows with `quantity <= 0` are routed to a separate `orders_rejected/` path instead of being silently dropped (a lightweight quarantine pattern).
- Writes clean output to S3 as Parquet.

## Snowflake setup

1. **Storage integration** — connects Snowflake to the S3 `processed/` prefix via an IAM role trust relationship (not static credentials).
2. **External stage** — points at the processed S3 location, using the storage integration.
3. **Staging tables** — created with `INFER_SCHEMA` against the Parquet files, since Parquet carries its own embedded schema.
4. **Gold layer** — `dim_customers`, `dim_products`, `fct_orders` built with plain SQL, applying the business rule of excluding cancelled orders from revenue calculations.

```sql
CREATE OR REPLACE TABLE fct_orders AS
SELECT
    o."order_id",
    o."customer_id",
    o."product_id",
    o."quantity",
    o."status",
    p.UNIT_PRICE,
    o."quantity" * p.UNIT_PRICE AS line_revenue
FROM stg_orders o
JOIN dim_products p ON o."product_id" = p.PRODUCT_ID
WHERE o."status" != 'cancelled';
```

## Validation query

```sql
SELECT
    c.region,
    SUM(f.line_revenue) AS total_revenue,
    COUNT(DISTINCT f.order_id) AS total_orders
FROM fct_orders f
JOIN dim_customers c ON f.customer_id = c.customer_id
GROUP BY c.region
ORDER BY total_revenue DESC;
```

## Notable issues hit and resolved

Documenting these because the debugging process is arguably the more valuable part of the project.

**1. IAM ARN vs. S3 URI confusion**
An IAM policy `Resource` field was written as `arn:aws:s3:::s3://bucket/prefix/*`, mixing an ARN with an S3 URI. IAM policies require the ARN format (`arn:aws:s3:::bucket/prefix/*`); the `s3://` prefix is only valid in URI contexts (CLI, Spark reads). This caused a misleading `PATH_NOT_FOUND` error that looked like a missing file rather than a malformed permission.

**2. Storage integration External ID drift**
`CREATE OR REPLACE STORAGE INTEGRATION` regenerates the External ID every time it runs. Recreating the integration during setup left a stale External ID in the IAM role's trust policy, causing `sts:AssumeRole` to fail. Diagnosed by comparing `DESC INTEGRATION` output in Snowflake directly against the live IAM role state (`aws iam get-role`) via CLI — bypassing the console to rule out any UI display/caching ambiguity. Fixed by re-syncing both values in a single pass and allowing time for IAM propagation before retesting.

**3. Hive-style partitioning removes the partition column from file content**
Writing with `.partitionBy("order_date")` in Spark encodes the partition value in the S3 folder path (`order_date=2024-01-05/`) rather than inside the Parquet row data. A direct read of the file therefore showed no `order_date` field — not a data loss bug, but a structural consequence of how partitioned writes work. Also a useful reminder that partitioning a small dataset by a high-cardinality column (exact date) recreates the "small file problem" from the write side, not just the ingestion side — each partition value produces its own small file, which only pays off once individual partitions hold a meaningful amount of data.

## Tools used

AWS S3 · AWS Glue (PySpark) · AWS IAM · AWS Athena (validation) · Snowflake (external stage, storage integration, `COPY INTO`, `INFER_SCHEMA`)

## Possible extensions

- Add `dbt` on top of the Snowflake gold layer for tested, version-controlled transformations.
- Add a file manifest/checksum table to make ingestion idempotent against reprocessing.
- Reintroduce partitioning at a volume where it earns its keep, with a compaction step for small files.
