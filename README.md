# 🚀 PySpark Real-Time Scenarios — Databricks

This folder contains **6 real-world PySpark scenarios** implemented on Databricks, covering production-grade data engineering patterns used in industry. Each scenario solves a specific business problem using PySpark, Delta Lake, and Databricks features.

| File | Scenario | Key Technique |
|---|---|---|
| `scenario_1.py` | Product catalog upserts | Delta Lake MERGE, ROW_NUMBER() dedup |
| `scenario_2.py` | Incremental file ingestion | Spark Structured Streaming, trigger(once=True) |
| `scenario_3.py` | JSON flattening | Dot notation, explode(), nested struct/array |
| `scenario_4.py` | Reusable transformation class | Python OOP, DataValidation class |
| `scenario_5.py` | SCD Type 2 for customers | Dual-MERGE pattern, active/startTime/endTime |
| `my_transformation.py` | Delta Live Tables pipeline | @dlt.table, create_auto_cdc_flow, SCD Type 2 |

---

## Table of Contents

1. [Scenario 1 — Delta Lake Upserts](#scenario-1--delta-lake-upserts)
2. [Scenario 2 — Spark Structured Streaming](#scenario-2--spark-structured-streaming)
3. [Scenario 3 — JSON Flattening](#scenario-3--json-flattening)
4. [Scenario 4 — Reusable Python Class](#scenario-4--reusable-python-class)
5. [Scenario 5 — SCD Type 2 in PySpark](#scenario-5--scd-type-2-in-pyspark)
6. [Scenario 6 — Delta Live Tables (DLT)](#scenario-6--delta-live-tables-dlt)
7. [Interview Quick Reference](#interview-quick-reference)

---

## Scenario 1 — Delta Lake Upserts

**File:** `scenario_1.py`

**Business Problem:** A retail company receives daily product catalog updates. New products must be inserted, changed products must be updated, and the pipeline must not create duplicates.

### Step 1: Deduplication with ROW_NUMBER()

Before upserting, deduplicate the source data — a product may appear multiple times if it was updated multiple times in the same batch. Keep only the latest version per product.

```python
from pyspark.sql.window import Window
from pyspark.sql.functions import *

# Partition by product id, order by most recent update first
# row_number() == 1 keeps only the latest version per product
df = df.withColumn("dedup",
    row_number().over(Window.partitionBy("id").orderBy(desc("updatedDate")))
)
df = df.filter(col("dedup") == 1).drop("dedup")
```

### Step 2: Initial Load vs Incremental MERGE

```python
from delta.tables import DeltaTable

if len(dbutils.fs.ls("/path/to/products_sink/")) > 0:
    # INCREMENTAL LOAD — Delta MERGE (upsert)
    dlt_obj = DeltaTable.forPath(spark, "/path/to/products_sink/")
    dlt_obj.alias("trg").merge(
        df.alias("src"),
        "src.id = trg.id"                                    # match on natural key
    ).whenMatchedUpdateAll(
        condition="src.updatedDate >= trg.updatedDate"       # only update if source is newer
    ).whenNotMatchedInsertAll(                               # insert brand-new products
    ).execute()
else:
    # INITIAL LOAD — write full DataFrame as first Delta table
    df.write.format("delta").mode("overwrite").save("/path/to/products_sink/")
```

### Key Concepts

| Concept | Explanation |
|---|---|
| `DeltaTable.forPath()` | Creates a reference to an existing Delta table for MERGE operations |
| `whenMatchedUpdateAll(condition)` | Updates all columns when match found AND condition is true |
| `whenNotMatchedInsertAll()` | Inserts the entire source row when no match found |
| `condition="src.updatedDate >= trg.updatedDate"` | Safety guard — prevents older data overwriting newer |

> 💡 **Interview Tip:** "Why check `src.updatedDate >= trg.updatedDate` in the MERGE condition?" — This prevents late-arriving or out-of-order records from overwriting a newer version already in the target. Without this guard, a delayed record could roll back a product to an older state.

> 💡 **Interview Tip:** "Why deduplicate before the MERGE?" — If the source has two rows for the same product (e.g., two updates in one batch), the MERGE would try to match both against the same target row, causing a "multiple source rows match one target row" error in Delta Lake.

---

## Scenario 2 — Spark Structured Streaming

**File:** `scenario_2.py`

**Business Problem:** A retail company receives daily sales files from multiple stores. Instead of reprocessing all historical files every day, only newly arrived files should be loaded incrementally.

### Batch vs Streaming Read

```python
# BATCH — reads ALL files in the folder at once (no incremental tracking)
df_batch = spark.read.format("csv").schema(my_schema).load("/path/to/source/")

# STREAMING — tracks which files have been processed via checkpoint
# Only NEW files added after the last checkpoint are processed
df = spark.readStream.format("csv").schema(my_schema).load("/path/to/source/")
```

### Streaming Write with trigger(once=True)

```python
df.writeStream.format("delta") \
    .option("checkpointLocation", "/path/to/checkpoint/") \  # tracks processed files
    .option("mergeSchema", "True") \                          # handles schema evolution
    .trigger(once=True) \                                     # process new data, then stop
    .start("/path/to/sink/")
```

### Key Concepts

| Concept | Explanation |
|---|---|
| `readStream` | Monitors source folder — only processes new files since last checkpoint |
| `checkpointLocation` | Stores stream state — enables resume after restart without reprocessing |
| `trigger(once=True)` | Process all available new data in one batch, then stop the stream |
| `mergeSchema=True` | Automatically adds new columns from incoming files to the Delta table |

### trigger(once=True) — The Incremental Batch Pattern

`trigger(once=True)` is the bridge between streaming and batch:
- Run on a **schedule** (e.g., daily cron job or Databricks job)
- Each run processes **only new files** since the last run (tracked by checkpoint)
- The stream **stops automatically** after processing — no always-on cluster needed
- Cost-efficient: pay only for the time the job runs, not 24/7

```
Day 1: files [A, B, C] → processed → checkpoint updated
Day 2: files [D, E] arrive → trigger(once=True) processes only [D, E] → stops
Day 3: files [F] arrives → trigger(once=True) processes only [F] → stops
```

> 💡 **Interview Tip:** "What is the difference between `trigger(once=True)` and `trigger(availableNow=True)`?" — Both process all available data and stop. `availableNow` (Spark 3.3+) is more efficient — it processes data in multiple micro-batches for better parallelism, while `once=True` processes everything in a single micro-batch.

> 💡 **Interview Tip:** "Why is a schema required for Structured Streaming?" — `inferSchema` requires reading the data first, but streaming reads are lazy and continuous. You must provide the schema upfront so Spark knows the structure before any data arrives.

---

## Scenario 3 — JSON Flattening

**File:** `scenario_3.py`

**Business Problem:** An e-commerce platform receives customer orders as nested JSON. The nested structure must be flattened into a relational tabular format for data warehouse storage.

### Understanding Nested JSON Structure

```json
{
  "order_id": 1001,
  "customer": {                    // ← nested STRUCT
    "customer_id": 1,
    "email": "alice@example.com",
    "location": "New York"
  },
  "items": [                       // ← ARRAY of structs
    {"product_id": 501, "qty": 2},
    {"product_id": 502, "qty": 1}
  ],
  "delivery_updates": [            // ← ARRAY of strings
    "dispatched", "in-transit", "delivered"
  ]
}
```

### Step 1: Flatten Nested STRUCT with Dot Notation

```python
# "customer.customer_id" extracts the nested field using dot notation
# drop("customer") removes the original nested struct column
df_cust = df.select(
    "customer.customer_id",
    "customer.email",
    "customer.location",
    "*"                    # keep all other top-level columns
).drop("customer")
```

### Step 2: Explode ARRAY Fields

```python
# explode() creates one row per array element
# Chaining two explodes multiplies rows:
# 3 delivery_updates × 2 items = 6 rows per order
df_flat = df_cust \
    .withColumn("delivery_updates", explode("delivery_updates")) \
    .withColumn("items", explode("items")) \
    .select("*")
```

### Row Multiplication from explode()

| Original rows | delivery_updates array size | items array size | Rows after explode |
|---|---|---|---|
| 1 | 3 | 2 | 6 |
| 1 | 1 | 5 | 5 |

### Struct vs Array Flattening

| Data type | Flattening method | Example |
|---|---|---|
| `StructType` (nested object) | Dot notation in `select()` | `"customer.email"` |
| `ArrayType` (list) | `explode()` | `explode("items")` |
| `MapType` (key-value pairs) | `explode()` or `map_keys()`/`map_values()` | `explode("attributes")` |

> 💡 **Interview Tip:** "What is the difference between `explode()` and `posexplode()`?" — `explode()` creates one row per element. `posexplode()` creates one row per element AND adds a position column (index) — useful when you need to know the original position of each element in the array.

> 💡 **Interview Tip:** Always check `df.schema` before flattening to understand the nested structure. Look for `StructType` (use dot notation) and `ArrayType` (use `explode()`).

---

## Scenario 4 — Reusable Python Class

**File:** `scenario_4.py`

**Business Problem:** Multiple notebooks need the same deduplication and null-removal logic. Instead of copy-pasting code, encapsulate it in a reusable Python class.

### The DataValidation Class

```python
from pyspark.sql.functions import *
from pyspark.sql.window import Window

class DataValidation:

    def __init__(self, df):
        self.df = df  # store DataFrame as instance variable

    def dedup(self, keyCol, cdcCol):
        """Keep only the latest record per key based on a CDC column."""
        df = self.df.withColumn("dedup",
            row_number().over(Window.partitionBy(keyCol).orderBy(desc(cdcCol)))
        )
        return df.filter(col("dedup") == 1).drop("dedup")

    def removeNulls(self, nullCol):
        """Remove rows where the specified column is NULL."""
        return self.df.filter(col(nullCol).isNotNull())
```

### Usage

```python
# Instantiate with a DataFrame
cls_obj = DataValidation(df)

# Deduplicate — keep latest order per order_id based on order_date
df_dedup = cls_obj.dedup("order_id", "order_date")

# Remove nulls — drop rows where amount is NULL
df_clean = cls_obj.removeNulls("amount")
```

### Why Use a Class Instead of Functions?

| Approach | Pros | Cons |
|---|---|---|
| Copy-paste code | Quick | Bugs must be fixed in every notebook |
| Standalone functions | Reusable | No state, harder to group related functions |
| **Python class** | Reusable, grouped, testable, stateful | Slightly more setup |

Benefits of the class pattern:
- **Reusability**: import once, use everywhere — no copy-paste
- **Consistency**: all notebooks use identical logic — no divergence
- **Maintainability**: fix a bug in one place, all notebooks benefit
- **Testability**: unit-test each method independently with mock DataFrames

> 💡 **Interview Tip:** "How would you share this class across multiple Databricks notebooks?" — Store it in a Python file in a Databricks Repo or DBFS, then use `%run /path/to/file` or install it as a Python package (wheel file) and `import` it. For production, packaging as a wheel and installing via cluster libraries is the recommended approach.

---

## Scenario 5 — SCD Type 2 in PySpark

**File:** `scenario_5.py`

**Business Problem:** A retail company needs to track the full history of customer changes (email, city, country) for accurate historical reporting.

### SCD Type 2 Table Structure

Three extra columns are added to track versions:

| Column | Active value | Expired value | Purpose |
|---|---|---|---|
| `startTime` | `current_timestamp()` | unchanged | When this version became active |
| `endTime` | `CAST('3000-01-01' AS TIMESTAMP)` | `current_timestamp()` | When this version was superseded |
| `active` | `'Y'` | `'N'` | Quick filter for current records |

### The Dual-MERGE Pattern

SCD Type 2 requires **two sequential MERGE statements**:

#### MERGE-1: Expire Changed Records

```sql
-- Find active rows in target that have changed in source → mark as expired
MERGE INTO DimCustomers AS trg
USING src AS src
ON trg.id = src.id AND trg.active = 'Y'   -- only look at active rows

WHEN MATCHED AND (
    src.email <> trg.email OR
    src.city <> trg.city OR
    src.country <> trg.country OR
    src.modifiedDate <> trg.modifiedDate
) THEN UPDATE SET
    trg.endTime = current_timestamp(),    -- record when this version expired
    trg.active = 'N'                      -- mark as historical
```

#### MERGE-2: Insert New Active Version

```sql
-- After MERGE-1, changed rows have active='N' → they no longer match the condition
-- So updated customers fall into WHEN NOT MATCHED → INSERT as new active rows
MERGE INTO DimCustomers AS trg
USING src AS src
ON src.id = trg.id AND trg.active = 'Y'

WHEN NOT MATCHED THEN INSERT *   -- inserts new customers AND updated customers
```

### Before and After Example

**Before** (initial load):

| id | email | city | active | startTime | endTime |
|---|---|---|---|---|---|
| 1 | john@old.com | New York | Y | 2024-01-01 | 3000-01-01 |

**After** customer 1 changes email:

| id | email | city | active | startTime | endTime |
|---|---|---|---|---|---|
| 1 | john@old.com | New York | **N** | 2024-01-01 | **2024-07-01** |
| 1 | **john@new.com** | New York | **Y** | **2024-07-01** | **3000-01-01** |

Both versions preserved — full history maintained.

> 💡 **Interview Tip:** "Why are two MERGEs needed for SCD Type 2?" — You can't expire a row AND insert a new version in the same MERGE statement for the same key. MERGE-1 expires the old row (sets `active='N'`). MERGE-2 then inserts the new version — because the old row is now `active='N'`, it no longer matches the join condition, so the new version falls into `WHEN NOT MATCHED → INSERT`.

> 💡 **Interview Tip:** "What is the sentinel value `3000-01-01` for `endTime`?" — It represents "no end date" (currently active). Using a far-future date instead of NULL makes date comparisons simpler: `WHERE endTime > current_date()` or `WHERE active = 'Y'`. NULL would require `IS NULL` checks everywhere.

---

## Scenario 6 — Delta Live Tables (DLT)

**File:** `New Pipeline 2026-05-02 16_13/transformations/my_transformation.py`

**Business Problem:** Automate the full pipeline — raw ingestion → enrichment → SCD Type 2 dimension — using Databricks Delta Live Tables for reliability, monitoring, and automatic retries.

### What is Delta Live Tables (DLT)?

DLT is a Databricks framework for building **declarative, reliable data pipelines**. Instead of writing imperative code (do this, then that), you declare what each table should contain and DLT manages execution order, retries, and monitoring.

### DLT Pipeline Structure

```python
import dlt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# LAYER 1: Raw ingestion — stream from source table
@dlt.table(name="customers_raw")
def customers_raw():
    # readStream.table() — continuously reads new records from the source table
    return spark.readStream.table("pyspark_cata.source.customers")

# LAYER 2: Enrichment — deduplicate using ROW_NUMBER()
@dlt.table(name="customers_enrich")
def customers_enrich():
    df = spark.read.table("customers_raw")
    df = df.withColumn("dedup",
        row_number().over(Window.partitionBy("id").orderBy(desc("modifiedDate")))
    )
    return df.where(col("dedup") == 1).drop("dedup")

# LAYER 3: SCD Type 2 dimension — DLT handles the dual-MERGE automatically
dlt.create_streaming_table(name="customers_dim")
dlt.create_auto_cdc_flow(
    target="customers_dim",
    source="customers_enrich",
    keys=["id"],                    # natural key for matching
    sequence_by="modifiedDate",     # CDC column to determine record order
    stored_as_scd_type=2            # DLT handles the dual-MERGE pattern automatically
)
```

### @dlt.table vs Manual Pipeline

| Feature | Manual PySpark | Delta Live Tables |
|---|---|---|
| Execution order | Manual (you manage dependencies) | Automatic (DLT resolves DAG) |
| Error handling | Manual try/except | Automatic retries with lineage |
| Data quality | Manual checks | Built-in `@dlt.expect` constraints |
| Monitoring | Spark UI | DLT pipeline UI with event log |
| SCD Type 2 | Manual dual-MERGE | `create_auto_cdc_flow(stored_as_scd_type=2)` |

### create_auto_cdc_flow Parameters

| Parameter | Description |
|---|---|
| `target` | The Delta table to write to |
| `source` | The streaming source table |
| `keys` | Natural key columns for matching records |
| `sequence_by` | Column used to order versions (CDC column) |
| `stored_as_scd_type` | `1` = overwrite, `2` = full history |

> 💡 **Interview Tip:** "What is the advantage of DLT over manual PySpark pipelines?" — DLT provides automatic dependency resolution (no need to manually order notebook runs), built-in data quality constraints (`@dlt.expect`), automatic retries on failure, and a visual pipeline monitoring UI. `create_auto_cdc_flow` eliminates the need to write the dual-MERGE pattern manually for SCD Type 2.

---

## Interview Quick Reference

A self-contained cheat sheet — read this the night before an interview.

---

### Delta Lake MERGE (Upsert)
- `DeltaTable.forPath(spark, path)` — reference an existing Delta table for MERGE.
- `.whenMatchedUpdateAll(condition)` — update all columns when match found AND condition true.
- `.whenNotMatchedInsertAll()` — insert entire source row when no match found.
- Always deduplicate source before MERGE — multiple source rows matching one target row causes an error.
- Safety guard: `condition="src.updatedDate >= trg.updatedDate"` prevents older data overwriting newer.

### Structured Streaming
- `readStream` vs `read` — readStream tracks processed files via checkpoint; read processes all files every time.
- `checkpointLocation` — stores stream state; enables resume without reprocessing on restart.
- `trigger(once=True)` — process all new data in one batch then stop. Use for scheduled incremental loads.
- Schema must be defined explicitly for streaming — `inferSchema` is not supported.
- `mergeSchema=True` — allows new columns in incoming files to be added to the Delta table automatically.

### JSON Flattening
- Nested `StructType` → flatten with dot notation: `df.select("customer.email")`.
- `ArrayType` → flatten with `explode()` — creates one row per array element.
- Chaining two `explode()` calls multiplies rows: N × M rows per original row.
- `posexplode()` — like `explode()` but also returns the array index position.
- Always check `df.schema` before flattening to understand the nested structure.

### Reusable Python Class
- Encapsulate common transformations (dedup, null removal) in a class for reusability.
- `__init__(self, df)` — stores the DataFrame as an instance variable.
- Benefits: reusability, consistency, maintainability, testability.
- Share across notebooks: `%run /path/to/file` or install as a Python wheel package.

### SCD Type 2
- Three extra columns: `startTime`, `endTime` (sentinel `3000-01-01`), `active` (`Y`/`N`).
- Dual-MERGE pattern: MERGE-1 expires changed rows (`active='N'`), MERGE-2 inserts new active version.
- Why two MERGEs: can't expire AND insert for the same key in one MERGE statement.
- Filter active records: `WHERE active = 'Y'` or `WHERE endTime > current_timestamp()`.
- `create_auto_cdc_flow(stored_as_scd_type=2)` — DLT handles dual-MERGE automatically.

### Delta Live Tables (DLT)
- `@dlt.table` — declare a table; DLT manages execution order and retries.
- `spark.readStream.table()` — stream from a source table in DLT.
- `create_streaming_table()` + `create_auto_cdc_flow()` — declarative SCD Type 2.
- DLT advantages: automatic DAG resolution, built-in data quality, monitoring UI, auto-retries.

### Key Functions & Patterns
- `row_number().over(Window.partitionBy(key).orderBy(desc(cdc)))` — dedup pattern
- `DeltaTable.forPath(spark, path).alias("trg").merge(src, condition)` — Delta MERGE
- `spark.readStream.format("csv").schema(schema).load(path)` — streaming read
- `df.select("struct.field", "*").drop("struct")` — flatten nested struct
- `df.withColumn("col", explode("array_col"))` — flatten array
- `trigger(once=True)` — incremental batch streaming pattern
- `active = 'Y'` / `endTime = '3000-01-01'` — SCD Type 2 active record filter

---

*Built on Databricks | PySpark | Delta Lake | Structured Streaming | SCD Type 2 | Delta Live Tables*
