# TripLake — a PySpark lakehouse over NYC taxi trip records

A batch pipeline that takes 24 months of real NYC Taxi & Limousine Commission
trip data — **79,479,946 rows** — through a bronze → silver → gold lakehouse and
into a star schema, with schema-drift handling, measured data quality gates, and
incremental loading.

Every number in this README was produced by an actual run on this machine. None
are estimated.

> **This runs in Spark local mode on a single machine** (Apple M-series, 10
> cores, 24 GB RAM). It is not deployed to a cluster and makes no claim to be.
> The code is written so that it *could* run on one — no driver-side loops over
> trip data, no `collect()` on anything unbounded — but "runs on a cluster" is
> not something this project demonstrates, and the timings below are
> single-machine timings.

---

## The data

[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page),
yellow taxi, **2023-01 through 2024-12** (24 monthly Parquet files), plus the
taxi zone lookup CSV.

Published by the New York City Taxi & Limousine Commission and free to use under
[their terms](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). TLC
publishes the data as-is; trip records are collected by TLC-authorised
technology providers, not by TLC itself.

**This repository does not redistribute the data.** `data/` is gitignored. The
pipeline downloads the source files at runtime (1.3 GB) and skips any file it
already has.

---

## Architecture

```
NYC TLC (CloudFront)
        │  idempotent download, .part-then-rename
        ▼
  data/raw/                    24 Parquet files + zone lookup CSV  (1.3 GB)
        │  explicit per-era schema → normalise to canonical
        ▼
  bronze/   79,479,946 rows    values untouched; names and types unified   (1.7 GB)
        │  8 cleaning rules, quality gate, reject vs flag
        ▼
  silver/   78,308,440 rows    validated trips, partitioned by pickup month (1.8 GB)
        │  conform to dimensions, assign surrogate keys
        ▼
  gold/     78,308,440 facts   star schema + 5 dimensions                  (1.8 GB)
```

Each layer is partitioned by year/month and each month is written independently,
so a month is the unit of both processing and idempotent overwrite.

Storage paths are all derived from one root, so moving the lakehouse to object
storage is a single environment variable — no code change:

```bash
export LAKE_ROOT=s3a://my-bucket/triplake
```

---

## Layer 1 — ingestion, and the schema drift problem

TLC changed the physical schema of these files **twice** inside this 24-month
window. Handing Spark a directory of files whose schemas disagree either forces
`mergeSchema=true` (which reads every footer up front and *still* throws on the
type conflicts below) or resolves silently from whichever footer Spark samples
first.

Instead, each file is read with the **explicit schema of its own era** and then
normalised to one canonical schema. The three published variants:

| Variant | Months in window | What changed |
|---|---|---|
| `v1_legacy` | 2023-01 (1 file) | baseline |
| `v2_narrowed` | 2023-02 → 2024-12 (23 files) | `airport_fee` → **`Airport_fee`** (capitalisation), plus five type changes: `VendorID` int64→int32, `PULocationID` int64→int32, `DOLocationID` int64→int32, `RatecodeID` double→int64, `passenger_count` double→int64 |
| `v3_cbd` | 2025-01 onward | adds `cbd_congestion_fee` (NYC congestion pricing) |

The capitalisation change is the dangerous one: it silently produces an all-null
column if you assume case-sensitive matching. Verified it did not:
`airport_fee` is non-null for **2,995,023** of `v1_legacy`'s rows and
**71,084,335** of `v2_narrowed`'s — both eras land in the same canonical column.
`cbd_congestion_fee` is a typed null across all 79.5M rows rather than a dropped
column, because it genuinely did not exist yet.

An unrecognised schema is reported and normalised, not fatal — a column TLC adds
next year shows up in the drift log instead of breaking the run.

### Measured ingestion

| | |
|---|---|
| Files | 24 |
| Rows | **79,479,946** |
| Source size | 1,328.7 MB |
| Bronze size | 1.7 GB (Snappy Parquet, 24 partitions) |
| Zone lookup | 265 rows |

<details>
<summary>Row counts per month</summary>

| Month | Rows | Month | Rows |
|---|---:|---|---:|
| 2023-01 | 3,066,766 | 2024-01 | 2,964,624 |
| 2023-02 | 2,913,955 | 2024-02 | 3,007,526 |
| 2023-03 | 3,403,766 | 2024-03 | 3,582,628 |
| 2023-04 | 3,288,250 | 2024-04 | 3,514,289 |
| 2023-05 | 3,513,649 | 2024-05 | 3,723,833 |
| 2023-06 | 3,307,234 | 2024-06 | 3,539,193 |
| 2023-07 | 2,907,108 | 2024-07 | 3,076,903 |
| 2023-08 | 2,824,209 | 2024-08 | 2,979,183 |
| 2023-09 | 2,846,722 | 2024-09 | 3,633,030 |
| 2023-10 | 3,522,285 | 2024-10 | 3,833,771 |
| 2023-11 | 3,339,715 | 2024-11 | 3,646,369 |
| 2023-12 | 3,376,567 | 2024-12 | 3,668,371 |

</details>

---

## Layer 2 — cleaning and data quality gates

Eight rules, each a named function returning a predicate so it can be unit
tested. Measured across all 79,479,946 rows:

| | Rows | % |
|---|---:|---:|
| Read from bronze | 79,479,946 | 100% |
| **Rejected** | **1,171,506** | **1.474%** |
| Written to silver | 78,308,440 | 98.526% |
| Kept but flagged | 7,337,523 | 9.232% |

| Rule | Disposition | Rows caught | % of total |
|---|---|---:|---:|
| `zero_passengers` | flag | 6,384,947 | 8.0334% |
| `zero_distance` | flag | 1,549,762 | 1.9499% |
| `nonpositive_fare` | reject | 1,142,787 | 1.4378% |
| `dropoff_before_pickup` | reject | 29,079 | 0.0366% |
| `out_of_stated_month` | reject | 1,150 | 0.0014% |
| `duration_over_24h` | reject | 442 | 0.0006% |
| `null_key_field` | reject | 0 | 0.0000% |
| `unknown_zone` | reject | 0 | 0.0000% |

Rules overlap — one row can violate several — so the caught column sums to more
than 1,171,506. The report carries both numbers rather than implying they are
the same. A JSON report per run lands in `data/quality/run_<timestamp>.json`.

### Reject vs flag

Silently deleting 8% of rows is its own kind of data error, so each rule
declares a disposition:

- **reject** — the row cannot be modelled as a trip. `nonpositive_fare` is here
  deliberately: fare is an additive measure and TLC encodes voided trips as
  negatives, so leaving them in understates revenue in every `SUM`.
- **flag** — odd, but it genuinely happened. `zero_passengers` (8% of rows) is
  driver-entered and routinely left at 0; the *trip* is fine, only the headcount
  is unreliable. These reach silver with a boolean column, so "excluding
  zero-distance trips" is a `WHERE` clause rather than a re-run.

### Two rules caught nothing — and that was checked

`null_key_field` and `unknown_zone` scored zero. This is the data being clean,
not the rules being inert: bronze has 0 nulls across all four key fields, and
location IDs span exactly 1–265, matching the lookup. Both rules are proven
working by synthetic fixtures — which is exactly why those fixtures exist.

### The gate stops the run

If more than N% of a month's rows are rejected (default 10%, configurable), the
pipeline raises and exits non-zero **before** writing anything. Demonstrated on
2024-12 with the threshold set to 2%:

```
QUALITY GATE FAILED - run aborted
  2024-12: 2.23% of 3,668,371 rows rejected, threshold is 2.00%.
  Nothing written to silver.
  Top reject rules: nonpositive_fare=80,497, dropoff_before_pickup=1,223, out_of_stated_month=34
```

The check runs per month, before that month's write, so one bad file cannot
poison a 24-month backfill.

---

## Layer 3 — the dimensional model

```mermaid
erDiagram
    dim_date ||--o{ fact_trips : pickup_date_key
    dim_zone ||--o{ fact_trips : "pickup_zone_key / dropoff_zone_key"
    dim_vendor ||--o{ fact_trips : vendor_key
    dim_payment_type ||--o{ fact_trips : payment_type_key
    dim_rate_code ||--o{ fact_trips : rate_code_key

    fact_trips {
        int pickup_date_key FK
        int pickup_zone_key FK
        int dropoff_zone_key FK
        int vendor_key FK
        int payment_type_key FK
        int rate_code_key FK
        timestamp pickup_ts "degenerate"
        int pickup_hour "degenerate"
        double fare_amount "additive"
        double tip_amount "additive"
        double tolls_amount "additive"
        double total_amount "additive"
        double trip_distance "additive"
        long trip_duration_sec "additive"
        int passenger_count "additive"
    }
    dim_date {
        int date_key PK "yyyymmdd"
        date full_date
        string day_name
        boolean is_weekend
        boolean is_holiday
    }
    dim_zone {
        int zone_key PK
        int location_id "natural"
        string borough
        string zone
        boolean is_airport
    }
    dim_vendor {
        int vendor_key PK
        int vendor_id "natural"
        string vendor_name
    }
    dim_payment_type {
        int payment_type_key PK
        int payment_type_id "natural"
        string payment_type_name
    }
    dim_rate_code {
        int rate_code_key PK
        int rate_code_id "natural"
        string rate_code_name
    }
```

**Grain: one row per completed trip.**

| Table | Rows |
|---|---:|
| `fact_trips` | **78,308,440** (24 partitions) |
| `dim_date` | 1,462 |
| `dim_zone` | 266 |
| `dim_payment_type` | 8 |
| `dim_rate_code` | 8 |
| `dim_vendor` | 5 |

Referential integrity verified after the build — **0 orphan keys** across all
six foreign keys.

---

## Design decisions

### Explicit schemas rather than `inferSchema`

Two different problems with one answer.

For the **zone lookup CSV**, `inferSchema=true` costs an extra full pass purely
to guess types, and the guess is data-dependent — a column holding only digits
in one release infers as int, and as string in the next.

For the **trip Parquet**, the footer carries types, so there is no guessing —
but there is a worse failure, described above: three schemas that disagree on
both a column name and five column types. This distinction matters more than
the usual "inferSchema is slow" line, because for Parquet that line is not the
real reason.

### Partition columns: `pickup_year` / `pickup_month`

**What it makes fast.** Almost every question asked of taxi data is bounded by
time, and each of the 24 partitions is ~3.3M rows — a natural query unit. It
also makes each month independently rewritable, which is what the whole
incremental design rests on.

**What it makes slow.** Any query *not* filtered by date reads all 24
partitions. A zone-centric question ("everything from JFK, all time") gets no
pruning at all — partitioning by zone would serve that better but would give up
monthly idempotent overwrite, and would produce 265 unevenly-sized partitions
where Manhattan zones dwarf Staten Island ones.

**Why not partition by day.** 730 partitions of ~107k rows each would be small
enough to trigger the small-file problem, and the metadata overhead of listing
them starts to outweigh the pruning gained.

Partitions are derived from `pickup_ts`, which is safe only because the
`out_of_stated_month` rule already rejected rows dated outside their file's
month — verified: **0** rows in silver where the pickup timestamp disagrees with
its partition.

### Surrogate keys rather than natural keys

The natural keys here are already small integers, so the usual argument (narrow
join keys) buys little. The reasons that actually apply to this data:

1. **There is nowhere to put "unknown".** `rate_code_id` is NULL for
   **5,258,481 rows** in this window, and TLC *also* uses the literal value 99
   to mean "unknown" — so the natural key space contains both a null and a magic
   number, and 0 and 99 are already real members. A surrogate range gives every
   dimension a dedicated `-1` Unknown member, so those 5.26M rows still join and
   are still counted instead of vanishing from an inner join. This is measured,
   not hypothetical: **5,258,481** fact rows carry `rate_code_key = -1`, and all
   other foreign keys have zero.
2. **The source re-codes itself.** This project measured TLC renaming a column
   and changing five types inside 24 months. If they renumber rate codes the way
   they renamed `airport_fee`, the surrogate key absorbs it in a 8-row dimension
   instead of rewriting 78M fact rows.
3. **Room for slowly-changing history.** TLC revises zone and borough naming
   between lookup releases. The surrogate key is what would let `dim_zone` hold
   two versions of `LocationID` 264 without colliding fact rows. Dimensions are
   currently loaded Type 1 (full overwrite); the key design keeps Type 2
   available without a migration.

`dim_date` is the deliberate exception — its key is a smart `yyyymmdd` integer.
That is standard practice for date dimensions: it sorts chronologically, makes a
pruning predicate readable, and is stable forever without a lookup.

Surrogate keys are assigned with `row_number()` over the natural key, which is
deterministic — the same input always yields the same keys, which matters
because dimensions are rebuilt on every run while the fact table is not.
`monotonically_increasing_id()` would be wrong: it encodes the partition index,
so keys would shift with parallelism.

### Why the quality gate fails the run instead of warning

A warning in a log nobody reads produces a gold table that is quietly wrong, and
a dimensional model is trusted precisely because nobody re-checks it by hand.
Stopping before the write leaves the last known-good partition in place;
writing bad data and emailing about it does not. The threshold is configurable
because the right value is a business decision, not a code one.

### What is deliberately *not* stored in the fact table

Tip percentage. It is a ratio, so summing or averaging it across groups is
wrong — the average of ratios is not the ratio of averages. It is computed in
the analytics layer from two additive columns instead.

---

## Running it

Requires Python 3.11 and a JDK (17 recommended). PySpark 3.5.3.

```bash
uv venv --python 3.11
uv sync --extra dev

# 1. download + land bronze  (downloads 1.3 GB on first run, then skips)
python -m src.ingest --start 2023-01 --end 2024-12

# 2. clean into silver, with the quality gate armed
python -m src.clean --start 2023-01 --end 2024-12

# 3. build the star schema
python -m src.model

# tests
python -m pytest tests/ -q
```

Useful flags:

```bash
python -m src.clean --threshold 0.02      # tighter gate
python -m src.clean --no-write            # measure quality, write nothing
python -m src.ingest --months 2025-01     # a single month
python -m src.model --dims-only
```

Configuration is environment-driven — see `src/config.py`:
`LAKE_ROOT`, `RAW_ROOT`, `QUALITY_FAIL_THRESHOLD`, `SPARK_DRIVER_MEMORY`.

---

## Repository layout

```
src/config.py     paths, Spark session, month arithmetic
src/schemas.py    explicit source schemas, drift detection, normalisation
src/ingest.py     download + bronze
src/clean.py      cleaning rules + bronze → silver
src/quality.py    quality gate, run report
src/model.py      dimensions, surrogate keys, fact build
tests/fixtures.py synthetic malformed rows — TEST FIXTURES ONLY
```

### A note on the synthetic rows

`tests/fixtures.py` contains deliberately malformed rows — a dropoff in 1970, a
LocationID TLC never issued, null timestamps. They exist **only** so the
cleaning rules can be unit tested against inputs that are rare or awkward to
isolate inside 79M real rows. They are never written to the lake and are not
project data. Everything reported above is real TLC data processed locally.
