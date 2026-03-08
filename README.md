# NYC TLC Yellow Taxi 2025 — DataFusion Analysis

[![Rust](https://img.shields.io/badge/Rust-2021-orange?logo=rust)](https://www.rust-lang.org/)
[![DataFusion](https://img.shields.io/badge/DataFusion-43-blue)](https://datafusion.apache.org/)

## What This Project Does

- **Loads all 12 monthly Parquet files** for NYC TLC Yellow Taxi trips in 2025 into a single Apache DataFusion session table.
- **Runs two analytical aggregations** side-by-side using both the **DataFusion DataFrame API** and **DataFusion SQL**, so you can compare the two programming models on identical queries.
- **Prints results** to the terminal in readable Unicode box-drawing tables with colour highlighting and per-query timing.
- **No data is stored in the repo** — a download script fetches the public Parquet files from the NYC TLC CloudFront CDN.

---

## Dataset Source

[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

Data dictionary: [PDF](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

The 2025 monthly Parquet files are hosted at:
```
https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-MM.parquet
```

---

## How to Download the Data

### Option A — Shell script (recommended)

```bash
chmod +x scripts/download_data.sh
./scripts/download_data.sh
```

This downloads all 12 files into `data/` at the project root.

### Option B — Manual (curl / wget)

```bash
mkdir -p data
for MM in 01 02 03 04 05 06 07 08 09 10 11 12; do
  curl -L -o "data/yellow_tripdata_2025-${MM}.parquet" \
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-${MM}.parquet"
done
```

> **Note:** Files for months that haven't been published yet will 404 — the script skips those gracefully.  
> The program works with however many files are present.

---

## How to Run

### Prerequisites

- Rust toolchain ≥ 1.75 — install from <https://rustup.rs>
- At least one monthly Parquet file in `./data/`

### Build & Run

```bash
# Full release build (recommended — much faster queries)
cargo run --release

# Debug build
cargo run
```

Expected runtime on a modern laptop: **30 s – 3 min** depending on how many monthly files are present and your machine's I/O speed.

---

## Aggregations Explained

### Aggregation 1 — Trips & Revenue by Month

Groups all trips by the calendar month of the pickup timestamp and computes three metrics per month: **total trip count**, **total revenue** (sum of `total_amount`), and **average fare** (mean of `fare_amount`). Results are sorted January → December. This reveals seasonal demand patterns and how revenue tracks with volume.

| Column | Description |
|---|---|
| `pickup_month` | Calendar month (1 = Jan … 12 = Dec) |
| `trip_count` | Number of trips that started in that month |
| `total_revenue` | Sum of `total_amount` (all charges inc. tolls, surcharges, tips) |
| `avg_fare` | Mean `fare_amount` (metered base fare only) |

### Aggregation 2 — Tip Behaviour by Payment Type

Groups trips by `payment_type` (1 = Credit card, 2 = Cash, 3 = No charge, 4 = Dispute, …) and computes **average tip**, **tip rate** (total tips ÷ total revenue), and **trip count**. Results are sorted by trip count descending so the most common payment method appears first. Cash trips reliably show zero tips because drivers don't record cash tips in the system.

| Column | Description |
|---|---|
| `payment_type` | Integer code for payment method |
| `trip_count` | Number of trips using this payment type |
| `avg_tip` | Mean `tip_amount` per trip |
| `tip_rate` | `SUM(tip_amount) / SUM(total_amount)` — fraction of revenue that is tips |

---

## Project Structure

```
nyc-taxi-datafusion/
├── Cargo.toml              # Dependencies (datafusion, tokio, comfy-table …)
├── src/
│   └── main.rs             # All loading + aggregation logic
├── scripts/
│   └── download_data.sh    # Fetches 2025 Parquet files from TLC CDN
├── data/                   # ← create this; Parquet files go here (git-ignored)
├── screenshots/
│   └── output.png          # Terminal screenshot
└── README.md
```

---

## Screenshot

![Terminal output showing both aggregations](screenshots/output.png)

---

## Implementation Notes

Each aggregation is run **twice**:

1. **DataFrame API** — uses typed Rust methods (`aggregate()`, `filter()`, `sort()`, `with_column()`) for compile-time safety and IDE auto-complete.
2. **SQL** — identical query expressed as a plain SQL string passed to `ctx.sql()`. Both paths hit the same DataFusion query planner and produce byte-for-byte identical results.

DataFusion reads all 12 Parquet files via a glob pattern (`yellow_tripdata_2025-*.parquet`) registered as a single logical table named `trips`, so all queries are one-shot full-year aggregations.
