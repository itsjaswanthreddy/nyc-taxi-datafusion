use anyhow::{Context, Result};
use colored::Colorize;
use comfy_table::{modifiers::UTF8_ROUND_CORNERS, presets::UTF8_FULL, Table};
use datafusion::arrow::array::{Array, Float64Array, Int64Array, StringArray, UInt32Array};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::*;
use std::path::Path;
use std::time::Instant;

const DATA_DIR: &str = "./data";
const YEAR: u32 = 2025;

// ─────────────────────────────────────────────────────────────────────────────
// Helper: pretty-print a Vec<RecordBatch>
// ─────────────────────────────────────────────────────────────────────────────
fn print_batches(batches: &[RecordBatch]) {
    if batches.is_empty() {
        println!("  (no results)");
        return;
    }

    let schema = batches[0].schema();
    let col_names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();

    let mut table = Table::new();
    table
        .load_preset(UTF8_FULL)
        .apply_modifier(UTF8_ROUND_CORNERS)
        .set_header(col_names.iter().map(|c| c.bold().to_string()).collect::<Vec<_>>());

    for batch in batches {
        let num_rows = batch.num_rows();
        let num_cols = batch.num_columns();

        for row in 0..num_rows {
            let mut cells: Vec<String> = Vec::with_capacity(num_cols);
            for col in 0..num_cols {
                let array = batch.column(col);
                let cell = format_cell(array.as_ref(), row);
                cells.push(cell);
            }
            table.add_row(cells);
        }
    }
    println!("{table}");
}

fn format_cell(array: &dyn Array, row: usize) -> String {
    use datafusion::arrow::datatypes::DataType;

    if array.is_null(row) {
        return "NULL".to_string();
    }

    match array.data_type() {
        DataType::Int8 => {
            let a = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int8Array>()
                .unwrap();
            a.value(row).to_string()
        }
        DataType::Int16 => {
            let a = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int16Array>()
                .unwrap();
            a.value(row).to_string()
        }
        DataType::Int32 => {
            let a = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            a.value(row).to_string()
        }
        DataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            format!("{}", a.value(row))
        }
        DataType::UInt32 => {
            let a = array.as_any().downcast_ref::<UInt32Array>().unwrap();
            a.value(row).to_string()
        }
        DataType::Float32 => {
            let a = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Float32Array>()
                .unwrap();
            format!("{:.4}", a.value(row))
        }
        DataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            format!("{:.4}", a.value(row))
        }
        DataType::Utf8 => {
            let a = array.as_any().downcast_ref::<StringArray>().unwrap();
            a.value(row).to_string()
        }
        other => format!("({})", other),
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Banner / section headers
// ─────────────────────────────────────────────────────────────────────────────
fn print_section(title: &str) {
    let line = "─".repeat(70);
    println!("\n{}", line.bright_cyan());
    println!("  {}", title.bright_white().bold());
    println!("{}", line.bright_cyan());
}

fn print_sub(label: &str) {
    println!("\n  {} {}", "▶".bright_yellow(), label.yellow());
}

// ─────────────────────────────────────────────────────────────────────────────
// Discover parquet files
// ─────────────────────────────────────────────────────────────────────────────
fn discover_files(year: u32) -> Result<Vec<String>> {
    let mut files: Vec<String> = Vec::new();
    for month in 1..=12 {
        let path = format!("{}/yellow_tripdata_{}-{:02}.parquet", DATA_DIR, year, month);
        if Path::new(&path).exists() {
            files.push(path);
        }
    }
    if files.is_empty() {
        anyhow::bail!(
            "No parquet files found in '{}' for year {}.\n\
             Run  scripts/download_data.sh  first (see README).",
            DATA_DIR,
            year
        );
    }
    println!(
        "  {} Found {} monthly file(s) for {}",
        "✔".green(),
        files.len(),
        year
    );
    Ok(files)
}

// ─────────────────────────────────────────────────────────────────────────────
// Register all parquet files under a single table name
// ─────────────────────────────────────────────────────────────────────────────
async fn register_table(ctx: &SessionContext, files: &[String]) -> Result<()> {
    // Build a ListingTable from glob / multiple files
    let mut listing_options = datafusion::datasource::listing::ListingOptions::new(
        std::sync::Arc::new(datafusion::datasource::file_format::parquet::ParquetFormat::default()),
    )
    .with_file_extension(".parquet");

    listing_options = listing_options.with_collect_stat(true);

    // Register each file individually and union – simpler approach:
    // DataFusion supports registering a directory or multiple URLs.
    // Here we use register_parquet with a glob.
    // But the simplest cross-version approach is registering each file
    // and creating a union view.

    // Try glob approach first (single directory)
    let glob = format!("{}/yellow_tripdata_{}-*.parquet", DATA_DIR, YEAR);
    ctx.register_parquet("trips", &glob, ParquetReadOptions::default())
        .await
        .context("Failed to register parquet glob")?;

    let count = ctx
        .sql("SELECT COUNT(*) as n FROM trips")
        .await?
        .collect()
        .await?;
    let n = count[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    println!("  {} Total rows loaded: {}", "✔".green(), format!("{n}").bright_white());
    let _ = listing_options; // suppress unused warning
    Ok(())
}

// ─────────────────────────────────────────────────────────────────────────────
// AGGREGATION 1 — Trips and Revenue by Month
// ─────────────────────────────────────────────────────────────────────────────
async fn agg1_dataframe(ctx: &SessionContext) -> Result<()> {
    print_sub("DataFrame API");
    let t = Instant::now();

    let df = ctx
        .table("trips")
        .await?
        // Extract month from tpep_pickup_datetime
        .with_column(
            "pickup_month",
            date_part(lit("month"), col("tpep_pickup_datetime")),
        )?
        .filter(
            col("pickup_month")
                .gt(lit(0_f64))
                .and(col("pickup_month").lt_eq(lit(12_f64))),
        )?
        .aggregate(
            vec![col("pickup_month")],
            vec![
                count(col("VendorID")).alias("trip_count"),
                sum(col("total_amount")).alias("total_revenue"),
                avg(col("fare_amount")).alias("avg_fare"),
            ],
        )?
        .sort(vec![col("pickup_month").sort(true, true)])?;

    let batches = df.collect().await?;
    print_batches(&batches);
    println!(
        "  {} Elapsed: {:.2?}",
        "⏱".bright_blue(),
        t.elapsed()
    );
    Ok(())
}

async fn agg1_sql(ctx: &SessionContext) -> Result<()> {
    print_sub("SQL");
    let t = Instant::now();

    let sql = r#"
        SELECT
            EXTRACT(MONTH FROM tpep_pickup_datetime)  AS pickup_month,
            COUNT(*)                                   AS trip_count,
            ROUND(SUM(total_amount)::DOUBLE, 2)        AS total_revenue,
            ROUND(AVG(fare_amount)::DOUBLE,  4)        AS avg_fare
        FROM  trips
        WHERE EXTRACT(MONTH FROM tpep_pickup_datetime) BETWEEN 1 AND 12
        GROUP BY pickup_month
        ORDER BY pickup_month ASC
    "#;

    let batches = ctx.sql(sql).await?.collect().await?;
    print_batches(&batches);
    println!(
        "  {} Elapsed: {:.2?}",
        "⏱".bright_blue(),
        t.elapsed()
    );
    Ok(())
}

// ─────────────────────────────────────────────────────────────────────────────
// AGGREGATION 2 — Tip Behaviour by Payment Type
// ─────────────────────────────────────────────────────────────────────────────
async fn agg2_dataframe(ctx: &SessionContext) -> Result<()> {
    print_sub("DataFrame API");
    let t = Instant::now();

    let df = ctx
        .table("trips")
        .await?
        .aggregate(
            vec![col("payment_type")],
            vec![
                count(col("VendorID")).alias("trip_count"),
                avg(col("tip_amount")).alias("avg_tip"),
                sum(col("tip_amount")).alias("_sum_tip"),
                sum(col("total_amount")).alias("_sum_total"),
            ],
        )?
        // Compute tip_rate as derived column
        .with_column(
            "tip_rate",
            (col("_sum_tip") / col("_sum_total")).alias("tip_rate"),
        )?
        .select(vec![
            col("payment_type"),
            col("trip_count"),
            col("avg_tip"),
            col("tip_rate"),
        ])?
        .sort(vec![col("trip_count").sort(false, true)])?;

    let batches = df.collect().await?;
    print_batches(&batches);
    println!(
        "  {} Elapsed: {:.2?}",
        "⏱".bright_blue(),
        t.elapsed()
    );
    Ok(())
}

async fn agg2_sql(ctx: &SessionContext) -> Result<()> {
    print_sub("SQL");
    let t = Instant::now();

    let sql = r#"
        SELECT
            payment_type,
            COUNT(*)                                                   AS trip_count,
            ROUND(AVG(tip_amount)::DOUBLE,            4)               AS avg_tip,
            ROUND((SUM(tip_amount) / NULLIF(SUM(total_amount),0))::DOUBLE, 6) AS tip_rate
        FROM  trips
        GROUP BY payment_type
        ORDER BY trip_count DESC
    "#;

    let batches = ctx.sql(sql).await?.collect().await?;
    print_batches(&batches);
    println!(
        "  {} Elapsed: {:.2?}",
        "⏱".bright_blue(),
        t.elapsed()
    );
    Ok(())
}

// ─────────────────────────────────────────────────────────────────────────────
// MAIN
// ─────────────────────────────────────────────────────────────────────────────
#[tokio::main]
async fn main() -> Result<()> {
    let total = Instant::now();

    // ── Banner ─────────────────────────────────────────────────────────────
    println!();
    println!(
        "{}",
        "╔══════════════════════════════════════════════════════════════════╗"
            .bright_cyan()
    );
    println!(
        "{}",
        "║        NYC TLC Yellow Taxi 2025 — DataFusion Analysis           ║"
            .bright_cyan()
    );
    println!(
        "{}",
        "╚══════════════════════════════════════════════════════════════════╝"
            .bright_cyan()
    );
    println!();

    // ── Setup ──────────────────────────────────────────────────────────────
    print_section("Loading Data");
    let files = discover_files(YEAR)?;
    for f in &files {
        println!("    {}", f.dimmed());
    }

    let ctx = SessionContext::new();
    register_table(&ctx, &files).await?;

    // ── Aggregation 1 ──────────────────────────────────────────────────────
    print_section("Aggregation 1 — Trips & Revenue by Month");
    agg1_dataframe(&ctx).await?;
    agg1_sql(&ctx).await?;

    // ── Aggregation 2 ──────────────────────────────────────────────────────
    print_section("Aggregation 2 — Tip Behaviour by Payment Type");
    agg2_dataframe(&ctx).await?;
    agg2_sql(&ctx).await?;

    // ── Done ───────────────────────────────────────────────────────────────
    println!();
    println!(
        "{}",
        "─".repeat(70).bright_cyan()
    );
    println!(
        "  {} All aggregations completed successfully in {:.2?}",
        "✅".green(),
        total.elapsed()
    );
    println!(
        "{}",
        "─".repeat(70).bright_cyan()
    );
    println!();

    Ok(())
}
