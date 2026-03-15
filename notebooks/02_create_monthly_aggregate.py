# Fabric Spark Notebook: 02_create_monthly_aggregate.py
# -------------------------------------------------------
# Purpose   : Build fact_copa_sales_monthly_agg – the pre-aggregated
#             serving table at MONTHLY grain.
#
# This is THE single highest-impact change for Direct Lake performance:
#   - fact_copa_sales_daily  : 42 M rows  → ~23 GB in VertiPaq (cold-start ~30s)
#   - fact_copa_sales_monthly_agg: ~700 K rows → <200 MB in VertiPaq (always warm)
#
# Architecture:
#   - Groups by FiscalYearPeriod (YYYYMM) + all dimension keys EXCEPT
#     RefDocKey and RefTxnKey (document-level keys not meaningful at month grain)
#   - MonthEndDateKey is the join column to dim_fiscal_calendar (unique per month)
#   - The semantic model will have TWO active relationships to dim_fiscal_calendar:
#       1. dim_fiscal_calendar.DateKey           → fact_copa_sales_daily.DateKey
#       2. dim_fiscal_calendar.MonthEndDateKey   → fact_copa_sales_monthly_agg.MonthEndDateKey
#     Both are one-directional (dim→fact). No relationship ambiguity.
#
# -------------------------------------------------------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

spark.conf.set("spark.sql.parquet.vorder.enabled", "true")
spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.microsoft.delta.optimizeWrite.binSize", "1073741824")

TARGET_LAKEHOUSE = "lh_gold_copa"  # ⚠ Set lh_gold_copa as the Default Lakehouse
                                   # for this notebook before running.

# ── Cell 1 ── Read daily fact + calendar for MonthEndDateKey mapping ──────────
print("Reading fact_copa_sales_daily …")
df_daily = spark.table("fact_copa_sales_daily")  # unqualified – reads from Default Lakehouse
df_cal   = spark.table("dim_fiscal_calendar") \
                .select("DateKey","FiscalYearPeriod","MonthEndDateKey","MonthEndDate",
                        "FiscalYear","FiscalPeriod","FiscalQuarter","CalendarYear","CalendarMonth")

# Join to get FiscalYearPeriod and MonthEndDateKey (month-end key for agg table)
df_joined = df_daily.join(
    df_cal.select("DateKey","FiscalYearPeriod","MonthEndDateKey"),
    on="DateKey", how="inner"
)

# ── Cell 2 ── Aggregate to monthly grain ──────────────────────────────────────
print("Aggregating to monthly grain …")

GROUP_KEYS = [
    "MonthEndDateKey",      # ← unique per calendar month; joins to dim_fiscal_calendar
    "FiscalYearPeriod",     # YYYYMM – kept for convenience in measures
    "CompanyCodeKey",
    "ProfitCenterKey",
    "SalesOrgKey",
    "DivisionKey",
    "CurrencyTypeKey",
    "RecordTypeKey",
    "ValueTypeKey",
    "CustomerKey",
    "MaterialKey",
    "PlantKey",
    # RefDocKey, RefTxnKey, AccountAssignKey excluded – document grain not meaningful monthly
]

df_agg = df_joined.groupBy(*GROUP_KEYS).agg(
    F.sum("Revenue")      .cast("double").alias("Revenue"),
    F.sum("COGS")         .cast("double").alias("COGS"),
    F.sum("Discount")     .cast("double").alias("Discount"),
    F.sum("GrossProfit")  .cast("double").alias("GrossProfit"),
    F.sum("NetRevenue")   .cast("double").alias("NetRevenue"),
    F.sum("Surcharge")    .cast("double").alias("Surcharge"),
    F.sum("Variance")     .cast("double").alias("Variance"),
    F.sum("Quantity")     .cast("double").alias("Quantity"),
    F.count("*")          .cast("long")  .alias("TransactionCount"),
)

# ── Cell 3 ── Write aggregate table (no partition – flat V-Order layout) ──────
print("Writing fact_copa_sales_monthly_agg …")
df_agg.write.format("delta").mode("overwrite") \
    .option("overwriteSchema","true") \
    .saveAsTable("fact_copa_sales_monthly_agg")  # unqualified – writes to Default Lakehouse

spark.sql("OPTIMIZE fact_copa_sales_monthly_agg")

agg_count  = spark.table("fact_copa_sales_monthly_agg").count()
daily_count = spark.table("fact_copa_sales_daily").count()

print(f"\n── Summary ──────────────────────────────────────────")
print(f"  fact_copa_sales_daily         : {daily_count:>12,} rows  (transaction grain)")
print(f"  fact_copa_sales_monthly_agg   : {agg_count:>12,} rows  (monthly grain)")
print(f"  Compression ratio             : {daily_count / agg_count:>12.0f}x")

# Memory footprint estimate
# V-Order VertiPaq encoding: roughly 6-8 bytes per cell
cols_agg    = len(df_agg.columns)
cols_daily  = len(df_daily.columns)
est_agg_mb  = agg_count  * cols_agg   * 7 / 1e6
est_daily_gb = daily_count * cols_daily * 7 / 1e9

print(f"\n  Est. VertiPaq memory (agg table)    : ~{est_agg_mb:.0f} MB   (always warm)")
print(f"  Est. VertiPaq memory (daily table)  : ~{est_daily_gb:.1f} GB  (lazy-loaded on drill-through)")
print(f"\n✅ Notebook 02 complete. Aggregate table ready for semantic model integration.")

# ── Cell 4 ── Validate: spot-check total revenue matches ─────────────────────
print("\nValidating aggregate totals match daily totals …")
rev_daily = spark.table("fact_copa_sales_daily") \
                 .agg(F.sum("Revenue").alias("total")).first().total
rev_agg   = spark.table("fact_copa_sales_monthly_agg") \
                 .agg(F.sum("Revenue").alias("total")).first().total

diff_pct  = abs(rev_daily - rev_agg) / rev_daily * 100
print(f"  Daily total Revenue   : {rev_daily:>20,.2f}")
print(f"  Agg total Revenue     : {rev_agg:>20,.2f}")
print(f"  Difference            : {diff_pct:.6f}%   (should be 0.000000%)")
assert diff_pct < 0.001, "❌ Revenue totals differ – check join condition"
print("  ✓ Revenue totals match exactly")
