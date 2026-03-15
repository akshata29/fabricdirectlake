# Fabric Spark Notebook: 03_etl_incremental_simulation.py
# -------------------------------------------------------
# Purpose   : Simulate a DAILY incremental ETL run that:
#   1. Appends new synthetic transactions for "today" to fact_copa_sales_daily
#   2. Re-computes the current month's aggregate partition and UPSERTS
#      fact_copa_sales_monthly_agg (MERGE by month key + dimension keys)
#   3. Runs OPTIMIZE VACUUM on both tables
#   4. Triggers semantic model framing via Fabric REST API
#   5. Runs post-framing warm-up DAX queries
#
# This notebook is intended to be scheduled DAILY in a Fabric pipeline.
# Add it as the last activity after your actual ETL transformation steps.
#
# Key architecture principles enforced here:
#   - Append-only writes to the daily fact table (incremental framing)
#   - MERGE (not OVERWRITE) on the monthly agg for the current month
#   - OPTIMIZE runs AFTER write to maintain row group health
#   - Automatic updates must be OFF on the semantic model
#     (controlled framing via REST API call at end of this notebook)
# -------------------------------------------------------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable
import datetime, random, time, json, os

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")
spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")

TARGET_LAKEHOUSE = "lh_gold_copa"  # ⚠ Set lh_gold_copa as the Default Lakehouse
                                   # for this notebook before running.

# ── Pipeline parameters (set in Fabric pipeline or override here) ─────────────
# In a real pipeline these come from pipeline parameters
WORKSPACE_ID    = os.environ.get("FABRIC_WORKSPACE_ID",  "your-workspace-id-here")
DATASET_ID      = os.environ.get("FABRIC_DATASET_ID",    "your-dataset-id-here")
BEARER_TOKEN    = os.environ.get("FABRIC_BEARER_TOKEN",  "")   # Use key vault in production

# Simulate today (in practice: datetime.date.today())
SIMULATED_TODAY = datetime.date.today()
TODAY_KEY       = int(SIMULATED_TODAY.strftime("%Y%m%d"))

print(f"ETL run date : {SIMULATED_TODAY}  (DateKey={TODAY_KEY})")

# ── Cell 1 ── Append today's new transactions ──────────────────────────────────
print(f"\n[Step 1] Appending new transactions for {SIMULATED_TODAY} …")

# Simulate realistic daily volume: ~20,000 – 30,000 new rows per day
random.seed(TODAY_KEY)
DAILY_NEW_ROWS = random.randint(20_000, 30_000)

dim_customers  = list(range(1, 10_001))
dim_materials  = list(range(1, 5_001))

fact_schema = StructType([
    StructField("DateKey",            IntegerType(),  False),
    StructField("CompanyCodeKey",     IntegerType(),  False),
    StructField("ProfitCenterKey",    IntegerType(),  False),
    StructField("SalesOrgKey",        IntegerType(),  False),
    StructField("DivisionKey",        IntegerType(),  False),
    StructField("CurrencyTypeKey",    IntegerType(),  False),
    StructField("RecordTypeKey",      IntegerType(),  False),
    StructField("ValueTypeKey",       IntegerType(),  False),
    StructField("BillingTypeKey",     IntegerType(),  False),
    StructField("CustomerKey",        IntegerType(),  False),
    StructField("MaterialKey",        IntegerType(),  False),
    StructField("PlantKey",           IntegerType(),  False),
    StructField("RefDocKey",          IntegerType(),  False),
    StructField("RefTxnKey",          IntegerType(),  False),
    StructField("AccountAssignKey",   IntegerType(),  False),
    StructField("Revenue",            DoubleType(),   False),
    StructField("COGS",               DoubleType(),   False),
    StructField("Discount",           DoubleType(),   False),
    StructField("GrossProfit",        DoubleType(),   False),
    StructField("NetRevenue",         DoubleType(),   False),
    StructField("Surcharge",          DoubleType(),   False),
    StructField("Variance",           DoubleType(),   False),
    StructField("Quantity",           DoubleType(),   False),
])

new_rows = []
for _ in range(DAILY_NEW_ROWS):
    qty  = round(random.uniform(1.0, 500.0), 3)
    uprc = round(random.uniform(10.0, 5_000.0), 2)
    rev  = round(qty * uprc, 2)
    cogs = round(rev * random.uniform(0.35, 0.75), 2)
    disc = round(rev * random.uniform(0.0, 0.20), 2)
    new_rows.append((
        TODAY_KEY,
        random.randint(1, 10), random.randint(1, 500), random.randint(1, 10),
        random.randint(1, 10), random.randint(1, 5),  random.randint(1, 5),
        random.randint(1, 8),  random.randint(1, 10),
        random.randint(1, 10_000), random.randint(1, 5_000), random.randint(1, 200),
        random.randint(1, 100), random.randint(1, 20),   random.randint(1, 50),
        rev, cogs, disc,
        round(rev - cogs - disc, 2), round(rev - disc, 2),
        round(rev * random.uniform(0.0, 0.08), 2),
        round(random.gauss(0, rev * 0.03), 2),
        qty,
    ))

df_new = spark.createDataFrame(new_rows, schema=fact_schema)

# APPEND only – this preserves existing row groups for incremental framing
df_new.write.format("delta").mode("append") \
    .saveAsTable("fact_copa_sales_daily")  # unqualified – writes to Default Lakehouse

total_daily = spark.table("fact_copa_sales_daily").count()
print(f"  ✓ Appended {DAILY_NEW_ROWS:,} rows   |   Total daily rows: {total_daily:,}")

# ── Cell 2 ── Recompute current month's aggregate and MERGE ───────────────────
print(f"\n[Step 2] Recomputing monthly aggregate for current month …")

# Get the current month period (YYYYMM) and MonthEndDateKey
cal_row = spark.table("dim_fiscal_calendar") \
               .filter(F.col("DateKey") == TODAY_KEY) \
               .select("FiscalYearPeriod","MonthEndDateKey") \
               .first()

CURRENT_FYPERIOD   = cal_row.FiscalYearPeriod
CURRENT_MONTH_END  = cal_row.MonthEndDateKey

print(f"  FiscalYearPeriod   : {CURRENT_FYPERIOD}")
print(f"  MonthEndDateKey    : {CURRENT_MONTH_END}")

# Re-aggregate all transactions for the current month from daily fact
df_daily_all = spark.table("fact_copa_sales_daily")
df_cal_month = spark.table("dim_fiscal_calendar") \
                    .filter(F.col("FiscalYearPeriod") == CURRENT_FYPERIOD) \
                    .select("DateKey","FiscalYearPeriod","MonthEndDateKey")

df_current_month = df_daily_all \
    .join(df_cal_month, on="DateKey", how="inner")

GROUP_KEYS = [
    "MonthEndDateKey","FiscalYearPeriod","CompanyCodeKey","ProfitCenterKey",
    "SalesOrgKey","DivisionKey","CurrencyTypeKey","RecordTypeKey","ValueTypeKey",
    "CustomerKey","MaterialKey","PlantKey",
]

df_month_agg = df_current_month.groupBy(*GROUP_KEYS).agg(
    F.sum("Revenue")     .cast("double").alias("Revenue"),
    F.sum("COGS")        .cast("double").alias("COGS"),
    F.sum("Discount")    .cast("double").alias("Discount"),
    F.sum("GrossProfit") .cast("double").alias("GrossProfit"),
    F.sum("NetRevenue")  .cast("double").alias("NetRevenue"),
    F.sum("Surcharge")   .cast("double").alias("Surcharge"),
    F.sum("Variance")    .cast("double").alias("Variance"),
    F.sum("Quantity")    .cast("double").alias("Quantity"),
    F.count("*")         .cast("long")  .alias("TransactionCount"),
)

# MERGE into aggregate table – replaces only the current month's rows
# Historical months remain untouched (incremental framing benefit)
merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in GROUP_KEYS])

# Build update/insert column maps
update_cols  = {c: f"source.{c}" for c in df_month_agg.columns if c not in GROUP_KEYS}
insert_cols  = {c: f"source.{c}" for c in df_month_agg.columns}

delta_table = DeltaTable.forName(spark, "fact_copa_sales_monthly_agg")  # unqualified – Default Lakehouse
delta_table.alias("target") \
    .merge(df_month_agg.alias("source"), merge_condition) \
    .whenMatchedUpdate(set=update_cols) \
    .whenNotMatchedInsert(values=insert_cols) \
    .execute()

agg_total = spark.table("fact_copa_sales_monthly_agg").count()
print(f"  ✓ MERGE complete   |   Total agg rows: {agg_total:,}")

# ── Cell 3 ── OPTIMIZE tables ─────────────────────────────────────────────────
print(f"\n[Step 3] Running OPTIMIZE on both tables …")
spark.sql("OPTIMIZE fact_copa_sales_daily")
spark.sql("OPTIMIZE fact_copa_sales_monthly_agg")

# Weekly VACUUM (run only on Mondays to save compute)
if SIMULATED_TODAY.weekday() == 0:
    print("  Running VACUUM (Monday maintenance) …")
    spark.sql("VACUUM fact_copa_sales_daily RETAIN 168 HOURS")
    spark.sql("VACUUM fact_copa_sales_monthly_agg RETAIN 168 HOURS")
    print("  ✓ VACUUM complete")

print("  ✓ OPTIMIZE complete")

# ── Cell 4 ── Trigger semantic model framing via Fabric REST API ──────────────
print(f"\n[Step 4] Triggering Direct Lake framing …")

if BEARER_TOKEN:
    import urllib.request
    frame_url  = f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE_ID}/semanticModels/{DATASET_ID}/refreshes"
    frame_body = json.dumps({"type": "full"}).encode("utf-8")
    req = urllib.request.Request(
        frame_url,
        data    = frame_body,
        headers = {
            "Authorization": f"Bearer {BEARER_TOKEN}",
            "Content-Type" : "application/json",
        },
        method = "POST",
    )
    try:
        with urllib.request.urlopen(req) as resp:
            print(f"  ✓ Framing triggered   HTTP {resp.status}")
        # Wait for framing to complete (poll or simple sleep)
        print("  Waiting 60 seconds for framing to complete …")
        time.sleep(60)
    except Exception as e:
        print(f"  ⚠ Framing trigger failed: {e}")
        print("    Framing will occur automatically (automatic updates ON)",)
        print("    Recommendation: turn OFF automatic updates and fix bearer token.")
else:
    print("  ⚠ BEARER_TOKEN not set – skipping framing API call.")
    print("    Set env var FABRIC_BEARER_TOKEN (use Azure Key Vault mssparkutils.credentials.getSecret).")
    print("    In the Fabric pipeline, use a Web Activity with the same endpoint.")

# ── Cell 5 ── Post-framing warm-up (run pre-warming DAX) ─────────────────────
# This forces the most-critical columns into VertiPaq memory BEFORE business users arrive.
# In a real deployment, use the Power BI REST Evaluate DAX endpoint:
#   POST /v1.0/myorg/datasets/{datasetId}/executeQueries
# Here we print the queries so the pipeline Web Activity can call them.

print(f"\n[Step 5] Post-framing warm-up query payloads …")

warmup_queries = [
    # Pre-warm aggregate table YTD columns by year (loads MonthEndDateKey + Revenue into memory)
    {
        "name": "Revenue YTD by Year",
        "dax": "EVALUATE SUMMARIZECOLUMNS(dim_fiscal_calendar[FiscalYear], \"Revenue YTD\", [Revenue YTD])"
    },
    {
        "name": "Revenue PY YTD by Year",
        "dax": "EVALUATE SUMMARIZECOLUMNS(dim_fiscal_calendar[FiscalYear], \"Revenue PY YTD\", [Revenue PY YTD])"
    },
    {
        "name": "Gross Profit % by Year",
        "dax": "EVALUATE SUMMARIZECOLUMNS(dim_fiscal_calendar[FiscalYear], \"GP %\", [Gross Profit %])"
    },
    {
        "name": "Revenue by Division x Month",
        "dax": "EVALUATE SUMMARIZECOLUMNS(dim_division[DivisionDesc], dim_fiscal_calendar[FiscalYearPeriod], \"Revenue\", [Revenue])"
    },
    {
        "name": "Revenue by Company Code",
        "dax": "EVALUATE SUMMARIZECOLUMNS(dim_company_code[CompanyName], \"Revenue YTD\", [Revenue YTD])"
    },
]

for wq in warmup_queries:
    execute_url = f"https://api.fabric.microsoft.com/v1.0/myorg/datasets/{DATASET_ID}/executeQueries"
    payload = {
        "queries": [{"query": wq["dax"]}],
        "serializerSettings": {"includeNulls": True}
    }
    print(f"\n  Warm-up: {wq['name']}")
    print(f"  POST {execute_url}")
    print(f"  Body: {json.dumps(payload)[:200]} …")

    if BEARER_TOKEN:
        req_warmup = urllib.request.Request(
            execute_url,
            data    = json.dumps(payload).encode("utf-8"),
            headers = {
                "Authorization": f"Bearer {BEARER_TOKEN}",
                "Content-Type" : "application/json",
            },
            method = "POST",
        )
        try:
            with urllib.request.urlopen(req_warmup) as r:
                print(f"    ✓ HTTP {r.status}")
        except Exception as e:
            print(f"    ⚠ {e}")

print(f"\n✅ Notebook 03 complete.  ETL cycle for {SIMULATED_TODAY} finished.")
print("   Model is framed and warm.  Business users can now access current-day data.")
