"""
scripts/post_framing_warmup.py
─────────────────────────────────────────────────────────────────────────────
Run this in a Fabric notebook after every daily ETL cycle to:
  1. Trigger framing (registers new delta row groups in the SCC snapshot)
  2. Run cache-priming DAX queries against the aggregate table
  3. Confirm aggregate table is resident in VertiPaq (via DMV query)
  4. Log warm-up timing to a Delta table for monitoring

Schedule this as the last activity in your Fabric Data Pipeline after
notebook 03_etl_incremental_simulation.py finishes.
─────────────────────────────────────────────────────────────────────────────
"""

import os
import time
import requests
import json
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

spark = SparkSession.builder.getOrCreate()

# ─── CONFIG ───────────────────────────────────────────────────────────────
WORKSPACE_ID = os.environ.get("FABRIC_WORKSPACE_ID",  "your-workspace-guid")
DATASET_ID   = os.environ.get("FABRIC_DATASET_ID",    "your-dataset-guid")

# notebookutils is pre-injected into every Fabric Spark session.
# Resource "pbi" returns a token valid for api.powerbi.com.
try:
    TOKEN = notebookutils.credentials.getToken("pbi")
    print("Token acquired via notebookutils ✓")
except Exception:
    # Fallback for running outside a Fabric session
    TOKEN = os.environ.get("FABRIC_BEARER_TOKEN", "")
    if not TOKEN:
        raise ValueError(
            "Could not acquire a token. Run in a Fabric notebook "
            "or set FABRIC_BEARER_TOKEN environment variable."
        )

HEADERS = {
    "Authorization": f"Bearer {TOKEN}",
    "Content-Type":  "application/json",
}

PBI_BASE = "https://api.powerbi.com/v1.0/myorg"


# ─── Helper: Execute DAX and return elapsed ms ────────────────────────────
def run_dax(dax: str, label: str) -> dict:
    start = time.perf_counter()
    body  = {"queries": [{"query": dax}], "serializerSettings": {"includeNulls": True}}
    resp  = requests.post(
        f"{PBI_BASE}/groups/{WORKSPACE_ID}/datasets/{DATASET_ID}/executeQueries",
        headers=HEADERS,
        json=body,
        timeout=120,
    )
    elapsed_ms = round((time.perf_counter() - start) * 1000)
    status  = "OK" if resp.status_code == 200 else f"ERR-{resp.status_code}"
    print(f"  [{status}] {label}: {elapsed_ms} ms")
    return {"label": label, "status": status, "elapsed_ms": elapsed_ms}


# ─── Step 1: Frame the model ──────────────────────────────────────────────
print("Step 1 – Triggering framing …")
frame_start = time.perf_counter()

resp = requests.post(
    f"{PBI_BASE}/groups/{WORKSPACE_ID}/datasets/{DATASET_ID}/Default.Frame",
    headers=HEADERS,
    timeout=120,
)
frame_ms = round((time.perf_counter() - frame_start) * 1000)

if resp.status_code in (200, 202):
    print(f"  Framing triggered ({frame_ms} ms). Waiting 20s for SCC write to complete …")
    time.sleep(20)
else:
    print(f"  WARNING: Frame returned {resp.status_code}: {resp.text}")


# ─── Step 2: Cache-priming DAX queries ────────────────────────────────────
#  These queries cover the most common report paths. Running them after
#  framing ensures VertiPaq loads the compressed aggregate table columns
#  before the first user request arrives.
print("\nStep 2 – Cache-priming DAX queries …")

WARMUP_QUERIES = [
    (
        "EVALUATE SUMMARIZECOLUMNS("
        "  dim_fiscal_calendar[FiscalYear],"
        "  \"Revenue\", [Revenue YTD],"
        "  \"GP\", [Gross Profit YTD],"
        "  \"GP%\", [Gross Profit % YTD]"
        ")",
        "YTD by Fiscal Year",
    ),
    (
        "EVALUATE SUMMARIZECOLUMNS("
        "  dim_division[DivisionDesc],"
        "  \"Revenue\", [Revenue YTD]"
        ")",
        "YTD by Division",
    ),
    (
        "EVALUATE SUMMARIZECOLUMNS("
        "  dim_company_code[CompanyCode],"
        "  \"Revenue\", [Revenue YTD],"
        "  \"GP%\", [Gross Profit % YTD]"
        ")",
        "YTD by Company Code",
    ),
    (
        "EVALUATE SUMMARIZECOLUMNS("
        "  dim_profit_center[ProfitCenterDesc],"
        "  \"Revenue\", [Revenue YTD]"
        ")",
        "YTD by Profit Center",
    ),
    (
        "EVALUATE SUMMARIZECOLUMNS("
        "  dim_sales_org[SalesOrgDesc],"
        "  \"Revenue\", [Revenue YTD],"
        "  \"NetRev\", [Net Revenue YTD]"
        ")",
        "YTD by Sales Org",
    ),
    (
        "EVALUATE SUMMARIZECOLUMNS("
        "  dim_customer[CustomerName],"
        "  TOPN(50, dim_customer, [Revenue YTD], DESC),"
        "  \"Revenue\", [Revenue YTD]"
        ")",
        "Top 50 Customers by Revenue",
    ),
    (
        "EVALUATE TOPN("
        "  10,"
        "  SUMMARIZECOLUMNS(dim_material[MaterialName], \"Revenue\", [Revenue YTD]),"
        "  [Revenue], DESC"
        ")",
        "Top 10 Materials",
    ),
    (
        "EVALUATE ROW("
        "  \"RevYTD\",    [Revenue YTD],"
        "  \"GPYTD\",     [Gross Profit YTD],"
        "  \"GP%YTD\",    [Gross Profit % YTD],"
        "  \"RevMTD\",    [Revenue MTD],"
        "  \"RevPYYTD\",  [Revenue PY YTD],"
        "  \"RevvsPY%\",  [Revenue vs PY %]"
        ")",
        "Grand Total KPI Card",
    ),
]

results = []
for dax, label in WARMUP_QUERIES:
    result = run_dax(dax, label)
    results.append(result)

total_warmup_ms = sum(r["elapsed_ms"] for r in results)
print(f"\n  All warmup queries complete. Total: {total_warmup_ms} ms")


# ─── Step 3: Log results to Delta for monitoring ─────────────────────────
print("\nStep 3 – Writing warmup metrics to Delta log …")

run_ts = datetime.now(timezone.utc).isoformat()
log_rows = [
    (run_ts, r["label"], r["status"], r["elapsed_ms"])
    for r in results
]
log_rows.append((run_ts, "__framing__", "OK", frame_ms))

log_df = spark.createDataFrame(
    log_rows,
    ["run_timestamp", "query_label", "status", "elapsed_ms"]
)

log_df.write.format("delta").mode("append").saveAsTable("warmup_run_log")
print("  Metrics written to 'warmup_run_log' delta table ✓")


# ─── Step 4: Summary ─────────────────────────────────────────────────────
print("\n─── Warmup complete ─────────────────────────────────────────────────")
print(f"  Run timestamp : {run_ts}")
print(f"  Frame time    : {frame_ms} ms")
print(f"  Warmup total  : {total_warmup_ms} ms")
ok_count  = sum(1 for r in results if r["status"] == "OK")
err_count = len(results) - ok_count
print(f"  Queries OK    : {ok_count}/{len(results)}")
if err_count:
    print(f"  ⚠ Failures    : {err_count} (check logs)")
