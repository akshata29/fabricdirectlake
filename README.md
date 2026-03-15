# FIN_COPA_Sales_DL — Fabric Direct Lake Demo

End-to-end implementation of the **dual-grain Direct Lake** architecture for a SAP COPA Profitability Analysis model on Microsoft Fabric. Addresses the four production issues documented in `docs/Direct_Lake_Best_Practices.md §16`.

---

## What was built

| Artifact | Path | Purpose |
|---|---|---|
| Data generation | `notebooks/01_generate_copa_data.py` | Creates all Gold layer Delta tables (42 M rows) |
| Monthly aggregate | `notebooks/02_create_monthly_aggregate.py` | Builds the ~700 K row warm-path table |
| Daily ETL | `notebooks/03_etl_incremental_simulation.py` | Incremental append + MERGE + framing |
| Semantic model | `semantic_model/definition/` | Full TMDL definition |
| Deployment script | `scripts/deploy_semantic_model.py` | sempy_labs binding + framing |
| Warmup script | `scripts/post_framing_warmup.py` | Post-ETL cache priming |
| Demo report | `reports/copa_report.html` | Interactive HTML prototype |

---

## Four Issues Fixed

### Issue 1 — Aggregate Table Integration (warm cache + lazy daily loading)

**Root cause**: 42 M row daily fact causes cold-start VertiPaq load on every report refresh.

**Fix**:
- `fact_copa_sales_monthly_agg` (~700 K rows, monthly grain) is the **primary report path**.
- `fact_copa_sales_daily` (42 M rows) loads **only on drill-through**.
- The two facts share `dim_fiscal_calendar` via **different key columns**:
  - `dim_fiscal_calendar[DateKey]` → `fact_copa_sales_daily[DateKey]` (active)
  - `dim_fiscal_calendar[MonthEndDateKey]` → `fact_copa_sales_monthly_agg[MonthEndDateKey]` (active)
- Both relationships are **active simultaneously** because they use different columns.

**Impact**: 95 % of report queries hit the 200 MB aggregate table, avoiding the 23 GB daily fact entirely.

---

### Issue 2 — Bidirectional Relationships / Slicer Auto-Update

**Root cause**: Bidirectional relationships are **not required** for slicers to work. Single-direction relationships from dimension → fact ARE sufficient for slicers to filter all visuals.

**Fix**: All relationships are `crossFilteringBehavior: singleDirection` in `relationships.tmdl`.

**Why this works**: A slicer on `dim_division[DivisionDesc]` creates a filter context on `dim_division`. That filter travels **along** the single-direction relationship into the fact table, which is exactly what is needed. Cross-filtering (dim filtered by fact) is only needed for specific measure patterns and can be done explicitly with `CROSSFILTER()` in DAX.

---

### Issue 3 — isActiveMeasure Filter Not Working

**Root cause**: Visual-level filters cannot be applied to **slicer visuals** in Power BI. The `IsActiveMeasure = 1` filter that controls which measures appear in a field parameter slicer requires the slicer to accept visual filters — which it does not.

**Fix**: DATATABLE-based field parameters + `SWITCH(SELECTEDVALUE())` measures.

```dax
// In SLS_Measure1 field parameter table:
DATATABLE("SLS_Measure1", STRING, "SLS_Order", INTEGER,
  {{"Revenue YTD", 1}, {"Gross Profit YTD", 2}, {"Gross Profit % YTD", 3}, ...}
)

// In the dynamic SWITCH measure:
Selected Measure 1 =
  VAR _sel = SELECTEDVALUE(SLS_Measure1[SLS_Measure1], "Revenue YTD")
  RETURN SWITCH(_sel,
    "Revenue YTD",        [Revenue YTD],
    "Gross Profit YTD",   [Gross Profit YTD],
    ...
  )
```

The slicer on `SLS_Measure1[SLS_Measure1]` drives `SELECTEDVALUE()` in the measure. No `IsActiveMeasure` column or visual filter needed.

---

### Issue 4 — Errors Adding Aggregate Table (Ambiguous Relationship Paths)

**Root cause**: When `dim_division` has a **bidirectional** relationship to `fact_copa_sales_daily` AND a single-direction relationship to `fact_copa_sales_monthly_agg`, VertiPaq reports an "ambiguous filter path" error. The engine cannot determine which relationship should propagate filters when both facts are in the same query.

**Fix**: Remove ALL bidirectional relationships. Make every relationship `singleDirection`. This is architecturally safer, more explicit, and required for dual-fact models.

---

## Deployment — Step by Step

### Prerequisites

- Microsoft Fabric capacity (F4 or higher recommended for 42 M rows)
- Python `semantic-link-labs` installed in Fabric notebook environment
- Workspace with at least one Lakehouse

### Step 1 — Run data generation notebook

```
Upload notebooks/01_generate_copa_data.py to your Fabric workspace.
Attach to any Spark cluster and run all cells.
Creates: lh_gold_copa lakehouse with 17 Delta tables.
Runtime: ~15–25 minutes at standard Fabric capacity.
```

### Step 2 — Create monthly aggregate

```
Run notebooks/02_create_monthly_aggregate.py in the same workspace.
Attach to lh_gold_copa lakehouse.
Creates: fact_copa_sales_monthly_agg (~700 K rows).
Runtime: ~3–5 minutes.
```

### Step 3 — Deploy semantic model

Option A — Git integration (recommended):
1. Connect your Fabric workspace to Git.
2. Push `semantic_model/` folder to the repo.
3. Fabric Git integration deploys the TMDL automatically.
4. Run `scripts/deploy_semantic_model.py` to bind tables and configure settings.

Option B — sempy_labs:
1. Upload `semantic_model/` to `lh_gold_copa/Files/tmdl/`.
2. Run `scripts/deploy_semantic_model.py` in a Fabric notebook.

### Step 4 — Configure DirectLakeBehavior

Run `scripts/deploy_semantic_model.py` which:
- Sets `directLakeBehavior = directLakeOnly` (no silent import fallback)
- Disables `directLakeAutoSync` (manual framing control)
- Triggers initial framing
- Runs warmup queries

### Step 5 — Set Fixed Identity SCC

In Fabric workspace settings → Semantic model → **Credentials**:
1. Select **Fixed Identity** (not delegated identity).
2. Sign in with a service principal or workspace identity.
3. This ensures framing uses a consistent identity — required for production.

### Step 6 — Schedule daily ETL

Create a Fabric Data Pipeline:
```
Activity 1: Notebook — 03_etl_incremental_simulation.py
Activity 2: Notebook/Script — post_framing_warmup.py
Schedule: Daily at 06:00 UTC
```

The ETL notebook handles:
- Appending ~25 K new daily rows to `fact_copa_sales_daily`
- MERGE of current month into `fact_copa_sales_monthly_agg`
- OPTIMIZE + VACUUM on both fact tables
- Framing trigger via REST API
- Cache-priming DAX queries

---

## Data Model Summary

### Tables

| Table | Rows | Grain | Mode | Notes |
|---|---|---|---|---|
| `fact_copa_sales_monthly_agg` | ~700 K | Month × All dims | Direct Lake | Primary report path |
| `fact_copa_sales_daily` | 42 M | Day × All dims | Direct Lake | Drill-through only |
| `dim_fiscal_calendar` | 3,652 | Date | Direct Lake | DateKey + MonthEndDateKey |
| `dim_company_code` | 10 | Company | Direct Lake | |
| `dim_profit_center` | 500 | Profit Center | Direct Lake | |
| `dim_sales_org` | 10 | Sales Org | Direct Lake | |
| `dim_division` | 10 | Division | Direct Lake | |
| `dim_currency_type` | 5 | Currency | Direct Lake | |
| `dim_record_type` | 5 | Record Type | Direct Lake | Actual/Plan/Forecast |
| `dim_value_type` | 5 | Value Type | Direct Lake | |
| `dim_billing_type` | 8 | Billing Type | Direct Lake | Daily fact only dim |
| `dim_customer` | 10,000 | Customer | Direct Lake | |
| `dim_material` | 5,000 | Material | Direct Lake | |
| `dim_plant` | 200 | Plant | Direct Lake | |
| `dim_reference_txn` | 2,000 | Reference Txn | Direct Lake | Daily fact only |
| `dim_reference_doc` | 2,000 | Reference Doc | Direct Lake | Daily fact only |
| `dim_account_assignment` | 500 | Account | Direct Lake | Daily fact only |
| `SLS_Measure1` | 10 | — | Calculated | Dynamic measure selector |
| `SLS_Measure2` | 8 | — | Calculated | Secondary measure selector |
| `SLS_ParameterCurr` | 3 | — | Calculated | Currency selector |

### Key Relationships

All relationships are **single-direction** (dim → fact).

```
dim_fiscal_calendar[DateKey]          →  fact_copa_sales_daily[DateKey]         (ACTIVE)
dim_fiscal_calendar[MonthEndDateKey]  →  fact_copa_sales_monthly_agg[MonthEndDateKey] (ACTIVE)
dim_company_code[CompanyCodeKey]      →  fact_copa_sales_monthly_agg[CompanyCodeKey]  (ACTIVE)
dim_company_code[CompanyCodeKey]      →  fact_copa_sales_daily[CompanyCodeKey]        (ACTIVE)
... (same pattern for all 11 shared dimensions)
dim_billing_type[BillingTypeKey]      →  fact_copa_sales_daily[BillingTypeKey]   (ACTIVE, daily only)
```

---

## Demo Report

Open `reports/copa_report.html` in any browser — no server required.

Tabs:
- **Executive Overview** — KPI cards, monthly revenue chart, GP% by division, CY vs PY trend, record type mix. Slicers: Fiscal Year, Division, Record Type, Dynamic Measure (SLS_Measure1), Currency.
- **By Division** — bar chart + table, GP% comparison.
- **Top Customers** — top 15 customers by Revenue YTD with bar chart column.
- **Transaction Detail** — sample rows from the 42 M row daily fact path.
- **Architecture** — explanation of all four issues and how they were resolved.

---

## V-Order and OPTIMIZE

All Delta tables are written with V-Order enabled:
```python
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")
```

After every write, OPTIMIZE runs on each table:
```python
spark.sql(f"OPTIMIZE {lakehouse_name}.{table_name}")
```

**No date partitioning** on the fact tables. Date partitioning fragments row groups, which reduces VertiPaq compression efficiency. Flat unpartitioned Delta tables with V-Order give optimal Direct Lake cold-read and VertiPaq performance.

---

## Performance Expectations

| Scenario | Expected latency |
|---|---|
| First report open (aggregate warm) | < 3 seconds |
| First report open (aggregate cold, after framing) | 5–15 seconds (VertiPaq load of ~200 MB) |
| Drill-through to daily fact (first query) | 15–45 seconds (lazy VertiPaq load of ~23 GB) |
| Drill-through to daily fact (subsequent) | < 5 seconds (from VertiPaq cache) |
| After post_framing_warmup.py runs | All aggregate queries < 2 seconds |

---

## File Structure

```
fabricdirectlake/
├── data/                              # (empty – data lives in Fabric lakehouse)
├── docs/
│   └── Direct_Lake_Best_Practices.md  # Source architecture document
├── notebooks/
│   ├── 01_generate_copa_data.py       # Generate 42M rows + all dimensions
│   ├── 02_create_monthly_aggregate.py # Build ~700K row aggregate table
│   └── 03_etl_incremental_simulation.py  # Daily ETL: append + MERGE + frame
├── semantic_model/
│   └── definition/
│       ├── database.tmdl              # Database-level settings
│       ├── model.tmdl                 # Model root (culture, dataAccessOptions)
│       ├── relationships.tmdl         # ALL relationships (27 total, all singleDirection)
│       └── tables/
│           ├── dim_fiscal_calendar.tmdl    # Date dim (DateKey + MonthEndDateKey)
│           ├── dim_dimensions.tmdl         # 14 dimension tables
│           ├── fact_copa_sales_monthly_agg.tmdl  # Aggregate fact (~700K)
│           ├── fact_copa_sales_daily.tmdl  # Daily fact (42M rows)
│           ├── field_parameters.tmdl       # SLS_Measure1/2, SLS_ParameterCurr
│           └── measures_table.tmdl         # All DAX measures
├── scripts/
│   ├── deploy_semantic_model.py       # Deploy + bind + configure via sempy_labs
│   └── post_framing_warmup.py         # Post-ETL framing + cache priming
└── reports/
    └── copa_report.html               # Interactive HTML demo report
```
