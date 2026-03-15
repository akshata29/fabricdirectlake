"""
scripts/deploy_semantic_model.py
─────────────────────────────────────────────────────────────────────────────
Deploy or refresh the FIN_COPA_Sales_DL semantic model in Microsoft Fabric
using semantic-link-labs (sempy_labs) and the Fabric REST API.

Prerequisites (run once in a Fabric notebook cell):
    %pip install semantic-link-labs --quiet

Usage:
    Run in a Fabric Notebook attached to any workspace.
    Set the four variables in the CONFIG section below.

What this script does:
    1.  Validates config and checks lakehouse exists
    2.  Creates (or updates) the semantic model from the TMDL files in Git
    3.  Binds all Direct Lake tables to lh_gold_copa
    4.  Sets DirectLakeBehavior = DirectLakeOnly (no silent fallback to import)
    5.  Disables Automatic Repository Sync (manual framing control)
    6.  Runs an initial full-framing + warmup query cycle
─────────────────────────────────────────────────────────────────────────────
"""

# ─── CONFIG – edit these four values ──────────────────────────────────────
WORKSPACE_NAME  = "astexternaleus"   # e.g. "COPA Analytics WS"
LAKEHOUSE_NAME  = "lh_gold_copa"                 # must already exist
DATASET_NAME    = "FIN_COPA_Sales_DL"
TMDL_FOLDER     = "/lakehouse/default/Files/tmdl"  # where you uploaded TMDL

# After successful deployment set this to the actual dataset GUID
# (leave blank on first run – script will print the GUID for you)
DATASET_GUID    = "e3c1b263-a7e7-4ba5-a31c-3b733df4920b"
# ──────────────────────────────────────────────────────────────────────────

import os
import time
import json
import requests
from sempy_labs.tom import connect_semantic_model

# ─── Step 0: Token ────────────────────────────────────────────────────────
# notebookutils is the standard Fabric notebook token API.
# It is pre-injected into every Fabric Spark session – no import needed.
# Resource "pbi" returns a token valid for both api.powerbi.com and
# api.fabric.microsoft.com (they share the same AAD audience).
try:
    token = notebookutils.credentials.getToken("pbi")
except Exception as _e:
    # Fallback: read from env var when running outside a Fabric session
    token = os.environ.get("FABRIC_BEARER_TOKEN", "")
    if not token:
        raise RuntimeError(
            "Could not acquire a token. Run this script in a Fabric notebook "
            "or set the FABRIC_BEARER_TOKEN environment variable."
        ) from _e

HEADERS = {
    "Authorization": f"Bearer {token}",
    "Content-Type":  "application/json",
}

BASE_URL = "https://api.fabric.microsoft.com/v1"


def get_workspace_id(name: str) -> str:
    """Return the workspace GUID for the given display name."""
    resp = requests.get(f"{BASE_URL}/workspaces", headers=HEADERS)
    resp.raise_for_status()
    for ws in resp.json().get("value", []):
        if ws["displayName"] == name:
            return ws["id"]
    raise ValueError(f"Workspace '{name}' not found. Check your config.")


def get_lakehouse_id(workspace_id: str, name: str) -> str:
    """Return the lakehouse GUID for the given display name."""
    resp = requests.get(
        f"{BASE_URL}/workspaces/{workspace_id}/lakehouses", headers=HEADERS
    )
    resp.raise_for_status()
    for lh in resp.json().get("value", []):
        if lh["displayName"] == name:
            return lh["id"]
    raise ValueError(
        f"Lakehouse '{name}' not found in workspace '{WORKSPACE_NAME}'. "
        "Run notebooks/01_generate_copa_data.py first."
    )


def get_dataset_id(workspace_id: str, name: str) -> str | None:
    """Return the dataset GUID if it exists, else None."""
    resp = requests.get(
        f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets",
        headers=HEADERS,
    )
    resp.raise_for_status()
    for ds in resp.json().get("value", []):
        if ds["name"] == name:
            return ds["id"]
    return None


# ─── Step 1: Resolve workspace & lakehouse ────────────────────────────────
print("Step 1 – Resolving workspace and lakehouse …")
workspace_id = get_workspace_id(WORKSPACE_NAME)
lakehouse_id  = get_lakehouse_id(workspace_id, LAKEHOUSE_NAME)
print(f"  Workspace : {WORKSPACE_NAME} ({workspace_id})")
print(f"  Lakehouse : {LAKEHOUSE_NAME} ({lakehouse_id})")


# ─── DL table map (used in Steps 2 and 3) ────────────────────────────────
DL_TABLES = {
    "dim_fiscal_calendar":         "dim_fiscal_calendar",
    "dim_company_code":            "dim_company_code",
    "dim_profit_center":           "dim_profit_center",
    "dim_sales_org":               "dim_sales_org",
    "dim_division":                "dim_division",
    "dim_currency_type":           "dim_currency_type",
    "dim_record_type":             "dim_record_type",
    "dim_value_type":              "dim_value_type",
    "dim_billing_type":            "dim_billing_type",
    "dim_customer":                "dim_customer",
    "dim_material":                "dim_material",
    "dim_plant":                   "dim_plant",
    "dim_reference_txn":           "dim_reference_txn",
    "dim_reference_doc":           "dim_reference_doc",
    "dim_account_assignment":      "dim_account_assignment",
    "fact_copa_sales_monthly_agg": "fact_copa_sales_monthly_agg",
    "fact_copa_sales_daily":       "fact_copa_sales_daily",
}

# ─── Step 2: Create or validate dataset exists ────────────────────────────
print("\nStep 2 – Checking for existing semantic model …")
dataset_id = DATASET_GUID if DATASET_GUID else get_dataset_id(workspace_id, DATASET_NAME)

if not dataset_id:
    print(f"  Dataset '{DATASET_NAME}' not found. Creating via Semantic Link Labs …")
    from sempy_labs.directlake import generate_direct_lake_semantic_model
    generate_direct_lake_semantic_model(
        dataset=DATASET_NAME,
        lakehouse_tables=list(DL_TABLES.values()),
        workspace=WORKSPACE_NAME,
        lakehouse=LAKEHOUSE_NAME,
        lakehouse_workspace=WORKSPACE_NAME,
        schema="dbo",
        overwrite=False,
        refresh=False,
    )
    print("  Direct Lake model skeleton created ✓")
    dataset_id = get_dataset_id(workspace_id, DATASET_NAME)
    print(f"  Dataset ID: {dataset_id}")
    print(f"\n  *** Copy this GUID into DATASET_GUID: {dataset_id} ***\n")
else:
    print(f"  Found existing dataset: {DATASET_NAME} ({dataset_id})")


# ─── Step 3: Add _Measures, field parameters, and relationships via TOM ──────
print("\nStep 3 – Adding _Measures table, field parameters, and relationships via TOM …")

import pathlib as _pl


def _parse_tmdl_measures(tmdl_text):
    """Parse measure defs from TMDL text.
    Returns list of (name, expression, display_folder, format_string).
    Expression lines are stripped of leading whitespace (DAX ignores it).
    """
    import re
    measures = []
    lines = tmdl_text.splitlines()
    i = 0
    while i < len(lines):
        ln = lines[i]
        mat = re.match(r"^( +)measure '(.+?)'\s*=(.*)", ln)
        if not mat:
            i += 1
            continue
        base_ind = len(mat.group(1))
        name = mat.group(2)
        inline = mat.group(3).strip()
        expr_buf, folder, fmt = [], '', ''
        if inline:
            expr_buf.append(inline)
        i += 1
        while i < len(lines):
            nxt = lines[i]
            if not nxt.strip():
                i += 1
                continue
            nxt_ind = len(nxt) - len(nxt.lstrip())
            if nxt_ind <= base_ind:
                break
            s = nxt.strip()
            if nxt_ind == base_ind + 4:
                if s.startswith('displayFolder:'):
                    folder = s[14:].strip()
                elif s.startswith('formatString:'):
                    fmt = s[13:].strip()
                i += 1
            else:
                expr_buf.append(s)
                i += 1
        measures.append((name, '\n'.join(expr_buf), folder, fmt))
    return measures


# All 26 relationships: (fromTable.fromCol, toTable.toCol, isActive)
# Relationship tuple format: (FromTable.FromCol, ToTable.ToCol, isActive)
# In TOM SingleColumnRelationship:
#   FromColumn = MANY side (fact / foreign key)
#   ToColumn   = ONE  side (dim  / primary key)
# Filter propagates: ToColumn's table → FromColumn's table (OneDirection)
RELATIONSHIPS = [
    # ── Daily fact → calendar (active: date slicer on dim_fiscal_calendar filters daily grain) ─
    ("fact_copa_sales_daily.DateKey",                 "dim_fiscal_calendar.DateKey",              True),
    # ── Monthly agg → calendar (active: FiscalYear/Period slicers filter agg measures) ─────────
    ("fact_copa_sales_monthly_agg.MonthEndDateKey",   "dim_fiscal_calendar.DateKey",              True),
    # ── Monthly agg ← dimensions: ACTIVE – slicers on dims filter all base measures ─────────────
    ("fact_copa_sales_monthly_agg.CompanyCodeKey",    "dim_company_code.CompanyCodeKey",          True),
    ("fact_copa_sales_monthly_agg.ProfitCenterKey",   "dim_profit_center.ProfitCenterKey",        True),
    ("fact_copa_sales_monthly_agg.SalesOrgKey",       "dim_sales_org.SalesOrgKey",                True),
    ("fact_copa_sales_monthly_agg.DivisionKey",       "dim_division.DivisionKey",                 True),
    ("fact_copa_sales_monthly_agg.CurrencyTypeKey",   "dim_currency_type.CurrencyTypeKey",        True),
    ("fact_copa_sales_monthly_agg.RecordTypeKey",     "dim_record_type.RecordTypeKey",            True),
    ("fact_copa_sales_monthly_agg.ValueTypeKey",      "dim_value_type.ValueTypeKey",              True),
    ("fact_copa_sales_monthly_agg.CustomerKey",       "dim_customer.CustomerKey",                 True),
    ("fact_copa_sales_monthly_agg.MaterialKey",       "dim_material.MaterialKey",                 True),
    ("fact_copa_sales_monthly_agg.PlantKey",          "dim_plant.PlantKey",                       True),
    # ── Daily fact ← dimensions: INACTIVE – activate via USERELATIONSHIP for drill-through ──────
    ("fact_copa_sales_daily.CompanyCodeKey",          "dim_company_code.CompanyCodeKey",          False),
    ("fact_copa_sales_daily.ProfitCenterKey",         "dim_profit_center.ProfitCenterKey",        False),
    ("fact_copa_sales_daily.SalesOrgKey",             "dim_sales_org.SalesOrgKey",                False),
    ("fact_copa_sales_daily.DivisionKey",             "dim_division.DivisionKey",                 False),
    ("fact_copa_sales_daily.CurrencyTypeKey",         "dim_currency_type.CurrencyTypeKey",        False),
    ("fact_copa_sales_daily.RecordTypeKey",           "dim_record_type.RecordTypeKey",            False),
    ("fact_copa_sales_daily.ValueTypeKey",            "dim_value_type.ValueTypeKey",              False),
    ("fact_copa_sales_daily.BillingTypeKey",          "dim_billing_type.BillingTypeKey",          False),
    ("fact_copa_sales_daily.CustomerKey",             "dim_customer.CustomerKey",                 False),
    ("fact_copa_sales_daily.MaterialKey",             "dim_material.MaterialKey",                 False),
    ("fact_copa_sales_daily.PlantKey",                "dim_plant.PlantKey",                       False),
    ("fact_copa_sales_daily.RefTxnKey",               "dim_reference_txn.RefTxnKey",              False),
    ("fact_copa_sales_daily.RefDocKey",               "dim_reference_doc.RefDocKey",              False),
    ("fact_copa_sales_daily.AccountAssignKey",        "dim_account_assignment.AccountAssignKey",  False),
]

with connect_semantic_model(
    dataset=DATASET_NAME,
    workspace=WORKSPACE_NAME,
    readonly=False
) as tom:
    import Microsoft.AnalysisServices.Tabular as TAB
    m = tom.model

    # 3a-pre. Remove any previously-added calculated tables so Step 3 is idempotent.
    _CALC_TABLES = ["_Measures", "SLS_Measure1", "SLS_Measure2", "SLS_ParameterCurr"]
    for _ct_name in _CALC_TABLES:
        _existing = next((t for t in m.Tables if t.Name == _ct_name), None)
        if _existing is not None:
            m.Tables.Remove(_existing)
            print(f"  Removed existing table: {_ct_name}")
    # Also clear any existing relationships to avoid duplicates on re-run.
    for _r in list(m.Relationships):
        m.Relationships.Remove(_r)

    # 3a. _Measures calculated table – parse measures from the TMDL file uploaded
    #     to the lakehouse.  generate_direct_lake_semantic_model (Step 2) already
    #     created all 17 DL entity-partition tables and the DatabaseQuery expression.
    _meas_hits = list(_pl.Path(TMDL_FOLDER).rglob("measures_table.tmdl"))
    if not _meas_hits:
        raise FileNotFoundError(
            "measures_table.tmdl not found under TMDL_FOLDER.\n"
            "Upload semantic_model/definition/ to /lakehouse/default/Files/tmdl/ first."
        )
    _measures_list = _parse_tmdl_measures(_meas_hits[0].read_text(encoding="utf-8"))
    print(f"  Parsed {len(_measures_list)} measures from measures_table.tmdl")

    _m_tbl = TAB.Table()
    _m_tbl.Name = "_Measures"
    _ph_col = TAB.DataColumn()
    _ph_col.Name = "__placeholder"
    _ph_col.SourceColumn = "__placeholder"
    _ph_col.DataType = TAB.DataType.Int64
    _ph_col.IsHidden = True
    _ph_col.SummarizeBy = getattr(TAB.AggregateFunction, "None")
    _m_tbl.Columns.Add(_ph_col)

    for _mn, _me, _mf, _mfmt in _measures_list:
        _meas = TAB.Measure()
        _meas.Name = _mn
        _meas.Expression = _me
        if _mf:
            _meas.DisplayFolder = _mf
        if _mfmt:
            _meas.FormatString = _mfmt
        _m_tbl.Measures.Add(_meas)

    _calc_part = TAB.Partition()
    _calc_part.Name = "_Measures-placeholder"
    _calc_part.Mode = TAB.ModeType.Import
    _calc_src = TAB.CalculatedPartitionSource()
    _calc_src.Expression = 'ROW("__placeholder", 1)'
    _calc_part.Source = _calc_src
    _m_tbl.Partitions.Add(_calc_part)
    m.Tables.Add(_m_tbl)
    print(f"  + Table: _Measures  ({len(_measures_list)} measures)")

    # 3b. Field parameter tables (DATATABLE calculated partitions)
    _FIELD_PARAMS = [
        {
            "name": "SLS_Measure1",
            "columns": [
                ("SLS_Measure1",        TAB.DataType.String),
                ("SLS_Measure1_Order",  TAB.DataType.Int64),
                ("SLS_Measure1_Fields", TAB.DataType.String),
            ],
            "partition": "SLS_Measure1-Field",
            "expression": (
                'DATATABLE(\n'
                '    "SLS_Measure1", STRING,\n'
                '    "SLS_Measure1_Fields", STRING,\n'
                '    "SLS_Measure1_Order", INTEGER,\n'
                '    {\n'
                '        {"Revenue YTD",           "[Revenue YTD]",           1},\n'
                '        {"Revenue PY YTD",        "[Revenue PY YTD]",        2},\n'
                '        {"Gross Profit YTD",      "[Gross Profit YTD]",      3},\n'
                '        {"Gross Profit % YTD",    "[Gross Profit % YTD]",    4},\n'
                '        {"Net Revenue YTD",       "[Net Revenue YTD]",       5},\n'
                '        {"COGS YTD",              "[COGS YTD]",              6},\n'
                '        {"Discount YTD",          "[Discount YTD]",          7},\n'
                '        {"Quantity YTD",          "[Quantity YTD]",          8},\n'
                '        {"Revenue MTD",           "[Revenue MTD]",           9},\n'
                '        {"Revenue vs PY",         "[Revenue vs PY %]",       10}\n'
                '    }\n'
                ')'
            ),
        },
        {
            "name": "SLS_Measure2",
            "columns": [
                ("SLS_Measure2",        TAB.DataType.String),
                ("SLS_Measure2_Order",  TAB.DataType.Int64),
                ("SLS_Measure2_Fields", TAB.DataType.String),
            ],
            "partition": "SLS_Measure2-Field",
            "expression": (
                'DATATABLE(\n'
                '    "SLS_Measure2", STRING,\n'
                '    "SLS_Measure2_Fields", STRING,\n'
                '    "SLS_Measure2_Order", INTEGER,\n'
                '    {\n'
                '        {"Revenue",         "[Revenue Total]",       1},\n'
                '        {"Gross Profit",    "[Gross Profit Total]",  2},\n'
                '        {"COGS",            "[COGS Total]",          3},\n'
                '        {"Net Revenue",     "[Net Revenue Total]",   4},\n'
                '        {"Discount",        "[Discount Total]",      5},\n'
                '        {"Quantity",        "[Quantity Total]",      6},\n'
                '        {"Variance",        "[Variance Total]",      7},\n'
                '        {"Surcharge",       "[Surcharge Total]",     8}\n'
                '    }\n'
                ')'
            ),
        },
        {
            "name": "SLS_ParameterCurr",
            "columns": [
                ("SLS_ParameterCurr",       TAB.DataType.String),
                ("SLS_ParameterCurr_Order", TAB.DataType.Int64),
            ],
            "partition": "SLS_ParameterCurr-Field",
            "expression": (
                'DATATABLE(\n'
                '    "SLS_ParameterCurr", STRING,\n'
                '    "SLS_ParameterCurr_Order", INTEGER,\n'
                '    {\n'
                '        {"All Currencies",          1},\n'
                '        {"Company Code Currency",   2},\n'
                '        {"Transaction Currency",    3},\n'
                '        {"Group Currency",          4}\n'
                '    }\n'
                ')'
            ),
        },
    ]

    for _fp in _FIELD_PARAMS:
        _fp_tbl = TAB.Table()
        _fp_tbl.Name = _fp["name"]
        for _cn, _ct in _fp["columns"]:
            _c = TAB.DataColumn()
            _c.Name = _cn
            _c.SourceColumn = _cn
            _c.DataType = _ct
            _c.SummarizeBy = getattr(TAB.AggregateFunction, "None")
            _fp_tbl.Columns.Add(_c)
        _fp_part = TAB.Partition()
        _fp_part.Name = _fp["partition"]
        _fp_part.Mode = TAB.ModeType.Import
        _fp_src = TAB.CalculatedPartitionSource()
        _fp_src.Expression = _fp["expression"]
        _fp_part.Source = _fp_src
        _fp_tbl.Partitions.Add(_fp_part)
        m.Tables.Add(_fp_tbl)
        print(f"  + Table: {_fp['name']}  (field parameter)")

    # 3b-post. Mark dim_fiscal_calendar as a Date Table (BPA: "Model should have a date table").
    _fc_tbl = next((t for t in m.Tables if t.Name == "dim_fiscal_calendar"), None)
    if _fc_tbl is not None:
        _fc_tbl.DataCategory = "Time"
        try:
            _fc_tbl.IsDateTable = True
            _fc_date_col = next((c for c in _fc_tbl.Columns if c.Name == "Date"), None)
            if _fc_date_col:
                _fc_tbl.DateTimeColumn = _fc_date_col
        except AttributeError:
            # Fallback: set via annotation (older TOM versions)
            _existing_ann = next((a for a in _fc_tbl.Annotations if a.Name == "IsDateTable"), None)
            if _existing_ann is None:
                _ann = TAB.Annotation()
                _ann.Name = "IsDateTable"
                _ann.Value = "TRUE"
                _fc_tbl.Annotations.Add(_ann)
        print("  dim_fiscal_calendar marked as date table ✓")

    # 3b-post2. Set geographic data categories (BPA: "Add data category for columns").
    # Also suppress auto-aggregation on fact columns that have explicit measures
    # (prevents engine-generated SUMMARIZE on summarizeBy=sum columns).
    _SUPPRESS_AUTOAGG = {
        "fact_copa_sales_monthly_agg": ["TransactionCount"],
        "fact_copa_sales_daily":       [],
    }
    for _tbl_name, _col_names in _SUPPRESS_AUTOAGG.items():
        _st = next((t for t in m.Tables if t.Name == _tbl_name), None)
        if _st:
            for _cn in _col_names:
                _sc = next((c for c in _st.Columns if c.Name == _cn), None)
                if _sc:
                    _sc.SummarizeBy = getattr(TAB.AggregateFunction, "None")
    _GEO_COLS = {
        "dim_company_code": {"Country": "Country"},
        "dim_sales_org":    {"Country": "Country"},
        "dim_customer":     {"Country": "Country", "City": "City"},
        "dim_plant":        {"Country": "Country"},
    }
    for _tbl_name, _col_map in _GEO_COLS.items():
        _gt = next((t for t in m.Tables if t.Name == _tbl_name), None)
        if _gt:
            for _cn, _cat in _col_map.items():
                _gc = next((c for c in _gt.Columns if c.Name == _cn), None)
                if _gc:
                    _gc.DataCategory = _cat
    print("  Geographic data categories set ✓")

    # 3c. Relationships
    _rel_added = 0
    for from_ref, to_ref, is_active in RELATIONSHIPS:
        from_tbl, from_col = from_ref.split(".")
        to_tbl, to_col = to_ref.split(".")
        try:
            rel = TAB.SingleColumnRelationship()
            rel.FromColumn = m.Tables[from_tbl].Columns[from_col]
            rel.ToColumn   = m.Tables[to_tbl].Columns[to_col]
            rel.IsActive   = is_active
            rel.CrossFilteringBehavior = TAB.CrossFilteringBehavior.OneDirection
            m.Relationships.Add(rel)
            _rel_added += 1
        except Exception as exc:
            print(f"  WARNING: relationship {from_ref} → {to_ref}: {exc}")
    print(f"  + {_rel_added}/{len(RELATIONSHIPS)} relationships added")

    for tbl in m.Tables:
        print(f"  ✓ table: {tbl.Name}")

print("  _Measures, field parameters, and relationships saved ✓")


# ─── Step 4: Set DirectLakeBehavior via REST API ───────────────────────────
print("\nStep 4 – Configuring DirectLakeBehavior = DirectLakeOnly …")

patch_body = {
    "defaultMode": "directLake",
    "directLakeBehavior": "directLakeOnly",   # never fall back to import
}

resp = requests.patch(
    f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}",
    headers=HEADERS,
    json=patch_body,
)
if resp.status_code in (200, 204):
    print("  DirectLakeBehavior set to DirectLakeOnly ✓")
else:
    print(f"  WARNING: PATCH returned {resp.status_code}: {resp.text}")


# ─── Step 5: Disable Automatic Repository Sync (manual framing control) ───
print("\nStep 5 – Disabling Automatic Updates (schema drift protection) …")

resp = requests.patch(
    f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}",
    headers=HEADERS,
    json={"directLakeAutoSync": False},
)
if resp.status_code in (200, 204):
    print("  Automatic Updates disabled ✓")
else:
    print(f"  INFO: {resp.status_code}: {resp.text}")


# ─── Step 6: Trigger framing (creates the SCC snapshot) ──────────────────
print("\nStep 6 – Triggering initial refresh / framing …")

try:
    import sempy_labs as labs
    labs.refresh_semantic_model(
        dataset=DATASET_NAME,
        workspace=WORKSPACE_NAME,
        refresh_type="full",
    )
    print("  Full refresh completed via sempy_labs ✓")
except Exception as _refresh_err:
    print(f"  sempy_labs refresh failed ({_refresh_err}), falling back to REST API …")
    resp = requests.post(
        f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}"
        f"/datasets/{dataset_id}/refreshes",
        headers=HEADERS,
        json={"notifyOption": "NoNotification"},
    )
    if resp.status_code == 202:
        print("  Refresh accepted (async). Waiting 90s …")
        time.sleep(90)
        print("  Refresh triggered ✓ (check Fabric workspace for completion status)")
    elif resp.status_code == 200:
        print("  Refresh completed synchronously ✓")
    else:
        print(f"  WARNING: Refresh returned {resp.status_code}: {resp.text}")


# ─── Step 7: Warm-up queries (load aggregate table into VertiPaq cache) ───
print("\nStep 7 – Running warm-up DAX queries …")

WARMUP_QUERIES = [
    # Aggregate table – forces VertiPaq scan of all columns
    "EVALUATE SUMMARIZECOLUMNS(dim_fiscal_calendar[FiscalYear], \"Rev\", [Revenue Total])",
    "EVALUATE SUMMARIZECOLUMNS(dim_division[DivisionDesc], \"Rev\", [Revenue YTD])",
    "EVALUATE SUMMARIZECOLUMNS(dim_company_code[CompanyCode], \"GP%\", [Gross Profit % YTD])",
    "EVALUATE SUMMARIZECOLUMNS(dim_profit_center[ProfitCenterDesc], \"Rev\", [Revenue YTD])",
    "EVALUATE ROW(\"RevYTD\", [Revenue YTD], \"GPYTD\", [Gross Profit YTD], \"GP%\", [Gross Profit % YTD])",
]

execute_url = (
    f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}"
    f"/datasets/{dataset_id}/executeQueries"
)

for i, dax in enumerate(WARMUP_QUERIES, 1):
    body = {"queries": [{"query": dax}], "serializerSettings": {"includeNulls": True}}
    try:
        r = requests.post(execute_url, headers=HEADERS, json=body)
        status = "✓" if r.status_code == 200 else f"⚠ ({r.status_code})"
        print(f"  Warmup {i}/{len(WARMUP_QUERIES)}: {status}")
    except Exception as exc:
        print(f"  Warmup {i} failed: {exc}")

print("\n─── Deployment complete ───────────────────────────────────────────────")
print(f"  Workspace : {WORKSPACE_NAME}  ({workspace_id})")
print(f"  Dataset   : {DATASET_NAME}  ({dataset_id})")
print(f"  Lakehouse : {LAKEHOUSE_NAME}  ({lakehouse_id})")
print()
print("Next steps:")
print("  1. Open Power BI Desktop → Get Data → Power BI datasets → FIN_COPA_Sales_DL")
print("  2. Check that the model shows Direct Lake mode (not Import)")
print("  3. Run scripts/post_framing_warmup.py daily after ETL to keep aggregate warm")
print("  4. Schedule notebooks/03_etl_incremental_simulation.py in a Fabric pipeline")
