# Fabric Spark Notebook: 01_generate_copa_data.py
# -------------------------------------------------------
# Purpose   : Generate a fully synthetic FIN_COPA_Sales dataset
#             of exactly 42 MILLION transaction rows (+ all dimension
#             tables) that mirrors the SAP COPA/Billing analysis model
#             visible in the attached semantic model screenshot.
#
# Target    : Fabric Lakehouse  lh_gold_copa  (created by this notebook)
# Run on    : Fabric Spark (any F-SKU session) – estimated runtime ~15 min
#             on a Medium node pool, ~8 min on a Large pool.
#
# Outputs (Delta tables in lh_gold_copa):
#   Dimensions  : dim_fiscal_calendar, dim_company_code, dim_profit_center,
#                 dim_sales_org, dim_division, dim_currency_type,
#                 dim_record_type, dim_value_type, dim_billing_type,
#                 dim_customer, dim_material, dim_plant,
#                 dim_reference_doc, dim_reference_txn
#   Facts       : fact_copa_sales_daily  (42 M rows – transaction grain)
#   Aggregates  : fact_copa_sales_monthly_agg  (created by notebook 03)
#
# Architecture Notes (from Direct_Lake_Best_Practices.md):
#   - All tables written with V-Order enabled
#   - Fact table written WITHOUT date-partition (Direct Lake reads by
#     row-group, not by folder; partitioning creates small row groups)
#   - Each table runs OPTIMIZE after write to create ~1 M-row row groups
#   - Integer surrogate keys used on ALL relationship columns (no GUIDs)
# -------------------------------------------------------

# ── Cell 1 ── Environment setup ──────────────────────────────────────────────
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
import math, datetime

spark = SparkSession.builder.getOrCreate()

# V-Order MUST be enabled before any write that targets the serving lakehouse
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")
spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.microsoft.delta.optimizeWrite.binSize", "1073741824")  # 1 GB bins

TARGET_LAKEHOUSE = "lh_gold_copa"          # ⚠ Set lh_gold_copa as the Default Lakehouse
                                           # for this notebook (notebook settings → Lakehouse)
                                           # before running. Table names must be unqualified.
TARGET_ROWS      = 42_000_000              # Exactly 42 million transaction rows
DATE_START       = datetime.date(2021, 1, 1)
DATE_END         = datetime.date(2026, 3, 15)   # inclusive

print(f"Target lakehouse : {TARGET_LAKEHOUSE}")
print(f"Target fact rows : {TARGET_ROWS:,}")
print(f"Date range       : {DATE_START} → {DATE_END}")

# ── Cell 2 ── Dimension: dim_fiscal_calendar ──────────────────────────────────
print("Building dim_fiscal_calendar …")

date_range_days = (DATE_END - DATE_START).days + 1

# Build every calendar date in Python then parallelize (small table)
rows = []
for d in range(date_range_days):
    dt = DATE_START + datetime.timedelta(days=d)
    # Fiscal year = same as calendar year (adjust offset for your fiscal)
    fy = dt.year
    fp = dt.month                      # FiscalPeriod 1-12
    fyp = fy * 100 + fp                # YYYYMM  e.g. 202601
    # Last calendar day of this month (used as agg table join key)
    if dt.month == 12:
        month_end = datetime.date(dt.year, 12, 31)
    else:
        month_end = datetime.date(dt.year, dt.month + 1, 1) - datetime.timedelta(days=1)
    rows.append((
        int(dt.strftime("%Y%m%d")),          # DateKey         INT
        str(dt),                             # Date            STRING (ISO)
        fy,                                  # FiscalYear      INT
        (fp - 1) // 3 + 1,                  # FiscalQuarter   INT 1-4
        fp,                                  # FiscalPeriod    INT 1-12
        fyp,                                 # FiscalYearPeriod INT YYYYMM
        dt.year,                             # CalendarYear    INT
        dt.month,                            # CalendarMonth   INT
        dt.isocalendar()[1],                 # WeekNum         INT
        dt.strftime("%A"),                   # DayOfWeek       STRING
        dt.strftime("%B"),                   # MonthName       STRING
        f"Q{(fp-1)//3+1}",                  # QuarterName     STRING
        1 if dt.weekday() >= 5 else 0,       # IsWeekend       INT 0/1
        1 if dt.weekday() < 5 else 0,        # IsWorkingDay    INT 0/1
        int(month_end.strftime("%Y%m%d")),   # MonthEndDateKey INT
        str(month_end),                      # MonthEndDate    STRING
    ))

schema_cal = StructType([
    StructField("DateKey",            IntegerType(),  False),
    StructField("Date",               StringType(),   False),
    StructField("FiscalYear",         IntegerType(),  False),
    StructField("FiscalQuarter",      IntegerType(),  False),
    StructField("FiscalPeriod",       IntegerType(),  False),
    StructField("FiscalYearPeriod",   IntegerType(),  False),
    StructField("CalendarYear",       IntegerType(),  False),
    StructField("CalendarMonth",      IntegerType(),  False),
    StructField("WeekNum",            IntegerType(),  False),
    StructField("DayOfWeek",          StringType(),   False),
    StructField("MonthName",          StringType(),   False),
    StructField("QuarterName",        StringType(),   False),
    StructField("IsWeekend",          IntegerType(),  False),
    StructField("IsWorkingDay",       IntegerType(),  False),
    StructField("MonthEndDateKey",    IntegerType(),  False),
    StructField("MonthEndDate",       StringType(),   False),
])

df_cal = spark.createDataFrame(rows, schema=schema_cal)
df_cal.write.format("delta").mode("overwrite").option("overwriteSchema","true") \
    .saveAsTable("dim_fiscal_calendar")  # unqualified – writes to Default Lakehouse
spark.sql("OPTIMIZE dim_fiscal_calendar")
print(f"  ✓ dim_fiscal_calendar : {df_cal.count():,} rows")

# ── Cell 3 ── Small reference dimensions ──────────────────────────────────────
print("Building small reference dimensions …")

def write_dim(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema","true") \
        .saveAsTable(name)  # unqualified – writes to Default Lakehouse
    spark.sql(f"OPTIMIZE {name}")
    print(f"  ✓ {name} : {df.count():,} rows")

# dim_currency_type
cur_types = [
    (1, "10", "Company Code Currency",    "Unternehmensbereichswährung", "EN"),
    (2, "20", "Controlling Area Currency","Kostenrechnungskreiswährung",  "EN"),
    (3, "30", "Group Currency",           "Konzernwährung",               "EN"),
    (4, "40", "Transaction Currency",     "Buchungswährung",              "EN"),
    (5, "50", "Profit Center Currency",   "Profitcenterwährung",          "EN"),
]
df_cur = spark.createDataFrame(cur_types,
    ["CurrencyTypeKey","CurrencyType","CurrencyTypeDesc","CurrencyTypeDescLong","Language"])
write_dim(df_cur, "dim_currency_type")

# dim_record_type
rec_types = [
    (1, "A", "Actual",    "Istwerte",       "EN"),
    (2, "B", "Plan",      "Planwerte",       "EN"),
    (3, "C", "Forecast",  "Prognose",        "EN"),
    (4, "D", "Budget",    "Budgetwerte",     "EN"),
    (5, "E", "Variance",  "Abweichung",      "EN"),
]
df_rec = spark.createDataFrame(rec_types,
    ["RecordTypeKey","RecordType","RecordTypeDesc","RecordTypeDescLong","Language"])
write_dim(df_rec, "dim_record_type")

# dim_value_type
val_types = [
    (1, "010", "Periodic posting",   "Periodenumbuchung",   "EN"),
    (2, "011", "Cost of goods sold", "Herstellungskosten",  "EN"),
    (3, "012", "Manual allocation",  "Manuelle Umlage",     "EN"),
    (4, "020", "Revenue",            "Umsatz",              "EN"),
    (5, "030", "Discount",           "Rabatt",              "EN"),
    (6, "040", "Surcharge",          "Zuschlag",            "EN"),
    (7, "050", "Variance",           "Abweichung",          "EN"),
    (8, "060", "Revenue deduction",  "Erlösminderung",      "EN"),
]
df_val = spark.createDataFrame(val_types,
    ["ValueTypeKey","ValueType","ValueTypeDesc","ValueTypeDescLong","Language"])
write_dim(df_val, "dim_value_type")

# dim_billing_type
bil_types = [
    (1,  "F2",  "Invoice",                   "Rechnung",                   "F2"),
    (2,  "G2",  "Credit Memo",               "Gutschrift",                 "G2"),
    (3,  "L2",  "Debit Memo",                "Lastschrift",                "L2"),
    (4,  "RE",  "Returns Invoice",           "Retourenrechnung",           "RE"),
    (5,  "S1",  "Cancellation",              "Stornierung",                "S1"),
    (6,  "IV",  "Intercompany Invoice",      "Konzernrechnung",            "IV"),
    (7,  "IG",  "Intercompany Credit Memo",  "Konzerngutschrift",          "IG"),
    (8,  "RD",  "Debit Memo Request",        "Belastungsanforderung",      "RD"),
    (9,  "CR",  "Credit Memo Request",       "Gutschriftanforderung",      "CR"),
    (10, "LR",  "Invoice List",              "Sammelrechnung",             "LR"),
]
df_bil = spark.createDataFrame(bil_types,
    ["BillingTypeKey","BillingType","BillingTypeDesc","BillingTypeDescLong","BillingTypeShort"])
write_dim(df_bil, "dim_billing_type")

# dim_reference_txn
ref_txn = [(i, f"TXN{i:04d}", f"Reference Transaction {i}") for i in range(1, 21)]
df_rtxn = spark.createDataFrame(ref_txn, ["RefTxnKey","RefTxn","RefTxnDesc"])
write_dim(df_rtxn, "dim_reference_txn")

# dim_reference_doc
ref_doc = [(i, f"DOC{i:06d}", f"Reference Document {i}") for i in range(1, 101)]
df_rdoc = spark.createDataFrame(ref_doc, ["RefDocKey","RefDoc","RefDocDesc"])
write_dim(df_rdoc, "dim_reference_doc")

# ── Cell 4 ── Organizational dimensions ───────────────────────────────────────
print("Building organizational dimensions …")

# dim_division
divisions = [
    (1,  "01", "Pumps",              "Pumpen",             "EN"),
    (2,  "02", "Motorcycles",        "Motorräder",         "EN"),
    (3,  "03", "Spare Parts",        "Ersatzteile",        "EN"),
    (4,  "04", "Lighting",           "Beleuchtung",        "EN"),
    (5,  "05", "High Tech",          "Hochtechnologie",    "EN"),
    (6,  "06", "Cross-Div",          "Divisionsübergr.",   "EN"),
    (7,  "07", "Vehicles",           "Fahrzeuge",          "EN"),
    (8,  "08", "Chemicals",          "Chemikalien",        "EN"),
    (9,  "09", "Industrial Mach.",   "Industriemaschinen", "EN"),
    (10, "10", "Software",           "Software",           "EN"),
]
df_div = spark.createDataFrame(divisions,
    ["DivisionKey","Division","DivisionDesc","DivisionDescLong","Language"])
write_dim(df_div, "dim_division")

# dim_company_code
companies = [
    (1,  "1000", "IDES AG",              "IDES AG Frankfurt",        "EUR", "DE"),
    (2,  "1100", "IDES DE",              "IDES Deutschland",         "EUR", "DE"),
    (3,  "1200", "IDES US",              "IDES United States",       "USD", "US"),
    (4,  "1300", "IDES UK",              "IDES United Kingdom",      "GBP", "GB"),
    (5,  "1400", "IDES France",          "IDES France SA",           "EUR", "FR"),
    (6,  "2000", "IDES Canada",          "IDES Canada Ltd",          "CAD", "CA"),
    (7,  "3000", "IDES Asia",            "IDES Asia Pacific Ltd",    "SGD", "SG"),
    (8,  "4000", "IDES Japan",           "IDES Japan KK",            "JPY", "JP"),
    (9,  "5000", "IDES Brazil",          "IDES Brasil Ltda",         "BRL", "BR"),
    (10, "6000", "IDES Australia",       "IDES Australia Pty",       "AUD", "AU"),
]
df_cc = spark.createDataFrame(companies,
    ["CompanyCodeKey","CompanyCode","CompanyName","CompanyNameLong","Currency","Country"])
write_dim(df_cc, "dim_company_code")

# dim_sales_org
sales_orgs = [
    (1,  "1000", "Germany Frankfurt",   "Verkaufsorganisation 1000 Frankfurt",   "EUR", "DE"),
    (2,  "1020", "Germany Hamburg",     "Verkaufsorganisation 1020 Hamburg",      "EUR", "DE"),
    (3,  "2000", "United States East",  "Sales Organization 2000 US East",        "USD", "US"),
    (4,  "2100", "United States West",  "Sales Organization 2100 US West",        "USD", "US"),
    (5,  "3000", "United Kingdom",      "Sales Organisation 3000 UK",             "GBP", "GB"),
    (6,  "4000", "France",              "Organisation de ventes 4000 France",     "EUR", "FR"),
    (7,  "5000", "Japan",               "販売組織 5000 Japan",                    "JPY", "JP"),
    (8,  "6000", "Canada",              "Sales Organization 6000 Canada",         "CAD", "CA"),
    (9,  "7000", "Asia Pacific",        "Sales Organization 7000 Asia Pacific",   "SGD", "SG"),
    (10, "8000", "Latin America",       "Sales Organization 8000 Latin America",  "USD", "MX"),
]
df_so = spark.createDataFrame(sales_orgs,
    ["SalesOrgKey","SalesOrg","SalesOrgDesc","SalesOrgDescLong","Currency","Country"])
write_dim(df_so, "dim_sales_org")

# dim_profit_center  (500 rows – realistic scale)
import random
random.seed(42)
pc_regions = ["EMEA","AMER","APAC","LATAM","DACH"]
pc_rows = []
for i in range(1, 501):
    div_k = (i % 10) + 1
    div_code = f"{div_k:02d}"
    pc_rows.append((
        i,
        f"PC{i:04d}",
        f"Profit Center {i}",
        pc_regions[i % len(pc_regions)],
        div_code,
        random.choice(["Active","Active","Active","Inactive"]),
    ))
df_pc = spark.createDataFrame(pc_rows,
    ["ProfitCenterKey","ProfitCenter","ProfitCenterDesc","Region","Division","Status"])
write_dim(df_pc, "dim_profit_center")

# ── Cell 5 ── Customer dimension (10,000 customers) ───────────────────────────
print("Building dim_customer (10,000 rows) …")

countries   = ["DE","US","GB","FR","JP","CA","SG","AU","BR","MX","IT","ES","NL","SE","CH"]
cust_groups = ["01","02","03","04","05","Z1","Z2","Z3"]
regions     = ["EMEA","AMER","APAC","LATAM","DACH"]
cities      = ["Frankfurt","New York","London","Paris","Tokyo","Toronto",
               "Singapore","Sydney","São Paulo","Mexico City","Milan","Madrid",
               "Amsterdam","Stockholm","Zurich","Berlin","Chicago","Los Angeles",
               "Hong Kong","Shanghai"]

cust_rows = []
for i in range(1, 10_001):
    country = countries[i % len(countries)]
    cust_rows.append((
        i,
        f"CUST{i:06d}",
        f"Customer {i} {country}",
        country,
        regions[i % len(regions)],
        cities[i % len(cities)],
        cust_groups[i % len(cust_groups)],
        f"DIV{(i%10)+1:02d}",
        random.choice(["A","B","C"]),         # CustomerTier
    ))

df_cust = spark.createDataFrame(cust_rows,
    ["CustomerKey","CustomerID","CustomerName","Country","Region",
     "City","CustomerGroup","Division","CustomerTier"])
write_dim(df_cust, "dim_customer")

# ── Cell 6 ── Material dimension (5,000 products) ─────────────────────────────
print("Building dim_material (5,000 rows) …")

mat_groups = ["FERT","HALB","ROH","HAND","DIEN","ERSA","VERP","LEIH"]
uom_vals   = ["EA","KG","L","M","M2","M3","PC","SET","BX","PAL"]

mat_rows = []
for i in range(1, 5_001):
    mat_rows.append((
        i,
        f"MAT{i:06d}",
        f"Material {i} - Product Description",
        mat_groups[i % len(mat_groups)],
        uom_vals[i % len(uom_vals)],
        f"{(i%10)+1:02d}",                            # Division
        f"MCG{(i%50)+1:03d}",                         # MaterialCommGroup
        round(random.uniform(10.0, 5000.0), 2),       # StandardCost
        random.choice(["Active","Active","Discontinued"]),
    ))

df_mat = spark.createDataFrame(mat_rows,
    ["MaterialKey","MaterialID","MaterialDesc","MaterialGroup","BaseUoM",
     "Division","CommissionGroup","StandardCost","Status"])
write_dim(df_mat, "dim_material")

# ── Cell 7 ── Plant dimension (200 shipping points) ───────────────────────────
print("Building dim_plant (200 rows) …")

plant_rows = []
for i in range(1, 201):
    c = countries[i % len(countries)]
    plant_rows.append((
        i,
        f"PLT{i:04d}",
        f"Plant {i} {c}",
        f"Plant {i} Long Name {c}",
        c,
        regions[i % len(regions)],
        f"REGION_{i:03d}",
    ))

df_plant = spark.createDataFrame(plant_rows,
    ["PlantKey","Plant","PlantDesc","PlantDescLong","Country","Region","StorageRegion"])
write_dim(df_plant, "dim_plant")

# ── Cell 8 ── Account assignment dimension ────────────────────────────────────
print("Building dim_account_assignment …")

assign_rows = [(i, f"AG{i:04d}", f"Assignment Group {i}",
                f"Zuordnungsgruppe {i}", "EN") for i in range(1, 51)]
df_aa = spark.createDataFrame(assign_rows,
    ["AccountAssignKey","AssignGroup","AssignGroupDesc","AssignGroupDescLong","Language"])
write_dim(df_aa, "dim_account_assignment")

# ── Cell 9 ── Generate FACT table (42 M rows) using distributed generation ────
print(f"Generating fact_copa_sales_daily with {TARGET_ROWS:,} rows …")
print("  This uses distributed per-partition generation for memory efficiency.")

# Collect all valid date keys for random sampling (driver-side, small array)
date_keys = [r.DateKey for r in spark.table("dim_fiscal_calendar")
                                     .select("DateKey").collect()]

# We'll generate 42 M rows in NUM_PARTITIONS parallel partitions
NUM_PARTITIONS = 420   # 100,000 rows per partition – fits in executor memory

def generate_partition(partition_id: int, rows_in_partition: int):
    """Generate one partition's worth of COPA sales transactions."""
    import random
    random.seed(partition_id)
    local_date_keys   = date_keys           # captured from closure

    # Per-SalesOrgKey COGS bands → realistic GP% variance across orgs
    # (lo, hi) for random.uniform – gross_profit = revenue*(1-cogs_pct-discount_pct)
    # Discount mean ~10%, so GP% ≈ 1 - cogs_mid - 0.10
    COGS_BY_ORG = {
        1:  (0.30, 0.40),   # Germany Frankfurt  – premium industrial,  GP ~55%
        2:  (0.35, 0.45),   # Germany Hamburg    – mid-tier industrial, GP ~50%
        3:  (0.40, 0.50),   # United States East – mixed portfolio,     GP ~45%
        4:  (0.42, 0.52),   # United States West – consumer goods,      GP ~43%
        5:  (0.45, 0.55),   # United Kingdom     – services-led,        GP ~40%
        6:  (0.48, 0.58),   # France             – fashion/luxury mid,  GP ~37%
        7:  (0.50, 0.60),   # Japan              – electronics/mfg,     GP ~35%
        8:  (0.52, 0.62),   # Canada             – resources/commodity, GP ~33%
        9:  (0.55, 0.65),   # Asia Pacific       – low-cost mfg,        GP ~30%
        10: (0.60, 0.70),   # Latin America      – commodities,         GP ~25%
    }

    out = []
    for _ in range(rows_in_partition):
        cust_key       = random.randint(1, 10_000)
        mat_key        = random.randint(1, 5_000)
        div_key        = random.randint(1, 10)
        company_key    = random.randint(1, 10)
        sales_org_key  = random.randint(1, 10)
        pc_key         = random.randint(1, 500)
        plant_key      = random.randint(1, 200)
        currency_key   = random.randint(1, 5)
        record_type_key= random.randint(1, 5)
        value_type_key = random.randint(1, 8)
        billing_type_key = random.randint(1, 10)
        ref_txn_key    = random.randint(1, 20)
        ref_doc_key    = random.randint(1, 100)
        acct_assign_key= random.randint(1, 50)
        date_key       = random.choice(local_date_keys)

        # Financial measures – realistic COPA amounts
        quantity       = round(random.uniform(1.0, 500.0), 3)
        unit_price     = round(random.uniform(10.0, 5_000.0), 2)
        revenue        = round(quantity * unit_price, 2)
        lo, hi         = COGS_BY_ORG[sales_org_key]
        cogs_pct       = random.uniform(lo, hi)
        cogs           = round(revenue * cogs_pct, 2)
        discount_pct   = random.uniform(0.0, 0.20)
        discount       = round(revenue * discount_pct, 2)
        gross_profit   = round(revenue - cogs - discount, 2)
        net_revenue    = round(revenue - discount, 2)
        surcharge_pct  = random.uniform(0.0, 0.08)
        surcharge      = round(revenue * surcharge_pct, 2)
        variance       = round(random.gauss(0, revenue * 0.03), 2)

        out.append((
            date_key, company_key, pc_key, sales_org_key, div_key,
            currency_key, record_type_key, value_type_key, billing_type_key,
            cust_key, mat_key, plant_key, ref_doc_key, ref_txn_key, acct_assign_key,
            revenue, cogs, discount, gross_profit, net_revenue,
            surcharge, variance, quantity,
        ))
    return out

# Build a seed RDD of (partition_id, rows_in_partition) for even distribution
base_rows      = TARGET_ROWS // NUM_PARTITIONS
extra          = TARGET_ROWS % NUM_PARTITIONS
partition_plan = [(i, base_rows + (1 if i < extra else 0))
                  for i in range(NUM_PARTITIONS)]

seed_rdd = spark.sparkContext.parallelize(partition_plan, NUM_PARTITIONS)
fact_rdd = seed_rdd.flatMap(lambda t: generate_partition(t[0], t[1]))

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

df_fact = spark.createDataFrame(fact_rdd, schema=fact_schema)

# Write WITHOUT partition columns – Direct Lake benefits from flat large row groups
# V-Order is already enabled at the session level
df_fact.write.format("delta").mode("overwrite") \
    .option("overwriteSchema","true") \
    .saveAsTable("fact_copa_sales_daily")  # unqualified – writes to Default Lakehouse

actual_rows = spark.table("fact_copa_sales_daily").count()
print(f"  ✓ fact_copa_sales_daily written: {actual_rows:,} rows")

# ── Cell 10 ── OPTIMIZE all tables for Direct Lake ───────────────────────────
print("Running OPTIMIZE on fact table (creates large V-Order row groups) …")
spark.sql("OPTIMIZE fact_copa_sales_daily")
print("  ✓ OPTIMIZE complete")

# Verify row group health
detail = spark.sql("DESCRIBE DETAIL fact_copa_sales_daily") \
              .select("numFiles","sizeInBytes").first()
print(f"  numFiles      : {detail.numFiles}")
print(f"  sizeInBytes   : {detail.sizeInBytes / 1e9:.2f} GB")

# ── Cell 11 ── Validate row counts ────────────────────────────────────────────
print("\n── Final row count validation ──")
tables_to_check = [
    "dim_fiscal_calendar","dim_currency_type","dim_record_type","dim_value_type",
    "dim_billing_type","dim_division","dim_company_code","dim_sales_org",
    "dim_profit_center","dim_customer","dim_material","dim_plant",
    "dim_reference_txn","dim_reference_doc","dim_account_assignment",
    "fact_copa_sales_daily",
]
for t in tables_to_check:
    n = spark.table(t).count()  # unqualified – reads from Default Lakehouse
    print(f"  {t:<35} : {n:>12,}")

print("\n✅ Notebook 01 complete.  Run notebook 02 next to create the monthly aggregate.")
