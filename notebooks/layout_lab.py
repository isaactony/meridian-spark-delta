"""Builds one Meridian sales table in several file layouts and times the same questions on each.

Every layout holds exactly the same rows. Only the files underneath are different, so any
difference in time comes from the layout. Runs on Fabric Runtime 2.0. The tests use open-source Delta 3.2.
"""
import statistics
import time

from pyspark.sql import functions as F

FIRST_DAY, DAYS = "2023-01-01", 1096          # 2023 to 2025, and 2024 is a leap year
STORES, PRODUCTS, CUSTOMERS = 16, 336, 200_000
SOURCE = "sales_small_files"

# name of the table -> (table properties to set first, the OPTIMIZE to run)
LAYOUTS = {
    "sales_compacted": ({}, "OPTIMIZE {t}"),
    "sales_zorder": ({}, "OPTIMIZE {t} ZORDER BY (customer_id)"),
    # Fabric chooses 128 MB or more for each file by itself. This property is how to ask for less.
    "sales_zorder_32mb": ({"delta.targetFileSize": "32m"}, "OPTIMIZE {t} ZORDER BY (customer_id)"),
    "sales_zorder_both": ({"delta.targetFileSize": "32m"}, "OPTIMIZE {t} ZORDER BY (order_date, customer_id)"),
    "sales_vorder": ({}, "OPTIMIZE {t} VORDER"),   # Fabric only
}

QUERIES = {
    "one month by store": """
        SELECT store_id, SUM(net_sales) AS net_sales FROM {t}
        WHERE order_date BETWEEN DATE'2025-03-01' AND DATE'2025-03-31' GROUP BY store_id""",
    "one customer": """
        SELECT order_date, order_id, product_id, net_sales FROM {t} WHERE customer_id = 'C000123'""",
    "one store by month": """
        SELECT date_trunc('month', order_date) AS month, SUM(net_sales) AS net_sales FROM {t}
        WHERE store_id = 'ST007' GROUP BY 1""",
    "everything by product": """
        SELECT product_id, SUM(quantity) AS units, SUM(net_sales) AS net_sales FROM {t} GROUP BY product_id""",
}


# ---------------------------------------------------------------- data

def pick(n, seed):
    """A repeatable pseudo-random whole number from 0 to n - 1 for each row."""
    return F.pmod(F.xxhash64(F.col("id"), F.lit(seed)), F.lit(n))


def sales(spark, rows, first=0, last=None):
    """Order lines in date order. The same id always gives the same row, whatever the cluster."""
    price = (F.lit(5) + pick(49_500, 4) / 100).cast("decimal(10,2)")
    quantity = (pick(5, 5) + 1).cast("int")
    discount = (pick(4, 6) * 5).cast("int")
    return (spark.range(first, rows if last is None else last)
            .select(
                F.col("id").alias("sale_id"),
                F.format_string("SO%09d", F.floor(F.col("id") / 2)).alias("order_id"),
                F.expr(f"date_add(DATE'{FIRST_DAY}', CAST(id * {DAYS} DIV {rows} AS INT))").alias("order_date"),
                F.format_string("ST%03d", pick(STORES, 1) + 1).alias("store_id"),
                F.format_string("P%04d", pick(PRODUCTS, 2) + 1).alias("product_id"),
                F.format_string("C%06d", pick(CUSTOMERS, 3) + 1).alias("customer_id"),
                quantity.alias("quantity"), price.alias("unit_price"), discount.alias("discount_pct"),
                (price * quantity * (100 - discount) / 100).cast("decimal(12,2)").alias("net_sales")))


def load_in_small_files(spark, rows, loads=36, files_per_load=60, table=SOURCE):
    """Appends the data in date order, a slice at a time, and leaves many small files behind."""
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    started = time.time()
    for k in range(loads):
        part = sales(spark, rows, rows * k // loads, rows * (k + 1) // loads)
        part.repartition(files_per_load).write.format("delta").mode("append").saveAsTable(table)
    return round(time.time() - started, 1)


def ready(spark, table, rows):
    """True if an earlier run already made this table, so a rerun can go straight to the timing."""
    return spark.catalog.tableExists(table) and spark.table(table).count() == rows


def build(spark, name):
    """Starts from the small files and applies one OPTIMIZE. Returns how long that took."""
    properties, statement = LAYOUTS[name]
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.sql(f"CREATE TABLE {name} SHALLOW CLONE {SOURCE}")
    for k, v in properties.items():
        spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('{k}' = '{v}')")
    started = time.time()
    spark.sql(statement.format(t=name)).collect()
    return round(time.time() - started, 1)


def describe(spark, tables):
    rows = []
    for t in tables:
        d = spark.sql(f"DESCRIBE DETAIL {t}").first()
        rows.append({"table": t, "files": d["numFiles"], "mb": round(d["sizeInBytes"] / 1024 ** 2, 1),
                     "rows": spark.table(t).count()})
    return rows


# ---------------------------------------------------------------- timing

def scans(node):
    """Finds the file scans in a finished plan, looking inside adaptive stages as well."""
    kind = node.getClass().getSimpleName()
    if kind == "AdaptiveSparkPlanExec":
        return scans(node.executedPlan())
    if kind.endswith("QueryStageExec"):
        return scans(node.plan())
    if node.metrics().contains("numFiles"):
        return [node]
    children = node.children()
    return [s for i in range(children.size()) for s in scans(children.apply(i))]


def ask(spark, query, table):
    """Runs one question. Returns the seconds, the files and MB it had to read, and the answer."""
    df = spark.sql(QUERIES[query].format(t=table))
    started = time.time()
    answer = df.collect()
    seconds = time.time() - started
    found = scans(df._jdf.queryExecution().executedPlan())

    def total(metric):
        return sum(s.metrics().apply(metric).value() for s in found if s.metrics().contains(metric))
    return {"query": query, "table": table, "seconds": seconds, "files_read": total("numFiles") if found else None,
            "mb_read": round(total("filesSize") / 1024 ** 2, 1) if found else None,
            "answer": sorted(tuple(map(str, r)) for r in answer)}


def bench(spark, tables, rounds=6):
    """Goes round all tables and questions several times, so a slow minute hits every layout alike.

    The first round only warms things up and is thrown away. Raises if two layouts ever disagree.
    """
    spark.conf.set("spark.synapse.vegas.useCache", "false")   # Fabric's file cache would hide the reading
    runs, answers = [], {}
    for n in range(rounds + 1):
        order = tables[n % len(tables):] + tables[:n % len(tables)]
        for query in QUERIES:
            for table in order:
                run = ask(spark, query, table)
                answer = run.pop("answer")
                if answers.setdefault(query, answer) != answer:
                    raise AssertionError(f"{table} gives a different answer to '{query}'")
                if n:
                    runs.append({"round": n, **run})
    return runs


def summary(runs):
    groups = {}
    for r in runs:
        groups.setdefault((r["query"], r["table"]), []).append(r)
    return [{"query": q, "table": t, "median_s": round(statistics.median(r["seconds"] for r in rs), 2),
             "fastest_s": round(min(r["seconds"] for r in rs), 2), "slowest_s": round(max(r["seconds"] for r in rs), 2),
             "files_read": rs[0]["files_read"], "mb_read": rs[0]["mb_read"]} for (q, t), rs in groups.items()]
