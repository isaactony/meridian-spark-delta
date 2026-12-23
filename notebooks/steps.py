# The cells of nb_layout_lab, after the one that holds layout_lab.py. Deploy splits this file on the markers.
# %%
ROWS = 10_000_000
print("Spark", spark.version, "| V-Order", spark.conf.get("spark.sql.parquet.vorder.default", "not set"),
      "| native engine", spark.conf.get("spark.native.enabled", "not set"))
print("loaded in", load_in_small_files(spark, ROWS), "seconds")
# %%
for name in LAYOUTS:
    print(f"{name:<20}{build(spark, name):>8} s")
# %%
TABLES = [SOURCE, *LAYOUTS]
display(spark.createDataFrame(describe(spark, TABLES)).select("table", "rows", "files", "mb"))
# %%
runs = bench(spark, TABLES)
spark.createDataFrame(runs).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bench_runs")
display(spark.createDataFrame(summary(runs)).select(
    "query", "table", "median_s", "fastest_s", "slowest_s", "files_read", "mb_read"))
