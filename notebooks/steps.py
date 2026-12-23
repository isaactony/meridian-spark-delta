# The cells of nb_layout_lab, after the one that holds layout_lab.py. Deploy splits this file on the markers.
# %%
ROWS = 50_000_000
print("Spark", spark.version, "| V-Order", spark.conf.get("spark.sql.parquet.vorder.default", "not set"),
      "| native engine", spark.conf.get("spark.native.enabled", "not set"))
if not ready(spark, SOURCE, ROWS):
    print("loaded in", load_in_small_files(spark, ROWS), "seconds")
# %%
for name in LAYOUTS:
    if not ready(spark, name, ROWS):
        print(f"{name:<20}{build(spark, name):>8} s")
# %%
TABLES = [SOURCE, *LAYOUTS]
print(spark.createDataFrame(describe(spark, TABLES)).select("table", "rows", "files", "mb").toPandas().to_string(index=False))
# %%
runs = bench(spark, TABLES)
spark.createDataFrame(runs).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"bench_runs_{ROWS // 1_000_000}m")
results = spark.createDataFrame(summary(runs)).select(
    "query", "table", "median_s", "fastest_s", "slowest_s", "files_read", "mb_read")
print(results.toPandas().to_string(index=False))
# %%
import sempy.fabric as fabric
client, WS, LH = fabric.FabricRestClient(), fabric.get_workspace_id(), fabric.get_lakehouse_id()
# Direct Lake can't read the shallow clones used above. They refer to their files by full path, and
# a refresh fails with "Absolute file path is not supported". So the models get tables of their own.
for table, optimize in {"report_compacted": "OPTIMIZE {t}", "report_vorder": "OPTIMIZE {t} VORDER"}.items():
    if not ready(spark, table, ROWS):
        load_in_small_files(spark, ROWS, table=table)
    spark.sql(optimize.format(t=table)).collect()
print(spark.createDataFrame(describe(spark, ["report_compacted", "report_vorder"])).toPandas().to_string(index=False))
MODELS = {"dl_small_files": SOURCE, "dl_compacted": "report_compacted", "dl_vorder": "report_vorder"}
for model, table in MODELS.items():
    print(model, ensure_model(client, model, model_definition(table, WS, LH), WS))
# %%
model_runs = bench_models(fabric, list(MODELS), WS)
spark.createDataFrame(model_runs).write.mode("overwrite").saveAsTable("bench_models")
print(spark.createDataFrame(model_summary(model_runs)).select(
    "question", "model", "state", "median_s", "fastest_s", "slowest_s").toPandas().to_string(index=False))
# %%
def on_disk(table):
    """Every Parquet file in the table's folder, including the ones Delta no longer uses."""
    folder = spark.sql(f"DESCRIBE DETAIL {table}").first()["location"]
    files = [f for f in notebookutils.fs.ls(folder) if f.name.endswith(".parquet")]
    return f"{len(files):>6} files {sum(f.size for f in files) / 1024 ** 2:>9.1f} MB"

spark.sql("DROP TABLE IF EXISTS vacuum_demo")
spark.table(SOURCE).where("order_date < '2023-07-01'").repartition(500).write.format("delta").saveAsTable("vacuum_demo")
print("loaded           ", on_disk("vacuum_demo"))
spark.sql("OPTIMIZE vacuum_demo").collect()
print("after OPTIMIZE   ", on_disk("vacuum_demo"))
spark.sql("VACUUM vacuum_demo").collect()
print("after VACUUM     ", on_disk("vacuum_demo"))
# Only safe here because nothing else reads this table. It ends time travel and can break running readers.
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
spark.sql("VACUUM vacuum_demo RETAIN 0 HOURS").collect()
spark.conf.unset("spark.databricks.delta.retentionDurationCheck.enabled")
print("VACUUM, 0 hours  ", on_disk("vacuum_demo"))
