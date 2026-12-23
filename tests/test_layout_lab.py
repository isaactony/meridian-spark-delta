"""Runs the whole experiment small, on open-source Spark 3.5 and Delta 3.2."""
import datetime as dt
import sys
from decimal import Decimal
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "notebooks"))
import layout_lab as lab  # noqa: E402

ROWS = 40_000
LOCAL = ["sales_compacted", "sales_zorder", "sales_zorder_32mb"]   # VORDER only exists in Fabric


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    home = tmp_path_factory.mktemp("lab")
    builder = (SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false")
               .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
               .config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", str(home))
               # open-source Delta doesn't know delta.targetFileSize and would refuse it
               .config("spark.databricks.delta.allowArbitraryProperties.enabled", "true")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    s = configure_spark_with_delta_pip(builder).getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    lab.load_in_small_files(s, ROWS, loads=6, files_per_load=10)
    for name in LOCAL:
        lab.build(s, name)
    yield s
    s.stop()


def test_data_is_complete_and_in_range(spark):
    rows = lab.sales(spark, ROWS).collect()
    assert len({r.sale_id for r in rows}) == ROWS
    assert min(r.order_date for r in rows) == dt.date(2023, 1, 1)
    assert max(r.order_date for r in rows) == dt.date(2025, 12, 31)
    assert len({r.store_id for r in rows}) == lab.STORES and len({r.product_id for r in rows}) == lab.PRODUCTS
    for r in rows[:2000]:
        exact = r.unit_price * r.quantity * (100 - r.discount_pct) / 100
        assert abs(r.net_sales - exact) <= Decimal("0.005")


def test_slices_give_the_same_rows_as_one_go(spark):
    assert spark.table(lab.SOURCE).exceptAll(lab.sales(spark, ROWS)).count() == 0
    assert spark.table(lab.SOURCE).count() == ROWS


def test_layouts_differ_in_files_and_not_in_rows(spark):
    found = {d["table"]: d for d in lab.describe(spark, [lab.SOURCE, *LOCAL])}
    assert found[lab.SOURCE]["files"] == 60
    assert found["sales_compacted"]["files"] == 1
    assert {d["rows"] for d in found.values()} == {ROWS}
    for name in LOCAL:
        assert spark.table(name).exceptAll(spark.table(lab.SOURCE)).count() == 0


def test_bench_counts_files_and_checks_answers(spark):
    runs = lab.bench(spark, [lab.SOURCE, *LOCAL], rounds=2)
    assert len(runs) == 2 * len(lab.QUERIES) * 4
    read = {(s["query"], s["table"]): s["files_read"] for s in lab.summary(runs)}
    assert read["everything by product", lab.SOURCE] == 60
    assert read["one month by store", lab.SOURCE] == 10      # only the slice holding March 2025
    assert read["everything by product", "sales_compacted"] == 1


def test_answers_match_plain_python(spark):
    expected = {}
    for r in lab.sales(spark, ROWS).collect():
        if r.order_date.year == 2025 and r.order_date.month == 3:
            expected[r.store_id] = expected.get(r.store_id, 0) + r.net_sales
    got = dict(lab.ask(spark, "one month by store", "sales_zorder")["answer"])
    assert {k: Decimal(v) for k, v in got.items()} == expected


def test_a_wrong_layout_is_caught(spark):
    spark.sql("DROP TABLE IF EXISTS broken")
    spark.table(lab.SOURCE).where("sale_id <> 7").write.format("delta").saveAsTable("broken")
    with pytest.raises(AssertionError):
        lab.bench(spark, [lab.SOURCE, "broken"], rounds=1)
