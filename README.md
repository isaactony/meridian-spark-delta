# Meridian Retail: what file layout does to a Delta table in Microsoft Fabric

One sales table with 50 million order lines, stored in six different ways, and the same questions timed on each of them. Then three Power BI Direct Lake models on three of the layouts, timed cold and warm. Meridian Retail Co is made up and the data is generated.

![The table, its five versions and what is measured](images/experiment.png)

## Results with Spark

Median seconds of six rounds, with the number of files opened in brackets. Fabric Runtime 2.0, V-Order and the native execution engine off by default, file cache switched off for the test.

| Table | How it was made | Files | MB | One month by store | One customer | One store by month | Everything by product |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `sales_small_files` | 36 loads in date order | 2,160 | 1,713 | 0.37 (120) | 4.21 (2,160) | 6.36 (2,160) | 5.39 (2,160) |
| `sales_compacted` | `OPTIMIZE` | 14 | 1,230 | 0.78 (10) | 1.59 (14) | 0.78 (14) | 2.00 (14) |
| `sales_zorder` | `ZORDER BY (customer_id)` | 13 | 1,096 | 0.43 (13) | 1.47 (1) | 0.72 (13) | 2.01 (13) |
| `sales_zorder_32mb` | the same with 32 MB files | 53 | 1,135 | 0.56 (53) | 0.56 (1) | 0.84 (53) | 2.27 (53) |
| `sales_zorder_both` | 32 MB, `ZORDER BY (order_date, customer_id)` | 53 | 1,109 | 0.41 (10) | 0.73 (12) | 0.87 (53) | 2.27 (53) |
| `sales_vorder` | `OPTIMIZE ... VORDER` | 14 | 1,267 | 0.50 (10) | 1.48 (14) | 0.89 (14) | 2.31 (14) |

Differences of a few tenths of a second between the compacted versions are within the noise. They changed order between two runs, while the file counts were identical.

## Results with Direct Lake

Median seconds of five rounds. Cold means the model had just been emptied and has to read the files. Warm is the same question asked again straight away.

| Model | Table | Sales by product, cold | warm | Sales by day, cold | warm |
| --- | --- | --- | --- | --- | --- |
| `dl_small_files` | `sales_small_files` | 11.97 | 0.25 | 12.05 | 0.26 |
| `dl_compacted` | `report_compacted` | 2.62 | 0.23 | 2.57 | 0.25 |
| `dl_vorder` | `report_vorder` | 3.31 | 0.27 | 3.31 | 0.28 |

The Spark layouts are shallow clones, and a Direct Lake model can't be refreshed on one (`Absolute file path is not supported`). That is why the last two models have their own tables, loaded the same way and then optimized.

## What is in here

| Path | What it does |
| --- | --- |
| `notebooks/layout_lab.py` | generates the data, builds the layouts and times the Spark questions |
| `notebooks/direct_lake.py` | creates the Direct Lake models and times the DAX questions |
| `notebooks/steps.py` | the notebook cells that run it all, including the `VACUUM` test |
| `deploy/deploy.py` | creates the workspace, lakehouse and notebook, or updates the notebook |
| `tests/` | runs the same code on a small table with open-source Spark and Delta |

## Run it

In any Fabric notebook on a capacity:

```python
import requests
exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-spark-delta/main/deploy/deploy.py").text)
deploy()
```

Open `nb_layout_lab` in the new workspace and choose Run all. The first run loads the 50 million rows three times and takes a little over half an hour. Later runs keep the tables and only repeat the timings.

The tests need Java 17 or 21:

```bash
pip install pyspark==3.5.* delta-spark==3.2.1 pandas pytest
pytest
```
