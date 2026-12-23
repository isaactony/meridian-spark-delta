"""Puts a small Direct Lake model on a layout and times questions with nothing loaded, then again.

"Cold" is the first question after the model's memory was emptied, so it has to read the files.
"Warm" is the same question straight afterwards.
"""
import base64
import json
import statistics
import time

DAX = {
    "sales by product": "EVALUATE SUMMARIZECOLUMNS(sales[product_id], \"net\", [Net sales])",
    "sales by day": "EVALUATE SUMMARIZECOLUMNS(sales[order_date], \"net\", [Net sales])",
}
COLUMNS = {"order_date": "dateTime", "store_id": "string", "product_id": "string",
           "customer_id": "string", "quantity": "int64", "net_sales": "decimal"}


def model_definition(table, workspace, lakehouse, schema=None):
    source = {"type": "entity", "entityName": table, "expressionSource": "OneLake"}
    if schema:
        source["schemaName"] = schema
    url = f"https://onelake.dfs.fabric.microsoft.com/{workspace}/{lakehouse}"
    bim = {"compatibilityLevel": 1604, "model": {
        "culture": "en-GB", "defaultPowerBIDataSourceVersion": "powerBI_V3",
        "expressions": [{"name": "OneLake", "kind": "m", "expression":
                         f'let Source = AzureStorage.DataLake("{url}", [HierarchicalNavigation=true]) in Source'}],
        "tables": [{
            "name": "sales",
            "columns": [{"name": c, "dataType": t, "sourceColumn": c, "summarizeBy": "none"} for c, t in COLUMNS.items()],
            "measures": [{"name": "Net sales", "expression": "SUM ( sales[net_sales] )"}],
            "partitions": [{"name": "sales", "mode": "directLake", "source": source}]}]}}
    parts = {"model.bim": bim, "definition.pbism": {"version": "4.0", "settings": {}}}
    return {"format": "TMSL", "parts": [
        {"path": p, "payloadType": "InlineBase64", "payload": base64.b64encode(json.dumps(v).encode()).decode()}
        for p, v in parts.items()]}


def own_copy(spark, fs, source, table, optimize):
    """Copies a table file by file and optimizes the copy. Returns the seconds the OPTIMIZE took.

    Direct Lake can't read the shallow clones that the Spark comparison uses. A clone refers to its
    files by full path, and the refresh fails with "Absolute file path is not supported".
    """
    origin = spark.sql(f"DESCRIBE DETAIL {source}").first()["location"].rstrip("/")
    target = f"{origin.rsplit('/', 1)[0]}/{table}"
    if not fs.exists(target):      # a rerun keeps the copy, which takes minutes to make
        fs.cp(origin, target, True)
    if spark.read.format("delta").load(target).count() != spark.table(source).count():
        raise RuntimeError(f"{table} is not a complete copy. Drop it and run this again.")
    started = time.time()
    spark.sql(optimize.format(t=f"delta.`{target}`")).collect()
    return round(time.time() - started, 1)


def ensure_model(client, name, definition, workspace):
    """Creates the model, or points the one with this name at the new definition."""
    url = f"/v1/workspaces/{workspace}/semanticModels"

    def found():
        return next((m["id"] for m in client.get(url).json()["value"] if m["displayName"] == name), None)
    model = found()
    if model:
        r = client.post(f"{url}/{model}/updateDefinition", json={"definition": definition})
    else:
        r = client.post(url, json={"displayName": name, "definition": definition})
    if r.status_code >= 300:
        raise RuntimeError(f"{name}: HTTP {r.status_code} {r.text[:400]}")
    for _ in range(40):
        # Both calls can answer "accepted" and carry on in the background
        done = r.status_code != 202 or client.get(r.headers["Location"]).json().get("status") == "Succeeded"
        if done and found():
            return found()
        time.sleep(3)
    raise TimeoutError(name)


def refresh(fabric, model, workspace, kind):
    request = fabric.refresh_dataset(model, workspace=workspace, refresh_type=kind)
    for _ in range(120):
        details = fabric.get_refresh_execution_details(model, request, workspace=workspace)
        state = details.status
        if state == "Completed":
            return
        if state in ("Failed", "Cancelled", "Disabled"):
            raise RuntimeError(f"{model}: {kind} refresh {state}. {details.messages}")
        time.sleep(1)
    raise TimeoutError(model)


def ask_model(fabric, model, dax, workspace):
    started = time.time()
    answer = fabric.evaluate_dax(model, dax, workspace=workspace)
    seconds = time.time() - started
    return seconds, len(answer), round(float(answer.iloc[:, -1].astype(float).sum()), 2)


def bench_models(fabric, models, workspace, rounds=5):
    """Every question gets its own emptied model, so the first question does not warm up the second."""
    runs, answers = [], {}
    for n in range(rounds):
        for question, dax in DAX.items():
            for model in models[n % len(models):] + models[:n % len(models)]:
                refresh(fabric, model, workspace, "clearValues")
                refresh(fabric, model, workspace, "full")
                fabric.evaluate_dax(model, "EVALUATE { 1 }", workspace=workspace)   # opens the connection, reads nothing
                for state in ("cold", "warm"):
                    seconds, *answer = ask_model(fabric, model, dax, workspace)
                    if answers.setdefault(question, answer) != answer:
                        raise AssertionError(f"{model} gives a different answer to '{question}'")
                    runs.append({"round": n + 1, "question": question, "model": model, "state": state, "seconds": seconds})
    return runs


def model_summary(runs):
    groups = {}
    for r in runs:
        groups.setdefault((r["question"], r["model"], r["state"]), []).append(r["seconds"])
    return [{"question": q, "model": m, "state": s, "median_s": round(statistics.median(v), 2),
             "fastest_s": round(min(v), 2), "slowest_s": round(max(v), 2)} for (q, m, s), v in groups.items()]
