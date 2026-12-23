"""Creates the workspace, the lakehouse and the notebook. Run it from any Fabric notebook on a capacity:

    import requests
    exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-spark-delta/main/deploy/deploy.py").text)
    deploy()

It is safe to run again. Items are matched by name, and the notebook is updated in place.
"""
import base64
import json
import time

import requests

REPO = "isaactony/meridian-spark-delta"
WORKSPACE, LAKEHOUSE, NOTEBOOK = "Meridian Spark Delta", "lh_layout", "nb_layout_lab"


def notebook(libraries, steps, workspace, lakehouse):
    """Each library gets a cell, and every '# %%' block of the steps file becomes one more."""
    cells = libraries + [c.strip("\n") for c in steps.split("# %%\n")[1:]]
    return {"nbformat": 4, "nbformat_minor": 5,
            "cells": [{"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None,
                       "source": c.splitlines(keepends=True)} for c in cells],
            "metadata": {"language_info": {"name": "python"}, "dependencies": {"lakehouse": {
                "default_lakehouse": lakehouse, "default_lakehouse_name": LAKEHOUSE,
                "default_lakehouse_workspace_id": workspace}}}}


def raw(path, ref):
    r = requests.get(f"https://raw.githubusercontent.com/{REPO}/{ref}/{path}", timeout=60)
    r.raise_for_status()
    return r.text


def deploy(ref="main"):
    import sempy.fabric as fabric
    client = fabric.FabricRestClient()

    def items(url):
        return {i["displayName"]: i["id"] for i in client.get(url).json()["value"]}

    def wait_for(url, name):
        for _ in range(40):
            if name in items(url):
                return items(url)[name]
            time.sleep(3)
        raise TimeoutError(name)

    def check(response, what):
        if response.status_code >= 300:
            raise RuntimeError(f"{what}: HTTP {response.status_code} {response.text[:300]}")

    ws = items("/v1/workspaces").get(WORKSPACE)
    if not ws:
        capacity = client.get(f"/v1/workspaces/{fabric.get_workspace_id()}").json()["capacityId"]
        check(client.post("/v1/workspaces", json={"displayName": WORKSPACE, "capacityId": capacity}), "workspace")
        ws = wait_for("/v1/workspaces", WORKSPACE)
    base = f"/v1/workspaces/{ws}"
    if LAKEHOUSE not in items(f"{base}/lakehouses"):
        check(client.post(f"{base}/lakehouses", json={"displayName": LAKEHOUSE}), "lakehouse")
    lh = wait_for(f"{base}/lakehouses", LAKEHOUSE)

    libraries = [raw(f"notebooks/{f}.py", ref) for f in ("layout_lab", "direct_lake")]
    content = json.dumps(notebook(libraries, raw("notebooks/steps.py", ref), ws, lh))
    body = {"definition": {"format": "ipynb", "parts": [{
        "path": "notebook-content.ipynb", "payloadType": "InlineBase64",
        "payload": base64.b64encode(content.encode()).decode()}]}}
    nb = items(f"{base}/notebooks").get(NOTEBOOK)
    if nb:
        check(client.post(f"{base}/notebooks/{nb}/updateDefinition", json=body), "update notebook")
    else:
        check(client.post(f"{base}/notebooks", json={"displayName": NOTEBOOK, **body}), "create notebook")
        nb = wait_for(f"{base}/notebooks", NOTEBOOK)
    print(json.dumps({"workspace": ws, "lakehouse": lh, "notebook": nb}))
