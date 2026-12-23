"""Checks the model definition and the timing loop without needing Fabric."""
import base64
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "notebooks"))
import direct_lake as dl  # noqa: E402


def test_definition_points_at_the_right_table():
    parts = {p["path"]: json.loads(base64.b64decode(p["payload"])) for p in dl.model_definition("sales_vorder", "WS", "LH")["parts"]}
    table = parts["model.bim"]["model"]["tables"][0]
    assert table["partitions"][0]["source"]["entityName"] == "sales_vorder"
    assert table["partitions"][0]["mode"] == "directLake"
    assert "WS/LH" in parts["model.bim"]["model"]["expressions"][0]["expression"]


class FakeFabric:
    def __init__(self, wrong=None):
        self.log, self.wrong = [], wrong

    def refresh_dataset(self, model, workspace, refresh_type):
        self.log.append((model, refresh_type))

    def get_refresh_execution_details(self, *_, **__):
        return SimpleNamespace(status="Completed")

    def evaluate_dax(self, model, dax, workspace):
        self.log.append((model, "ask"))
        return pd.DataFrame({"k": [1, 2], "net": [1.0, 3.0 if model == self.wrong else 2.0]})


def test_each_cold_question_follows_an_emptied_model():
    fake = FakeFabric()
    runs = dl.bench_models(fake, ["a", "b"], "WS", rounds=2)
    assert len(runs) == 2 * len(dl.DAX) * 2 * 2
    for i in range(0, len(fake.log), 5):
        assert [step for _, step in fake.log[i:i + 5]] == ["clearValues", "full", "ask", "ask", "ask"]
    assert len(dl.model_summary(runs)) == len(dl.DAX) * 2 * 2


def test_a_wrong_model_is_caught():
    with pytest.raises(AssertionError):
        dl.bench_models(FakeFabric(wrong="b"), ["a", "b"], "WS", rounds=1)


class FakeSpark:
    """A table called sales with 10 rows, and a copy of it with as many rows as we say."""
    def __init__(self, copied):
        self.calls, self.copied, self.read = [], copied, self

    def sql(self, text):
        self.calls.append(text)
        return SimpleNamespace(first=lambda: {"location": "abfss://x/Tables/sales/"}, collect=lambda: [])

    def format(self, _):
        return self

    def load(self, _):
        return SimpleNamespace(count=lambda: self.copied)

    def table(self, _):
        return SimpleNamespace(count=lambda: 10)


@pytest.mark.parametrize("exists", [False, True])
def test_the_copy_is_optimized_and_not_the_original(exists):
    copies, spark = [], FakeSpark(10)
    fs = SimpleNamespace(exists=lambda p: exists, cp=lambda a, b, r: copies.append((a, b)))
    dl.own_copy(spark, fs, "sales", "report", "OPTIMIZE {t}")
    assert copies == ([] if exists else [("abfss://x/Tables/sales", "abfss://x/Tables/report")])
    assert spark.calls[-1] == "OPTIMIZE delta.`abfss://x/Tables/report`"


def test_half_a_copy_is_caught():
    with pytest.raises(RuntimeError):
        dl.own_copy(FakeSpark(7), SimpleNamespace(exists=lambda p: True), "sales", "report", "OPTIMIZE {t}")


@pytest.mark.parametrize("existing", [[], [{"displayName": "m", "id": "1"}]])
def test_model_is_created_or_updated(existing):
    posts, models = [], list(existing)

    def get(url):
        body = {"status": "Succeeded"} if url == "op" else {"value": models}
        return SimpleNamespace(json=lambda: body)

    def post(url, json):
        posts.append(url)
        if not models:
            models.append({"displayName": "m", "id": "1"})
        return SimpleNamespace(status_code=202, headers={"Location": "op"}, text="")
    assert dl.ensure_model(SimpleNamespace(get=get, post=post), "m", {}, "WS") == "1"
    assert posts[0].endswith("updateDefinition") == bool(existing)
