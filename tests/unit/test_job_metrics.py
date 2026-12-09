"""publish_metrics, the same helper in every Glue job: what it sends to CloudWatch for the dashboard."""
import importlib.util
import pathlib
import sys
import types

import pytest

ROOT = pathlib.Path(__file__).parents[2]
JOBS = ["extract_neon", "to_bronze", "to_silver", "to_gold", "load_serving"]


def _load(job):
    spec = importlib.util.spec_from_file_location(job, ROOT / f"src/jobs/{job}/{job}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeCloudWatch:
    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    def put_metric_data(self, Namespace, MetricData):
        if self.fail:
            raise RuntimeError("AccessDenied")
        self.calls.append((Namespace, MetricData))


@pytest.fixture
def cloudwatch(monkeypatch):
    fake = FakeCloudWatch()
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda name: fake))
    monkeypatch.setattr(sys, "argv", ["script.py", "--JOB_NAME", "to_silver_dev", "--otro", "x"])
    return fake


@pytest.mark.parametrize("job", JOBS)
def test_every_job_publishes_under_lakehouse_with_its_glue_job_name(job, cloudwatch):
    _load(job).publish_metrics([("DuracionSegundos", None, 12.5, "Seconds"), ("Filas", "factura", 3, "Count")])
    (namespace, data), = cloudwatch.calls
    assert namespace == "Lakehouse"
    assert data[0] == {"MetricName": "DuracionSegundos", "Value": 12.5, "Unit": "Seconds",
                       "Dimensions": [{"Name": "Job", "Value": "to_silver_dev"}]}
    assert data[1]["Dimensions"] == [{"Name": "Job", "Value": "to_silver_dev"}, {"Name": "Tabla", "Value": "factura"}]


def test_metrics_go_in_batches_cloudwatch_accepts(cloudwatch):
    _load("to_silver").publish_metrics([("FilasSilver", f"t{i}", i, "Count") for i in range(1200)])
    assert [len(data) for _, data in cloudwatch.calls] == [500, 500, 200]


def test_a_metric_that_does_not_get_through_never_fails_the_job(monkeypatch, caplog):
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda name: FakeCloudWatch(fail=True)))
    _load("to_gold").publish_metrics([("Filas", "dim_fecha", 730, "Count")])
    assert "could not publish 1 metrics" in caplog.text
