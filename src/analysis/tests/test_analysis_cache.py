"""Integration tests for shared post-run cache behavior without a lab or Docker."""

import json
from io import BytesIO
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

from src.analysis import post_run_analysis
from src.analysis.cache import AnalysisCache, current_cache, using_cache
from src.analysis.mesh_analysis.analyzers.connmanager_analyzer import ConnManagerAnalyzer
from src.analysis.mesh_analysis.analyzers.data_puller import DataPuller
from src.analysis.mesh_analysis.readers.file_reader import FileReader
from src.analysis.mesh_analysis.readers.tracers.kad_dht_tracer import KadDHTTracer
from src.analysis.mesh_analysis.readers.tracers.service_discovery_tracer import (
    ServiceDiscoveryTracer,
)
from src.analysis.metrics import scrape_utils, shadow_metrics
from src.analysis.post_run.discovery.population import _read_samples

POD = "kubernetes.pod_name"
STACK = {
    "url": "http://logs",
    "start_time": "2026-03-01T10:00:00",
    "end_time": "2026-03-01T10:10:00",
    "extra_fields": [POD],
}
QUERY = "http://metrics/query_range?query=peers&start=1&end=2&step=1"


def response(line):
    r = requests.Response()
    r.status_code = 200
    r.raw = BytesIO(json.dumps({"_msg": line, POD: "hub-0"}).encode())
    return r


def test_connmanager_caches_pod_queries_and_recovers_from_truncation(tmp_path, mocker):
    def post(**kwargs):
        if "Stored muxer" in kwargs["params"]["query"]:
            return response("Stored muxer muxer=abc:0 direction=Out peers=7")
        return response("Dropping peer peerId=abc")

    http = mocker.patch.object(requests, "post", side_effect=post)

    def analyze(**options):
        analyzer = ConnManagerAnalyzer(dump_analysis_dir=tmp_path, **options)
        analyzer.with_data_puller(DataPuller().with_kwargs(STACK))
        (result,) = analyzer.with_hub_analysis().run()
        assert result.status == "passed"
        assert result.intermediates["outbound_dropped"] == {"abc"}

    analyze(enable_cache=True)
    analyze(enable_cache=True)
    assert http.call_count == 2
    (path,) = (tmp_path / ".cache/victoria-logs").glob("*.gz")
    path.write_bytes(path.read_bytes()[:-4])
    analyze(enable_cache=True)
    assert http.call_count == 4
    analyze()
    analyze(refresh_cache=True)
    assert http.call_count == 8
    assert current_cache.get() is None


def test_cache_is_passed_to_node_workers_and_separates_pods_and_queries(tmp_path, mocker):
    http = mocker.patch.object(
        requests,
        "post",
        side_effect=lambda *args, **kw: response("NTC 2026-03-01 10:00:00.001+00:00 serviceId=abc"),
    )
    puller = DataPuller().with_kwargs(STACK)
    tracer = ServiceDiscoveryTracer().with_extra_fields([POD]).with_starting_discovery_pattern()
    with using_cache(AnalysisCache(tmp_path)):
        stack = puller._make_stack(tracer)
        assert puller.get_number_nodes(["hub"]) == [1]
        assert puller.get_number_nodes(["hub"]) == [1]
    # Like a process pool worker, this runs outside the parent's context.
    first = stack._extract_dataframe_single_node("hub", 0)[2]["start_discovery"][0]
    second = stack._extract_dataframe_single_node("hub", 0)[2]["start_discovery"][0]
    assert first["serviceId"].tolist() == ["abc"]
    pd.testing.assert_frame_equal(first, second)
    assert http.call_count == 2
    stack._extract_dataframe_single_node("hub", 1)
    stack.get_pod_logs("hub-0", order_by="(_time)")
    assert http.call_count == 4


def test_local_kad_logs_reparse_only_when_inputs_change(tmp_path, mocker):
    path = tmp_path / "hub-0.log"
    line = "2026-03-01 10:00:00.001+00:00 Node started\n"
    path.write_text(line)
    puller = DataPuller().with_local(tmp_path)
    puller._jobs = 1
    trace = KadDHTTracer().with_extra_fields([POD]).with_node_started_pattern()
    read = mocker.spy(FileReader, "_read_files")
    with using_cache(AnalysisCache(tmp_path / ".cache")):
        for _ in range(2):
            data = puller.get_all_node_dataframes(trace, ["hub"], [1])
            assert len(data[0]["node_started"][0]) == 1
        assert read.call_count == 1
        path.write_text(line * 2)
        data = puller.get_all_node_dataframes(trace, ["hub"], [1])
        assert len(data[0]["node_started"][0]) == 2
        assert read.call_count == 2


def test_post_run_scope_refresh_and_query_isolation(tmp_path, mocker):
    http = mocker.patch("urllib.request.urlopen")
    http.return_value.status = 200
    http.return_value.read.side_effect = [
        json.dumps({"data": {"result": [n]}}).encode() for n in range(5)
    ]

    def analyze(experiment):
        return scrape_utils.get_query_data(experiment.query).unwrap()["data"]["result"]

    mocker.patch.object(post_run_analysis, "load_post_run_analysis", return_value=analyze)
    exp = SimpleNamespace(
        post_run_analysis="test:hook", metadata={}, output_folder=tmp_path, query=QUERY
    )
    run = post_run_analysis.run_post_analysis
    assert run(exp, enable_cache=True) == [0]
    assert run(exp, enable_cache=True) == [0]
    assert run(exp, refresh_cache=True) == [1]
    assert run(exp, enable_cache=True) == [1]
    assert run(exp) == [2]
    exp.query += "&other=1"
    assert run(exp, enable_cache=True) == [3]
    exp.output_folder = tmp_path / "another"
    assert run(exp, enable_cache=True) == [4]
    assert current_cache.get() is None


@pytest.mark.parametrize(
    "first", [{"data": {"result": []}}, {"data": {"result": [1]}, "isPartial": True}]
)
def test_incomplete_metric_response_is_not_reused(tmp_path, mocker, first):
    http = mocker.patch("urllib.request.urlopen")
    http.return_value.status = 200
    http.return_value.read.side_effect = [json.dumps(first).encode(), b'{"data":{"result":[2]}}']
    with using_cache(AnalysisCache(tmp_path)):
        scrape_utils.get_query_data(QUERY)
        assert scrape_utils.get_query_data(QUERY).unwrap()["data"]["result"] == [2]


def test_population_samples_are_grouped_again_after_change(tmp_path):
    path = tmp_path / "samples.jsonl"
    row = '{"pod":"pod-0","time":1}\n'
    path.write_text(row)
    with using_cache(AnalysisCache(tmp_path / ".cache")):
        samples = _read_samples(path, ["pod-0"])
        samples.pop("pod-0")
        assert len(_read_samples(path, ["pod-0"])["pod-0"]) == 1
        path.write_text(row * 2)
        assert len(_read_samples(path, ["pod-0"])["pod-0"]) == 2


def test_shadow_skips_import_only_for_verified_metrics(tmp_path, mocker):
    hosts = shadow_metrics.hosts_dir_for_run(tmp_path)
    source = hosts / "pod-0" / "metrics_pod-0.txt"
    source.parent.mkdir(parents=True)
    source.write_text("first snapshot")
    docker = mocker.patch.object(shadow_metrics, "EphemeralVictoriaMetrics")
    mocker.patch.object(
        shadow_metrics,
        "import_shadow_metrics",
        return_value={
            "start_epoch_s": 1,
            "last_epoch_s": 200,
        },
    )
    mocker.patch.object(shadow_metrics.gossipsub_summary, "summarize", return_value={})

    def scrape(self):
        for metric in self._config.metrics_to_scrape:
            folder = self._config.dump_location / metric.folder_name
            folder.mkdir(parents=True, exist_ok=True)
            (folder / f"{self._config.name}.csv").write_text("value\n1\n")
        return True

    mocker.patch.object(shadow_metrics.Scrapper, "query_and_dump_metrics", scrape)
    with using_cache(AnalysisCache(tmp_path / ".cache")):
        out = shadow_metrics.scrape_run_metrics(run_dir=tmp_path)
        shadow_metrics.scrape_run_metrics(run_dir=tmp_path)
        assert docker.call_count == 1
        next(out.rglob("*.csv")).write_text("corrupt")
        shadow_metrics.scrape_run_metrics(run_dir=tmp_path)
        source.write_text("a new snapshot")
        shadow_metrics.scrape_run_metrics(run_dir=tmp_path)
        assert docker.call_count == 3
