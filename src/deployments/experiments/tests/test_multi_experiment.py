from types import SimpleNamespace
from typing import ClassVar

import pytest
from kubernetes.client import ApiClient

from src.deployments.experiments import multi_experiment
from src.deployments.experiments.base_experiment import ExperimentFailed
from src.deployments.experiments.multi_experiment import Config, Multiple


class FakeRegistry:
    def __init__(self, experiment_cls):
        self.info = SimpleNamespace(
            name="child",
            cls=experiment_cls,
            metadata={"module_path": "tests/child.py"},
        )

    def __getitem__(self, name):
        assert name == "child"
        return self.info


class MultiTestExperiment(Multiple):
    name: ClassVar[str] = "multi-test"
    params: list[dict]

    def get_params_list(self) -> list[dict]:
        return self.params


@pytest.fixture
def make_sweep(monkeypatch, tmp_path):
    children = []
    events = []

    class ChildExperiment(SimpleNamespace):
        async def run(self, *, run_post_analysis: bool = True):
            children.append(self)
            case = self.config.get("case")
            events.append(("run", case, run_post_analysis))
            if case == "crashed":
                raise RuntimeError("child crashed")
            if case == "invalid":
                raise ExperimentFailed("child result unusable")

    async def sleep(delay):
        events.append(("sleep", delay))

    def run_post_analysis(experiment):
        events.append(("analysis", experiment.config.get("case")))

    monkeypatch.setattr(multi_experiment, "experiment_registry", FakeRegistry(ChildExperiment))
    monkeypatch.setattr(multi_experiment, "asyncio", SimpleNamespace(sleep=sleep))
    monkeypatch.setattr(multi_experiment, "run_post_analysis", run_post_analysis)

    def make(params, *, name="child", delay=3, **config):
        experiment = MultiTestExperiment(
            api_client=ApiClient(),
            config=Config(name=name, delay=delay, **config),
            params=params,
            namespace="ns",
            output_folder=tmp_path,
            skip_check=True,
            dry_run=True,
        )
        return experiment, children, events

    return make


@pytest.mark.asyncio
async def test_multiple_runs_child_analysis_after_all_experiments(make_sweep):
    experiment, _, events = make_sweep([{"case": "a"}, {"case": "b"}], delay=42)
    await experiment.run(run_post_analysis=False)

    assert events == [
        ("run", "a", False),
        ("sleep", 42),
        ("run", "b", False),
        ("sleep", 42),
        ("analysis", "a"),
        ("analysis", "b"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case, reason, analysed",
    [
        ("crashed", "child crashed", ["passed"]),
        ("invalid", "child result unusable", ["invalid", "passed"]),
    ],
)
async def test_failed_child_allows_remaining_runs_and_fails_the_sweep(
    make_sweep, case, reason, analysed
):
    experiment, _, events = make_sweep([{"case": case}, {"case": "passed"}])

    with pytest.raises(ExperimentFailed, match=reason):
        await experiment.run(run_post_analysis=False)

    assert events == [
        ("run", case, False),
        ("sleep", 3),
        ("run", "passed", False),
        ("sleep", 3),
        *(("analysis", name) for name in analysed),
    ]


@pytest.mark.asyncio
async def test_nested_overrides_are_isolated_between_children(make_sweep):
    experiment, children, _ = make_sweep(
        [{"network.delay": 50}, {"network.loss": 2}],
        network={"delay": 10, "loss": 0},
    )
    await experiment.run(run_post_analysis=False)

    first, second = children
    assert first.config["network"] == {"delay": 50, "loss": 0}
    assert second.config["network"] == {"delay": 10, "loss": 2}
    assert experiment.config.get_raw_input()["network"] == {"delay": 10, "loss": 0}


@pytest.mark.asyncio
async def test_children_inherit_deployment_context_and_have_separate_output_folders(make_sweep):
    experiment, children, _ = make_sweep([{"case": "a"}, {"case": "b"}])
    await experiment.run(run_post_analysis=False)

    first, second = children
    assert first.output_folder != second.output_folder
    for child in children:
        assert child.output_folder.parent == experiment.output_folder
        assert child.api_client is experiment.api_client
        assert child.namespace == experiment.namespace
        assert child.skip_check is True
        assert child.dry_run is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "config, error, message",
    [
        ({"name": None}, ValueError, "Missing name"),
        ({"delay": 0}, AssertionError, "Delay between experiments"),
    ],
)
async def test_invalid_sweep_config_stops_before_running_children(
    make_sweep, config, error, message
):
    experiment, children, _ = make_sweep([{}], **config)
    with pytest.raises(error, match=message):
        await experiment.run(run_post_analysis=False)
    assert not children
