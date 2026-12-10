from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from kubernetes.client import ApiException

from src.deployments.experiments.discovery.builders import APP
from src.deployments.experiments.discovery.cleanup import cleanup_discovery


def resource(name, *, owned=True, owner=None, terminating=False, selector=None):
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=name,
            uid=f"uid-{name}",
            labels={"app": APP} if owned else {},
            deletion_timestamp="now" if terminating else None,
            owner_references=[SimpleNamespace(kind="StatefulSet", uid=owner)] if owner else [],
        ),
        spec=SimpleNamespace(selector=selector or {}),
    )


def snapshots(method, *items):
    method.side_effect = [SimpleNamespace(items=list(snapshot)) for snapshot in items]


@pytest.fixture
def apis(monkeypatch):
    core, apps = Mock(), Mock()
    apps.list_namespaced_stateful_set.return_value = SimpleNamespace(items=[])
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[])
    core.list_namespaced_service.return_value = SimpleNamespace(items=[])
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.cleanup.CoreV1Api", Mock(return_value=core)
    )
    monkeypatch.setattr(
        "src.deployments.experiments.discovery.cleanup.AppsV1Api", Mock(return_value=apps)
    )
    monkeypatch.setattr("src.deployments.experiments.discovery.cleanup.time.sleep", Mock())
    return core, apps


def test_cleanup_waits_for_children_and_removes_legacy_services(apis):
    core, apps = apis
    controller = resource("discovery-service-bootstrap")
    pod = resource("discovery-service-bootstrap-0", owner=controller.metadata.uid)
    legacy_service = resource("discovery-service-nodes", owned=False, selector={"app": APP})
    snapshots(apps.list_namespaced_stateful_set, [controller], [], [])
    snapshots(core.list_namespaced_pod, [pod], [pod], [])
    snapshots(core.list_namespaced_service, [legacy_service], [], [])

    cleanup_discovery("comparison", object())

    assert core.list_namespaced_pod.call_count == 3
    options = apps.delete_namespaced_stateful_set.call_args.kwargs["body"]
    assert options.propagation_policy == "Foreground"
    assert options.preconditions.uid == controller.metadata.uid
    assert core.delete_namespaced_pod.call_args.kwargs["body"].preconditions.uid == pod.metadata.uid
    assert (
        core.delete_namespaced_service.call_args.kwargs["body"].preconditions.uid
        == legacy_service.metadata.uid
    )
    assert apps.delete_namespaced_stateful_set.call_args.kwargs["namespace"] == "comparison"


def test_cleanup_only_removes_experiment_owned_resources(apis):
    core, apps = apis
    apps.list_namespaced_stateful_set.return_value.items = [
        resource("other-controller", owned=False)
    ]
    core.list_namespaced_pod.return_value.items = [resource("other-pod", owned=False)]
    core.list_namespaced_service.return_value.items = [
        resource("other-service", owned=False, selector={"app": "another-experiment"}),
        resource("discovery-service-nodes", owned=False, selector={"app": "another-experiment"}),
    ]
    cleanup_discovery("comparison", object())
    apps.delete_namespaced_stateful_set.assert_not_called()
    core.delete_namespaced_pod.assert_not_called()
    core.delete_namespaced_service.assert_not_called()
    core.delete_namespace.assert_not_called()


def test_orphan_pod_is_deleted_once_and_awaited(apis):
    core, _ = apis
    pod = resource("discovery-service-bootstrap-0", owner="missing-controller-uid")
    snapshots(core.list_namespaced_pod, [pod], [pod], [])
    cleanup_discovery("comparison", object())
    core.delete_namespaced_pod.assert_called_once()
    assert core.list_namespaced_pod.call_count == 3
    assert core.delete_namespaced_pod.call_args.kwargs["body"].grace_period_seconds is None


def test_already_terminating_pod_is_awaited_without_forcing(apis):
    core, _ = apis
    snapshots(core.list_namespaced_pod, [resource("old-pod", terminating=True)], [])
    cleanup_discovery("comparison", object())
    assert core.list_namespaced_pod.call_count == 2
    core.delete_namespaced_pod.assert_not_called()


def test_disappearing_resource_is_not_a_cleanup_failure(apis):
    core, _ = apis
    snapshots(core.list_namespaced_pod, [resource("old-pod")], [])
    core.delete_namespaced_pod.side_effect = ApiException(status=404)
    cleanup_discovery("comparison", object())


@pytest.mark.parametrize("status", [403, 500])
def test_list_errors_abort_instead_of_claiming_the_namespace_is_clean(apis, status):
    _, apps = apis
    error = ApiException(status=status)
    apps.list_namespaced_stateful_set.side_effect = error
    with pytest.raises(ApiException) as caught:
        cleanup_discovery("comparison", object())
    assert caught.value is error


@pytest.mark.parametrize("status", [403, 500])
def test_delete_errors_abort_instead_of_claiming_success(apis, status):
    core, _ = apis
    core.list_namespaced_pod.return_value.items = [resource("old-pod")]
    error = ApiException(status=status)
    core.delete_namespaced_pod.side_effect = error
    with pytest.raises(ApiException) as caught:
        cleanup_discovery("comparison", object())
    assert caught.value is error


def test_cleanup_timeout_names_the_remaining_resources(apis):
    core, _ = apis
    core.list_namespaced_pod.return_value.items = [resource("stuck-pod", terminating=True)]
    with pytest.raises(TimeoutError, match="stuck-pod"):
        cleanup_discovery("comparison", object(), timeout=0)


def test_population_cleanup_preserves_the_target_searcher_experiment(apis):
    core, apps = apis
    population_app = "delivery-discovery-population"
    own = resource("discovery-population-service-residents", owned=False)
    own.metadata.labels = {"app": population_app}
    other = resource("discovery-service-target")
    snapshots(apps.list_namespaced_stateful_set, [own, other], [other])
    cleanup_discovery("comparison", object(), app=population_app, prefix="discovery-population")
    apps.delete_namespaced_stateful_set.assert_called_once()
    assert apps.delete_namespaced_stateful_set.call_args.kwargs["name"] == own.metadata.name
    assert (
        apps.list_namespaced_stateful_set.call_args.kwargs["label_selector"]
        == f"app={population_app}"
    )
    core.delete_namespace.assert_not_called()
