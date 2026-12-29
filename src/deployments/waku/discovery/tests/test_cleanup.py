from types import SimpleNamespace

from kubernetes.client import V1ObjectMeta, V1OwnerReference

from src.deployments.waku.builders.discovery import DiscoveryBuilder
from src.deployments.waku.discovery import cleanup


def test_recovery_waits_for_controller_then_removes_orphan_by_uid(mocker):
    core = mocker.patch.object(cleanup, "CoreV1Api").return_value
    apps = mocker.patch.object(cleanup, "AppsV1Api").return_value
    builder = DiscoveryBuilder(app="discovery", prefix="test")
    labels = {"app": builder.app}
    controller = V1ObjectMeta(name="mesh", uid="controller", labels=labels)
    owner = V1OwnerReference(
        api_version="apps/v1", kind="StatefulSet", name="mesh", uid="controller"
    )
    pod = V1ObjectMeta(name="mesh-0", uid="orphan", labels=labels, owner_references=[owner])

    def snapshot(*items):
        return SimpleNamespace(items=[SimpleNamespace(metadata=item) for item in items])

    apps.list_namespaced_stateful_set.side_effect = [snapshot(controller), snapshot(), snapshot()]
    core.list_namespaced_pod.side_effect = [snapshot(pod), snapshot(pod), snapshot()]
    legacy = builder.service("ns", "service")
    legacy.metadata.labels = None
    legacy.metadata.uid = "legacy"
    other = builder.service("ns", "discv5")
    other.metadata.labels = {"app": "different-experiment"}
    core.list_namespaced_service.side_effect = [
        SimpleNamespace(items=[legacy, other]),
        snapshot(),
        snapshot(),
    ]

    def check_orphan(**kwargs):
        assert apps.list_namespaced_stateful_set.call_count == 2
        assert kwargs["body"].preconditions.uid == "orphan"

    core.delete_namespaced_pod.side_effect = check_orphan
    cleanup.cleanup_discovery("ns", object(), builder, polling_interval=0)

    core.delete_namespaced_pod.assert_called_once()
    core.delete_namespaced_service.assert_called_once()
    assert core.delete_namespaced_service.call_args.kwargs["body"].preconditions.uid == "legacy"
    assert (
        apps.delete_namespaced_stateful_set.call_args.kwargs["body"].propagation_policy
        == "Foreground"
    )
