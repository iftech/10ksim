from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from kubernetes.client import ApiException

from src.deployments.core.k8s_namespace import ensure_namespace


@pytest.fixture
def namespace_api(monkeypatch):
    api = Mock()
    api.read_namespace.return_value = SimpleNamespace(status=SimpleNamespace(phase="Active"))
    constructor = Mock(return_value=api)
    monkeypatch.setattr("src.deployments.core.k8s_namespace.CoreV1Api", constructor)
    return api, constructor


def test_existing_namespace_is_reused_without_mutation(namespace_api):
    api, constructor = namespace_api
    configured_client = object()
    assert ensure_namespace("discovery-comparison", configured_client) is False
    constructor.assert_called_once_with(configured_client)
    api.read_namespace.assert_called_once()
    api.create_namespace.assert_not_called()
    api.patch_namespace.assert_not_called()
    api.delete_namespace.assert_not_called()


def test_missing_namespace_is_created(namespace_api):
    api, _ = namespace_api
    api.read_namespace.side_effect = ApiException(status=404)
    assert ensure_namespace("discovery-comparison", object()) is True
    api.create_namespace.assert_called_once()
    body = api.create_namespace.call_args.kwargs["body"]
    assert body.api_version == "v1"
    assert body.kind == "Namespace"
    assert body.metadata.name == "discovery-comparison"
    api.delete_namespace.assert_not_called()


def test_concurrent_creation_reuses_the_namespace(namespace_api):
    api, _ = namespace_api
    api.read_namespace.side_effect = [ApiException(status=404), api.read_namespace.return_value]
    api.create_namespace.side_effect = ApiException(status=409)
    assert ensure_namespace("discovery-comparison", object()) is False
    assert api.read_namespace.call_count == 2
    api.create_namespace.assert_called_once()


@pytest.mark.parametrize("status", [403, 500])
def test_read_errors_are_not_treated_as_missing_namespace(namespace_api, status):
    api, _ = namespace_api
    error = ApiException(status=status)
    api.read_namespace.side_effect = error
    with pytest.raises(ApiException) as caught:
        ensure_namespace("discovery-comparison", object())
    assert caught.value is error
    api.create_namespace.assert_not_called()


@pytest.mark.parametrize("status", [403, 500])
def test_creation_errors_stop_setup(namespace_api, status):
    api, _ = namespace_api
    api.read_namespace.side_effect = ApiException(status=404)
    error = ApiException(status=status)
    api.create_namespace.side_effect = error
    with pytest.raises(ApiException) as caught:
        ensure_namespace("discovery-comparison", object())
    assert caught.value is error


def test_terminating_namespace_is_not_used_or_modified(namespace_api):
    api, _ = namespace_api
    api.read_namespace.return_value.status.phase = "Terminating"
    with pytest.raises(RuntimeError, match="terminating"):
        ensure_namespace("discovery-comparison", object())
    api.create_namespace.assert_not_called()
    api.delete_namespace.assert_not_called()
