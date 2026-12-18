"""Fixed-duration Vaclab reservations shared across experiment namespaces."""

from datetime import datetime, timedelta, timezone

from kubernetes import client
from kubernetes.client.exceptions import ApiException

NAMESPACE = "vaclab-experiments"
LABEL = "vaclab.io/experiment-reservation"
TIMEOUT = (5, 15)


def expires_at(lease):
    spec = lease.spec
    if (
        not spec
        or not spec.renew_time
        or not spec.lease_duration_seconds
        or spec.lease_duration_seconds < 1
    ):
        raise ValueError(f"Invalid expiration for reservation {lease.metadata.name}")
    return spec.renew_time + timedelta(seconds=spec.lease_duration_seconds)


def active_reservations(api):
    leases = api.list_namespaced_lease(
        NAMESPACE, label_selector=f"{LABEL}=true", _request_timeout=TIMEOUT
    )
    now = datetime.now(timezone.utc)
    return {
        lease.metadata.name: expiry for lease in leases.items if (expiry := expires_at(lease)) > now
    }


def reserve(api, name, seconds):
    now = datetime.now(timezone.utc)
    lease = client.V1Lease(
        metadata=client.V1ObjectMeta(name=name, labels={LABEL: "true"}),
        spec=client.V1LeaseSpec(
            holder_identity=name, renew_time=now, lease_duration_seconds=seconds
        ),
    )
    try:
        return api.create_namespaced_lease(NAMESPACE, lease, _request_timeout=TIMEOUT)
    except ApiException as error:
        if error.status != 409:
            raise

    previous = read_reservation(api, name)
    if expires_at(previous) > now:
        raise ValueError(f"Reservation {name} is still active. Choose a different name.")
    # Replace only the expired version we inspected, even if another user races us.
    lease.metadata.resource_version = previous.metadata.resource_version
    return api.replace_namespaced_lease(name, NAMESPACE, lease, _request_timeout=TIMEOUT)


def read_reservation(api, name):
    lease = api.read_namespaced_lease(name, NAMESPACE, _request_timeout=TIMEOUT)
    if (lease.metadata.labels or {}).get(LABEL) != "true":
        raise ValueError(f"{name} is not a benchmark reservation")
    return lease


def release(api, name):
    lease = read_reservation(api, name)
    api.delete_namespaced_lease(
        name,
        NAMESPACE,
        body=client.V1DeleteOptions(
            preconditions=client.V1Preconditions(
                resource_version=lease.metadata.resource_version,
            )
        ),
        _request_timeout=TIMEOUT,
    )
