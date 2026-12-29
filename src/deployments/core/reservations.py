"""Vaclab reservations shared across experiment namespaces."""

import logging
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from threading import Event, Thread
from uuid import uuid4

from kubernetes import client
from kubernetes.client.exceptions import ApiException

logger = logging.getLogger(__name__)
RENEW_SECONDS = 60
LEASE_SECONDS = 300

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
    _delete_version(api, read_reservation(api, name))


def _delete_version(api, lease):
    api.delete_namespaced_lease(
        lease.metadata.name,
        NAMESPACE,
        body=client.V1DeleteOptions(
            preconditions=client.V1Preconditions(
                resource_version=lease.metadata.resource_version,
            )
        ),
        _request_timeout=TIMEOUT,
    )


@contextmanager
def experiment_reservation(api, experiment):
    """Keep a unique reservation alive even during synchronous experiment steps."""
    name = f"10ksim-{experiment.replace('_', '-')[:40]}-{uuid4().hex[:12]}"
    lease = reserve(api, name, LEASE_SECONDS)
    logger.info("Reserved Vaclab for %s", name)
    stop = Event()

    def owned_lease():
        current = read_reservation(api, name)
        if current.metadata.uid != lease.metadata.uid or current.spec.holder_identity != name:
            raise ValueError(f"Reservation {name} has changed owners")
        return current

    def heartbeat():
        while not stop.wait(RENEW_SECONDS):
            try:
                # Read the latest version in case the previous write timed out after succeeding.
                current = owned_lease()
                current.spec.renew_time = datetime.now(timezone.utc)
                current.spec.lease_duration_seconds = LEASE_SECONDS
                api.replace_namespaced_lease(name, NAMESPACE, current, _request_timeout=TIMEOUT)
            except Exception:
                logger.exception(
                    "Could not renew %s. Automation may resume if the Lease expires.", name
                )

    worker = Thread(target=heartbeat, name="vaclab-reservation", daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()
        try:
            _delete_version(api, owned_lease())
            logger.info("Released %s", name)
        except Exception:
            # Keep the original experiment outcome, including cancellation.
            logger.exception("Could not release %s. Its last renewal will expire.", name)
