"""Track native registration evidence across overlapping and rotated pod logs."""

import re
from datetime import datetime, timedelta

from .events import log_events

SERVICE_DECLARATION_MESSAGES = {"Added provided service", "Provided service advert stored"}
ADVERT_TTL_SECONDS = 900


def _confirmations(events, service, service_hashes, resident_ids):
    """Native confirmations at known remote residents, excluding self."""
    confirmations = []
    for time, event in events:
        if event.get("msg") != "Advert accepted" or event.get("serviceId") not in service_hashes:
            continue
        registrar = event.get("registrar", "")
        if not isinstance(registrar, str):
            continue
        abbreviated = re.fullmatch(r"([A-Za-z0-9]+)\.\.\.([A-Za-z0-9]+)", registrar)
        matches = [
            identity
            for identity in resident_ids
            if identity == registrar
            or (
                abbreviated
                and identity.startswith(abbreviated[1])
                and identity.endswith(abbreviated[2])
            )
        ]
        if len(matches) == 1:
            confirmations.append(
                {
                    "service_id": service,
                    "service_hash": event["serviceId"],
                    "registrar_id": matches[0],
                    "accepted_at": time.isoformat(),
                }
            )
    return confirmations


class RegistrationTracker:
    def __init__(self, pod, service, residents, path):
        self.pod = pod
        self.service = service
        self.residents = residents
        self.path = path
        self.path.write_text("")
        self.cursor = None
        self.seen_at_cursor = set()
        self.service_hashes = set()
        self.confirmations = {}
        self.first_confirmation = None

    def append_logs(self, logs):
        """Store each line once even when the API repeats the cursor timestamp."""
        with self.path.open("a") as output:
            for line in logs.splitlines():
                parsed = next(log_events(line), None)
                if parsed is None:
                    if self.cursor is None:
                        output.write(line + "\n")
                    continue
                time, _ = parsed
                if self.cursor is not None and (
                    time < self.cursor or (time == self.cursor and line in self.seen_at_cursor)
                ):
                    continue
                if self.cursor is None or time > self.cursor:
                    self.cursor, self.seen_at_cursor = time, set()
                self.seen_at_cursor.add(line)
                output.write(line + "\n")

    def _remember_service(self, events):
        # Later confirmations contain only a hash. Keep the matching declaration.
        provided = set()
        for _, event in events:
            if event.get("msg") not in SERVICE_DECLARATION_MESSAGES:
                continue
            provided.add(event.get("service"))
            if event.get("service") == self.service and "serviceId" in event:
                self.service_hashes.add(event["serviceId"])
        if provided and self.service not in provided:
            raise ValueError(
                f"{self.pod} advertises {provided!r} instead of {self.service}. Check the image and target configuration."
            )

    def update(self, logs, now, *, window_seconds=0):
        self.append_logs(logs)
        events = list(log_events(logs))
        self._remember_service(events)
        for evidence in _confirmations(events, self.service, self.service_hashes, self.residents):
            if self.first_confirmation is None:
                self.first_confirmation = evidence
            peer = evidence["registrar_id"]
            previous = self.confirmations.get(peer)
            if previous is None or datetime.fromisoformat(
                evidence["accepted_at"]
            ) > datetime.fromisoformat(previous["accepted_at"]):
                self.confirmations[peer] = evidence
        if self.confirmations:
            newest = max(self.cursor, now)
            cutoff = newest - timedelta(seconds=ADVERT_TTL_SECONDS - window_seconds)
            self.confirmations = {
                peer: item
                for peer, item in self.confirmations.items()
                if cutoff < datetime.fromisoformat(item["accepted_at"]) <= now
            }

    def result(self, minimum):
        if len(self.confirmations) < minimum:
            return None
        confirmed = sorted(
            self.confirmations.values(),
            key=lambda item: datetime.fromisoformat(item["accepted_at"]),
        )
        # With extra registrars, only the most recent 'minimum' adverts need to last.
        expires = datetime.fromisoformat(confirmed[-minimum]["accepted_at"]) + timedelta(
            seconds=ADVERT_TTL_SECONDS
        )
        return {
            **self.first_confirmation,
            "remote_confirmed": True,
            "ready_at": confirmed[minimum - 1]["accepted_at"],
            "valid_until": expires.isoformat(),
            "registrar_count": len(confirmed),
            "registrars": confirmed,
        }
