"""Manage fixed-duration reservations that pause automated Vaclab runs."""

import argparse
import re

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from src.deployments.core.reservations import active_reservations, expires_at, release, reserve


def duration(value: str) -> int:
    match = re.fullmatch(r"([1-9][0-9]{0,8})([mhd])", value)
    if match:
        seconds = int(match[1]) * {"m": 60, "h": 3600, "d": 86400}[match[2]]
        if seconds <= 2**31 - 1:
            return seconds
    raise argparse.ArgumentTypeError("Use a positive duration such as 30m, 26h or 2d")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", help="Kubeconfig path (default: current kubeconfig)")
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--name", required=True)
    create.add_argument("--duration", required=True, type=duration)
    commands.add_parser("list", help="Show active reservations")
    commands.add_parser("delete").add_argument("--name", required=True)
    args = parser.parse_args()
    if args.command != "list" and not re.fullmatch(
        r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", args.name
    ):
        parser.error("Use a lowercase DNS label of up to 63 characters for the reservation name")
    with config.new_client_from_config(config_file=args.config) as connection:
        api = client.CoordinationV1Api(connection)
        try:
            if args.command == "create":
                lease = reserve(api, args.name, args.duration)
                print(f"Reserved {args.name} until {expires_at(lease).isoformat()}")
            elif args.command == "delete":
                release(api, args.name)
                print(f"Released {args.name}")
            else:
                active = active_reservations(api)
                for name, expiry in sorted(active.items()):
                    print(f"{name}  {expiry.isoformat()}")
                if not active:
                    print("No active reservations")
        except (ApiException, ValueError) as error:
            parser.exit(1, f"Reservation operation failed: {error}\n")


if __name__ == "__main__":
    main()
