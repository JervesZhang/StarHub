"""Inspect or explicitly repair a durable StarHub execution; mutation defaults to review."""
import argparse
import json
from pathlib import Path
import re

from starhub_runtime.contracts import validate_deployment
from starhub_runtime.execution import services
from starhub_runtime.recovery import inspect, release_unsubmitted, repair


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("inspect", "repair", "release-unsubmitted"))
    parser.add_argument("--deployment", type=Path, required=True)
    parser.add_argument("--base", required=True)
    parser.add_argument("--lease-key")
    parser.add_argument("--expected-repair-id", type=int, default=0)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    spec = validate_deployment(json.loads(args.deployment.read_bytes()))
    if not re.fullmatch(r"[a-f0-9]{64}", args.base):
        parser.error("exact execution base digest required")
    if args.action == "release-unsubmitted" and not re.fullmatch(r"leases/[a-f0-9]{64}\.json", args.lease_key or ""):
        parser.error("exact relative target lease key required")
    if args.action != "inspect" and not args.execute:
        print(json.dumps({"action": args.action, "base": args.base, "scope": "REVIEW_ONLY_NO_EXTERNAL_CALLS"}))
        return
    with services(spec) as clients:
        storage, jobs = clients["storage"], clients["jobs"]
        if args.action == "inspect":
            result = inspect(storage, jobs, args.base)
        elif args.action == "repair":
            result = repair(storage, jobs, spec, base=args.base, expected_repair_id=args.expected_repair_id)
        else:
            result = release_unsubmitted(storage, lease_key=args.lease_key, owner=args.base)
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
