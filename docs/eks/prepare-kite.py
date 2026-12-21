"""Prepare the known CDC manifests for Kite's name-based YAML Apply UI.

Input must be a reviewed, non-secret output of render.py. This script makes
no network calls, reads no credentials, and does not deploy anything.
"""
import argparse
from pathlib import Path
import re
from typing import Optional

from render import validate_namespace, validate_service_account


def read_namespace_scalar(value: str) -> str:
    # Accept the double-quoted Namespace format produced by render.py only.
    value = value.strip()
    if len(value) < 2 or value[0] != '"' or value[-1] != '"':
        raise ValueError("Expected a newly rendered, double-quoted Namespace; run render.py first")
    return validate_namespace(value[1:-1])


def prepare(source: Path, output: Path, job_name: str, namespace: Optional[str] = None,
            reuse_connect_service_account: bool = False) -> None:
    source = source.resolve()
    output = output.resolve()
    assets = Path(__file__).resolve().parent
    if not source.is_dir():
        raise ValueError("Input must be an existing render.py output directory")
    if output == source or source in output.parents:
        raise ValueError("Output must be outside the rendered input directory")
    if output == assets or assets in output.parents:
        raise ValueError("Output must be outside docs/eks")
    if output.exists() and (not output.is_dir() or any(output.iterdir())):
        raise ValueError("Output must be a new or empty directory; existing files are never overwritten")
    if len(job_name) > 63 or not re.fullmatch(
        r"cdc-internal-topics-[a-z0-9](?:[-a-z0-9]*[a-z0-9])?", job_name
    ):
        raise ValueError("Job name must be a DNS label <=63 chars starting with cdc-internal-topics-")

    files = {}
    for name in (
        "base.yaml", "kafka-topics-job.yaml", "schema-registry.yaml",
        "kafka-connect.yaml", "cdc-manager-config.yaml", "cdc-manager.yaml",
        "cdc-manager-front-config.yaml", "cdc-manager-front.yaml",
    ):
        text = (source / name).read_text(encoding="utf-8")
        if re.search(r"__[A-Z][A-Z0-9_]*__", text):
            raise ValueError(f"Unrendered placeholders in {name}; run render.py first")
        if re.search(r"(?m)^kind:[ \t]*Secret[ \t]*$", text):
            raise ValueError("Secret documents must not be included in the Kite Apply package")
        files[name] = text

    # Configuration is independently owned; never export an embedded manager ConfigMap.
    if re.findall(r"(?m)^kind:[ \t]*(\S+)[ \t]*$", files["cdc-manager-config.yaml"]) != ["ConfigMap"]:
        raise ValueError("cdc-manager-config.yaml must contain only its standalone ConfigMap; rerender first")
    if not re.search(r"(?m)^  name: cdc-manager-config[ \t]*$", files["cdc-manager-config.yaml"]):
        raise ValueError("Expected ConfigMap name cdc-manager-config")
    if re.findall(r"(?m)^kind:[ \t]*(\S+)[ \t]*$", files["cdc-manager.yaml"]) != ["Service", "Deployment"]:
        raise ValueError("cdc-manager.yaml must contain only Service and Deployment; rerender the split manifests")

    if re.findall(r"(?m)^kind:[ \t]*(\S+)[ \t]*$", files["cdc-manager-front-config.yaml"]) != ["ConfigMap"]:
        raise ValueError("cdc-manager-front-config.yaml must contain only its standalone ConfigMap")
    if not re.search(r"(?m)^  name: cdc-manager-front-config[ \t]*$", files["cdc-manager-front-config.yaml"]):
        raise ValueError("Expected ConfigMap name cdc-manager-front-config")
    if re.findall(r"(?m)^kind:[ \t]*(\S+)[ \t]*$", files["cdc-manager-front.yaml"]) != ["Service", "Deployment", "PodDisruptionBudget"]:
        raise ValueError("cdc-manager-front.yaml must contain only Service, Deployment and PodDisruptionBudget")

    # This is a format adapter for these repository manifests, not a generic YAML parser.
    documents = re.split(r"(?m)^---[ \t]*\n", files["base.yaml"])
    first = documents[0]
    if len(documents) < 2 or not re.search(r"(?m)^kind: Namespace[ \t]*$", first):
        raise ValueError("Unexpected base.yaml layout: first document must be the Namespace")
    name_match = re.search(r"(?m)^  name:[ \t]*(.+?)[ \t]*$", first)
    if not name_match:
        raise ValueError("Namespace metadata.name is missing from base.yaml")
    target = read_namespace_scalar(name_match.group(1))
    if namespace is not None and validate_namespace(namespace) != target:
        raise ValueError(f"Requested Namespace {namespace!r} differs from rendered Namespace {target!r}; rerender first")
    # Infer scope from the rendered package, not the current terminal's environment.
    # A mismatch must be rejected, never silently rewritten by the Kite adapter.
    for filename, text in files.items():
        scopes = re.findall(r"(?m)^  namespace:[ \t]*(.+?)[ \t]*$", text)
        document_count = len(re.split(r"(?m)^---[ \t]*\n", text))
        expected_scopes = document_count - (1 if filename == "base.yaml" else 0)
        if len(scopes) != expected_scopes or any(read_namespace_scalar(scope) != target for scope in scopes):
            raise ValueError(f"Namespace missing or inconsistent in {filename}; rerender the entire package")
        dns_scopes = re.findall(r"\.([a-z0-9-]+)\.svc\.cluster\.local\b", text)
        if any(scope != target for scope in dns_scopes):
            raise ValueError(f"Service DNS Namespace mismatch in {filename}; rerender the entire package")
    if re.search(r"(?m)^kind: Namespace[ \t]*$", "\n".join(documents[1:])):
        raise ValueError("Unexpected additional Namespace in base.yaml")

    # Infer the Connect identity from the reviewed input, never from terminal environment.
    account_matches = re.findall(r'(?m)^      serviceAccountName: "([^"\n]+)"[ \t]*$',
                                 files["kafka-connect.yaml"])
    if len(account_matches) != 1:
        raise ValueError("Expected exactly one rendered Connect serviceAccountName; rerender first")
    connect_account = validate_service_account(account_matches[0])
    base_documents = documents[1:]
    account_documents = []
    for index, document in enumerate(base_documents):
        if re.search(r"(?m)^kind: ServiceAccount[ \t]*$", document):
            match = re.search(r'(?m)^  name: "?([^"\s]+)"?[ \t]*$', document)
            if match and match.group(1) == connect_account:
                account_documents.append(index)
    if len(account_documents) != 1:
        raise ValueError("Connect ServiceAccount must match exactly one base.yaml ServiceAccount; rerender first")
    if reuse_connect_service_account:
        base_documents = [document for index, document in enumerate(base_documents)
                          if index != account_documents[0]]

    if not re.search(r"(?m)^kind: Job[ \t]*$", files["kafka-topics-job.yaml"]):
        raise ValueError("Unexpected kafka-topics-job.yaml: expected a Job")
    if re.search(r"(?m)^  name:", files["kafka-topics-job.yaml"]):
        raise ValueError("Unexpected Job metadata: source must only use generateName")

    job, count = re.subn(
        r"(?m)^  generateName: cdc-internal-topics-[ \t]*$",
        "  name: " + job_name,
        files["kafka-topics-job.yaml"],
    )
    if count != 1:
        raise ValueError("Unexpected Job metadata: expected one known generateName")
    job = job.replace(
        "# Run with kubectl create, not apply: generateName makes a new one-shot Job.",
        "# Kite Apply: fixed unique name. A completed Job is not rerun by applying it again.",
        1,
    )
    package = {
        "01-namespace.yaml": first.rstrip() + "\n",
        "02-base.yaml": "---\n".join(base_documents).rstrip() + "\n",
        "02-cdc-manager-config.yaml": files["cdc-manager-config.yaml"],
        "02-cdc-manager-front-config.yaml": files["cdc-manager-front-config.yaml"],
        "03-kafka-topics-job.yaml": job,
        "04-schema-registry.yaml": files["schema-registry.yaml"],
        "05-kafka-connect.yaml": files["kafka-connect.yaml"],
        "06-cdc-manager.yaml": files["cdc-manager.yaml"],
        "07-cdc-manager-front.yaml": files["cdc-manager-front.yaml"],
    }
    # All reads and checks complete before creating any output files.
    output.mkdir(parents=True, exist_ok=True)
    for name, text in package.items():
        with (output / name).open("x", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
    print(f"Prepared {len(package)} non-secret files in {output}")
    print(f"Namespace: {target}")
    print(f"Topic Job: {job_name}")
    mode = "reuse existing; excluded from 02-base.yaml" if reuse_connect_service_account else "included in 02-base.yaml"
    print(f"Connect ServiceAccount: {connect_account} ({mode})")
    print("Apply one phase at a time in Kite. Kafka uses PLAINTEXT ConfigMaps; provision manager/storage Secrets separately and approve each gate.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="Reviewed render.py output directory")
    parser.add_argument("output", type=Path, help="New or empty Kite package directory")
    parser.add_argument("--job-name", required=True, help="Unique approved Job name for this run")
    parser.add_argument("--namespace", default=None, help="Optional assertion of target Namespace; inferred from rendered base.yaml")
    parser.add_argument("--reuse-connect-service-account", action="store_true",
                        help="Exclude the Connect ServiceAccount from 02-base.yaml; platform already owns it")
    args = parser.parse_args()
    try:
        prepare(args.source, args.output, args.job_name, args.namespace, args.reuse_connect_service_account)
    except (OSError, ValueError) as error:
        parser.exit(1, f"Cannot prepare Kite package: {error}\n")


if __name__ == "__main__":
    main()
