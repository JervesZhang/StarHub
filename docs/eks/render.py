"""Render non-secret EKS manifests. Never substitute connector ${...} strings.

Namespace: --namespace > CDC_NAMESPACE environment variable > rootdata-prod.
Connect ServiceAccount: CONNECT_SERVICE_ACCOUNT environment variable > kafka-connect.
"""
import argparse
import os
from pathlib import Path
import re


DEFAULT_NAMESPACE = "rootdata-prod"
DEFAULT_CONNECT_SERVICE_ACCOUNT = "kafka-connect"


def validate_namespace(value: str) -> str:
    # Kubernetes Namespace names are RFC 1123 DNS labels, not DNS subdomains.
    if len(value) > 63 or not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?", value):
        raise ValueError("Namespace must be a lowercase DNS label of 1-63 characters")
    return value


def validate_service_account(value: str) -> str:
    # ServiceAccount names are RFC 1123 DNS subdomains, including dot-separated labels.
    if (len(value) > 253 or not value
            or any(len(label) > 63 or not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?", label)
                   for label in value.split("."))):
        raise ValueError("CONNECT_SERVICE_ACCOUNT must be a lowercase DNS subdomain of 1-253 characters")
    return value


def render(output: Path, namespace: str) -> None:
    namespace = validate_namespace(namespace)
    service_account = validate_service_account(
        os.environ.get("CONNECT_SERVICE_ACCOUNT", DEFAULT_CONNECT_SERVICE_ACCOUNT)
    )
    configured = {"CDC_NAMESPACE": namespace, "CONNECT_SERVICE_ACCOUNT": service_account}
    source = Path(__file__).resolve().parent
    output = output.resolve()
    # Avoid overwriting source manifests or files in the source directory.
    if output == source or source in output.parents:
        raise ValueError("Output must be outside docs/eks")
    pattern = re.compile(r"__[A-Z][A-Z0-9_]*__")
    rendered = {}
    missing = set()
    for path in sorted(source.glob("*.yaml")):
        text = path.read_text(encoding="utf-8")
        for token in set(pattern.findall(text)):
            key = token.strip("_")
            value = configured[key] if key in configured else os.environ.get(key, "").strip()
            if not value:
                missing.add(key)
                continue
            # Tokens are YAML double-quoted scalar strings, never shell code.
            if any(char in value for char in ('"', "\\", "\n", "\r")):
                raise ValueError(f"Unsafe YAML substitution: {key}")
            text = text.replace(token, value)
        rendered[path.name] = text
    if missing:
        raise ValueError("Set required environment variables: " + ", ".join(sorted(missing)))
    if any(pattern.search(text) for text in rendered.values()):
        raise ValueError("Unresolved placeholders")
    # Validate all inputs before creating/writing output files.
    output.mkdir(parents=True, exist_ok=True)
    for name, text in rendered.items():
        (output / name).write_text(text, encoding="utf-8")
    print(f"Rendered {len(rendered)} manifests to {output}; namespace={namespace}; "
          f"connect_service_account={service_account}. Apply in the documented order.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="Separate rendered output directory")
    parser.add_argument(
        "--namespace", default=None,
        help="Target Namespace (overrides CDC_NAMESPACE; default rootdata-prod)",
    )
    args = parser.parse_args()
    namespace = args.namespace if args.namespace is not None else os.environ.get("CDC_NAMESPACE", DEFAULT_NAMESPACE)
    try:
        render(args.output, namespace)
    except (OSError, ValueError) as error:
        parser.exit(1, f"Cannot render EKS manifests: {error}\n")


if __name__ == "__main__":
    main()
