"""Source-controlled application manifests; never load tenant-supplied files."""

import hmac
import json
import re
from functools import lru_cache
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

from drover.crypto import derive_encryption_subkey

_VERSION = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-[0-9A-Za-z.-]+)?"
_NAME = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
_SOURCE = r"oci://[a-z0-9.-]+(?:/[a-z0-9][a-z0-9._-]*)+"
_HTTPS = r"https://[a-z0-9.-]+(?:/[a-zA-Z0-9._-]+)+\.tgz"
PROBE_TYPES = {
    "deployment", "statefulset", "crd", "listener", "condition", "ray_cluster", "admission", "slurm_nodes",
    "argocd_reconcile",
}


def validate_manifest(template: dict) -> None:
    schema = template["input_schema"]
    Draft202012Validator.check_schema(schema)
    if schema.get("type") != "object" or schema.get("additionalProperties") is not False:
        raise ValueError("Application input schema must reject additional properties")
    if not re.fullmatch(_NAME, template["id"]) or not re.fullmatch(_VERSION, template["version"]):
        raise ValueError("Invalid application identity")
    props = schema["properties"]
    charts = template["charts"]
    for chart in charts:
        source = chart.get("source", "")
        oci = re.fullmatch(_SOURCE, source) and "name" not in chart
        archive = re.fullmatch(_HTTPS, source) and re.fullmatch(_NAME, chart.get("name", ""))
        if not (
            re.fullmatch(_VERSION, chart.get("version", ""))
            and re.fullmatch(r"sha256:[0-9a-f]{64}", chart.get("digest", ""))
            and (oci or archive)
            and re.fullmatch(_NAME, chart["id"])
            and re.fullmatch(_NAME, chart["namespace"])
        ):
            raise ValueError("Application charts require an exact OCI version and digest or an HTTPS archive with SHA-256")
        for key in chart["input_mapping"]:
            if key not in props or props[key].get("writeOnly", False):
                raise ValueError("Unrecognized or write-only input in chart mapping")
    ids = {chart["id"] for chart in charts}
    if not ids or len(ids) != len(charts) or sorted(template["removal_order"]) != sorted(ids):
        raise ValueError("Invalid chart list or removal order")
    namespaces = {chart["namespace"] for chart in charts}
    checks = template["health"]
    if not checks or any(
        p["type"] not in PROBE_TYPES or ("namespace" in p and p["namespace"] not in namespaces)
        or ("after" in p and p["after"] not in ids) for p in checks
    ):
        raise ValueError("Invalid application health probe")
    if not 60 <= template.get("health_timeout_seconds", 180) <= 900:
        raise ValueError("Invalid application health timeout")
    for item in template.get("cleanup", []):
        if (item["before"] not in ids or not re.fullmatch(r"/apis/[a-z0-9.-]+/v[0-9a-z]+/[a-z0-9]+", item["path"])
                or ("namespace" in item and item["namespace"] not in namespaces)):
            raise ValueError("Invalid custom resource cleanup")


@lru_cache
def catalogue() -> dict[str, dict]:
    templates = {}
    for path in sorted((Path(__file__).resolve().parents[1] / "templates" / "applications").glob("*.json")):
        template = json.loads(path.read_text())
        validate_manifest(template)
        if template["id"] in templates:
            raise ValueError("Duplicate application template")
        templates[template["id"]] = template
    # Preserve the original catalogue entry at index zero for existing clients.
    return {"github-actions": templates.pop("github-actions"), **templates}


def validate_inputs(template: dict, raw: dict) -> dict:
    schema = template["input_schema"]
    inputs = {k: v["default"] for k, v in schema["properties"].items() if "default" in v} | raw
    if not Draft202012Validator(schema).is_valid(inputs):
        raise ValueError("invalid_application_inputs")
    # ARC uses plain YAML scalars for these values (also used in labels/names).
    if template["id"] == "github-actions" and (
        inputs["min_runners"] > inputs["max_runners"] or any(
            yaml.safe_load(inputs[k]) != inputs[k] for k in ("runner_group", "scale_set_name")
        )
    ):
        raise ValueError("invalid_application_inputs")
    return {k: int(v) if schema["properties"][k].get("type") == "integer" else v for k, v in inputs.items()}


def canonical_inputs(inputs: dict) -> str:
    return json.dumps(inputs, sort_keys=True, separators=(",", ":"))


def input_hash(inputs: dict) -> str:
    key = derive_encryption_subkey(b"application-request-hash")
    return hmac.digest(key, canonical_inputs(inputs).encode(), "sha256").hex()


@lru_cache
def reserved_namespaces() -> frozenset[str]:
    return frozenset(chart["namespace"] for template in catalogue().values() for chart in template["charts"])
