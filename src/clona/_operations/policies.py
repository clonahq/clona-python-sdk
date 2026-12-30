"""The rules that apply to sandboxes by their labels: network policies and secret bindings."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from clona._operations.operation import Operation
from clona._wire import Request
from clona.errors import InvalidArgumentError
from clona.models import NetworkPolicyRule, SecretBindingRule, parse_bool_field


def create_network_policy(
    name: str,
    *,
    selector: Mapping[str, str] | None,
    all_sandboxes: bool,
    egress_allow: Sequence[str] | None,
    egress_deny: Sequence[str] | None,
    allow_default_egress: bool,
) -> Operation[NetworkPolicyRule]:
    body: dict[str, Any] = {
        "name": name,
        "selector": _rule_selector("a network policy", selector, all_sandboxes),
        "egress_allow": list(egress_allow) if egress_allow else [],
        "egress_deny": list(egress_deny) if egress_deny else [],
        "allow_default_egress": allow_default_egress,
    }
    return Operation(Request("POST", "/v1/policies/network", body), NetworkPolicyRule.from_dict)


def list_network_policies() -> Operation[list[NetworkPolicyRule]]:
    return Operation.listing(Request("GET", "/v1/policies/network"), "policies", NetworkPolicyRule.from_dict)


def delete_network_policy(policy_id: str) -> Operation[bool]:
    request = Request("DELETE", f"/v1/policies/network/{Request.segment(policy_id)}")
    return Operation(request, lambda data: parse_bool_field(data, "deleted"))


def create_secret_binding(
    name: str,
    env_key: str,
    secret_value: str,
    *,
    selector: Mapping[str, str] | None,
    all_sandboxes: bool,
) -> Operation[SecretBindingRule]:
    body: dict[str, Any] = {
        "name": name,
        "selector": _rule_selector("a secret binding", selector, all_sandboxes),
        "env_key": env_key,
        "secret_value": secret_value,
    }
    return Operation(Request("POST", "/v1/policies/secrets", body), SecretBindingRule.from_dict)


def list_secret_bindings() -> Operation[list[SecretBindingRule]]:
    return Operation.listing(Request("GET", "/v1/policies/secrets"), "bindings", SecretBindingRule.from_dict)


def delete_secret_binding(binding_id: str) -> Operation[bool]:
    request = Request("DELETE", f"/v1/policies/secrets/{Request.segment(binding_id)}")
    return Operation(request, lambda data: parse_bool_field(data, "deleted"))


def _rule_selector(rule: str, selector: Mapping[str, str] | None, all_sandboxes: bool) -> dict[str, str]:
    """The labels ``rule`` applies to: none, which is every sandbox, only when ``all_sandboxes`` asks for it."""
    if selector:
        if all_sandboxes:
            raise InvalidArgumentError(
                "pass either selector or all_sandboxes=True, not both",
                code="invalid_argument",
            )
        return dict(selector)
    if not all_sandboxes:
        raise InvalidArgumentError(
            f'{rule} needs a selector: pass selector={{"env": "ci"}} for the sandboxes with that label, '
            "or all_sandboxes=True for every sandbox of the project",
            code="invalid_argument",
        )
    return {}
