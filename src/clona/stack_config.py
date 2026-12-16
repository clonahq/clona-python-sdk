"""Zero-dependency declarative ``clona.toml`` stack template loader and validator."""

from __future__ import annotations

import ipaddress
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from clona.errors import InvalidArgumentError
from clona.models import ExecResult, Sandbox

DEFAULT_STACK_IMAGE = "ci-runner"
MAX_REPLICAS = 16
MAX_EXTRA_HOSTS = 128

_DNS_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_HOST_ENTRY_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$")
_TEMPLATE_VAR_RE = re.compile(r"\$\{([A-Za-z0-9_.-]+)\}")


def _validate_dns_label(field_name: str, value: str) -> str:
    cleaned = value.strip()
    if not _DNS_LABEL_RE.match(cleaned):
        raise InvalidArgumentError(
            f"{field_name} must be a lowercase DNS label (a-z, 0-9, '-'): got {value!r}",
            code="invalid_argument",
        )
    return cleaned


def _validate_extra_hosts(raw: Mapping[str, str], context: str) -> dict[str, str]:
    if len(raw) > MAX_EXTRA_HOSTS:
        raise InvalidArgumentError(
            f"{context} exceeds maximum {MAX_EXTRA_HOSTS} host entries",
            code="invalid_argument",
        )
    out: dict[str, str] = {}
    for host, ip in raw.items():
        if not isinstance(host, str) or not isinstance(ip, str):
            raise InvalidArgumentError(
                f"{context} keys and values must be strings",
                code="invalid_argument",
            )
        h = host.strip()
        v = ip.strip()
        if not _HOST_ENTRY_RE.match(h) or ".." in h:
            raise InvalidArgumentError(
                f"invalid hostname in {context}: {host!r}",
                code="invalid_argument",
            )
        try:
            ipaddress.ip_address(v)
        except ValueError as exc:
            raise InvalidArgumentError(
                f"invalid IP address in {context} for {host!r}: {ip!r}",
                code="invalid_argument",
            ) from exc
        out[h] = v
    return out


def _parse_str_map(raw: Any, field_name: str) -> dict[str, str]:
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise InvalidArgumentError(
            f"{field_name} must be a TOML table of string pairs",
            code="invalid_argument",
        )
    out: dict[str, str] = {}
    for k, v in raw.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise InvalidArgumentError(
                f"{field_name} entries must be strings (got {k!r}: {v!r})",
                code="invalid_argument",
            )
        out[k] = v
    return out


def _parse_optional_positive_int(
    raw: Any,
    field_name: str,
    *,
    min_value: int = 1,
    max_value: int | None = None,
) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise InvalidArgumentError(
            f"{field_name} must be an integer",
            code="invalid_argument",
        )
    if raw < min_value or (max_value is not None and raw > max_value):
        bound = f"{min_value}..={max_value}" if max_value is not None else f">= {min_value}"
        raise InvalidArgumentError(
            f"{field_name} must be in range {bound} (got {raw})",
            code="invalid_argument",
        )
    return raw


def _parse_optional_str(raw: Any, field_name: str) -> str | None:
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise InvalidArgumentError(
            f"{field_name} must be a non-empty string",
            code="invalid_argument",
        )
    return raw.strip()


@dataclass(frozen=True, slots=True)
class StackServiceSpec:
    """Raw service declaration parsed from ``[services.<name>]`` in ``clona.toml``."""

    name: str
    image: str | None = None
    vcpus: int | None = None
    memory_mib: int | None = None
    snapshot: str | None = None
    replicas: int = 1
    depends_on: tuple[str, ...] = ()
    hosts: Mapping[str, str] = field(default_factory=dict)
    env: Mapping[str, str] = field(default_factory=dict)
    command: str | None = None


@dataclass(frozen=True, slots=True)
class ResolvedServiceSpec:
    """Concrete service instance after inheritance, replica expansion, and env interpolation."""

    name: str
    template_service: str
    dns_host: str
    image: str
    vcpus: int | None = None
    memory_mib: int | None = None
    snapshot: str | None = None
    hosts: Mapping[str, str] = field(default_factory=dict)
    env: Mapping[str, str] = field(default_factory=dict)
    command: str | None = None


@dataclass(frozen=True, slots=True)
class ResolvedStackPlan:
    """Validated, topologically ordered boot plan for a declarative Clona stack."""

    stack_name: str
    waves: tuple[tuple[ResolvedServiceSpec, ...], ...]

    @property
    def services(self) -> tuple[ResolvedServiceSpec, ...]:
        """Flattens all waves in dependency order."""
        return tuple(svc for wave in self.waves for svc in wave)


@dataclass(frozen=True, slots=True)
class StackServiceInstance:
    """Running sandbox instance created from a declarative stack template."""

    service: str
    sandbox: Sandbox
    dns_host: str
    startup_exec: ExecResult | None = None


@dataclass(frozen=True, slots=True)
class StackUpResult:
    """Outcome of booting a declarative stack via ``ClonaClient.stack_up``."""

    stack: str
    services: tuple[StackServiceInstance, ...]

    def service_host(self, service: str) -> str:
        """Returns the private DNS hostname ``<service>.<stack>.internal``."""
        return f"{service}.{self.stack}.internal"

    def get_service(self, service: str) -> StackServiceInstance:
        """Returns the booted instance for ``service`` or raises ``KeyError``."""
        for item in self.services:
            if item.service == service:
                return item
        raise KeyError(f"service {service!r} not found in stack {self.stack!r}")


@dataclass(frozen=True, slots=True)
class StackConfig:
    """Parsed declarative ``[stack]`` + ``[services.*]`` configuration from ``clona.toml``."""

    name: str
    image: str | None = None
    vcpus: int | None = None
    memory_mib: int | None = None
    hosts: Mapping[str, str] = field(default_factory=dict)
    env: Mapping[str, str] = field(default_factory=dict)
    services: Mapping[str, StackServiceSpec] = field(default_factory=dict)

    def topological_waves(self) -> tuple[tuple[str, ...], ...]:
        """Returns deterministic parallel boot waves of service template names.

        Raises :class:`InvalidArgumentError` if any ``depends_on`` target is unknown
        or if the dependency graph contains a cycle.
        """
        names = sorted(self.services.keys())
        in_degree: dict[str, int] = {name: 0 for name in names}
        dependents: dict[str, list[str]] = {name: [] for name in names}

        for name in names:
            spec = self.services[name]
            seen_deps: set[str] = set()
            for dep in spec.depends_on:
                if dep == name:
                    raise InvalidArgumentError(
                        f"dependency cycle detected: {name} -> {name}",
                        code="invalid_argument",
                    )
                if dep not in self.services:
                    raise InvalidArgumentError(
                        f"service {name!r} depends_on unknown service {dep!r}",
                        code="invalid_argument",
                    )
                if dep not in seen_deps:
                    seen_deps.add(dep)
                    in_degree[name] += 1
                    dependents[dep].append(name)

        waves: list[tuple[str, ...]] = []
        ready = sorted(n for n, deg in in_degree.items() if deg == 0)
        visited = 0

        while ready:
            waves.append(tuple(ready))
            visited += len(ready)
            next_ready: list[str] = []
            for node in ready:
                for child in dependents[node]:
                    in_degree[child] -= 1
                    if in_degree[child] == 0:
                        next_ready.append(child)
            ready = sorted(next_ready)

        if visited != len(names):
            cycle = _find_cycle(self.services)
            cycle_desc = " -> ".join(cycle) if cycle else "cyclic depends_on"
            raise InvalidArgumentError(
                f"dependency cycle detected in stack services: {cycle_desc}",
                code="invalid_argument",
            )

        return tuple(waves)

    def resolve(self, *, stack_name: str | None = None) -> ResolvedStackPlan:
        """Validates dependencies, expands replicas, and interpolates env/hosts per wave."""
        effective_stack = (
            _validate_dns_label("stack.name", stack_name)
            if stack_name is not None
            else self.name
        )
        wave_names = self.topological_waves()

        valid_dns_targets: set[str] = set(self.services.keys())
        seen_instances: set[str] = set()
        for svc_name, spec in self.services.items():
            expanded = (
                [svc_name]
                if spec.replicas == 1
                else [f"{svc_name}-{idx}" for idx in range(1, spec.replicas + 1)]
            )
            for inst in expanded:
                if inst in seen_instances:
                    raise InvalidArgumentError(
                        f"duplicate expanded service instance name {inst!r}",
                        code="invalid_argument",
                    )
                seen_instances.add(inst)
                valid_dns_targets.add(inst)

        resolved_waves: list[tuple[ResolvedServiceSpec, ...]] = []
        for wave in wave_names:
            wave_instances: list[ResolvedServiceSpec] = []
            for svc_name in wave:
                spec = self.services[svc_name]
                instance_names = (
                    [svc_name]
                    if spec.replicas == 1
                    else [f"{svc_name}-{idx}" for idx in range(1, spec.replicas + 1)]
                )

                merged_hosts_raw = dict(self.hosts)
                merged_hosts_raw.update(spec.hosts)
                merged_hosts = _validate_extra_hosts(
                    merged_hosts_raw,
                    f"services.{svc_name}.hosts",
                )

                merged_env_raw = dict(self.env)
                merged_env_raw.update(spec.env)
                interpolated_env = {
                    k: _interpolate_template_string(
                        v,
                        stack_name=effective_stack,
                        valid_dns_targets=valid_dns_targets,
                        context=f"services.{svc_name}.env.{k}",
                    )
                    for k, v in sorted(merged_env_raw.items())
                }

                effective_image = spec.image or self.image or DEFAULT_STACK_IMAGE
                effective_vcpus = spec.vcpus if spec.vcpus is not None else self.vcpus
                effective_memory = (
                    spec.memory_mib if spec.memory_mib is not None else self.memory_mib
                )
                interpolated_command = (
                    _interpolate_template_string(
                        spec.command,
                        stack_name=effective_stack,
                        valid_dns_targets=valid_dns_targets,
                        context=f"services.{svc_name}.command",
                    )
                    if spec.command is not None
                    else None
                )

                for inst_name in instance_names:
                    wave_instances.append(
                        ResolvedServiceSpec(
                            name=inst_name,
                            template_service=svc_name,
                            dns_host=f"{inst_name}.{effective_stack}.internal",
                            image=effective_image,
                            vcpus=effective_vcpus,
                            memory_mib=effective_memory,
                            snapshot=spec.snapshot,
                            hosts=dict(merged_hosts),
                            env=dict(interpolated_env),
                            command=interpolated_command,
                        )
                    )
            resolved_waves.append(tuple(wave_instances))

        return ResolvedStackPlan(
            stack_name=effective_stack,
            waves=tuple(resolved_waves),
        )


def _find_cycle(services: Mapping[str, StackServiceSpec]) -> list[str]:
    state: dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=done
    path: list[str] = []

    def dfs(node: str) -> list[str] | None:
        state[node] = 1
        path.append(node)
        for dep in services[node].depends_on:
            if dep not in services:
                continue
            dep_state = state.get(dep, 0)
            if dep_state == 1:
                idx = path.index(dep)
                return path[idx:] + [dep]
            if dep_state == 0:
                found = dfs(dep)
                if found is not None:
                    return found
        path.pop()
        state[node] = 2
        return None

    for name in sorted(services.keys()):
        if state.get(name, 0) == 0:
            found = dfs(name)
            if found is not None:
                return found
    return []


def _interpolate_template_string(
    raw: str,
    *,
    stack_name: str,
    valid_dns_targets: set[str],
    context: str,
) -> str:
    def replace(match: re.Match[str]) -> str:
        token = match.group(1)
        if token == "stack":
            return stack_name
        if token.startswith("dns."):
            target = token[4:]
            if target not in valid_dns_targets:
                raise InvalidArgumentError(
                    f"unknown service {target!r} referenced in {context} (${{{token}}})",
                    code="invalid_argument",
                )
            return f"{target}.{stack_name}.internal"
        return match.group(0)

    return _TEMPLATE_VAR_RE.sub(replace, raw)


def parse_stack_config(toml_text: str) -> StackConfig:
    """Parses and validates a ``clona.toml`` stack template string."""
    try:
        doc = tomllib.loads(toml_text)
    except tomllib.TOMLDecodeError as exc:
        raise InvalidArgumentError(
            f"invalid TOML syntax in stack config: {exc}",
            code="invalid_argument",
        ) from exc

    stack_tbl = doc.get("stack")
    if not isinstance(stack_tbl, Mapping):
        raise InvalidArgumentError(
            "stack config must contain a [stack] table",
            code="invalid_argument",
        )

    raw_name = stack_tbl.get("name")
    if not isinstance(raw_name, str) or not raw_name.strip():
        raise InvalidArgumentError(
            "stack.name must be a non-empty string",
            code="invalid_argument",
        )
    stack_name = _validate_dns_label("stack.name", raw_name)
    stack_image = _parse_optional_str(stack_tbl.get("image"), "stack.image")
    stack_vcpus = _parse_optional_positive_int(stack_tbl.get("vcpus"), "stack.vcpus", min_value=1)
    stack_memory = _parse_optional_positive_int(
        stack_tbl.get("memory_mib"),
        "stack.memory_mib",
        min_value=128,
    )
    stack_hosts = _validate_extra_hosts(
        _parse_str_map(stack_tbl.get("hosts"), "stack.hosts"),
        "stack.hosts",
    )
    stack_env = _parse_str_map(stack_tbl.get("env"), "stack.env")

    services_tbl = doc.get("services")
    if not isinstance(services_tbl, Mapping) or not services_tbl:
        raise InvalidArgumentError(
            "stack config must define at least one [services.<name>] table",
            code="invalid_argument",
        )

    services: dict[str, StackServiceSpec] = {}
    for raw_svc_name, raw_svc_cfg in services_tbl.items():
        if not isinstance(raw_svc_name, str):
            raise InvalidArgumentError(
                "service name must be a string",
                code="invalid_argument",
            )
        svc_name = _validate_dns_label(f"services.{raw_svc_name}", raw_svc_name)
        if not isinstance(raw_svc_cfg, Mapping):
            raise InvalidArgumentError(
                f"services.{svc_name} must be a TOML table",
                code="invalid_argument",
            )

        replicas = (
            _parse_optional_positive_int(
                raw_svc_cfg.get("replicas"),
                f"services.{svc_name}.replicas",
                min_value=1,
                max_value=MAX_REPLICAS,
            )
            or 1
        )
        raw_deps = raw_svc_cfg.get("depends_on", [])
        if not isinstance(raw_deps, list) or not all(
            isinstance(item, str) and item.strip() for item in raw_deps
        ):
            raise InvalidArgumentError(
                f"services.{svc_name}.depends_on must be a list of service names",
                code="invalid_argument",
            )
        deps = tuple(item.strip() for item in raw_deps)

        svc_hosts = _validate_extra_hosts(
            _parse_str_map(raw_svc_cfg.get("hosts"), f"services.{svc_name}.hosts"),
            f"services.{svc_name}.hosts",
        )
        svc_env = _parse_str_map(raw_svc_cfg.get("env"), f"services.{svc_name}.env")

        services[svc_name] = StackServiceSpec(
            name=svc_name,
            image=_parse_optional_str(raw_svc_cfg.get("image"), f"services.{svc_name}.image"),
            vcpus=_parse_optional_positive_int(
                raw_svc_cfg.get("vcpus"),
                f"services.{svc_name}.vcpus",
                min_value=1,
            ),
            memory_mib=_parse_optional_positive_int(
                raw_svc_cfg.get("memory_mib"),
                f"services.{svc_name}.memory_mib",
                min_value=128,
            ),
            snapshot=_parse_optional_str(
                raw_svc_cfg.get("snapshot"),
                f"services.{svc_name}.snapshot",
            ),
            replicas=replicas,
            depends_on=deps,
            hosts=svc_hosts,
            env=svc_env,
            command=_parse_optional_str(
                raw_svc_cfg.get("command"),
                f"services.{svc_name}.command",
            ),
        )

    cfg = StackConfig(
        name=stack_name,
        image=stack_image,
        vcpus=stack_vcpus,
        memory_mib=stack_memory,
        hosts=stack_hosts,
        env=stack_env,
        services=services,
    )
    # Eagerly validate dependency graph and interpolation rules on parse.
    cfg.resolve()
    return cfg


def load_stack_config(path: str | Path = "clona.toml") -> StackConfig:
    """Loads and validates a declarative stack template from ``path``."""
    cfg_path = Path(path)
    if not cfg_path.is_file():
        raise InvalidArgumentError(
            f"stack config file not found: {cfg_path}",
            code="invalid_argument",
        )
    return parse_stack_config(cfg_path.read_text(encoding="utf-8"))
