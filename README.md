# Clona Python SDK

Zero-dependency Python 3.11+ SDK for orchestrating isolated Linux sandboxes, multi-service stacks, live snapshots, instant forks, GitHub Actions runner pools, and MCP tools via the Clona API.

Built exclusively on the Python standard library (`urllib.request`, `dataclasses`, `json`, `secrets`, `tomllib`, `typing`) with full PEP 561 type annotations (`py.typed`).

- Website: https://clonahq.com
- Documentation: https://clonahq.com/docs/python-sdk

## Installation

```bash
pip install "git+https://github.com/clonahq/clona-python-sdk"
```

## Quick Start

```python
from clona import ClonaClient, sandbox_ref

client = ClonaClient(endpoint="https://api.clonahq.com", tenant="ten_your_workspace")
assert client.healthz()["status"] == "ok"

# Ephemeral sandbox with guaranteed teardown on exit (even on exception)
with client.sandbox(
    image="ubuntu24",
    stack="checkout-pr-42",
    service="api",
    env={"DB_HOST": sandbox_ref("db")},
) as sbx:
    res = sbx.exec("python3 --version")
    print(res.exit_code, res.stdout)

# Fork an entire warm stack per PR and tear it down automatically on exit
with client.forked_stack("checkout-main", "checkout-pr-42") as stack:
    print(stack.service_host("api"))  # api.checkout-pr-42.internal

# Boot a declarative multi-service stack from clona.toml and destroy it on exit
with client.stack_from_toml("clona.toml", name="preview-42") as stack:
    res = stack.exec("api", "curl -sf http://127.0.0.1:8080/health")
    print(stack.service_host("db"), res.exit_code)
```

## Features

- **Sandboxes**: `create_sandbox`, `get_sandbox`, `list_sandboxes`, `exec_sandbox`, `screenshot`, `resize_sandbox`, `snapshot_sandbox`, `restore_sandbox`, `fork_sandbox`, `destroy_sandbox`, and RAII context manager `client.sandbox(...)`.
- **Whole-Stack Cloning & `clona.toml`**: `load_stack_config`, `parse_stack_config`, `stack_up`, `list_stacks`, `snapshot_stack`, `fork_stack`, `destroy_stack`, `forked_stack`, `stack_from_toml`.
- **Network & Secret Policies**: `create_network_policy`, `list_network_policies`, `delete_network_policy`, `create_secret_binding`, `list_secret_bindings`, `delete_secret_binding`.
- **Snapshots & Images**: `list_snapshots`, `get_snapshot`, `delete_snapshot`, `list_images`, `register_image`.
- **CI Runner Pools**: `list_runner_pools`, `create_runner_pool`, `set_runner_pool_warm_snapshot`, `delete_runner_pool`.
- **MCP JSON-RPC 2.0**: `mcp_request`, `mcp_list_tools`, `mcp_call_tool`.
- **Typed Models & Exceptions**: full dataclasses in `clona.models` and typed errors (`NotFoundError`, `InvalidArgumentError`, `UnauthenticatedError`, `PermissionDeniedError`, `ConflictError`, `QuotaExceededError`, `TimeoutError`, `UnavailableError`, `InternalError`, `TransportError`) in `clona.errors`.

## Development & Tests

```bash
make test
make build
```

Offline unit tests run with an in-process mock HTTP server and require no network access. Live integration tests skip automatically unless `CLONA_TEST_ENDPOINT` is configured.
