# Clona Python SDK

Zero-dependency Python 3.11+ SDK for orchestrating isolated Linux sandboxes, multi-service stacks, live snapshots, forks, and MCP tools via the Clona API.

Built exclusively on the Python standard library (`urllib.request`, `dataclasses`, `json`, `secrets`, `tomllib`, `typing`) with full PEP 561 type annotations (`py.typed`).

- Website: https://clonahq.com
- Documentation: https://clonahq.com/docs/python-sdk

## Installation

```bash
pip install clona
```

## Quick Start

Set your Clona API key, and nothing else:

```bash
export CLONA_API_KEY="sk-..."
```

```python
from clona import ClonaClient, sandbox_ref

client = ClonaClient()
assert client.healthz()["status"] == "ok"

# Ephemeral sandbox, destroyed when the block ends, even on an exception
with client.sandbox(
    image="ubuntu",
    stack="checkout-pr-42",
    service="api",
    env={"DB_HOST": sandbox_ref("db")},
) as sbx:
    res = sbx.exec("python3 --version")
    print(res.exit_code, res.stdout)

    # Start a detached background process and inspect live processes
    bg = sbx.exec("python3 -m http.server 8000", detach=True, log_file="/tmp/http.log")
    procs = sbx.ps(sort="mem", limit=10)
    print(bg.pid, len(procs.processes))

# Fork an entire stack per PR: the fork is destroyed when the block ends
with client.forked_stack("checkout-main", "checkout-pr-42") as stack:
    print(stack.service_host("api"))  # api.checkout-pr-42.internal

# Boot a declarative multi-service stack from clona.toml, destroyed when the block ends
with client.stack_from_toml("clona.toml", name="preview-42") as stack:
    res = stack.exec("api", "curl -sf http://127.0.0.1:8080/health")
    print(stack.service_host("db"), res.exit_code)
```

The sandbox or the stack of a `with` block is destroyed when the block ends, even on an exception. If your process is killed, it keeps running until you destroy it or its own time limit is reached, if it has one. An auto-stop does not destroy a sandbox: it becomes a snapshot that you can resume.

`stack_up` and `stack_from_toml` take fewer keys of `clona.toml` than `clona stack up`: they refuse `labels`, `vpc`, `ssh_keys`, `volumes` and `dns_filter`, and name the key. A service's `snapshot` is an ID (`snp_...`), not a name.

## Usage Notes

Foreground `exec` calls accept `timeout_secs` from 1 to 1800 (default 60). Detached calls accept `detach=True` with an optional absolute `log_file`, and `ps()` accepts `sort` (`"pid"`, `"cpu"`, or `"mem"`) and `limit` from 1 to 512.

In an `exec` result, `stdout_truncated` or `stderr_truncated` is `True` when that stream passed the size limit: the string then holds the beginning of the output, a marker line and a later part. The answer keeps about 4 KB of each stream. Above 256 KiB, the end of the output is not in it. To read all of it, write the output to a file and read it in parts, or copy it out, while the sandbox exists.

A sandbox runs until you stop it or its auto-stop time is reached. If you choose nothing, a default time may apply. For no auto-stop, pass `no_auto_stop=True`, or turn it off later with `extend_sandbox(sandbox_id, no_auto_stop=True)`. A stopped sandbox is a snapshot that you can resume. `create_sandbox`, `restore_sandbox`, `fork_sandbox` and `resume_sandbox` accept `auto_stop_ttl_secs` from 60 to 2592000 or `no_auto_stop=True`. So do `stack_up`, `stack_from_toml`, `fork_stack` and `forked_stack`, for every sandbox of the stack. The time counts from the start of the sandbox. A running command does not extend it. Pass `no_auto_stop=True` for a long job. A resume keeps the saved TTL unless you override it. Forks and restores never take the source sandbox's TTL.

`list_sandboxes` answers the newest sandboxes, 100 without a `limit`. `list_sandboxes(live=True)` reads every page of those that are not terminated.

`restore_sandbox` and `fork_sandbox` accept `labels`. A restored sandbox has only those, since a snapshot carries none. It keeps the network policies, VPC, DNS filter, Security Box settings and disabled output history of its source, and the restore raises `ConflictError` when it cannot. A fork keeps its source's labels and takes yours over them. It keeps its source's network rules too: the policies that its labels select are added and never open a destination that the source could not reach.

A snapshot or a fork that takes longer than the request raises `TimeoutError`. When the error's `details` hold a `snapshot_id`, the snapshot is still being made; without one it had not begun, and you send the request again. While a snapshot is made, another snapshot or fork of the same sandbox raises `ConflictError` with the same `snapshot_id`. `get_snapshot(snapshot_id)` raises `ConflictError` until the snapshot is complete, and `InternalError` when it failed. Then `fork_sandbox(sandbox_id, snapshot_id=...)` starts the fork from it. Keep the client's `timeout_secs` above 30, else the client gives up before the answer that has the `snapshot_id`.

`fork_stack` and `forked_stack` admit every service of a stack, or none; each forked sandbox then starts on its own. They accept `snapshot=` (what `snapshot_stack` returned: the services it holds are restored instead of a new capture, even once the source stack is gone), `max_lifetime_secs` and `labels` for every forked sandbox.

The services of a stack are saved one after the other. Give `snapshot_stack`, `fork_stack` and `forked_stack` a `timeout_secs` when the client's own, 60 seconds by default, is too short for all of them.

A `stack_up` or `stack_from_toml` that fails or is interrupted while it boots (`KeyboardInterrupt` or any other exception) destroys the sandboxes it created, one whose create was not answered included, then raises the exception again. Pass `rollback_on_error=False` to keep them. When the outcome of a create is unknown (no answer, or a server error that does not say that no sandbox was made), the exception has a note (`__notes__`) with the call that lists a sandbox that starts later. It has one too when a sandbox could not be destroyed. A signal that ends Python without an exception, as `SIGTERM` does by default, runs no rollback: turn it into an exception with `signal.signal`.

## Features

- **Sandboxes**: `create_sandbox`, `get_sandbox`, `list_sandboxes`, `exec_sandbox`, `ps`, `screenshot`, `resize_sandbox` (memory only), `stop_sandbox`, `resume_sandbox`, `extend_sandbox`, `snapshot_sandbox`, `restore_sandbox`, `fork_sandbox`, `destroy_sandbox`, and RAII context manager `client.sandbox(...)`.
- **Whole-Stack Cloning & `clona.toml`**: `load_stack_config`, `parse_stack_config`, `stack_up`, `list_stacks`, `snapshot_stack`, `fork_stack`, `destroy_stack`, `forked_stack`, `stack_from_toml`.
- **Network & Secret Policies**: `create_network_policy`, `list_network_policies`, `delete_network_policy`, `create_secret_binding`, `list_secret_bindings`, `delete_secret_binding`. Creating either takes the labels of `selector=`, or `all_sandboxes=True` for every sandbox of the project.
- **Snapshots & Images**: `list_snapshots`, `get_snapshot`, `delete_snapshot`, `list_images`.
- **MCP JSON-RPC 2.0**: `mcp_request`, `mcp_list_tools`, `mcp_call_tool`.
- **Typed Models & Exceptions**: full dataclasses in `clona.models` and typed errors (`NotFoundError`, `InvalidArgumentError`, `UnauthenticatedError`, `PermissionDeniedError`, `ConflictError`, `QuotaExceededError`, `TimeoutError`, `UnavailableError`, `InternalError`, `TransportError`) in `clona.errors`.

## Development & Tests

```bash
make test
make build
```

Offline unit tests run with an in-process mock HTTP server and require no network access. Live integration tests skip unless `CLONA_TEST_API_KEY` is set.
