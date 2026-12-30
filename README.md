# Clona Python SDK

Run commands in isolated Linux sandboxes from Python 3.11 or later. No dependencies, but for `httpx` if you use [asyncio](#asyncio).

## Run a command

[Create an API key](https://clonahq.com/dashboard/api-keys), then:

```bash
pip install clona
export CLONA_API_KEY="sk-..."
```

```python
import clona

print(clona.run("python3 --version").stdout)
```

The command runs in a new sandbox, which is destroyed after it.

## Use a sandbox

```python
import clona

with clona.sandbox() as sbx:
    sbx.write_file("/workspace/app.py", "print('hello')")
    print(sbx.exec("python3 /workspace/app.py", check=True).stdout)
```

The sandbox is destroyed when the block ends, even on an exception.

- **A failed command.** `exec` and `clona.run` return a result with its `exit_code`, `stdout` and `stderr`, and `has_failed`. With `check=True`, they raise `CommandFailedError` when the command fails, with its exit code and the end of its output. A command has 60 seconds: `timeout_secs` takes up to 1800.
- **Files.** `write_file(path, content)` writes a text or bytes, and `read_file(path)` returns bytes. `upload(local, remote)` and `download(remote, local)` copy a file of your machine to the sandbox and back. A file that you send has at most 64 MiB, one that you read 8 MiB. `timeout_secs` on each of the four is how long the whole copy may take: without it, a copy has no limit of its own, and `TimeoutError` is raised when the time is over.
- **What is chosen for you.** The image is `ci-runner`: `clona.sandbox("ubuntu")` takes another. Without a `size`, the API chooses. `sbx.sandbox` shows both, and in `expires_at_secs` when the sandbox is destroyed at the latest.
- **If your program is killed**, nothing destroys its sandbox at once. A sandbox of `clona.sandbox()` is destroyed, and not saved, one day after its creation: pass `max_lifetime_secs` for another limit, up to 30 days, if you keep one for longer. The sandbox of `clona.run()` is destroyed five minutes after the time limit of its command.

`sbx.client` is the client with every call below.

- Website: https://clonahq.com
- Documentation: https://clonahq.com/docs/python-sdk

## Stacks, forks and the full client

`ClonaClient` has every call of the SDK, for stacks of several services, snapshots, forks, network policies and MCP tools. It uses the Python standard library alone and has full type annotations (`py.typed`).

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

# Fork an entire warm stack per PR: the fork is destroyed when the block ends
with client.forked_stack("checkout-main", "checkout-pr-42") as stack:
    print(stack.service_host("api"))  # api.checkout-pr-42.internal

# Boot a declarative multi-service stack from clona.toml, destroyed when the block ends
with client.stack_from_toml("clona.toml", name="preview-42") as stack:
    res = stack.exec("api", "curl -sf http://127.0.0.1:8080/health")
    print(stack.service_host("db"), res.exit_code)
```

The sandbox or the stack of a `with` block is destroyed when the block ends, even on an exception. If your process is killed, one made with `ClonaClient` keeps running until you destroy it or its own time limit is reached, if it has one. An auto-stop does not destroy a sandbox: it becomes a snapshot that you can resume.

`stack_up` and `stack_from_toml` take fewer keys of `clona.toml` than `clona stack up`: they refuse `labels`, `vpc`, `ssh_keys`, `volumes` and `dns_filter`, and name the key. A service's `snapshot` is an ID (`snp_...`), not a name.

## Asyncio

`pip install 'clona[async]'` adds `httpx`, which the asynchronous side needs. `clona.async_run` and `clona.async_sandbox` are `clona.run` and `clona.sandbox` for asyncio:

```python
import asyncio

import clona


async def main() -> None:
    print((await clona.async_run("python3 --version")).stdout)

    async with clona.async_sandbox() as sbx:
        await sbx.write_file("/workspace/app.py", "print('hello')")
        print((await sbx.exec("python3 /workspace/app.py", check=True)).stdout)


asyncio.run(main())
```

`AsyncClonaClient` has the methods of `ClonaClient`, each to be awaited. For many sandboxes at once, share one client and start the tasks in a `TaskGroup` inside its block:

```python
import asyncio

from clona import AsyncClonaClient


async def run_tests(client: AsyncClonaClient, part: int) -> None:
    async with client.sandbox("ubuntu") as sbx:
        res = await sbx.exec(f"echo part {part}")
        print(res.stdout)


async def main() -> None:
    async with AsyncClonaClient() as client, asyncio.TaskGroup() as tasks:
        for part in range(20):
            tasks.create_task(run_tests(client, part))


asyncio.run(main())
```

- **Every task ends before the client is closed.** The `TaskGroup` waits for its tasks, also when one of them fails. `asyncio.gather` does not: the first error closes the client while the other tasks still use it, and their sandboxes stay.
- **A call that is cancelled**, by `asyncio.timeout` for instance, stops waiting, and the API may still do what it asked. The sandbox or the stack of an `async with` is destroyed first, even when it was still being created, so the cancellation ends a little later. When a destroy is refused, the notes (`__notes__`) of the cancellation name what is left: with `asyncio.timeout`, that is the `__cause__` of the `TimeoutError`. A cancelled `create_sandbox` can leave a sandbox, which `list_sandboxes` shows.
- **The end of `asyncio.run`** cancels all the tasks that still run at once. A creation or a destroy under way then can leave a sandbox or a stack.
- **Connections.** At most `max_connections` requests are under way at once, 100 by default, and the others wait: `timeout_secs` counts once a request has a connection, but for a copy of a file, whose limit counts from its start. The copies of a client (`with_api_key`, `with_traceparent`) share its connections, and `aclose` on a copy does nothing. A client belongs to one event loop. No redirect is followed, and no cookie is kept.

## CPU Architecture

`arch` takes `x86_64` (alias `amd64`), the one served. On sandbox creation, omitting `arch` inherits the snapshot architecture, uses the sole registered architecture of a single-arch custom catalog image, or defaults to `x86_64`; on list calls, omitting `arch` returns all architectures. Passing a conflicting `arch` for a snapshot or registered catalog image, or an architecture that no host serves, raises `ConflictError` (HTTP `409`).

```python
from clona import ClonaClient, UnavailableError

client = ClonaClient()

try:
    with client.sandbox("ubuntu", arch="x86_64") as sbx:
        print(sbx.arch)  # "x86_64"
except UnavailableError as err:  # HTTP 503: no host has room for it
    print(err.status_code, err.code)

# Filter sandboxes, snapshots, and images by architecture
sandboxes = client.list_sandboxes(arch="x86_64")
snapshots = client.list_snapshots(arch="x86_64")
images = client.list_images(arch="x86_64")
```

## CPU features

`cpu_features` requires a host whose CPU has every feature named: `avx2`, `avx512`, `aes`, `vaes`, `sha_ni`, `bmi2`, `gfni` or `amx` on `x86_64`, `sve`, `sve2`, `sha3` or `atomics` on `aarch64`. Any other name raises `InvalidArgumentError`. Forks and restores of the sandbox keep them. In `clona.toml`, a service takes the `arch` and the `cpu_features` of `[stack]`, else those of `[sandbox]`, unless it sets its own.

```python
with client.sandbox("ubuntu", cpu_features=["avx512", "amx"]) as sbx:
    print(sbx.cpu_features)
```

When no host has them, `UnavailableError` names those to remove, with `retryable` false.

## Commands and auto-stop

Foreground `exec` calls accept `timeout_secs` from 1 to 1800 (default 60). Detached calls accept `detach=True` with an optional absolute `log_file`, and `ps()` accepts `sort` (`"pid"`, `"cpu"`, or `"mem"`) and `limit` from 1 to 512.

In an `exec` result, `stdout_truncated` or `stderr_truncated` is `True` when that stream passed the size limit: the string then holds the beginning of the output, a marker line and a later part. The answer keeps about 4 KB of each stream. Above 256 KiB, the end of the output is not in it. To read all of it, write the output to a file and read it in parts, or copy it out, while the sandbox exists.

`upload_file(sandbox_id, "build.tar.gz", "/workspace/build.tar.gz")`, or `sbx.upload("build.tar.gz", "/workspace/build.tar.gz")` on the sandbox of a `with client.sandbox(...)`, copies a file of at most 64 MiB into it while it runs, with its permission bits. The second path is that of the file, not of a folder: its missing folders are made, and a file that is there is replaced once the whole copy has arrived. The image needs `base64` and `sha256sum`. `write_file(sandbox_id, path, content)` does the same with a text or bytes, and gives the file the permission bits of `mode`, `0o644` without it.

`read_file(sandbox_id, path)` returns the bytes of a file of at most 8 MiB, and `download_file(sandbox_id, remote_path, local_path)` copies it to your machine with its permission bits. A read takes many short commands, about 470 for 1 MiB. The image also needs `stat`.

`upload_file`, `write_file`, `read_file` and `download_file` take `timeout_secs`, the time for the whole copy. When it is over they raise `TimeoutError`, after 10 seconds at most for the removal of the temporary files, and a note on the error (`__notes__`) names those that may be left. The synchronous client cannot cut short a name resolution, nor an answer that arrives slowly.

A sandbox runs until you stop it or its auto-stop time is reached. If you choose nothing, a default time may apply. For no auto-stop, pass `no_auto_stop=True`, or turn it off later with `extend_sandbox(sandbox_id, no_auto_stop=True)`. A stopped sandbox is a snapshot that you can resume. `create_sandbox`, `restore_sandbox`, `fork_sandbox` and `resume_sandbox` accept `auto_stop_ttl_secs` from 60 to 2592000 or `no_auto_stop=True`. So do `stack_up`, `stack_from_toml`, `fork_stack` and `forked_stack`, for every sandbox of the stack. The time counts from the start of the sandbox. A running command does not extend it. Pass `no_auto_stop=True` for a long job. `create_sandbox`, `restore_sandbox` and `fork_sandbox` also accept `max_lifetime_secs`, from 60 to 2592000: the sandbox is then destroyed that long after its creation, whatever it runs. Without it, the default of the account applies, if it has one. A command sent to a sandbox that ended this way raises `ConflictError` with the code `max_lifetime_exceeded`, which is the SDK's own and none of the API's. A resume keeps the saved TTL unless you override it. Forks and restores never take the source sandbox's TTL.

When a create, a restore or a fork raises, `error.is_sandbox_not_created` is `True` if no sandbox was made, for certain. `False` means that one may run: look for it with `list_sandboxes(live=True)`. `clona.run` and `clona.sandbox` look for theirs and destroy it before they raise.

`list_sandboxes` answers the newest sandboxes, 100 without a `limit`. `list_sandboxes(live=True)` reads every page of those that are not terminated.

`restore_sandbox` and `fork_sandbox` accept `labels`. A restored sandbox has only those, since a snapshot carries none. It keeps the network policies, VPC, DNS filter, Security Box settings and disabled output history of its source, and the restore raises `ConflictError` when it cannot. A fork keeps its source's labels and takes yours over them. It keeps its source's network rules too: the policies that its labels select are added and never open a destination that the source could not reach.

A snapshot or a fork that takes longer than the request raises `TimeoutError`. When the error's `details` hold a `snapshot_id`, the snapshot is still being made; without one it had not begun, and you send the request again. While a snapshot is made, another snapshot or fork of the same sandbox raises `ConflictError` with the same `snapshot_id`. `get_snapshot(snapshot_id)` raises `ConflictError` until the snapshot is complete, and `InternalError` when it failed. Then `fork_sandbox(sandbox_id, snapshot_id=...)` starts the fork from it. Keep the client's `timeout_secs` above 30, else the client gives up before the answer that has the `snapshot_id`.

`fork_stack` and `forked_stack` admit every service of a stack, or none; each forked sandbox then starts on its own. They accept `snapshot=` (what `snapshot_stack` returned: the services it holds are restored instead of a new capture, even once the source stack is gone), `max_lifetime_secs` and `labels` for every forked sandbox.

The services of a stack are saved one after the other. Give `snapshot_stack`, `fork_stack` and `forked_stack` a `timeout_secs` when the client's own, 60 seconds by default, is too short for all of them.

A `stack_up` or `stack_from_toml` that fails or is interrupted while it boots (`KeyboardInterrupt` or any other exception) destroys the sandboxes it created, one whose create was not answered included, then raises the exception again. Pass `rollback_on_error=False` to keep them. When the outcome of a create is unknown (no answer, or a server error that does not say that no sandbox was made), the exception has a note (`__notes__`) with the call that lists a sandbox that starts later. It has one too when a sandbox could not be destroyed. A signal that ends Python without an exception, as `SIGTERM` does by default, runs no rollback: turn it into an exception with `signal.signal`.

## Features

- **Shortcuts**: `clona.run` and `clona.sandbox`, `clona.async_run` and `clona.async_sandbox`.
- **Sandboxes**: `create_sandbox`, `get_sandbox`, `list_sandboxes`, `exec_sandbox`, `write_file`, `read_file`, `upload_file`, `download_file`, `ps`, `screenshot`, `resize_sandbox` (memory only), `stop_sandbox`, `resume_sandbox`, `extend_sandbox`, `snapshot_sandbox`, `restore_sandbox`, `fork_sandbox`, `destroy_sandbox`, and RAII context manager `client.sandbox(...)`.
- **Whole-Stack Cloning & `clona.toml`**: `load_stack_config`, `parse_stack_config`, `stack_up`, `list_stacks`, `snapshot_stack`, `fork_stack`, `destroy_stack`, `forked_stack`, `stack_from_toml`.
- **Network & Secret Policies**: `create_network_policy`, `list_network_policies`, `delete_network_policy`, `create_secret_binding`, `list_secret_bindings`, `delete_secret_binding`. Creating either takes the labels of `selector=`, or `all_sandboxes=True` for every sandbox of the project.
- **Snapshots & Images**: `list_snapshots`, `get_snapshot`, `delete_snapshot`, `list_images`.
- **MCP JSON-RPC 2.0**: `mcp_request`, `mcp_list_tools`, `mcp_call_tool`.
- **Typed Models & Exceptions**: full dataclasses in `clona.models` and typed errors (`CommandFailedError`, `NotFoundError`, `InvalidArgumentError`, `UnauthenticatedError`, `PermissionDeniedError`, `ConflictError`, `QuotaExceededError`, `TimeoutError`, `UnavailableError`, `InternalError`, `TransportError`) in `clona.errors`.

## Development & Tests

```bash
pip install -e '.[dev]'
make test
make build
```

Offline unit tests run with an in-process mock HTTP server and require no network access. Live integration tests skip unless `CLONA_TEST_API_KEY` is set.
