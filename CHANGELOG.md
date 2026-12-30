# Changelog

## 0.4.0

### Added

- `clona.run(command)` runs one command in a new sandbox, and `clona.sandbox()` gives a sandbox for a `with` block. Both need only an API key: the
  image is `ci-runner` and the API chooses the size. A sandbox of `clona.sandbox()` is destroyed after a day at most, unless you give another time.
- `AsyncClonaClient` has the methods of `ClonaClient` for asyncio, and `clona.async_run` and `clona.async_sandbox` are the two shortcuts. They need
  `httpx`: `pip install 'clona[async]'`. The rest of the package still has no dependency.
- `check=True` on `exec` and `exec_sandbox` raises `CommandFailedError` when the command fails, with its exit code and the end of its output.
  `has_failed` on the result of a command says the same without an error.
- `write_file` and `read_file` take a text or bytes to a file of a running sandbox and back. `upload_file` and `download_file`, `upload` and
  `download` on the sandbox of a `with` block, copy a file of your machine, with its permission bits. A file sent has at most 64 MiB, one read 8 MiB.
  `timeout_secs` on each of them is how long the whole copy may take. `TimeoutError` is raised when the time is over.
- `ClonaError.is_sandbox_not_created` says whether a create, a restore or a fork that failed made no sandbox, for certain.
- `Sandbox.expires_at_secs` is the time at which a sandbox with a maximum lifetime is destroyed.
- `client.key_source` names the place where the API key was found, and `client` on the sandbox of a `with` block is its client.
- `create_sandbox`, `sandbox`, `restore_sandbox` and `fork_sandbox` take `max_lifetime_secs`, after which the sandbox is destroyed, and `restore_sandbox` takes a `name`.
- `ClonaError.is_transient` says whether the same request may pass later: a `retryable` error, a 429, or a 5xx other than 501.
- A connection that waits for an answer sends a TCP keepalive every 15 s, so that a NAT or a firewall does not close it during a long command.

### Changed

- `fork_stack` and `forked_stack` refuse a `max_lifetime_secs` outside 60 to 2592000 before they send it.
- A command that fails because its sandbox reached its maximum lifetime raises `ConflictError` with the code `max_lifetime_exceeded`,
  which is the SDK's own.
- The client refuses an API key that holds a blank or a line break.
- When the end of a `with` block cannot destroy its sandbox or its stack, the error that it raises has a note (`__notes__`) that names it.
- The boot of a stack reads the state of a service again after an error that may pass, until its own time limit, and ends at once for a service
  that is suspended.

## 0.3.0

The first version on PyPI: `pip install clona`.

### Breaking change

- `parse_stack_config`, `load_stack_config` and `stack_from_toml` refuse a `snapshot` that is not an ID (`snp_...`).

### Added

- `list_runner_pools` gives `jobs_waiting`, how many GitHub jobs wait for a runner of the pool, and `waiting_reason`, why the oldest one waits.
- `clear_runner_pool_warm_snapshot` takes the warm snapshot off a runner pool.

## 0.2.0

**Two changes can stop code that runs today:**

1. A `clona.toml` with a key that the SDK does not support is refused, with an error that names the key: `labels`, `vpc`,
   `ssh_keys`, `volumes`, `dns_filter`, `auto_resize_max`, or a misspelt one. 0.1.0 ignored the key and booted the stack
   without it. Remove the key, or use `clona stack up`, which reads the first five.
2. `create_network_policy` and `create_secret_binding` without a selector are refused. Write `selector=` for some sandboxes, or
   `all_sandboxes=True` for every sandbox of the project.

Apart from this release, the API itself refuses two things, whatever version of the SDK is installed:

- A sandbox creation with an enabled `auto_resize`. Auto-resize is not available, choose the size you need with `size`.
- Another number of vCPUs in a resize or a restore. Choose a size with as many vCPUs.

### Breaking changes

- **`size` in a `clona.toml` now takes effect and can cost more.** 0.1.0 ignored it and started every service at the default
  size. Check the sizes in your file before you upgrade.
- **`tenant` and `token` are gone: the API key is all the client needs.** Set `CLONA_API_KEY` and write `ClonaClient()`, or pass
  the key: `ClonaClient(api_key="...")`. `endpoint=` still works. In place of `with_tenant` and `with_token`, use `with_api_key`.
  The properties `tenant` and `token`, the constant `TENANT_HEADER` and the field `tenant_id` of what the client returns are
  gone too.
- The first positional argument of `ClonaClient` was the endpoint and is now the API key. Write `endpoint="https://..."` by name.
- The arguments `vcpus` and `memory_mib` are gone from every method and from `clona.toml`. Choose a `size`.
- A `stack_up` that fails destroys only the sandboxes it created, no longer the whole stack.
- A `clona.toml` with a key that the SDK does not support is refused: see 1 above.
- `create_network_policy` and `create_secret_binding` ask for a `selector` or `all_sandboxes=True`: see 2 above.
- `exec_sandbox` takes a `timeout_secs` between 1 and 1800, and waits for the answer that long.
- `ClonaClient` refuses an `endpoint` that is not an http or https URL, or that holds a user, a query or a fragment.
- `create_sandbox` with an enabled `auto_resize` raises `InvalidArgumentError`.
- The number of vCPUs cannot change in `resize_sandbox`, in `restore_sandbox` and in `create_sandbox` with `from_snapshot`: a size
  with another number raises `ConflictError`.

### Added

- Sizes with more memory or more CPU (`-hm` and `-hc`), and `size` in `restore_sandbox`.
- `stop_sandbox`, `resume_sandbox` and `extend_sandbox`, and automatic stop with `auto_stop_ttl_secs` and `no_auto_stop`.
- `exec` in the background with `detach` and `log_file`, and `ps` to list the processes of a sandbox.
- `labels` in `restore_sandbox` and `fork_sandbox`.
- `snapshot`, `max_lifetime_secs` and `labels` in `fork_stack` and `forked_stack`.
- `auto_stop_ttl_secs` or `no_auto_stop` in `stack_up`, `stack_from_toml`, `fork_stack` and `forked_stack`.
- `timeout_secs` in `snapshot_stack`, `fork_stack` and `forked_stack`: how long to wait for the answer.
- `cpu_features` in `create_sandbox`, `sandbox` and the services of `clona.toml`, to require a host whose CPU has them, such as
  `["avx512"]`. `Sandbox` returns them.
- `timed_out` in `ExecResult`: whether the command ended because its timeout passed.
- `stdout_truncated` and `stderr_truncated` in `ExecResult`: whether that stream passed the size limit and part of it was dropped.
  The string then holds the beginning of the output, a marker line and a later part.
- `ClonaError.details`: the `details` object of the API's error, empty without one.
- `snapshot_id` in `fork_sandbox` and in a sandbox handle's `fork`, to go on from a snapshot that took longer than the request.
- `list_sandboxes(live=True)`.
- `last_stop_failure` in `get_sandbox`: a stop that could not save its sandbox, which keeps running.

### Changed

- A snapshot or a fork that takes longer than the request raises `TimeoutError`. Its `details` hold the `snapshot_id` of the
  snapshot still being made. `get_snapshot` says that a snapshot is still being made, or why it failed.
- A sandbox restored by `restore_sandbox` keeps the network policies, VPC, DNS filter, Security Box settings and disabled output
  history of its source. The call raises `ConflictError` when it cannot.
- A fork made with `labels` keeps the network rules of its source. The policies that its labels select are added to them.
- The services of `clona.toml` take the `arch` of `[sandbox]` when `[stack]` sets none.
- An interrupted `stack_up` destroys the sandboxes it created. A second interrupt still destroys the sandbox of a create in
  flight.
- The exception of a `stack_up` has a note with the call that lists what may still run or start later, when the outcome of a
  create is unknown or a sandbox could not be destroyed.
- A call left without its answer, on a timeout for example, names in the `TransportError` the sandbox that may still exist. A
  create, a restore or a fork says that one may exist, and `destroy_stack` that sandboxes of the stack may.

## 0.1.0

- Initial public release of the zero-dependency Python 3.11+ `clona` SDK.
- Full sandbox lifecycle (`create`, `exec`, `screenshot`, `resize`, `snapshot`, `restore`, `fork`, `destroy`), multi-service `clona.toml` stacks, network/secret policies, runner pools, and MCP JSON-RPC 2.0 support.
