"""The boot of a stack: its services start wave after wave, and the boot that fails is rolled back."""

from __future__ import annotations

import contextlib
import secrets
import time
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path

from clona._steps.step import AnyClient, Call, Finish, Steps, StopSignal, Together
from clona._steps.wait_running import wait_running
from clona.errors import (
    ClonaError,
    InvalidArgumentError,
    NotFoundError,
)
from clona.models import ExecResult, Sandbox
from clona.stack_config import (
    ResolvedServiceSpec,
    ResolvedStackPlan,
    StackConfig,
    StackServiceInstance,
    StackUpResult,
    load_stack_config,
)

BOOT_ID_LABEL = "clona.boot.id"
_CONCURRENCY = 8


@dataclass(eq=False, slots=True)
class StackBoot:
    """One boot of ``plan``. Its sandboxes carry a label of its own, which finds one whose create has no known outcome.

    ``stop`` tells the services that start that the boot is over.
    """

    client: AnyClient
    plan: ResolvedStackPlan
    stop: StopSignal
    timeout_secs: float
    poll_interval_secs: float
    rollback_on_error: bool
    auto_stop_ttl_secs: int | None
    no_auto_stop: bool
    _labels: dict[str, str] = field(init=False)
    _deadline: float = field(init=False)
    _created: list[str] = field(init=False, default_factory=list)
    # The services whose create was sent, and may have made a sandbox that `_created` lacks.
    _in_flight: set[str] = field(init=False, default_factory=set)
    _is_rolling_back: bool = field(init=False, default=False)

    def __post_init__(self) -> None:
        self._labels = {BOOT_ID_LABEL: secrets.token_hex(16)}
        self._deadline = time.monotonic() + float(self.timeout_secs)

    @classmethod
    def from_config(
        cls,
        client: AnyClient,
        config: str | Path | StackConfig,
        stop: StopSignal,
        *,
        name: str | None,
        timeout_secs: float,
        poll_interval_secs: float,
        rollback_on_error: bool,
        auto_stop_ttl_secs: int | None,
        no_auto_stop: bool,
    ) -> StackBoot:
        """The boot, as the stack ``name``, of ``config`` or of the file at that path."""
        if timeout_secs <= 0:
            raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")
        if poll_interval_secs <= 0:
            raise InvalidArgumentError("poll_interval_secs must be positive", code="invalid_argument")
        if not isinstance(config, StackConfig):
            config = load_stack_config(config)
        return cls(
            client=client,
            plan=config.resolve(stack_name=name),
            stop=stop,
            timeout_secs=timeout_secs,
            poll_interval_secs=poll_interval_secs,
            rollback_on_error=rollback_on_error,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )

    def steps(self) -> Steps[StackUpResult]:
        booted: list[StackServiceInstance] = []
        try:
            for wave in self.plan.waves:
                services = [self._boot_service(spec) for spec in wave]
                booted.extend((yield Together(services, _CONCURRENCY, self._stop_services)))
        except BaseException as error:
            yield Finish(self._roll_back(error), error)
            raise

        return StackUpResult(stack=self.plan.stack_name, services=tuple(booted))

    def _boot_service(self, spec: ResolvedServiceSpec) -> Steps[StackServiceInstance]:
        self._check_stop(spec)
        sandbox = yield from self._create(spec)
        sandbox = yield from wait_running(
            self.client,
            sandbox.sandbox_id,
            subject=f"service {spec.name!r} ({sandbox.sandbox_id})",
            error_code="internal",
            deadline=self._deadline,
            poll_secs=self.poll_interval_secs,
            known=sandbox,
            stop=self.stop,
        )
        startup_exec = yield from self._run_startup_command(spec, sandbox)
        return StackServiceInstance(
            service=spec.name,
            sandbox=sandbox,
            dns_host=spec.dns_host,
            startup_exec=startup_exec,
        )

    def _create(self, spec: ResolvedServiceSpec) -> Steps[Sandbox]:
        self._in_flight.add(spec.name)
        try:
            sandbox = yield Call(
                partial(
                    self.client.create_sandbox,
                    spec.image,
                    arch=spec.arch,
                    cpu_features=spec.cpu_features,
                    size=spec.size,
                    labels=dict(self._labels),
                    name=spec.name,
                    from_snapshot=spec.snapshot,
                    stack=self.plan.stack_name,
                    service=spec.name,
                    env=spec.env,
                    extra_hosts=spec.hosts,
                    auto_stop_ttl_secs=self.auto_stop_ttl_secs,
                    no_auto_stop=self.no_auto_stop,
                )
            )
        except ClonaError as error:
            if error.is_sandbox_not_created:
                self._in_flight.discard(spec.name)
            raise
        self._created.append(sandbox.sandbox_id)
        self._in_flight.discard(spec.name)
        if self._is_rolling_back:
            # Answered after a second interrupt: the last rollback may have read `_created` already.
            with contextlib.suppress(Exception):
                yield Call(partial(self.client.destroy_sandbox, sandbox.sandbox_id))
        return sandbox

    def _run_startup_command(self, spec: ResolvedServiceSpec, sandbox: Sandbox) -> Steps[ExecResult | None]:
        if spec.command is None:
            return None
        self._check_stop(spec)
        result: ExecResult = yield Call(partial(self.client.exec_sandbox, sandbox.sandbox_id, spec.command))
        if result.has_failed:
            raise ClonaError(
                f"startup command for service {spec.name!r} failed (exit_code={result.exit_code}): {result.stderr}",
                code="startup_failed",
            )
        return result

    def _check_stop(self, spec: ResolvedServiceSpec) -> None:
        if self.stop.is_set():
            raise ClonaError(f"the boot of service {spec.name!r} was stopped", code="internal")

    def _stop_services(self) -> Steps[None]:
        """Stops the services that start, and with the rollback destroys their sandboxes, which ends a startup command."""
        self.stop.set()
        if self.rollback_on_error:
            yield from self._destroy_created()

    def _roll_back(self, error: BaseException) -> Steps[None]:
        """Destroys the sandboxes of a boot that ``error`` ended, and notes on it the call that lists those left."""
        find_call = f"`list_sandboxes(live=True, labels={self._labels})`"
        has_unknown_create = bool(self._in_flight)
        if has_unknown_create:
            # Before the rollback, which an interrupt can end.
            error.add_note(
                f"The outcome of a create is unknown: {find_call} finds the sandboxes of this call that "
                "still run or start later."
            )
        if not self.rollback_on_error:
            return

        self._is_rolling_back = True
        try:
            yield from self._destroy_created()
            if has_unknown_create:
                yield from self._destroy_unknown()
        finally:
            if self._created and not has_unknown_create:
                error.add_note(f"The rollback did not destroy every sandbox: {find_call} finds those that still run.")

    def _destroy_created(self) -> Steps[None]:
        for sandbox_id in self._created[::-1]:
            try:
                yield Call(partial(self.client.destroy_sandbox, sandbox_id))
            except NotFoundError:
                pass
            except Exception:
                continue
            # Only now: a destroy that failed or was interrupted is left to the next rollback.
            self._created.remove(sandbox_id)

    def _destroy_unknown(self) -> Steps[None]:
        """Destroys the sandboxes that carry the label of this boot, whatever their create was answered."""
        with contextlib.suppress(Exception):
            found = yield Call(partial(self.client.list_sandboxes, live=True, labels=dict(self._labels)))
            for sandbox in found:
                if sandbox.sandbox_id not in self._created:
                    self._created.append(sandbox.sandbox_id)
        yield from self._destroy_created()
