"""The names of version 0.3.0: each is still imported from the module that gave it."""

from __future__ import annotations

import importlib
import sys
import unittest
from pathlib import Path

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

NAMES_BY_MODULE = {
    "clona": """
        AutoResizePolicy CANONICAL_CPU_ARCHES CanonicalCpuArch ClonaClient ClonaError ConflictError CpuArch
        DEFAULT_ENDPOINT DEFAULT_EXEC_TIMEOUT_SECS ENV_CLONA_API_KEY ENV_CLONA_ENDPOINT ENV_CLONA_SERVICE
        ENV_CLONA_STACK Envelope ExecResult ExtendResult ForkResult Image InternalError
        InvalidArgumentError MAX_AUTO_STOP_TTL_SECS MAX_EXEC_TIMEOUT_SECS MIN_AUTO_STOP_TTL_SECS
        MIN_EXEC_TIMEOUT_SECS ManagedStackHandle McpTool NetworkPolicyRule NotFoundError PermissionDeniedError
        ProcessListResult QuotaExceededError ResizeResult ResolvedServiceSpec ResolvedStackPlan ResumeResult
        RunnerPool Sandbox SandboxEvent SandboxHandle SandboxProcess SecretBindingRule Snapshot StackConfig
        StackDestroyResult StackForkResult StackForkService StackHandle StackService StackServiceInstance
        StackServiceSpec StackSnapshot StackSnapshotEntry StackSummary StackUpResult StopFailure StopResult
        TRACEPARENT_HEADER TimeoutError TransportError UnauthenticatedError UnavailableError WireError
        error_from_wire generate_traceparent load_stack_config normalize_cpu_arch parse_stack_config sandbox_ref
    """,
    "clona.client": """
        AutoResizePolicy ClonaClient ClonaError ClonaTimeoutError ConflictError CpuArch DEFAULT_ENDPOINT
        DEFAULT_EXEC_TIMEOUT_SECS ENV_CLONA_API_KEY ENV_CLONA_ENDPOINT ENV_CLONA_SERVICE ENV_CLONA_STACK
        EXEC_HTTP_TIMEOUT_GRACE_SECS Envelope ExecResult ExtendResult ForkResult Image InternalError
        InvalidArgumentError MAX_AUTO_STOP_TTL_SECS MAX_EXEC_LOG_PATH_BYTES MAX_EXEC_TIMEOUT_SECS
        MAX_EXTEND_HOURS MAX_PROCESS_LIST_LIMIT MIN_AUTO_STOP_TTL_SECS MIN_EXEC_TIMEOUT_SECS ManagedStackHandle
        McpTool NetworkPolicyRule NotFoundError PNG_MAGIC ProcessListResult ResizeResult ResolvedServiceSpec
        ResumeResult RunnerPool Sandbox SandboxEvent SandboxHandle SandboxProcess SecretBindingRule Snapshot
        StackConfig StackDestroyResult StackForkResult StackHandle StackServiceInstance StackSnapshot
        StackSummary StackUpResult StopResult TRACEPARENT_HEADER TransportError UnavailableError
        VALID_PS_SORT_KEYS WireError check_cpu_features error_from_wire generate_traceparent load_stack_config
        normalize_cpu_arch normalize_vm_size parse_bool_field sandbox_ref
    """,
    "clona.errors": """
        ClonaError ConflictError InternalError InvalidArgumentError NotFoundError PermissionDeniedError
        QuotaExceededError TimeoutError TransportError UnauthenticatedError UnavailableError error_from_wire
    """,
    "clona.handles": """
        ExecResult ExtendResult ForkResult ManagedStackHandle NotFoundError ProcessListResult
        ResizeResult ResumeResult Sandbox SandboxHandle Snapshot StackDestroyResult StackForkResult
        StackForkService StackHandle StackSnapshot StopResult
    """,
    "clona.models": """
        AutoResizePolicy CANONICAL_CPU_ARCHES CanonicalCpuArch CpuArch Envelope ExecResult
        ExtendResult ForkResult Image InvalidArgumentError McpTool NetworkPolicyRule ProcessListResult
        ResizeResult ResumeResult RunnerPool Sandbox SandboxEvent SandboxProcess SecretBindingRule Snapshot
        StackDestroyResult StackForkResult StackForkService StackService StackSnapshot StackSnapshotEntry
        StackSummary StopFailure StopResult TransportError VALID_VM_SIZES VM_SIZE_ORDER WireError
        check_cpu_features normalize_cpu_arch normalize_vm_size parse_bool_field
    """,
    "clona.stack_config": """
        CanonicalCpuArch DEFAULT_STACK_IMAGE ExecResult InvalidArgumentError MAX_EXTRA_HOSTS MAX_REPLICAS
        ResolvedServiceSpec ResolvedStackPlan Sandbox StackConfig StackServiceInstance StackServiceSpec
        StackUpResult VM_SIZE_ORDER check_cpu_features load_stack_config normalize_cpu_arch normalize_vm_size
        parse_stack_config
    """,
}


class ImportTest(unittest.TestCase):
    def test_names(self) -> None:
        for module, names in NAMES_BY_MODULE.items():
            with self.subTest(module):
                given = vars(importlib.import_module(module))
                self.assertEqual([name for name in names.split() if name not in given], [])


if __name__ == "__main__":
    unittest.main()
