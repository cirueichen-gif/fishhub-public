"""Offline-testable secure host startup entry (Step 136).

Call prepare_host136() to validate model connection policy and preflight
configured providers without starting timers or sockets, or start_host136() to
also start the headless host. Defaults to loopback only. Remote providers need
an explicit exact HTTPS allowlist supplied by the trusted host.
"""
from host_assembly135 import assemble_thread_host135
from model_security136 import (
    ModelConnectionPolicy136,
    ModelEndpointDenied136,
    reconcile_router_policy136,
)


def _resolve_policy136(*, allow_remote, allowed_remote_destinations, router, registry):
    if router is not None and registry is not None:
        raise ValueError("provide registry or router, not both")
    host_policy = ModelConnectionPolicy136(
        allow_remote=allow_remote,
        allowed_remote_destinations=allowed_remote_destinations)
    host_policy.validate_configuration()
    if router is None:
        if registry is None:
            raise ValueError("registry or router required")
        host_policy.validate_registry(registry)
        return host_policy
    policy = reconcile_router_policy136(router, host_policy)
    return policy


def validate_model_security136(*, allow_remote=False,
                               allowed_remote_destinations=None,
                               router=None, registry=None):
    """Preflight only: no database, host, socket or credential resolution."""
    policy = _resolve_policy136(
        allow_remote=allow_remote,
        allowed_remote_destinations=allowed_remote_destinations,
        router=router, registry=registry)
    return policy.summary()


def prepare_host136(*, allow_remote=False, allowed_remote_destinations=None,
                    router=None, registry=None, **assembly_kwargs):
    """Validate security policy then build the headless host without starting it."""
    policy = _resolve_policy136(
        allow_remote=allow_remote,
        allowed_remote_destinations=allowed_remote_destinations,
        router=router, registry=registry)
    if router is not None:
        runtime = assemble_thread_host135(
            router=router,
            allow_remote=policy.allow_remote,
            allowed_remote_destinations=list(policy.allowed_destinations),
            **assembly_kwargs)
    else:
        runtime = assemble_thread_host135(
            registry=registry,
            allow_remote=policy.allow_remote,
            allowed_remote_destinations=list(policy.allowed_destinations),
            **assembly_kwargs)
    runtime.connection_policy = policy
    runtime.security_summary = policy.summary()
    return runtime


def start_host136(*, allow_remote=False, allowed_remote_destinations=None,
                  router=None, registry=None, **assembly_kwargs):
    """Validate, build, recover usage and start the headless host."""
    runtime = prepare_host136(
        allow_remote=allow_remote,
        allowed_remote_destinations=allowed_remote_destinations,
        router=router, registry=registry, **assembly_kwargs)
    runtime.start()
    return runtime
