"""Attempt identity for #40 FishHub model deliveries (Step 90).

Every claimed job carries its attempt version (jobs.version). Delivery ledgers,
receipt intents, inbox messages and usage events are scoped to (job, version)
so a redone job can never reuse an earlier attempt's step, receipt, message or
accounting row. Version 1 keeps the legacy plain job key for stores written
before this step.
"""
from collab68 import contains_secret


def _identity(value):
    if (type(value) is not str or not value.strip() or len(value) > 256
            or "\0" in value or contains_secret(value)):
        raise ValueError("invalid host identity")
    value.encode("utf-8")
    return value


def attempt_key(job, version=1):
    job = _identity(job)
    if type(version) is not int or version < 1:
        raise ValueError("invalid attempt version")
    if "@v" in job:
        raise ValueError("reserved job identity")
    return job if version == 1 else f"{job}@v{version}"


def attempt_version(job, stored):
    """Return the attempt version of stored key for job, or None."""
    job = _identity(job)
    stored = _identity(stored)
    if stored == job:
        return 1
    prefix = job + "@v"
    if stored.startswith(prefix):
        suffix = stored[len(prefix):]
        if suffix.isdigit() and suffix == str(int(suffix)) and int(suffix) >= 2:
            return int(suffix)
    return None
