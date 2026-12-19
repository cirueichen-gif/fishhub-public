"""Optional execute callback for worker53/service59 in a dedicated model queue."""
from attempt90 import attempt_key
from model_switch import ModelSwitch
from steps51 import Uncertain

def executor(registry, ledger, quota, resolve, deliver):
    """Trusted resolver returns (allowed order, prompt, stable destination + inputs).
    Provide a separate persistent ledger for each workspace. Only True confirms delivery.
    """
    def execute(job, version):
        order, prompt, inputs = resolve(job)
        policy = ModelSwitch(registry, order, quota)
        def apply(result):
            receipt = dict(result, fallback=result["provider_id"] != policy.order[0])
            if deliver(job, version, receipt) is not True:
                raise Uncertain("delivery not confirmed")
        status = policy.router().complete_once(
            prompt, ledger=ledger, task=attempt_key(job, version),
            step="model-delivery-v1", inputs=inputs, apply=apply)
        return status in ("completed", "skipped")
    return execute
