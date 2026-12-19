import unittest
from pathlib import Path
from tempfile import mkdtemp
from unittest.mock import patch
from model_switch import ModelSwitch
from providers29 import ProviderRegistry
from steps51 import Uncertain


class Switching(unittest.TestCase):
    def setUp(self):
        self.reg = ProviderRegistry()
        for k in ("outside", "sol", "neon", "primary"):
            self.reg.add(k, base_url="http://127.0.0.1:8080/v1", model=k)
        self.states = dict(primary=True, neon=True, sol=None)
        self.order = ["primary", "neon", "sol"]
        self.policy = ModelSwitch(self.reg, self.order, self.states.get)

    def ids(self, now=10):
        return [p["id"] for p in self.policy.candidates(now)]

    def test_policy(self):
        self.order.reverse()
        self.assertEqual(self.ids(), ["primary","neon","sol"])
        self.states.update(primary=None)
        self.assertEqual(self.ids(), ["neon","primary","sol"])
        self.states.update(primary=False)
        self.assertEqual(self.ids(), ["neon","sol"])
        self.reg.set_enabled("neon", False)
        self.assertEqual(self.ids(), ["sol"])
        self.policy.mark_cooldown("sol", 5, now=10)
        self.assertEqual(self.ids(), [])
        self.assertEqual(self.ids(16), ["sol"])

    def test_inputs(self):
        for order in ([], "sol", [0], [" "], ["sol","sol"]):
            with self.assertRaises(ValueError):
                ModelSwitch(self.reg, order, self.states.get)
        with self.assertRaises(ValueError):
            ModelSwitch(self.reg, self.order, None)
        self.states["primary"] = 0
        with self.assertRaises(ValueError):
            self.ids()

    def test_unknown(self):
        def quota(key):
            if key == "primary":
                raise TimeoutError
            return key == "neon"
        self.policy.quota = quota
        self.assertEqual(self.ids(), ["neon","primary"])

    @patch("providers29._call_chat_endpoint")
    def test_resume(self, send):
        root = Path(mkdtemp())
        writes = []
        def run(db="a", apply=writes.append):
            return self.policy.router().complete_once("hello", ledger=root/db,
                task="job", step="one", inputs={}, apply=apply)
        self.states.update(primary=False, neon=False, sol=False)
        with self.assertRaises(RuntimeError):
            run()
        send.assert_not_called()
        self.states.update(primary=True, neon=True)
        ok = (200,None,'{"choices":[{"message":{"content":"ok"}}]}',[])
        send.side_effect = [(429,"60","",[]),ok,ok,ok]
        self.assertEqual(run(), "completed")
        self.assertEqual(run(), "skipped")
        self.assertEqual(run("b"), "completed")
        def crash(result):
            raise TimeoutError
        with self.assertRaises(TimeoutError):
            run("c",crash)
        with self.assertRaises(Uncertain):
            run("c")
        self.assertEqual([c.args[0]["id"] for c in send.call_args_list],
                         ["primary","neon","neon","neon"])
        self.assertEqual(len(writes),2)
