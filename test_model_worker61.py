from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import patch
from core import Hub
from tasks import Tasks
from providers29 import ProviderRegistry
from worker53 import run_once
from model_worker61 import executor, Uncertain

OK=(200,None,'{"choices":[{"message":{"content":"ok"}}]}',[])

class Queue(TestCase):
    def setUp(self):
        self.h=Hub(":memory:",{"w":lambda _: True})
        self.addCleanup(self.h.db.close)
        Tasks(self.h).add("j","job",[])
        self.reg=ProviderRegistry()
        for k in ("a","b","other"):
            self.reg.add(k,base_url="http://127.0.0.1:8080/v1",model=k)
        self.out=[]
        self.states={"a":True,"b":True}
        self.dest="inbox"
        self.confirm=True

        self.execute=executor(self.reg,Path(mkdtemp())/"ledger",self.states.get,
            lambda job:(["a","b"],"hi",self.dest),self.deliver)

    def deliver(self,job,version,result):
        self.out.append((job,version,result))
        return self.confirm

    @patch("providers29._call_chat_endpoint",side_effect=[(429,"60","",[]),OK,OK])
    def test_failover(self,send):
        self.assertEqual(run_once(self.h,"w",self.execute),("j","done"))
        self.assertTrue(self.execute("j",1))
        self.assertEqual([c.args[0]["id"] for c in send.call_args_list],["a","b"])
        self.assertEqual(len(self.out),1)
        self.assertEqual(self.out[0][2]["provider_id"],"b")
        self.assertTrue(self.out[0][2]["fallback"])
        # A redone job gets a new attempt version and must not reuse attempt 1.
        self.assertTrue(self.execute("j",2))
        self.assertEqual([(o[0],o[1]) for o in self.out],[("j",1),("j",2)])
        self.assertEqual(len(send.call_args_list),3)
        self.dest="different"
        with self.assertRaises(ValueError): self.execute("j",2)

    @patch("providers29._call_chat_endpoint",return_value=OK)
    def test_uncertain(self,send):
        self.confirm=1
        self.assertEqual(run_once(self.h,"w",self.execute,isolate=True),("j","unknown"))
        with self.assertRaises(Uncertain): self.execute("j",1)
        self.assertEqual(len(self.out),1)
        self.assertFalse(self.out[0][2]["fallback"])

    @patch("providers29._call_chat_endpoint",return_value=OK)
    def test_quota(self,send):
        self.states.update(a=False,b=False)
        with self.assertRaises(RuntimeError): self.execute("j",1)
        send.assert_not_called()
        self.states["b"]=None
        self.assertTrue(self.execute("j",2))
        self.assertTrue(self.out[0][2]["fallback"])
        self.assertEqual(send.call_args.args[0]["id"],"b")
