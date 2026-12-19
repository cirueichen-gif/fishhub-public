from pathlib import Path
from tempfile import mkdtemp
from unittest import TestCase
from unittest.mock import Mock, patch
from providers29 import ProviderRegistry
from quota62 import subscription_executor

NOW = 1800000000
def row(account, *values):
    return dict(account=account, engine="engine", status="ok", checkedAt="2027-01-15T08:00:00Z",
                windows=[dict(name=str(i), usedPercent=x, resetsAt="2027-01-16T08:00:00Z")
                         for i,x in enumerate(values)])


class Quotas(TestCase):
    def setUp(self):
        self.rows=[row("one",10,100),row("two",30)]
        self.read=Mock(return_value={"accounts":self.rows})
        self.out=[]
        reg=ProviderRegistry()
        for k in ("a","b","outside"):
            reg.add(k,base_url="http://127.0.0.1:1/v1",model=k)
        self.runjob=subscription_executor(reg,Path(mkdtemp())/"steps",self.read,
            {"a":("engine","one"),"b":("engine","two")},
            lambda j:(["a","b"],"hi","dest"),lambda j,v,r:self.out.append(r) is None,clock=lambda:NOW)
        fake=patch("providers29._call_chat_endpoint",return_value=(
            200,None,'{"choices":[{"message":{"content":"ok"}}]}',[]))
        self.send=fake.start()
        self.addCleanup(fake.stop)

    def selected(self,j,expected):
        self.assertTrue(self.runjob(j,1))
        self.assertEqual(self.out[-1]["provider_id"],expected)

    def test_refresh_and_replay(self):
        self.selected("first","b")
        self.read.assert_called_once_with(scope="subscription")
        self.rows[0]=row("one",0)
        self.assertTrue(self.runjob("first",1))
        self.assertEqual((len(self.out),self.read.call_count),(1,1))
        self.selected("second","a")
        self.assertEqual(self.read.call_count,2)

    def test_exhaustion(self):
        self.rows[1]=row("two",100)
        with self.assertRaises(RuntimeError): self.runjob("j",1)
        self.send.assert_not_called()
        self.rows[0]=row("one",None)
        self.selected("j","a")

    def test_unknown(self):
        cases=[row("one"),row("one",False),row("one",0,101),row("one",float("nan")),
               dict(row("one",0),status="unsupported"),dict(row("one",0),engine="else"),
               dict(row("one",0),checkedAt="2027-01-15T07:54:59Z"),
               dict(row("one",0),checkedAt="2027-01-15T08:01:00Z"),
               dict(row("one",0),checkedAt="2027-01-15T08:00:00")]
        for i,r in enumerate(cases):
            self.rows[0]=r
            self.selected(str(i),"b")
        self.rows[:]=[row("one",0),row("one",100),row("two",1)]
        self.selected("ambiguous","b")

    def test_reset_boundary(self):
        self.rows[0]["windows"][1]["resetsAt"]="2027-01-15T08:00:00Z"
        self.rows[1]=row("two",100)
        self.selected("j","a")

    def test_timeout_once(self):
        self.read.side_effect=TimeoutError
        self.selected("j","a")
        self.assertEqual(self.read.call_count,1)
