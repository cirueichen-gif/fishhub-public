import json, unittest
from unittest.mock import patch
from providers29 import ProviderRegistry
from model_switch import ModelSwitch

class Receipt(unittest.TestCase):
    def setUp(self):
        self.reg=ProviderRegistry()
        for k in ('primary','backup'):
            self.reg.add(k, base_url='http://127.0.0.1:1/v1', model='alias-'+k)
        self.router=ModelSwitch(self.reg,['primary','backup'],lambda _:True).router()

    def answer(self,model):
        return 200,None,json.dumps(dict(model=model,choices=[dict(message=dict(content='ok'))])),[]

    @patch('providers29._call_chat_endpoint')
    def test_resolved_backup(self,send):
        send.side_effect=[(429,'60','',[]),self.answer('org/model-v3:fast')]
        r=self.router.complete('hi')
        self.assertEqual(r['provider_id'],'backup')
        self.assertEqual(r['configured_model'],'alias-backup')
        self.assertEqual(r['reported_model'],'org/model-v3:fast')
        self.assertEqual(r['model'],'org/model-v3:fast')
        self.assertEqual(self.reg.candidates()[0]['model'],'alias-backup')

    @patch('providers29._call_chat_endpoint')
    def test_unreported(self,send):
        for value in (None,[],True,'','  ','x\ny','x'*257,'bad\x00id'):
            with self.subTest(value=value):
                send.return_value=self.answer(value)
                r=self.router.complete('hi')
                self.assertIsNone(r['reported_model'])
                self.assertEqual(r['model'],'alias-primary')

    @patch('providers29._call_chat_endpoint')
    def test_masked(self,send):
        send.return_value=(*self.answer('example-private-marker')[:3],['private-marker'])
        r=self.router.complete('hi')
        self.assertIsNone(r['reported_model'])
        self.assertNotIn('private-marker',str(self.router.history))
