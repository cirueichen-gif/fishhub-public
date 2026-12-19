import unittest
from unittest.mock import Mock
from usage63 import usage_limits

class Dispatch(unittest.TestCase):
    def setUp(self):
        self.s, self.b = Mock(), Mock()
    def call(self, args):
        return usage_limits(args, subscription=self.s, bot=self.b)
    def test_subscription(self):
        for args in ({}, {"scope":"subscription"}):
            self.assertIs(self.call(args), self.s.return_value)
            self.s.assert_called_once_with(scope="subscription")
            self.s.reset_mock()
        self.b.assert_not_called()
    def test_bot(self):
        for extra in ({}, {"thread":"this"}, {"period":"month"}, {"period":"month","thread":"this"}):
            self.assertIs(self.call(dict(scope="bot", **extra)), self.b.return_value)
            self.b.assert_called_once_with(**({"scope":"bot","period":"today"} | extra))
            self.b.reset_mock()
        self.s.assert_not_called()
    def test_reject(self):
        for args in (None, [], {"period":"today"}, {"thread":"this"}, {"scope":None},
                     {"scope":"all"}, *({"scope":"bot", k:v} for k,v in
                       (("bot","peer"), ("workspace","other"), ("thread","visible"), ("thread",None),
                        ("period","week"), ("period",False), ("thread","other")))):
            with self.subTest(args=args), self.assertRaises(ValueError):
                self.call(args)
        self.s.assert_not_called()
        self.b.assert_not_called()
