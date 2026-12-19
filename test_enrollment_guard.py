from test_owner_login130 import OwnerLoginStoreTests as Base, WS, OWNER, PASS
from unittest import TestCase

class Enrollment(TestCase):
    setUp = Base.setUp

    def test_new_registration_requires_fresh_enrollment(self):
        self.owners.set_passphrase(WS, OWNER, PASS)
        self.logins.remove_person(WS, OWNER)
        self.logins.register_person(WS, OWNER, "replacement", is_owner=True)
        self.assertTrue(self.owners.login(WS, OWNER, PASS) is None)
        self.owners.set_passphrase(WS, OWNER, PASS+"2")
        self.assertTrue(self.owners.login(WS, OWNER, PASS+"2") is not None)

    def test_clear_before_issuance(self):
        self.owners.set_passphrase(WS, OWNER, PASS)
        issue = self.logins._issue
        def interleave(*args, **kwargs):
            self.owners.clear_passphrase(WS, OWNER)
            return issue(*args, **kwargs)
        self.logins._issue = interleave
        self.assertTrue(self.owners.login(WS, OWNER, PASS) is None)

del Base
