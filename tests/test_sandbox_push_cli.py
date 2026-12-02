import unittest
from types import SimpleNamespace
from scripts.test_sandbox_push import eligible


class SandboxTestRecipients(unittest.TestCase):
    def test_only_saved_station_and_allowed_severity_environment_topic(self):
        settings = SimpleNamespace(topic='id.test.moobby')
        device = dict(disabled_at=None, environment='sandbox', topic=settings.topic,
                      station_ids=['open-krl:BOO'], severities=['light'])
        self.assertTrue(eligible(device, 'open-krl:BOO', settings))
        self.assertFalse(eligible(device, 'open-krl:RK', settings))
        for change in (dict(environment='production'), dict(topic='other.app'),
                       dict(disabled_at='disabled'), dict(severities=['severe'])):
            self.assertFalse(eligible({**device, **change}, 'open-krl:BOO', settings))
