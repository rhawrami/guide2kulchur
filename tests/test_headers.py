import os
import unittest
from unittest.mock import patch

from guide2kulchur.pipeline.http import Client
from guide2kulchur.privateer.recruits import DEFAULT_USER_AGENT, _rand_headers, default_headers


class FixedHeaderTests(unittest.TestCase):
    def test_profile_is_identical_every_call_and_never_rotates(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('G2K_USER_AGENT', None)
            profiles = [default_headers() for _ in range(50)] + [_rand_headers(['other agent']) for _ in range(50)]
        self.assertTrue(all(profile == profiles[0] for profile in profiles))
        self.assertEqual(profiles[0]['User-Agent'], DEFAULT_USER_AGENT)
        self.assertNotIn('DNT', profiles[0])

    def test_environment_and_explicit_overrides(self):
        with patch.dict(os.environ, {'G2K_USER_AGENT': 'configured agent'}):
            self.assertEqual(default_headers()['User-Agent'], 'configured agent')
            self.assertEqual(Client().headers['User-Agent'], 'configured agent')
            self.assertEqual(Client(user_agent='explicit agent').headers['User-Agent'], 'explicit agent')


if __name__ == '__main__':
    unittest.main()
