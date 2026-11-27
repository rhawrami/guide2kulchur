import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from guide2kulchur.pipeline import repull
from guide2kulchur.pipeline.http import Client, ResponseError

FIXTURES = Path(__file__).parent / 'fixtures'
PRIVATE = ('<html><body><div class="mainContentFloat"><div class="leftContainer">'
           '<div id="privateProfile">This profile is private.</div></div></div></body></html>')


def read(name):
    return (FIXTURES / name).read_text()


def pages_for(user_id):
    """Synthetic pages keyed by URL; the fixtures all describe user 7."""
    return {repull.profile_url(user_id): read('user_profile_extras.html'),
            repull.updates_url(user_id): read('user_updates.html'),
            repull.rating_distribution_url(user_id): read('rating_distribution.html'),
            repull.year_in_books_url(user_id, 2025): read('year_in_books.html')}


class FakeClient:
    """Serves fixture pages; 404 for unknown URLs; a 202 challenge for user 99."""
    instances = []
    flaky = {}     # url -> number of timeouts before it succeeds

    def __init__(self, **kwargs):
        self.kwargs, self.blocked, self.urls, self.holds = kwargs, None, [], []
        self.pages = {**pages_for('7'), repull.profile_url('8'): PRIVATE, **getattr(FakeClient, 'extra', {})}
        self.flaky = dict(FakeClient.flaky)
        FakeClient.instances.append(self)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def hold(self, seconds):
        self.holds.append(seconds)

    async def get_page(self, url):
        if self.blocked:
            raise self.blocked
        self.urls.append(url)
        await asyncio.sleep(0)
        if url == repull.profile_url('99'):
            self.blocked = ResponseError(202, True)
            raise self.blocked
        if url in self.flaky and self.flaky[url] > 0:
            self.flaky[url] -= 1
            raise asyncio.TimeoutError()
        if url not in self.pages:
            raise ResponseError(404)
        return self.pages[url], {'redirects': 0}


def args(**overrides):
    values = dict(max_users=None, rate=5.0, concurrency=2, batch_size=2, batch_delay=3, years=[2024, 2025], pace_slack=0.2,
                  retries=3, backoff=0, timeout=5, user_agent=None, challenge_cooldown=None, write=True, guess_slugs=False)
    values.update(overrides)
    return SimpleNamespace(**values)


class RowsTests(unittest.TestCase):
    def record(self):
        html = read('user_profile_extras.html')
        return {'user_id': '7', 'fetched_at': datetime(2026, 11, 26, tzinfo=timezone.utc),
                'legacy': repull.legacy_fields(html, '7'), 'profile': repull.parse_profile(html),
                'events': repull.parse_updates(read('user_updates.html'), '7'),
                'rating_dist': repull.parse_rating_distribution(read('rating_distribution.html')),
                'year_books': [repull.parse_year_in_books(read('year_in_books.html'), 2025)]}

    def test_legacy_and_private(self):
        legacy = repull.legacy_fields(read('user_profile_extras.html'), '7')
        self.assertEqual((legacy['user_id'], legacy['user_name'], legacy['shelves'][-1]),
                         ('7', 'Example Reader', 'all-time faves'))
        with self.assertRaises(repull.PrivateProfile):
            repull.legacy_fields(PRIVATE, '8')
        with self.assertRaises(ValueError):
            repull.legacy_fields(read('user_profile_extras.html'), '70')   # page is for another user

    def test_rows(self):
        built = repull.rows(self.record())
        self.assertEqual(len(built['legacy']), len(repull.LEGACY_COLUMNS) + 1)
        self.assertEqual(built['legacy'][-1], '7')
        self.assertEqual(repull.UPDATE_LEGACY.count('%s'), len(built['legacy']))
        profile = built['profile']
        self.assertEqual(repull.UPSERT_PROFILE.count('%s'), len(profile))
        self.assertEqual(profile[12], [None, None, 0, 2339, 871])        # 1..5 stars
        self.assertEqual(profile[13], ['77'])
        self.assertNotIn('text', profile[15].obj[0])                       # quote text stays in false_dmitry
        self.assertEqual({row[0] for row in built['events']},
                         {'101', '102', '103', '104', '105', '106', '108', '109', '110', '111', '112', '113'})
        self.assertEqual(next(row for row in built['events'] if row[0] == '110')[-1], 'physical-tbr')
        self.assertTrue(all(repull.UPSERT_EVENT.count('%s') == len(row) for row in built['events']))
        self.assertEqual(built['years'], [('7', 2025, 205, 1567, 3.71, ['2001', '2002'],
                                           datetime(2026, 11, 26, tzinfo=timezone.utc), 3)])
        self.assertTrue(all(repull.UPSERT_YEAR.count('%s') == len(row) for row in built['years']))
        self.assertEqual(built['stubs']['2001'], ('Short', None, 'Writer'))
        self.assertEqual(built['stubs']['1001'][:2], ('Book A', '42'))

    def test_author_layout_updates_only_shown_columns(self):
        html = read('user_profile_author_layout.html')
        record = {**self.record(), 'legacy': repull.legacy_fields(html, '7'), 'profile': repull.parse_profile(html)}
        self.assertEqual(record['legacy']['layout'], 'author')
        built = repull.rows(record)
        self.assertIsNone(built['legacy'])
        self.assertEqual(built['legacy_author'], ('Example Writer', 4.39, 1319, 24, 2, 66, '7'))
        self.assertEqual(repull.UPDATE_LEGACY_AUTHOR.count('%s'), len(built['legacy_author']))
        conn = MagicMock()
        cursor = conn.cursor.return_value.__enter__.return_value
        repull.persist(conn, [record])
        statements = [call.args[0] for call in cursor.executemany.call_args_list]
        self.assertEqual(statements[:2], [repull.UPDATE_LEGACY_AUTHOR, repull.UPSERT_PROFILE])

    def test_persist_one_transaction(self):
        conn = MagicMock()
        cursor = conn.cursor.return_value.__enter__.return_value
        repull.persist(conn, [self.record()])
        conn.transaction.assert_called_once()
        statements = [call.args[0] for call in cursor.executemany.call_args_list]
        self.assertEqual(statements, [repull.UPDATE_LEGACY, repull.UPSERT_PROFILE, repull.UPSERT_EVENT, repull.UPSERT_YEAR])
        stub_sql, stub_params = cursor.execute.call_args.args
        self.assertIn('NOT EXISTS (SELECT 1 FROM public.alexandria', stub_sql)
        self.assertEqual(len(stub_params), 4)
        for sql in statements + [stub_sql]:
            self.assertNotRegex(sql, r'(?i)\b(TRUNCATE|DELETE|DROP)\b')


class RunTests(unittest.TestCase):
    def run_users(self, ids, **overrides):
        FakeClient.instances.clear()
        state = {'version': 1, 'write': True, 'ids': ids, 'results': {}}
        with tempfile.TemporaryDirectory() as tmp, patch.object(repull, 'persist') as persist:
            path = Path(tmp) / 'checkpoint.json'
            code = asyncio.run(repull.run(MagicMock(), args(**overrides), state, path, client_factory=FakeClient))
            saved = json.loads(path.read_text())
            requests = (path.parent / 'requests.jsonl').read_text().splitlines()
        return code, saved, persist, FakeClient.instances[0], requests

    def test_statuses_batches_and_pages(self):
        code, saved, persist, client, requests = self.run_users(['7', '8', '404'], concurrency=1)
        self.assertEqual(code, 0)
        self.assertEqual({k: v['status'] for k, v in saved['results'].items()},
                         {'7': 'success', '8': 'private', '404': 'missing'})
        # Profile, updates, distribution, then each requested year (2024 is a 404 -> no row).
        self.assertEqual(client.urls[:5], [repull.profile_url('7'), repull.updates_url('7'),
                                           repull.rating_distribution_url('7'), repull.year_in_books_url('7', 2024),
                                           repull.year_in_books_url('7', 2025)])
        self.assertEqual(saved['results']['7']['years'], 1)
        self.assertNotIn('data', saved['results']['7'])
        written = [record['user_id'] for call in persist.call_args_list for record in call.args[1]]
        self.assertEqual(written, ['7'])
        self.assertEqual(client.holds, [3])                  # one full batch of 2, then the final flush
        self.assertEqual(client.kwargs['delay'], 0.2)        # 5 requests/s
        self.assertEqual(len(requests), 7)
        self.assertEqual(saved['stages'][0]['statuses'], {'200': 5, '404': 2})

    def test_challenge_stops_and_keeps_pending(self):
        code, saved, persist, client, _ = self.run_users(['7', '99', '8', '404'], concurrency=1, batch_size=10)
        self.assertEqual(code, 2)
        self.assertEqual({k: v['status'] for k, v in saved['results'].items()}, {'7': 'success'})
        self.assertEqual(repull.pending(saved), ['99', '8', '404'])
        self.assertEqual(saved['access_restrictions'][0]['status'], 202)
        self.assertNotIn(repull.profile_url('8'), client.urls)   # nothing requested after the challenge

    def test_retries_are_per_request_with_a_per_user_budget(self):
        FakeClient.flaky = {repull.updates_url('7'): 2}
        try:
            _, saved, _, client, _ = self.run_users(['7'])
            self.assertEqual((saved['results']['7']['status'], saved['results']['7']['retries']), ('success', 2))
            self.assertEqual(client.urls.count(repull.profile_url('7')), 1)       # only the failing page is retried
            FakeClient.flaky = {repull.updates_url('7'): 4}
            _, saved, persist, _, _ = self.run_users(['7'])
            self.assertEqual(saved['results']['7']['status'], 'failed')          # 1 try + 3 retries, all timed out
            self.assertEqual(saved['results']['7']['retries'], 3)
            self.assertEqual(repull.pending(saved), ['7'])
        finally:
            FakeClient.flaky = {}

    def test_retry_backoff_doubles(self):
        retry = repull.Retry(3, 1.0, MagicMock())
        waits = []

        async def fake_sleep(seconds):
            waits.append(seconds)

        async def three():
            for _ in range(3):
                await retry.wait('profile', 'https://www.goodreads.com/user/show/7', 'TimeoutError')
        with patch.object(repull.asyncio, 'sleep', fake_sleep), patch.object(repull.random, 'uniform', return_value=1.0):
            asyncio.run(three())
        self.assertEqual(waits, [1.0, 2.0, 4.0])
        self.assertEqual(retry.left, 0)

    def test_slug_guesses(self):
        self.assertEqual(repull.guess_slug('Rebecca M.'), 'rebecca-m')
        self.assertEqual(repull.guess_slug('  Julia  Pierson '), 'julia-pierson')
        self.assertIsNone(repull.guess_slug('María'))            # rule for non-ASCII names unknown
        self.assertIsNone(repull.guess_slug('...'))
        with patch.object(repull, 'user_names', return_value={'7': 'Example Reader', '8': 'Wrong Name', '404': 'Gone'}):
            FakeClient.instances.clear()
            state = {'version': 1, 'write': True, 'ids': ['7', '8', '404'], 'results': {}}
            with tempfile.TemporaryDirectory() as tmp, patch.object(repull, 'persist'):
                path = Path(tmp) / 'checkpoint.json'
                pages = {repull.profile_url('7') + '-example-reader': read('user_profile_extras.html'),
                         repull.profile_url('8'): PRIVATE}
                with patch.object(FakeClient, 'extra', pages, create=True):
                    asyncio.run(repull.run(MagicMock(), args(guess_slugs=True, concurrency=1), state, path,
                                           client_factory=FakeClient))
                saved = json.loads(path.read_text())
        client = FakeClient.instances[0]
        self.assertEqual({k: v['status'] for k, v in saved['results'].items()},
                         {'7': 'success', '8': 'private', '404': 'missing'})
        self.assertEqual(saved['results']['7']['slug'], 'hit')
        # A guessed URL's 404 falls back to the plain URL before anything is called missing.
        self.assertEqual([u for u in client.urls if '/user/show/' in u],
                         [repull.profile_url('7') + '-example-reader', repull.profile_url('8') + '-wrong-name',
                          repull.profile_url('8'), repull.profile_url('404') + '-gone', repull.profile_url('404')])
        self.assertEqual(saved['stages'][0]['slug_guesses'], {'hit': 1})

    def test_fetch_only_does_not_write(self):
        _, saved, persist, _, _ = self.run_users(['7'], write=False)
        persist.assert_not_called()
        self.assertEqual(saved['results']['7']['status'], 'success')


class PacerAndCliTests(unittest.TestCase):
    def test_hold_pauses_all_requests(self):
        async def scenario():
            client = Client(concurrency=2, delay=0.01)
            await client.pace()
            client.hold(0.15)
            started = time.monotonic()
            await asyncio.gather(client.pace(), client.pace())
            return time.monotonic() - started
        self.assertGreaterEqual(asyncio.run(scenario()), 0.15)

    def test_slack_keeps_the_average_rate_despite_late_wakeups(self):
        async def scenario(slack):
            client = Client(concurrency=1, delay=0.02, slack=slack)
            started, stamps = time.monotonic(), []
            for _ in range(40):
                await client.pace()
                stamps.append(time.monotonic())
                time.sleep(0.004)          # event loop busy (parsing) right after each slot
            gaps = [b - a for a, b in zip(stamps, stamps[1:])]
            return stamps[-1] - stamps[0], min(gaps)
        strict, _ = asyncio.run(scenario(0))
        anchored, shortest = asyncio.run(scenario(0.2))
        self.assertGreaterEqual(anchored, 39 * 0.02 - 0.005)     # never faster than 1/delay on average
        self.assertLess(anchored, strict)
        self.assertGreaterEqual(shortest, 0.8 * 0.02 - 0.002)
        with self.assertRaises(ValueError):
            Client(slack=1)

    def test_redirect_hops_are_paced(self):
        from contextlib import asynccontextmanager
        responses = {'https://www.goodreads.com/user/show/7': (301, {'Location': '/user/show/7-example'}, ''),
                     'https://www.goodreads.com/user/show/7-example': (200, {}, 'ok'),
                     'https://www.goodreads.com/user/show/8': (302, {'Location': 'https://evil.invalid/x'}, '')}

        @asynccontextmanager
        async def get(url, allow_redirects=True):
            self.assertFalse(allow_redirects)
            status, headers, text = responses[url]
            async def body(errors=None):
                return text
            yield SimpleNamespace(status=status, headers=headers, url=url, history=(), cookies=None, text=body)

        async def scenario():
            client = Client(concurrency=1, delay=0)
            client.session = SimpleNamespace(get=get)
            with patch.object(client, 'pace', wraps=client.pace) as pace:
                text, diagnostics = await client.get_page('https://www.goodreads.com/user/show/7')
                self.assertEqual((text, diagnostics['redirects'], pace.await_count), ('ok', 1, 2))
            with self.assertRaises(ValueError):
                await client.get_page('https://www.goodreads.com/user/show/8')
        asyncio.run(scenario())

    def test_database_outage_exits_resumable(self):
        import psycopg
        with tempfile.TemporaryDirectory() as tmp, patch('sys.stderr'):
            for error, code in ((psycopg.errors.AdminShutdown('restart'), 3), (psycopg.errors.CheckViolation('bad'), 1)):
                with self.subTest(code=code), patch.object(repull, 'database', side_effect=error):
                    self.assertEqual(repull.main(['--ids', '7', '--write', '--checkpoint', f'{tmp}/{code}/c.json']), code)

    def test_cli_validation_is_offline(self):
        with patch.object(repull, 'database') as database:
            for argv in (['--sample', '5', '--rate', '6'], ['--sample', '5', '--rate', '0'],
                         ['--sample', '5', '--years', '2025', '2025'], ['--sample', '5', '--pace-slack', '1'], ['--sample', '5', '--ignore-cooldown']):
                with self.subTest(argv=argv), self.assertRaises(SystemExit), patch('sys.stderr'):
                    repull.main(argv)
            with self.assertRaises(SystemExit), patch('sys.stdout'):
                repull.main(['--help'])
            database.assert_not_called()


if __name__ == '__main__':
    unittest.main()
