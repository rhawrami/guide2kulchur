from contextlib import asynccontextmanager, redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta, timezone
import io
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from guide2kulchur.pipeline.cli import main, parser
from guide2kulchur.pipeline.common import atomic_json
from guide2kulchur.pipeline.http import Client, ResponseError, response_diagnostics
from guide2kulchur.pipeline.runner import cooldown_remaining, pending, publication_date, run
from scripts.maintenance.smoke_scrapers import choose_samples, execute

FIXTURES = Path(__file__).parent / 'fixtures'


def fake_response(status, headers=None, path='/book/show/1', cookies=None, text=''):
    response = SimpleNamespace(status=status, headers=headers or {}, url='https://www.goodreads.com' + path,
                               history=[], cookies=cookies or {})
    async def read_text(**kwargs):
        return text
    response.text = read_text
    return response


class DiagnosticsTests(unittest.IsolatedAsyncioTestCase):
    def test_diagnostics_keep_selected_headers_and_cookie_names_only(self):
        response = fake_response(200, {'Server': 'Server', 'X-Cache': 'Miss from cloudfront', 'Set-Cookie': 'secret=1',
                                       'X-Amz-Cf-Pop': 'IAD89-C1', 'Authorization': 'never'},
                                 cookies={'ccsid': object(), 'locale': object()})
        diagnostics = response_diagnostics(response)
        self.assertEqual(diagnostics['headers'], {'server': 'Server', 'x-cache': 'Miss from cloudfront',
                                                  'x-amz-cf-pop': 'IAD89-C1'})
        self.assertEqual(diagnostics['set_cookie_names'], ['ccsid', 'locale'])
        self.assertEqual((diagnostics['status'], diagnostics['path'], diagnostics['redirects']), (200, '/book/show/1', 0))
        self.assertNotIn('secret', json.dumps(diagnostics))

    async def test_challenge_carries_diagnostics_and_success_is_remembered(self):
        responses = [fake_response(200, {'Server': 'Server'}, text=(FIXTURES / 'book.html').read_text()),
                     fake_response(202, {'x-amzn-waf-action': 'challenge', 'Server': 'CloudFront'},
                                   text=(FIXTURES / 'challenge.html').read_text())]
        @asynccontextmanager
        async def get(url, **kwargs):
            yield responses.pop(0)
        client = Client(delay=0)
        client.session = SimpleNamespace(get=get)
        await client.fetch('book', '123')
        self.assertEqual(client.last_ok_diagnostics['headers'], {'server': 'Server'})
        with self.assertRaises(ResponseError) as caught:
            await client.fetch('book', '123')
        self.assertEqual(caught.exception.diagnostics['headers']['x-amzn-waf-action'], 'challenge')
        self.assertEqual(client.last_ok_diagnostics['status'], 200)


class CooldownTests(unittest.IsolatedAsyncioTestCase):
    async def blocked_run(self, kind, extra=()):
        class BlockedClient:
            def __init__(self, **kwargs):
                self.blocked = None
                self.headers = {}
                self.last_ok_diagnostics = {'status': 200}
            async def __aenter__(self):
                return self
            async def __aexit__(self, *exc):
                pass
            async def fetch(self, kind, identifier, **kwargs):
                self.blocked = ResponseError(202, True, diagnostics={'status': 202})
                raise self.blocked
        tmp = tempfile.mkdtemp()
        path = Path(tmp) / 'checkpoint.json'
        args = parser().parse_args(['collect', '--kind', kind, '--ids', '1', '--fetch-only',
                                    '--checkpoint', str(path), *extra])
        # Mirror what the CLI stores for a new run (resolved activity defaults).
        state = {'version': 1, 'kind': kind, 'similar': False, 'write': False, 'ids': ['1', '2'], 'results': {},
                 'min_ratings': 1, 'min_reviews': 1, 'activity_policy': 'any', 'published_since': None}
        with redirect_stdout(io.StringIO()):
            code = await run(None, args, state, client_factory=BlockedClient)
        return code, json.loads(path.read_text()), path

    async def test_book_challenge_records_hour_long_cooldown(self):
        before = datetime.now(timezone.utc)
        code, saved, _ = await self.blocked_run('book')
        self.assertEqual(code, 2)
        restriction = saved['access_restrictions'][-1]
        self.assertEqual(restriction['cooldown_seconds'], 3600)
        self.assertGreaterEqual(datetime.fromisoformat(restriction['not_before']), before + timedelta(seconds=3600))
        self.assertEqual((restriction['diagnostics'], restriction['previous_ok_diagnostics']), ({'status': 202}, {'status': 200}))
        self.assertEqual(saved['results']['1']['cooldown_seconds'], 3600)
        self.assertEqual(pending(saved), ['1', '2'])

    async def test_cooldown_is_configurable_per_run(self):
        _, saved, _ = await self.blocked_run('author', ['--challenge-cooldown', '120'])
        self.assertEqual(saved['access_restrictions'][-1]['cooldown_seconds'], 120)
        _, saved, _ = await self.blocked_run('user')
        self.assertEqual(saved['access_restrictions'][-1]['cooldown_seconds'], 900)

    async def test_resume_refuses_during_cooldown_unless_explicitly_ignored(self):
        _, saved, path = await self.blocked_run('book')
        self.assertGreater(cooldown_remaining(saved), 3500)
        with patch('guide2kulchur.pipeline.cli.database') as db, patch('guide2kulchur.pipeline.cli.run', new_callable=MagicMock) as runner, \
                redirect_stderr(io.StringIO()) as err, patch('guide2kulchur.pipeline.cli.asyncio.run', return_value=0):
            self.assertEqual(main(['collect', '--kind', 'book', '--resume', str(path), '--fetch-only']), 1)
            self.assertIn('cooling down', err.getvalue())
            self.assertEqual(main(['collect', '--kind', 'book', '--resume', str(path), '--fetch-only', '--ignore-cooldown']), 0)
        # A preview never sends requests, so it is allowed during a cooldown.
        with patch('guide2kulchur.pipeline.cli.database'), redirect_stdout(io.StringIO()):
            self.assertEqual(main(['collect', '--kind', 'book', '--resume', str(path)]), 0)

    def test_elapsed_cooldown_and_invalid_records(self):
        past = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
        self.assertEqual(cooldown_remaining({'access_restrictions': [{'not_before': past}]}), 0)
        self.assertEqual(cooldown_remaining({}), 0)
        with self.assertRaises(ValueError):
            cooldown_remaining({'access_restrictions': [{'not_before': 'soon'}]})

    def test_cli_validation_never_connects(self):
        for argv in (['collect', '--kind', 'author', '--ids', '1', '--published-since', '2025-10-01'],
                     ['collect', '--kind', 'book', '--ids', '1', '--ignore-cooldown']):
            with self.subTest(argv=argv), patch('guide2kulchur.pipeline.cli.database') as db, \
                    redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                main(argv)
            db.assert_not_called()


class PublicationGateTests(unittest.IsolatedAsyncioTestCase):
    def test_publication_date_parsing(self):
        self.assertEqual(publication_date('03/24/2026'), date(2026, 3, 24))
        for value in (None, '', 'March 2026', '2026'):
            self.assertIsNone(publication_date(value))

    async def test_gate_filters_old_holds_unknown_and_accepts_new(self):
        records = {'1': '03/24/2026', '2': '07/02/2023', '3': None}
        class FakeClient:
            def __init__(self, **kwargs):
                self.blocked = None
            async def __aenter__(self):
                return self
            async def __aexit__(self, *exc):
                pass
            async def fetch(self, kind, identifier, **kwargs):
                return {'id': identifier, 'rating_count': 10, 'review_count': 1, 'first_published': records[identifier]}
        with tempfile.TemporaryDirectory() as tmp:
            args = parser().parse_args(['collect', '--kind', 'book', '--ids', '1', '--fetch-only', '--batch-size', '3',
                                        '--published-since', '2025-10-01', '--checkpoint', str(Path(tmp) / 'c.json')])
            state = {'version': 1, 'kind': 'book', 'similar': False, 'write': False, 'ids': list(records), 'results': {}}
            with redirect_stdout(io.StringIO()):
                code = await run(None, args, state, client_factory=FakeClient)
        statuses = {key: value['status'] for key, value in state['results'].items()}
        self.assertEqual(statuses, {'1': 'success', '2': 'filtered', '3': 'review'})
        self.assertIn('2023-07-02', state['results']['2']['reason'])
        self.assertEqual((code, pending(state)), (0, []))


class SmokeScopeTests(unittest.IsolatedAsyncioTestCase):
    def test_excluded_cohort_ids_are_not_reused(self):
        with tempfile.TemporaryDirectory() as tmp:
            old, saved = Path(tmp) / 'old.json', Path(tmp) / 'samples.json'
            atomic_json(old, {'book': [{'id': '1'}, {'id': '2'}]})
            atomic_json(saved, {'book': [{'id': str(i)} for i in range(1, 6)]})
            args = SimpleNamespace(samples=saved, count=2, book_first=[], exclude_samples=[old])
            self.assertEqual([r['id'] for r in choose_samples(args, ['book'])['book']], ['3', '4'])

    async def test_scope_probe_runs_authors_immediately_after_book_challenge(self):
        async def fake_probe(kind, samples, args, output, **kwargs):
            if kind == 'book':
                return {'stopped_on_access_restriction': True, 'max_consecutive_pipeline_ok': 3}
            return {'max_consecutive_http_ok': len(samples), 'max_consecutive_pipeline_ok': len(samples)}
        samples = {'book': [{'id': '1'}], 'scope_author': [{'id': '7'}, {'id': '8'}]}
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            with patch('scripts.maintenance.smoke_scrapers.probe', side_effect=fake_probe) as probe_mock, \
                    patch('scripts.maintenance.smoke_scrapers.asyncio.sleep', new_callable=AsyncMock) as sleep:
                code = await execute(SimpleNamespace(count=1), ['book'], samples, Path(tmp))
            summary = json.loads((Path(tmp) / 'summary.json').read_text())
        self.assertEqual(code, 1)
        self.assertEqual([call.args[0] for call in probe_mock.call_args_list], ['book', 'author'])
        self.assertEqual(probe_mock.call_args_list[1].kwargs['label'], 'scope_author')
        self.assertEqual(summary['scope_conclusion'], 'authors_ok_while_books_challenged')
        sleep.assert_not_awaited()


if __name__ == '__main__':
    unittest.main()
