import asyncio
from contextlib import contextmanager, redirect_stderr, redirect_stdout
import gzip
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from guide2kulchur.pipeline.discovery import (
    IdSet, goodreads_url, merge_cards, parse_listing_cards, rank_candidates, sitemap_entries, sitemap_ids)
from guide2kulchur.pipeline.http import ResponseError
from scripts.collection.discover import main

FIXTURES = Path(__file__).parent / 'fixtures'
NS = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'


def urlset(*paths, lastmod=None):
    stamp = f'<lastmod>{lastmod}</lastmod>' if lastmod else ''
    return (f'<urlset {NS}>' + ''.join(f'<url><loc>https://www.goodreads.com{p}</loc>{stamp}</url>' for p in paths)
            + '</urlset>').encode()


class CardTests(unittest.TestCase):
    def test_shelf_cards_carry_counts_year_and_provenance(self):
        cards = parse_listing_cards((FIXTURES / 'shelf.html').read_text(), 'https://www.goodreads.com/shelf/show/x')
        self.assertEqual([c['book_id'] for c in cards], ['1001', '1002'])
        first = cards[0]
        self.assertEqual((first['author_id'], first['author_name'], first['avg_rating'], first['ratings_count'],
                          first['published_year'], first['shelved_count'], first['rank']),
                         ('501', 'Synthetic Author', 3.85, 45012, 2026, 500, 1))
        self.assertEqual(cards[1]['author_id'], '502')

    def test_author_list_rows_and_expected_publication(self):
        cards = parse_listing_cards((FIXTURES / 'author_list.html').read_text(), 'https://www.goodreads.com/author/list/501')
        self.assertEqual([(c['book_id'], c['ratings_count'], c['published_year'], c['expected'], c['editions'])
                          for c in cards], [('1003', 1234, 2027, True, 3), ('1001', 45100, 2026, False, 12)])

    def test_cover_grid_yields_ids_with_unknown_counts(self):
        html = ('<div class="elementList">Not a book card</div><div class="coverRow"><a href="/book/show/77-x">'
                '<img alt="Seventy"></a><a href="/book/show/77-x">dup</a></div>')
        cards = parse_listing_cards(html, 'https://www.goodreads.com/genres/most_read/x')
        self.assertEqual([(c['book_id'], c['title'], c['ratings_count']) for c in cards], [('77', 'Seventy', None)])

    def test_merge_keeps_highest_counts_and_all_sources(self):
        shelf = parse_listing_cards((FIXTURES / 'shelf.html').read_text(), 'shelf')
        listing = parse_listing_cards((FIXTURES / 'author_list.html').read_text(), 'list')
        merged = {c['book_id']: c for c in merge_cards(shelf + listing)}
        self.assertEqual(merged['1001']['ratings_count'], 45100)
        self.assertEqual(merged['1001']['shelved_count'], 500)
        self.assertEqual(merged['1001']['sources'], [{'url': 'shelf', 'rank': 1}, {'url': 'list', 'rank': 2}])

    def test_rank_by_rating_count_with_year_gate_hold_and_quota(self):
        candidates = [
            {'book_id': '1', 'ratings_count': 900, 'avg_rating': 3.0, 'published_year': 2026, 'sources': [{'url': 'a', 'rank': 1}]},
            {'book_id': '2', 'ratings_count': 50, 'avg_rating': 5.0, 'published_year': 2025, 'sources': [{'url': 'b', 'rank': 1}]},
            {'book_id': '3', 'ratings_count': 800, 'published_year': 2026, 'sources': [{'url': 'a', 'rank': 2}]},
            {'book_id': '4', 'ratings_count': 10**6, 'published_year': 2023, 'sources': [{'url': 'a', 'rank': 3}]},
            {'book_id': '5', 'ratings_count': None, 'published_year': 2026, 'sources': [{'url': 'c', 'rank': 1}]},
            {'book_id': '6', 'ratings_count': 5, 'published_year': None, 'sources': [{'url': 'c', 'rank': 2}]},
            {'book_id': '7', 'ratings_count': 3, 'published_year': 2026, 'sources': [{'url': 'a', 'rank': 4}]},
        ]
        ranked, held = rank_candidates(candidates, since_year=2025, min_ratings=10)
        self.assertEqual([c['book_id'] for c in ranked], ['1', '3', '2'])
        self.assertEqual({c['book_id']: c['held_reason'] for c in held},
                         {'5': 'unknown rating count', '6': 'unknown publication year'})
        ranked, _ = rank_candidates(candidates, since_year=2025, min_ratings=10, per_source=1, limit=2)
        # Source b's top title is guaranteed a slot even though source a has bigger books.
        self.assertEqual([(c['book_id'], c['selected_by'], c['priority']) for c in ranked],
                         [('1', 'per-source quota', 1), ('2', 'per-source quota', 2)])


class SitemapTests(unittest.TestCase):
    def test_entries_ids_and_compact_baseline(self):
        index = f'<sitemapindex {NS}><sitemap><loc>https://www.goodreads.com/sitemap.1.xml.gz</loc></sitemap></sitemapindex>'
        self.assertEqual(sitemap_entries(index), [('https://www.goodreads.com/sitemap.1.xml.gz', None)])
        content = gzip.compress(urlset('/user/show/120-a', '/user/show/007-b', '/book/show/5', lastmod='2026-01-02'))
        self.assertEqual(sitemap_ids(sitemap_entries(content), 'user'), {'120': '2026-01-02', '7': '2026-01-02'})
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'ids.txt.gz'
            with gzip.open(path, 'wt') as stream:
                stream.write('7\n0012\n' + '9' * 22 + '\n')
            baseline = IdSet.from_files([path], 'user')
        self.assertEqual((len(baseline), baseline.skipped), (2, 1))
        self.assertTrue('12' in baseline and 7 in baseline and '120' not in baseline)
        with self.assertRaises(ValueError):
            goodreads_url('http://www.goodreads.com/x')

    def test_resumable_diff_stops_on_challenge_and_respects_cooldown(self):
        pages = {
            'https://www.goodreads.com/siteindex.user.xml': (
                f'<sitemapindex {NS}>' + ''.join(f'<sitemap><loc>https://www.goodreads.com/sitemap.{i}.xml.gz</loc></sitemap>'
                                                  for i in (1, 2)) + '</sitemapindex>'),
            'https://www.goodreads.com/sitemap.1.xml.gz': gzip.compress(urlset('/user/show/5-a', '/user/show/9-b')),
            'https://www.goodreads.com/sitemap.2.xml.gz': gzip.compress(urlset('/user/show/30-c', '/user/show/12-d')),
        }
        challenged = {'once': True}
        async def fake_fetch(proxy, url, binary=False):
            if url.endswith('sitemap.2.xml.gz') and challenged.pop('once', False):
                raise ResponseError(202, True, diagnostics={'status': 202})
            return pages[url]
        with tempfile.TemporaryDirectory() as tmp:
            baseline, output = Path(tmp) / 'old.txt', Path(tmp) / 'new.txt.gz'
            baseline.write_text('5\n12\n')
            argv = ['sitemap', '--kind', 'user', '--baseline', str(baseline), '--output', str(output),
                    '--execute', '--request-delay', '0']
            client = MagicMock()
            client.return_value.__aenter__ = AsyncMock(return_value=client.return_value)
            client.return_value.__aexit__ = AsyncMock(return_value=False)
            with patch('scripts.collection.discover.fetch', side_effect=fake_fetch), \
                    patch('scripts.collection.discover.Client', client), \
                    redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as err:
                self.assertEqual(main(argv), 2)
                state = json.loads((Path(tmp) / 'new.txt.gz.work' / 'state.json').read_text())
                self.assertEqual(list(state['done']), ['https://www.goodreads.com/sitemap.1.xml.gz'])
                self.assertEqual(state['access_restrictions'][-1]['cooldown_seconds'], 900)
                self.assertFalse(output.exists())
                self.assertEqual(main(argv), 1)  # existing state requires --resume
                self.assertEqual(main(argv + ['--resume']), 1)  # still cooling down
                self.assertIn('Cooling down', err.getvalue())
                self.assertEqual(main(argv + ['--resume', '--ignore-cooldown']), 0)
            with gzip.open(output, 'rt') as stream:
                self.assertEqual(stream.read().split(), ['30', '9'])


class CardsCliTests(unittest.TestCase):
    def test_network_errors_are_retried_once_then_skipped_not_fatal(self):
        shelf = (FIXTURES / 'shelf.html').read_text()
        urls = [f'https://www.goodreads.com/author/list/{i}' for i in (1, 2, 3)]
        calls = []
        async def fake_fetch(proxy, url, binary=False):
            calls.append(url)
            if url == urls[0] and calls.count(url) == 1:
                raise asyncio.TimeoutError()  # transient: retried once, then succeeds
            if url == urls[1]:
                raise asyncio.TimeoutError()  # persistent: recorded as failed, run continues
            return shelf
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / 'cards.json'
            argv = ['cards', '--url', *urls, '--output', str(output), '--execute', '--request-delay', '0']
            client = MagicMock()
            client.return_value.__aenter__ = AsyncMock(return_value=client.return_value)
            client.return_value.__aexit__ = AsyncMock(return_value=False)
            with patch('scripts.collection.discover.fetch', side_effect=fake_fetch), \
                    patch('scripts.collection.discover.Client', client), redirect_stdout(io.StringIO()):
                self.assertEqual(main(argv), 0)
            state = json.loads((Path(tmp) / 'cards.json.work' / 'state.json').read_text())
            self.assertEqual(sorted(state['done']), [urls[0], urls[2]])
            self.assertEqual(state['failed'], {urls[1]: {'position': 1, 'error': 'TimeoutError'}})
            self.assertEqual(calls.count(urls[1]), 2)
            self.assertEqual(len(json.loads(output.read_text())['candidates']), 2)


class RankCliTests(unittest.TestCase):
    def test_rank_anti_joins_flags_blacklist_and_new_authors(self):
        candidates = {'candidates': [
            {'book_id': '1', 'author_id': '501', 'ratings_count': 900, 'published_year': 2026, 'sources': [{'url': 's', 'rank': 1}]},
            {'book_id': '2', 'author_id': '502', 'ratings_count': 9000, 'published_year': 2026, 'sources': [{'url': 's', 'rank': 2}]},
            {'book_id': '3', 'author_id': '503', 'ratings_count': 80, 'published_year': 2026, 'sources': [{'url': 's', 'rank': 3}]},
            {'book_id': '4', 'author_id': '504', 'ratings_count': 10**5, 'published_year': 2026, 'sources': [{'url': 's', 'rank': 4}]},
        ]}
        def missing(conn, kind, values, limit):
            return {'book': ['1', '3'], 'author': ['503']}[kind]  # 2 stored, 4 blacklisted
        conn = MagicMock()
        conn.execute.return_value = [('4',)]
        @contextmanager
        def database(*args, **kwargs):
            yield conn
        with tempfile.TemporaryDirectory() as tmp:
            source, prefix = Path(tmp) / 'cards.json', Path(tmp) / 'ranked'
            source.write_text(json.dumps(candidates))
            with patch('scripts.collection.discover.missing_ids', side_effect=missing), \
                    patch('scripts.collection.discover.database', database), redirect_stdout(io.StringIO()):
                self.assertEqual(main(['rank', '--input', str(source), '--output-prefix', str(prefix), '--since-year', '2025']), 0)
            report = json.loads((Path(tmp) / 'ranked.json').read_text())
            self.assertEqual([c['book_id'] for c in report['ranked']], ['1', '3'])
            self.assertEqual([c['book_id'] for c in report['blacklisted_review']], ['4'])
            self.assertEqual((Path(tmp) / 'ranked_book_ids.txt').read_text().split(), ['1', '3'])
            self.assertEqual((Path(tmp) / 'ranked_new_author_ids.txt').read_text().split(), ['503'])
            self.assertIn('?', conn.execute.call_args.args[0].replace('%s', '?'))  # parameterized


if __name__ == '__main__':
    unittest.main()
