from collections import Counter
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from datetime import date
import gzip
import io
import json
import sqlite3
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import psycopg

from guide2kulchur.pipeline.editions import (
    EXTRA_EDITION, REASONS, UNCOMBINED_DUPLICATE, Edition, LoadError, WorkIndex, build, choose_kept,
    load_exclusions, majority_author, normalize_title, read_exclusions)
from scripts.analysis import edition_exclusions


def ed(book_id, work_id='w1', author_id='a1', title='A Book', lang='English', has_descr=True,
       rating_count=100, author_rating_count=1000, first_published=date(2020, 1, 1)):
    return Edition(book_id, work_id, author_id, author_rating_count, title, lang, has_descr, rating_count,
                   first_published)


def write_csv(folder, rows, by_reason, books=10):
    path = Path(folder) / 'x.csv.gz'
    with gzip.open(path, 'wt', newline='') as stream:
        stream.write('book_id,work_id,keep_book_id,reason\n')
        stream.writelines(','.join(row) + '\n' for row in rows)
    (Path(folder) / 'x_summary.json').write_text(json.dumps({'rows_by_reason': by_reason, 'counts': {'books': books}}))
    return path


class FakeConn:
    """Answers count queries from a dict keyed by a SQL fragment; swallows Rollback like psycopg."""
    def __init__(self, answers):
        self.answers, self.sql, self.copied, self.committed = answers, [], [], False

    @contextmanager
    def transaction(self):
        try:
            yield
            self.committed = True
        except psycopg.Rollback:
            pass

    def execute(self, query, params=None):
        self.sql.append(query)
        result = MagicMock()
        value = next((v for k, v in self.answers.items() if k in query), 0)
        result.fetchone.return_value, result.rowcount = (value,), value
        return result

    def cursor(self):
        conn = self

        class Copy:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def write_row(self, row):
                conn.copied.append(row)
        cursor = MagicMock()
        cursor.copy.return_value = Copy()
        return cursor


def run_build(editions, **options):
    stats, index = Counter(), WorkIndex(':memory:')
    try:
        return list(build(editions, index, stats, **options)), stats
    finally:
        index.close()


class EditionRuleTests(unittest.TestCase):
    def test_title_normalization_keeps_subtitles(self):
        self.assertEqual(normalize_title('The Two Towers: Visual Companion (LOTR, #2)'), 'the two towers visual companion')
        self.assertNotEqual(normalize_title('Batman: Prey'), normalize_title('Batman'))

    def test_majority_author_and_translator_tie(self):
        self.assertEqual(majority_author([ed('1'), ed('2'), ed('3', author_id='translator')]), 'a1')
        tie = [ed('1', author_id='translator', author_rating_count=40), ed('2', author_id='original', author_rating_count=9000)]
        self.assertEqual(majority_author(tie), 'original')

    def test_kept_edition_preference_order(self):
        group = [ed('5', lang='French', rating_count=999), ed('7', has_descr=False, rating_count=999),
                 ed('9', rating_count=120), ed('8', rating_count=130), ed('1', author_id='other', rating_count=999),
                 ed('2', author_id='other2')]
        self.assertEqual(choose_kept(group).book_id, '8')
        self.assertEqual(choose_kept([ed('20'), ed('3')]).book_id, '3')  # numeric, not text, ID order


class EditionBuildTests(unittest.TestCase):
    def test_extra_editions_duplicates_and_orphans(self):
        editions = [
            ed('11', 'w1', lang='French', title='Le Livre'), ed('12', 'w1'), ed('13', 'w1', lang='Spanish'),
            ed('21', 'w2', title='Heidi', rating_count=2000), ed('31', 'w3', title='Heidi', rating_count=40),
            ed('32', 'w3', title='Heidi', rating_count=40, lang='German'),
            ed('41', 'w4', title='Heidi', rating_count=900),           # comparable: a separate work
            ed('51', 'w5', title='Tiny', rating_count=1), ed('52', 'w6', title='Tiny', rating_count=0),
            ed('91', None, rating_count=2001, first_published=date(2020, 1, 1), title='Heidi (edition)'),
            ed('92', None, rating_count=5000),
            ed('61', 'w7', title='Drift', rating_count=10000), ed('62', 'w7', title='Drift', rating_count=10400),
            ed('93', None, title='Drift', rating_count=9960, first_published=date(2020, 6, 1)),  # same year, count in range
        ]
        exclusions, stats = run_build(editions)
        rows = {e.book_id: (e.work_id, e.keep_book_id, e.reason) for e in exclusions}
        self.assertEqual(rows['11'], ('w1', '12', EXTRA_EDITION))
        self.assertEqual(rows['13'], ('w1', '12', EXTRA_EDITION))
        self.assertEqual(rows['32'], ('w3', '31', EXTRA_EDITION))
        self.assertEqual(rows['31'], ('w3', '21', UNCOMBINED_DUPLICATE))
        self.assertEqual(rows['91'], ('w2', '21', EXTRA_EDITION))
        self.assertEqual(rows['93'], ('w7', '62', EXTRA_EDITION))
        for kept in ('12', '21', '41', '51', '52', '92'):
            self.assertNotIn(kept, rows)   # below the anchor floor, comparable, or unmatched
        self.assertEqual(len(rows), len(exclusions))
        self.assertEqual(stats['books'], 14)
        self.assertEqual(stats['works'], 7)
        self.assertEqual((stats['orphans_matched'], stats['orphans_kept']), (2, 1))

    def test_split_work_groups_fail_loudly(self):
        # A split group would choose two kept editions; the script sorts by work ID to prevent it.
        with self.assertRaises(sqlite3.IntegrityError):
            run_build([ed('1', 'w1'), ed('2', 'w2'), ed('3', 'w1')])


class EditionLoadTests(unittest.TestCase):
    ROWS = [('11', 'w1', '12', EXTRA_EDITION), ('31', 'w3', '21', UNCOMBINED_DUPLICATE)]
    SUMMARY = {'rows_by_reason': {EXTRA_EDITION: 1, UNCOMBINED_DUPLICATE: 1}, 'counts': {'books': 10}}

    def test_csv_validation(self):
        with tempfile.TemporaryDirectory() as folder:
            self.assertEqual(read_exclusions(write_csv(folder, self.ROWS, self.SUMMARY['rows_by_reason']),
                                             self.SUMMARY), self.ROWS)
            cases = [([('11', 'w1', '12', 'bogus')], {'bogus': 1}),
                     ([self.ROWS[0], self.ROWS[0]], {EXTRA_EDITION: 2}),
                     ([('11', '', '12', EXTRA_EDITION)], {EXTRA_EDITION: 1}),
                     (self.ROWS, {EXTRA_EDITION: 5})]
            for rows, by_reason in cases:
                with self.subTest(rows=rows), self.assertRaises(LoadError):
                    path = write_csv(folder, rows, by_reason)
                    read_exclusions(path, json.loads((Path(folder) / 'x_summary.json').read_text()))

    def test_migration_matches_reasons(self):
        sql = edition_exclusions.MIGRATION.read_text()
        self.assertIn('CREATE TABLE public.edition_exclusions', sql)
        self.assertIn('ON DELETE CASCADE', sql)
        self.assertIn('CHECK (reason IN (' + ', '.join(f"'{r}'" for r in REASONS) + '))', sql)

    def answers(self, **overrides):
        # First table count is the pre-load emptiness check; later ones are verification counts.
        answers = {'a.book_id = x.book_id)': 0, 'INSERT INTO': 2, 'count(*) FROM public.alexandria': 10, 'GROUP BY': 0}
        answers.update(overrides)
        return answers

    def run_load(self, answers, **options):
        conn = FakeConn(answers)
        counts = iter([0, 2])  # empty before the load, two rows after it
        original = conn.execute

        def execute(query, params=None):
            result = original(query, params)
            if query.strip() == 'SELECT count(*) FROM public.edition_exclusions':
                result.fetchone.return_value = (next(counts),)
            return result
        conn.execute = execute
        return conn, load_exclusions(conn, self.ROWS, self.SUMMARY, **options)

    def test_dry_run_rehearses_everything_then_rolls_back(self):
        conn, report = self.run_load(self.answers(), create_sql='CREATE TABLE x', dry_run=True)
        self.assertNotIn('error', report)
        self.assertEqual((report['inserted'], report['books_kept'], report['committed']), (2, 8, False))
        self.assertFalse(conn.committed)
        self.assertEqual(conn.sql[0], 'CREATE TABLE x')
        self.assertEqual(conn.copied, self.ROWS)
        self.assertFalse(any('TRUNCATE' in q or 'DELETE' in q for q in conn.sql))

    def test_write_commits_only_when_every_check_passes(self):
        conn, report = self.run_load(self.answers(), dry_run=False)
        self.assertTrue(report['committed'] and conn.committed)
        for override in ({'a.book_id = x.book_id)': 1}, {'count(*) FROM public.alexandria': 11}, {'GROUP BY': 3}):
            with self.subTest(override=override):
                conn, report = self.run_load(self.answers(**override), dry_run=False)
                self.assertIn('error', report)
                self.assertFalse(report['committed'] or conn.committed)


class EditionCliTests(unittest.TestCase):
    def test_help_is_offline(self):
        for argv in (['--help'], ['build', '--help'], ['load', '--help']):
            with self.subTest(argv=argv), patch.object(edition_exclusions, 'database') as connect, \
                    redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as caught:
                edition_exclusions.main(argv)
            self.assertEqual(caught.exception.code, 0)
            connect.assert_not_called()

    def test_load_requires_an_explicit_mode_and_validates_offline_first(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(edition_exclusions, 'database') as connect, \
                redirect_stderr(io.StringIO()):
            path = write_csv(folder, [('11', 'w1', '12', 'bogus')], {'bogus': 1})
            for argv in (['load', '--input', str(path)], ['load', '--input', str(path), '--dry-run', '--write'],
                         ['load', '--input', str(path), '--dry-run']):
                with self.subTest(argv=argv), self.assertRaises(SystemExit) as caught:
                    edition_exclusions.main(argv)
                self.assertEqual(caught.exception.code, 2)
        connect.assert_not_called()

    def test_writes_csv_and_summary_from_a_read_only_scan(self):
        rows = [('12', 'w1', 'a1', 1000, 'A Book', 'English', True, 100, date(2020, 1, 1)),
                ('11', 'w1', 'a1', 1000, 'Un Livre', 'French', True, 100, date(2020, 1, 1))]
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value.__iter__.return_value = iter(rows)
        with tempfile.TemporaryDirectory() as folder, \
                patch.object(edition_exclusions, 'database') as connect, redirect_stdout(io.StringIO()):
            connect.return_value.__enter__.return_value = conn
            output = Path(folder) / 'x.csv.gz'
            self.assertEqual(edition_exclusions.main(['build', '--output', str(output)]), 0)
            with gzip.open(output, 'rt') as stream:
                self.assertEqual(stream.read().splitlines(),
                                 ['book_id,work_id,keep_book_id,reason', f'11,w1,12,{EXTRA_EDITION}'])
            self.assertTrue((Path(folder) / 'x_summary.json').exists())
        connect.assert_called_once()
        self.assertIn('ORDER BY b.sim_books_url_id', conn.cursor.return_value.__enter__.return_value.execute.call_args[0][0])


if __name__ == '__main__':
    unittest.main()
