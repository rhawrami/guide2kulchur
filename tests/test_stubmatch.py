import unittest
from unittest.mock import patch

from guide2kulchur.pipeline.stubmatch import Matcher, author_key, stub_keys, title_key


class KeyTests(unittest.TestCase):
    def test_normalization(self):
        self.assertEqual(title_key('The Hunger Games (The Hunger Games, #1)'), 'the hunger games')
        self.assertEqual(title_key('Pride & Prejudice'), 'pride and prejudice')
        self.assertEqual(title_key('Ｆｕｌｌ width (Series #1-3)'), 'full width')
        self.assertIsNone(title_key('  '))
        self.assertEqual(author_key('J. R. R. Tolkien'), author_key('J.R.R. Tolkien'))

    def test_stub_keys_order(self):
        self.assertEqual([m for m, _ in stub_keys('A Title: The Subtitle', '42', 'Some Writer')],
                         ['title_author_id', 'title_author', 'short_title_author'])
        self.assertEqual(stub_keys('A Title', None, None), [])


class MatcherTests(unittest.TestCase):
    def test_unique_ambiguous_and_kept_edition(self):
        matcher = Matcher([('s1', 'Book One (Saga, #1)', None, 'Ann Writer'),
                           ('s2', 'Poems', None, 'Ann Writer'),
                           ('s3', 'Rare: A Story', '9', 'Bo Author'),
                           ('s4', 'Unknown', None, 'Nobody')])
        offers = [('b1', 'Book One', 'Ann Writer', '1', 'w1', 10, None),
                  ('b2', 'Book One', 'Ann Writer', '1', 'w1', 500, 'b1'),     # excluded edition of w1 -> keep b1
                  ('b3', 'Poems', 'Ann Writer', '1', 'w3', 5, None),
                  ('b4', 'Poems', 'Ann  Writer', '1', 'w4', 5, None),         # a second work: ambiguous
                  ('b5', 'Rare', 'B. Author', '9', 'w5', 1, None)]
        for offer in offers:
            matcher.offer(*offer)
        found, outcomes = matcher.matches()
        self.assertEqual(found, {'s1': ('b1', 'title_author'), })
        self.assertEqual(outcomes, {'title_author': 1, 'ambiguous': 1, 'none': 2})   # s3: 'Rare: A Story' != 'Rare' by id

    def test_short_title_and_author_id(self):
        matcher = Matcher([('s1', 'Rare: A Story', None, 'Bo Author'), ('s2', 'Other', '9', 'Pen Name')])
        matcher.offer('b5', 'Rare', 'Bo Author', '9', 'w5', 1)
        matcher.offer('b6', 'Other', 'Real Name', '9', 'w6', 1)
        found, _ = matcher.matches()
        self.assertEqual(found, {'s1': ('b5', 'short_title_author'), 's2': ('b6', 'title_author_id')})


class CliTests(unittest.TestCase):
    def test_help_is_offline(self):
        import importlib.util
        from pathlib import Path
        spec = importlib.util.spec_from_file_location(
            'match_book_stubs', Path(__file__).parents[1] / 'scripts' / 'enrichment' / 'match_book_stubs.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with patch.object(module, 'database') as database, self.assertRaises(SystemExit), patch('sys.stdout'):
            module.main(['--help'])
        database.assert_not_called()


if __name__ == '__main__':
    unittest.main()
