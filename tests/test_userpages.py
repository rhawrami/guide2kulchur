from datetime import datetime
from pathlib import Path
import re
import unittest

from bs4 import BeautifulSoup

from guide2kulchur.engineer.recruits import FalseBardiya
from guide2kulchur.pipeline.userpages import (
    ACTIONS, is_author_layout, parse_author_layout, parse_profile, parse_rating_distribution, parse_title, parse_updates, parse_year_in_books,
    rating_distribution_url, updates_url, year_in_books_url)

FIXTURES = Path(__file__).parent / 'fixtures'


def read(name):
    return (FIXTURES / name).read_text()


class LegacyShelfTests(unittest.TestCase):
    def test_custom_tag_shelves_are_kept(self):
        user = FalseBardiya()
        user._soup = BeautifulSoup(read('user_profile_extras.html'), 'lxml')
        user._info_left = user._soup.find('div', class_='leftContainer')
        self.assertEqual(user.get_shelves(), ['read', 'to-read', 'sci-fi', 'all-time faves'])


class ProfileTests(unittest.TestCase):
    def test_title_variants(self):
        self.assertEqual(parse_title('A B (ab) - Town, Land (1,234 books)', 'A B'),
                         {'handle': 'ab', 'location': 'Town, Land', 'total_books': 1234})
        self.assertEqual(parse_title('A B - The United States (1 book)', 'A B'),
                         {'handle': None, 'location': 'The United States', 'total_books': 1})
        self.assertEqual(parse_title('A (B) C (16 books)', 'A (B) C'),
                         {'handle': None, 'location': None, 'total_books': 16})
        self.assertEqual(parse_title('Renamed - Paris (Île-de-France) (3 books)', 'Someone'),
                         {'handle': None, 'location': 'Paris (Île-de-France)', 'total_books': 3})
        self.assertEqual(parse_title('Goodreads', 'A'), {'handle': None, 'location': None, 'total_books': None})

    def test_profile_extras(self):
        profile = parse_profile(read('user_profile_extras.html'))
        self.assertEqual((profile['handle'], profile['location'], profile['total_books']),
                         ('example_handle', 'Springfield, Somewhere', 1234))
        self.assertEqual(profile['shelves'], [
            {'name': 'read', 'count': 1100, 'exclusive': True}, {'name': 'to-read', 'count': 120, 'exclusive': True},
            {'name': 'sci-fi', 'count': 14, 'exclusive': False}, {'name': 'all-time faves', 'count': 2, 'exclusive': False}])
        self.assertEqual(profile['featured_shelf'], 'all-time faves')
        self.assertEqual(profile['challenge'], {'year': 2026, 'read': 1005, 'goal': 1200})
        self.assertTrue(profile['is_librarian'])
        self.assertEqual(profile['ranks'], [{'rank': 12, 'list': 'best reviewers'}])
        self.assertEqual(profile['photo_count'], 3)
        self.assertEqual(profile['groups'], [{'id': '77', 'name': 'Example Group', 'members': 3210}])
        self.assertEqual(profile['friends_sample'], [{'id': '8', 'books': 1500, 'friends': 1},
                                                     {'id': '9', 'books': 3, 'friends': 20}])
        first, unlinked = profile['quotes']
        self.assertEqual(first, {'id': '555', 'text': 'A synthetic line.', 'author': 'Some Author', 'author_id': '42',
                                 'work_id': '900', 'likes': 1001, 'tags': ['books', 'time']})
        self.assertEqual((unlinked['author'], unlinked['author_id'], unlinked['likes']), ('Unlinked Writer', None, 2))

    def test_author_layout(self):
        html = read('user_profile_author_layout.html')
        soup = BeautifulSoup(html, 'lxml')
        self.assertTrue(is_author_layout(soup))
        self.assertFalse(is_author_layout(BeautifulSoup(read('user_profile_extras.html'), 'lxml')))
        self.assertEqual(parse_author_layout(soup, 7), {
            'user_name': 'Example Writer', 'rating': 4.39, 'rating_count': 1319, 'review_count': 24,
            'friend_count': 66, 'follower_count': 2})
        with self.assertRaises(ValueError):
            parse_author_layout(soup, 70)          # stats link to another user's shelves
        profile = parse_profile(html)
        self.assertEqual(profile['shelves'], [{'name': 'to-read', 'count': 148, 'exclusive': True},
                                              {'name': 'read', 'count': 417, 'exclusive': True},
                                              {'name': 'book-club', 'count': 2, 'exclusive': False}])

    def test_missing_sections_are_empty_not_guessed(self):
        profile = parse_profile(read('user.html'))
        self.assertEqual((profile['shelves'], profile['groups'], profile['quotes'], profile['friends_sample']), ([], [], [], []))
        self.assertIsNone(profile['challenge'])
        self.assertIsNone(profile['featured_shelf'])
        self.assertFalse(profile['is_librarian'])


class UpdatesTests(unittest.TestCase):
    def test_events(self):
        events = {e['update_id']: e for e in parse_updates(read('user_updates.html'), 7)}
        self.assertEqual(set(events), {'101', '102', '103', '104', '105', '106', '108', '109', '110', '111', '112', '113'})  # 107 is another user's
        self.assertEqual((events['110']['action'], events['110']['shelf'], events['110']['book_id']),
                         ('shelved', 'physical-tbr', '1010'))
        self.assertEqual([events[i]['action'] for i in ('111', '112', '113')], ['liked_review', 'followed', 'liked_status'])
        self.assertIsNone(events['111']['shelf'])
        self.assertEqual((events['108']['action'], events['108']['book_id']), ('did_not_finish', '1008'))
        self.assertEqual((events['109']['action'], events['109']['book_id']), ('voted', '1009'))
        rated = events['101']
        self.assertEqual((rated['action'], rated['stars'], rated['book_id'], rated['author_id'], rated['book_title']),
                         ('rated', 4.0, '1001', '42', 'Book A'))
        self.assertEqual(rated['event_at'], datetime(2026, 1, 18, 13, 53))
        self.assertTrue(rated['has_text'])
        self.assertEqual(events['102']['stars'], 3.5)          # half-star fill
        self.assertFalse(events['102']['has_text'])
        self.assertEqual((events['103']['action'], events['103']['progress_page']), ('progress', 20))
        self.assertEqual((events['104']['action'], events['104']['stars']), ('currently_reading', None))
        self.assertEqual((events['105']['action'], events['105']['group_id']), ('joined_group', '77'))
        self.assertEqual((events['106']['action'], events['106']['event_at'], events['106']['phrase']),
                         ('other', None, 'did something new'))


    def test_every_action_is_allowed_by_the_latest_check_constraint(self):
        migrations = sorted((Path(__file__).parents[1] / 'db' / 'migrations').glob('*user_book_events*.sql'))
        allowed = set(re.findall(r"'(\w+)'", migrations[-1].read_text().split('ADD CONSTRAINT', 1)[1]))
        self.assertLessEqual({name for _, name in ACTIONS} | {'other'}, allowed)


class YearAndDistributionTests(unittest.TestCase):
    def test_year_in_books_dedupes_and_reports_truncation(self):
        year = parse_year_in_books(read('year_in_books.html'), 2025)
        self.assertEqual({k: year[k] for k in ('found', 'books_read', 'pages_read', 'avg_rating', 'listed', 'entries')},
                         {'found': True, 'books_read': 205, 'pages_read': 1567, 'avg_rating': 3.71, 'listed': 2,
                          'entries': 3})
        self.assertEqual(year['books'], [{'book_id': '2001', 'title': 'Short', 'author_name': 'Writer'},
                                         {'book_id': '2002', 'title': 'Stand by Me', 'author_name': 'Two Writers'}])
        self.assertFalse(parse_year_in_books(read('year_in_books.html'), 2024)['found'])

    def test_year_in_books_earlier_template(self):
        # Earlier years: headerImageContainer__* classes and "NAME'S 2024 BOOKS" instead of the hero heading.
        year = parse_year_in_books(read('year_in_books_2024.html'), 2024)
        self.assertEqual((year['found'], year['books_read'], year['pages_read'], year['avg_rating'], year['listed']),
                         (True, 205, 1567, 3.71, 2))
        self.assertFalse(parse_year_in_books(read('year_in_books_2024.html'), 2023)['found'])

    def test_rating_distribution(self):
        self.assertEqual(parse_rating_distribution(read('rating_distribution.html')), {5: 871, 4: 2339, 3: 0})
        self.assertIsNone(parse_rating_distribution('<html></html>'))

    def test_urls(self):
        self.assertEqual(updates_url(7), 'https://www.goodreads.com/user/delayable_user_show/7')
        self.assertEqual(year_in_books_url(7, 2025), 'https://www.goodreads.com/user/year_in_books/2025/7')
        self.assertEqual(rating_distribution_url(7), 'https://www.goodreads.com/user/rating_distribution/7')


if __name__ == '__main__':
    unittest.main()
