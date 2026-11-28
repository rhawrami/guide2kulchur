from pathlib import Path
import unittest

from bs4 import BeautifulSoup

from guide2kulchur.engineer.recruits import FalseBardiya
from guide2kulchur.privateer.recruits import _get_user_stat


class UserCountTests(unittest.TestCase):
    def test_grouped_ratings_and_reviews(self):
        self.assertEqual(_get_user_stat('1,234 ratings', 'num_ratings'), 1234)
        self.assertEqual(_get_user_stat('2,345 reviews', 'num_reviews'), 2345)
        self.assertEqual(_get_user_stat('(4.20 avg)', 'avg_ratings'), 4.2)
        self.assertIsNone(_get_user_stat('unknown ratings', 'num_ratings'))

    def test_singular_followers_and_both_link_classes(self):
        for css in ('actionLink', 'actionLinkLite'):
            with self.subTest(css=css):
                user = FalseBardiya()
                user._soup = BeautifulSoup(f'<div class="rightContainer"><a class="{css}"><span>1</span> person is following Example</a></div>', 'lxml')
                user._info_right = user._soup.find('div', class_='rightContainer')
                self.assertEqual(user.get_follower_count(), 1)
        user._soup = BeautifulSoup('<div class="rightContainer"></div>', 'lxml')
        user._info_right = user._soup.find('div', class_='rightContainer')
        self.assertIsNone(user.get_follower_count())

    def test_friends_sample_name_containing_friend(self):
        from guide2kulchur.privateer.falsedmitry import FalseDmitry
        entry = ('<div><div class="left"><div class="friendName"><a href="/user/show/{id}-x">{name}</a></div>'
                 '{stats}</div></div>')
        html = ('<div class="rightContainer"><div class="clearFloats bigBox">'
                '<h2 class="brownBackground"><a>Example\'s Friends (1,234)</a></h2>'
                '<div class="bigBoxContent containerWithHeaderContent">'
                + entry.format(id=11, name='sydney friend', stats='681 books | 580 friends')
                + entry.format(id=12, name='Two Books', stats='1,203 books | 1 friend')
                + '</div></div></div>')
        user = FalseDmitry()
        user._soup = BeautifulSoup(html, 'lxml')
        user._info_right = user._soup.find('div', class_='rightContainer')
        self.assertEqual([(f['id'], f['num_books'], f['num_friends']) for f in user.get_friends_sample()],
                         [('11', 681, 580), ('12', 1203, 1)])
        self.assertEqual(user.get_friend_count(), 1234)
        bardiya = FalseBardiya()
        bardiya._soup, bardiya._info_right = user._soup, user._info_right
        self.assertEqual(bardiya.get_friends_sample(), ['11', '12'])

    def test_pipeline_does_not_drop_active_users_with_grouped_counts(self):
        html = (Path(__file__).parent / 'fixtures/user.html').read_text()
        html = html.replace('123 ratings', '1,234 ratings').replace('12 reviews', '2,345 reviews')
        html = html.replace('<div class="rightContainer">', '<div class="rightContainer"><a class="actionLinkLite">1,234 people are following</a>')
        user = FalseBardiya()
        user.user_url = 'https://www.goodreads.com/user/show/7'
        user._soup = BeautifulSoup(html, 'lxml')
        user._info_main = user._soup.find('div', class_='mainContentFloat')
        user._info_left = user._info_main.find('div', class_='leftContainer')
        user._info_right = user._info_main.find('div', class_='rightContainer')
        data = user.get_all_data()
        self.assertEqual(data['rating_count'], 1234)
        self.assertEqual(data['review_count'], 2345)
        self.assertEqual(data['follower_count'], 1234)


if __name__ == '__main__':
    unittest.main()
