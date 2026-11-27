"""Parsers for public, logged-out Goodreads user pages (static HTML only).

profile           /user/show/{id}                          extra fields the legacy parser skips
updates           /user/delayable_user_show/{id}           the "Recent Updates" fragment the profile
                                                           page loads with one GET (no interaction)
year_in_books     /user/year_in_books/{year}/{id}          books marked read that year (at most 99 shown)
rating_distribution /user/rating_distribution/{id}         the user's 5..1 star rating counts

Every parser is pure (HTML text in, plain data out) and returns None/empty values instead of
guessing when markup is missing. Timestamps are naive: Goodreads does not state their zone.
"""
from datetime import datetime
import re
from urllib.parse import parse_qs, unquote, urlparse

from bs4 import BeautifulSoup

BASE = 'https://www.goodreads.com'
_NUMBER = r'(\d[\d,]*)'
_SPACE = re.compile(r'\s+')


def profile_url(user_id):
    return f'{BASE}/user/show/{user_id}'


def updates_url(user_id):
    return f'{BASE}/user/delayable_user_show/{user_id}'


def year_in_books_url(user_id, year):
    return f'{BASE}/user/year_in_books/{int(year)}/{user_id}'


def rating_distribution_url(user_id):
    return f'{BASE}/user/rating_distribution/{user_id}'


def _text(node):
    return _SPACE.sub(' ', node.get_text(' ', strip=True)).strip() if node else ''


def _int(value):
    return int(value.replace(',', '')) if value else None


def _id(href, kind):
    match = re.search(rf'/{kind}/show/(\d+)', href or '')
    return match.group(1) if match else None


def _box(soup, pattern):
    for heading in soup.find_all('h2'):
        if re.search(pattern, _text(heading), re.I):
            return heading.find_parent('div', class_=re.compile(r'\bbigBox\b'))
    return None


# Profile -------------------------------------------------------------------------------

def parse_title(title, name=None):
    """'Name (handle) - Location (1,234 books)' -> handle, location, total books."""
    title = _SPACE.sub(' ', title or '').strip()
    rest = title[len(name):].strip() if name and title.startswith(name.strip()) else None
    pattern = r'^(?:\((?P<handle>[^()]*)\))?\s*(?:-\s*(?P<location>.*?))?\s*\((?P<books>[\d,]+) books?\)$'
    match = re.match(pattern, rest) if rest is not None else None
    if not match and ' - ' in title:  # name unknown or altered: the first ' - ' separates the location
        match = re.match(r'^.*?(?:\((?P<handle>[^()]*)\))?\s+-\s+(?P<location>.*?)\s*\((?P<books>[\d,]+) books?\)$', title)
    if not match:
        books = re.search(r'\((?P<books>[\d,]+) books?\)$', title)
        return {'handle': None, 'location': None, 'total_books': _int(books.group('books')) if books else None}
    return {'handle': (match.group('handle') or '').strip() or None,
            'location': (match.group('location') or '').strip() or None,
            'total_books': _int(match.group('books'))}


def parse_shelves(soup):
    shelves = []
    container = soup.find('div', id='shelves')
    if container:
        links = container.select('a.userShowPageShelfListItem')
    else:   # author layout: a plain "Name's Bookshelves" box (a partial list)
        box = _box(soup, r"Bookshelves$")
        links = box.select('a[href*="/review/list/"]') if box else []
    for link in links:
        query = parse_qs(urlparse(link.get('href', '')).query)
        kind = 'shelf' if 'shelf' in query else 'tag' if 'tag' in query else None
        count = re.search(r'\(' + _NUMBER + r'\)\s*$', _text(link))
        if kind and query[kind][0]:
            shelves.append({'name': unquote(query[kind][0]), 'count': _int(count.group(1)) if count else None,
                            'exclusive': kind == 'shelf'})
    return shelves


def parse_badges(soup):
    stats = soup.find('div', class_='profilePageUserStatsInfo')
    if not stats:
        return {'is_librarian': False, 'ranks': [], 'photo_count': None}
    ranks = []
    for link in stats.find_all('a', id=re.compile(r'^tl_')):
        match = re.match(r'#' + _NUMBER + r'\s+(.+)$', _text(link))
        if match:
            ranks.append({'rank': _int(match.group(1)), 'list': match.group(2)})
    photos = next((re.search(r'\(' + _NUMBER + r'\)', _text(a)) for a in stats.find_all('a')
                   if 'more photos' in _text(a)), None)
    return {'is_librarian': bool(stats.find('a', href=re.compile(r'^/librarian/user/'))),
            'ranks': ranks, 'photo_count': _int(photos.group(1)) if photos else None}


def parse_challenge(soup):
    module = soup.find('div', class_='userChallenge')
    if not module:
        return None
    heading = _box(soup, r'\d{4} Reading Challenge')
    year = re.search(r'(\d{4}) Reading Challenge', _text(heading.find('h2'))) if heading else None
    progress = re.search(r'has read ' + _NUMBER + r' of ' + _NUMBER + r' books?', _text(module))
    if not progress:
        return None
    return {'year': int(year.group(1)) if year else None, 'read': _int(progress.group(1)),
            'goal': _int(progress.group(2))}


def parse_featured_shelf(soup):
    box = soup.find('div', id='featured_shelf')
    link = box.find('h2').find('a') if box and box.find('h2') else None
    if not link:
        return None
    query = parse_qs(urlparse(link.get('href', '')).query)
    values = query.get('shelf') or query.get('tag')
    return unquote(values[0]) if values else None


def parse_groups(soup):
    groups = []
    for link in soup.select('a.groupName[href*="/group/show/"]'):
        match = re.search(r'/group/show/(\d+)', link['href'])
        members = re.search(_NUMBER + r' members', _text(link.find_next_sibling('span', class_='greyText')))
        if match:
            groups.append({'id': match.group(1), 'name': _text(link), 'members': _int(members.group(1)) if members else None})
    return groups


def parse_friends(soup):
    friends = []
    for row in soup.select('div.friendName'):
        link = row.find('a', href=True)
        user_id = _id(link['href'], 'user') if link else None
        details = _text(row.find_parent('div', class_='left') or row.parent)
        books = re.search(_NUMBER + r' books?\b', details)
        count = re.search(_NUMBER + r' friends?\b', details)
        if user_id:
            friends.append({'id': user_id, 'books': _int(books.group(1)) if books else None,
                            'friends': _int(count.group(1)) if count else None})
    return friends


def parse_quotes(soup):
    quotes = []
    box = _box(soup, r'Quotes$')
    for quote in box.select('div.quote') if box else []:
        text = quote.find('div', class_='quoteText')
        body = re.search(r'“(.*)”', _text(text)) if text else None
        view = quote.find('a', href=re.compile(r'^/quotes/\d+'))
        likes = re.search(_NUMBER + r' likes?', _text(view)) if view else None
        work = quote.find('a', href=re.compile(r'^/work/quotes/\d+'))
        author = quote.find('span', class_='authorOrTitle')
        image = quote.find('a', class_='leftAlignedImage', href=True)
        quotes.append({
            'id': re.search(r'/quotes/(\d+)', view['href']).group(1) if view else None,
            'text': body.group(1).strip() if body else None,
            'author': _text(author).rstrip(',') or None,
            'author_id': _id(image['href'], 'author') if image else None,
            'work_id': re.search(r'/work/quotes/(\d+)', work['href']).group(1) if work else None,
            'likes': _int(likes.group(1)) if likes else None,
            'tags': [_text(a) for a in quote.select('a[href^="/quotes/tag/"]')],
        })
    return [quote for quote in quotes if quote['text']]


def is_author_layout(soup):
    """Members who are also Goodreads authors can get the author layout ('Name (Author of X)')."""
    return soup.find('h1', class_='authorName') is not None and soup.find('div', class_='profilePageUserStatsInfo') is None


def parse_author_layout(soup, user_id):
    """The legacy columns an author-layout member page still shows; others are absent, not empty."""
    stats = {'user_name': _text(soup.find('h1', class_='authorName')) or None,
             'rating': None, 'rating_count': None, 'review_count': None}
    verified = False
    for line in soup.select('div.leftContainer div.smallText'):
        for link in line.find_all('a'):
            text, href = _text(link), link.get('href', '')
            if match := re.fullmatch(_NUMBER + r' ratings?', text):
                stats['rating_count'] = _int(match.group(1))
                verified = verified or bool(re.match(rf'/review/list/{re.escape(str(user_id))}(\?|$)', href))
            elif match := re.fullmatch(_NUMBER + r' reviews?', text):
                stats['review_count'] = _int(match.group(1))
            elif match := re.fullmatch(r'avg rating:\s*(\d+(?:\.\d+)?)', text):
                stats['rating'] = float(match.group(1))
    if not verified:
        raise ValueError('Author-layout page does not link to this user\'s shelves')
    for key, pattern in (('friend_count', r"Friends \(" + _NUMBER + r"\)$"),
                         ('follower_count', r"Followers \(" + _NUMBER + r"\)$")):
        heading = next((m for h in soup.find_all('h2') if (m := re.search(pattern, _text(h)))), None)
        stats[key] = _int(heading.group(1)) if heading else None
    return stats


def parse_profile(html):
    """Fields from /user/show/{id} that the legacy FalseDmitry/FalseBardiya parser does not keep."""
    soup = BeautifulSoup(html, 'lxml')
    name = soup.find('h1', class_='userProfileName') or soup.find('h1', class_='authorName')
    result = parse_title(_text(soup.title) if soup.title else '', _text(name) or None)
    result.update({
        'shelves': parse_shelves(soup),
        'featured_shelf': parse_featured_shelf(soup),
        'challenge': parse_challenge(soup),
        'groups': parse_groups(soup),
        'friends_sample': parse_friends(soup),
        'quotes': parse_quotes(soup),
        **parse_badges(soup),
    })
    return result


# Recent updates ------------------------------------------------------------------------

_LIKED = r'^(and [\d,]+ other (people|person) )?liked '
ACTIONS = [
    (r'^rated a book', 'rated'),
    (r'^is currently reading', 'currently_reading'),
    (r'^started reading', 'started'),
    (r'^finished reading', 'finished'),
    (r'^has read', 'read'),
    (r'^wants to read', 'want_to_read'),
    (r'^is on page', 'progress'),
    (r'^is \d+% done', 'progress'),
    (r'^reviewed', 'reviewed'),
    (r'^joined the group', 'joined_group'),
    (r'^did not finish', 'did_not_finish'),
    (r'^entered a giveaway', 'entered_giveaway'),
    (r'^voted for', 'voted'),             # Goodreads Choice Awards votes
    (r'^is finished with', 'finished'),
    (r'^is starting\b', 'started'),
    (r'^is reading\b', 'currently_reading'),
    (r'^marked as\b', 'shelved'),          # custom shelf, kept in `shelf`
    # Social activity; "<user> and N other people liked ..." groups several likers in one row.
    (_LIKED + r"(that\b|.*\b(status )?update\b)", 'liked_status'),
    (_LIKED + r'.*\breview\b', 'liked_review'),
    (_LIKED + r'a quote', 'liked_quote'),
    (r'^(made a comment|commented on)', 'commented'),
    (r'^is now following', 'followed'),
    (r'^is now friends with', 'friended'),
    (r'^shared [\d,]+ (highlights?|notes?)', 'shared_highlights'),
    (r'^shared a quote', 'shared_quote'),
    (r'^added a status update', 'status_update'),
]


def _stars(node):
    """Sum star fills (p10 = full, p6 = partial) and round to the nearest half star."""
    if not node:
        return None
    fills = [int(match.group(1)) for star in node.select('span.staticStar')
             if (match := re.search(r'\bp(\d+)\b', ' '.join(star.get('class', []))))]
    total = round(sum(fills) / 10 * 2) / 2 if fills else 0
    return total if total >= 0.5 else None


def _event_time(value):
    try:
        return datetime.strptime(_SPACE.sub(' ', value or '').strip(), '%B %d, %Y %H:%M')
    except ValueError:
        return None


def parse_updates(html, user_id):
    """Recent Updates rows -> events. Rows for other users are ignored; '_2' rows are text continuations."""
    soup = BeautifulSoup(html, 'lxml')
    events, by_id = [], {}
    for row in soup.select('tr.update[id]'):
        match = re.fullmatch(r'update_(\d+)(?:_\d+)?', row['id'])
        if not match:
            continue
        update_id = match.group(1)
        if row['id'] != f'update_{update_id}':
            if update_id in by_id:
                by_id[update_id]['has_text'] = True
            continue
        action_node = row.find('div', class_='updateAction')
        actor = action_node.find('strong') if action_node else None
        if not actor or _id((actor.find('a') or {}).get('href'), 'user') != str(user_id):
            continue
        phrase = _text(action_node)[len(_text(actor)):].strip()
        action = next((name for pattern, name in ACTIONS if re.match(pattern, phrase)), 'other')
        book = row.find(attrs={'data-resource-type': 'Book', 'data-resource-id': True})
        title = row.find('a', class_='bookTitle')
        author = row.find('a', class_='authorName', href=True)
        page = re.match(r'^is on page ' + _NUMBER, phrase)
        percent = re.match(r'^is (\d+)% done', phrase)
        group = action_node.find('a', href=re.compile(r'/group/show/\d+'))
        shelf = re.match(r'^marked as (\S+)', phrase) if action == 'shelved' else None
        event = {
            'update_id': update_id, 'user_id': str(user_id), 'event_at': _event_time(row.get('data-timestamp')),
            'action': action, 'book_id': book['data-resource-id'] if book else None,
            'book_title': _text(title) or None, 'author_id': _id(author['href'], 'author') if author else None,
            'author_name': _text(author) or None,
            'stars': _stars(action_node.find('span', class_='staticStars')) if action in ('rated', 'reviewed') else None,
            'progress_page': _int(page.group(1)) if page else None,
            'progress_percent': int(percent.group(1)) if percent else None,
            'group_id': re.search(r'/group/show/(\d+)', group['href']).group(1) if group else None,
            'shelf': shelf.group(1)[:100] if shelf else None,
            'has_text': False, 'phrase': phrase[:120] if action == 'other' else None,
        }
        events.append(event)
        by_id[update_id] = event
    return events


# Year in Books -------------------------------------------------------------------------

def parse_year_in_books(html, year):
    """Books shown as read in one year. The page shows at most 99 covers (`entries`, before de-duplication):
    entries == 99 with books_read > entries means capped; small gaps are Goodreads' own count (re-reads)."""
    soup = BeautifulSoup(html, 'lxml')
    text = _text(soup)
    books, seen = [], set()
    nodes = soup.select('div.bookCovers [data-resource-type="Book"][data-resource-id]')
    for node in nodes:
        book_id = node['data-resource-id']
        if book_id in seen:
            continue
        seen.add(book_id)
        image = node.find('img', title=True)
        title, _, author = (image['title'] if image else '').rpartition(' by ')
        books.append({'book_id': book_id, 'title': title or None, 'author_name': author or None})
    # Current years use heroImageContainer__*, earlier years (e.g. 2024) headerImageContainer__*.
    counts = {_text(box.find('div', class_=re.compile(r'ImageContainer__countLabel$'))):
              _text(box.find('div', class_=re.compile(r'ImageContainer__count$')))
              for box in soup.find_all('div', class_=re.compile(r'^(hero|header)ImageContainer__avatarOrCount$'))
              if box.find('div', class_=re.compile(r'ImageContainer__countLabel$'))}
    read = re.fullmatch(_NUMBER, counts.get('books read') or counts.get('book read') or '')
    pages = re.fullmatch(_NUMBER, counts.get('pages read') or counts.get('page read') or '')
    average = re.search(rf'average rating for {int(year)}\s+(\d(?:\.\d+)?)', text)
    # '2025 Year in Books' (current template) or "NAME'S 2024 BOOKS" (earlier years).
    shown = re.search(rf'\b{int(year)} Year in Books\b|\b{int(year)} BOOKS\b', text)
    return {'year': int(year), 'found': bool(shown), 'books_read': _int(read.group(1)) if read else None,
            'pages_read': _int(pages.group(1)) if pages else None,
            'avg_rating': float(average.group(1)) if average else None,
            'books': books, 'listed': len(books), 'entries': len(nodes)}


# Rating distribution -------------------------------------------------------------------

def parse_rating_distribution(html):
    """{5: n5, 4: n4, ..., 1: n1}, or None when the table is absent."""
    table = BeautifulSoup(html, 'lxml').find('table', id='rating_distribution')
    if not table:
        return None
    counts = {}
    for row in table.find_all('tr'):
        stars = re.match(r'(\d)', _text(row.find('th')))
        count = re.search(r'\(' + _NUMBER + r'\)', _text(row))
        if stars and count:
            counts[int(stars.group(1))] = _int(count.group(1))
    return counts or None
