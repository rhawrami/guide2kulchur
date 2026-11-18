"""Gap discovery without book-page requests: sitemap diffs and listing-card candidates.

Book pages are the scarce, challenge-prone resource. These helpers find and rank new IDs
from sitemaps (authors/users) and public listing pages (shelves, author book lists), so
book-page fetches can be spent only on the highest-value missing candidates.
"""
from array import array
from bisect import bisect_left
import gzip
from pathlib import Path
import re
from urllib.parse import urljoin, urlparse
import xml.etree.ElementTree as ET

from bs4 import BeautifulSoup

from .sources import file_ids, normalize_id

GOODREADS_HOSTS = ('www.goodreads.com', 'goodreads.com')


def goodreads_url(value):
    parsed = urlparse(value)
    if parsed.scheme != 'https' or parsed.hostname not in GOODREADS_HOSTS:
        raise ValueError(f'Expected an HTTPS Goodreads URL, got {value[:100]!r}')
    return value


# Sitemaps ---------------------------------------------------------------------------

def sitemap_entries(content):
    """(loc, lastmod) pairs from a sitemap or sitemap index; accepts gzip bytes or text."""
    if isinstance(content, bytes) and content.startswith(b'\x1f\x8b'):
        content = gzip.decompress(content)
    entries = []
    for node in ET.fromstring(content).iter():
        if node.tag.rsplit('}', 1)[-1] in ('url', 'sitemap'):
            values = {child.tag.rsplit('}', 1)[-1]: (child.text or '').strip() for child in node}
            if values.get('loc'):
                entries.append((values['loc'], values.get('lastmod') or None))
    return entries


MAX_ID = 2**63 - 1


class IdSet:
    """Compact sorted membership set for multi-million-ID baselines (8 bytes per ID).

    Values outside the signed 64-bit range cannot be Goodreads IDs (old lists contain a few
    junk digit runs); they are skipped and counted in `skipped`.
    """
    def __init__(self, values=()):
        values = {int(value) for value in values}
        valid = {value for value in values if 0 <= value <= MAX_ID}
        self.skipped = len(values) - len(valid)
        self.values = array('q', sorted(valid))

    @classmethod
    def from_files(cls, paths, kind):
        values = set()
        for path in paths:
            values.update(int(normalize_id(value, kind)) for value in file_ids(path))
        return cls(values)

    def __contains__(self, value):
        value = int(value)
        index = bisect_left(self.values, value)
        return index < len(self.values) and self.values[index] == value

    def __len__(self):
        return len(self.values)


def sitemap_ids(entries, kind):
    """IDs (and the latest lastmod per ID) from a child sitemap's URL entries."""
    found = {}
    for loc, lastmod in entries:
        try:
            identifier = normalize_id(loc.replace('http://', 'https://', 1), kind)
        except ValueError:
            continue
        if identifier not in found or (lastmod and (found[identifier] or '') < lastmod):
            found[identifier] = lastmod
    return found


def write_ids(path, ids):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    opener = gzip.open if path.suffix == '.gz' else open
    temporary = path.with_name('.' + path.name + '.tmp')
    with opener(temporary, 'wt') as output:
        for identifier in ids:
            output.write(f'{identifier}\n')
    temporary.replace(path)


# Listing cards ----------------------------------------------------------------------

NUMBER = r'(\d[\d,]*)'


def _int(value):
    return int(value.replace(',', '')) if value else None


def _card_fields(text):
    text = re.sub(r'\s+', ' ', text)
    avg = re.search(r'avg rating\s+(\d+(?:\.\d+)?)|(\d+(?:\.\d+)?)\s+avg rating', text)
    ratings = re.search(NUMBER + r'\s+ratings?\b', text)
    year = re.search(r'(?:published|expected publication)\s+(\d{4})', text)
    shelved = re.search(r'shelved\s+' + NUMBER + r'\s+times?', text)
    editions = re.search(NUMBER + r'\s+editions?\b', text)
    return {
        'avg_rating': float(next(group for group in avg.groups() if group)) if avg else None,
        'ratings_count': _int(ratings.group(1)) if ratings else None,
        'published_year': int(year.group(1)) if year else None,
        'expected': bool(re.search(r'expected publication', text)),
        'shelved_count': _int(shelved.group(1)) if shelved else None,
        'editions': _int(editions.group(1)) if editions else None,
    }


def _id_from_href(href, kind, base):
    try:
        return normalize_id(urljoin(base, href or ''), kind)
    except ValueError:
        return None


def parse_listing_cards(html, source_url):
    """Book cards from legacy shelf, author-list and genre pages.

    Shelf (`div.elementList`) and author-list (`tr[itemtype*=Book]`) cards carry ratings,
    average and publication year. Cover-only genre grids yield IDs with unknown counts.
    """
    base = 'https://www.goodreads.com/'
    soup = BeautifulSoup(html, 'lxml')
    containers = soup.select('div.elementList') or soup.select('tr[itemtype*="schema.org/Book"]')
    cards = []
    seen = set()
    if containers:
        for container in containers:
            title = container.select_one('a.bookTitle')
            book_id = _id_from_href(title.get('href') if title else None, 'book', base)
            if not book_id or book_id in seen:
                continue
            seen.add(book_id)
            author = container.select_one('a.authorName')
            for removable in container.select('script, form, .wtrButtonContainer'):
                removable.decompose()
            cards.append({'book_id': book_id, 'title': title.get_text(' ', strip=True),
                          'author_id': _id_from_href(author.get('href') if author else None, 'author', base),
                          'author_name': author.get_text(' ', strip=True) if author else None,
                          **_card_fields(container.get_text(' ', strip=True)),
                          'source': source_url, 'rank': len(cards) + 1})
    if cards:
        return cards
    # Cover-only grids (and pages whose list containers hold no book cards).
    for link in soup.select('a[href*="/book/show/"]'):
        book_id = _id_from_href(link.get('href'), 'book', base)
        if book_id and book_id not in seen:
            seen.add(book_id)
            image = link.find('img')
            cards.append({'book_id': book_id, 'title': image.get('alt') if image else None,
                          'author_id': None, 'author_name': None, **_card_fields(''),
                          'source': source_url, 'rank': len(cards) + 1})
    return cards


def merge_cards(cards):
    """One candidate per book ID: highest observed counts, all provenance retained."""
    merged = {}
    for card in cards:
        candidate = merged.setdefault(card['book_id'], {
            key: value for key, value in card.items() if key not in ('source', 'rank')} | {'sources': []})
        for key, value in card.items():
            if key in ('source', 'rank', 'book_id'):
                continue
            if key in ('ratings_count', 'shelved_count', 'editions'):
                if value is not None and (candidate.get(key) is None or value > candidate[key]):
                    candidate[key] = value
            elif candidate.get(key) is None and value is not None:
                candidate[key] = value
        source = {'url': card['source'], 'rank': card['rank']}
        if source not in candidate['sources']:
            candidate['sources'].append(source)
    return list(merged.values())


def rank_candidates(candidates, *, since_year, min_ratings=1, per_source=0, limit=None):
    """Rank missing book candidates by rating count (NOT star rating).

    Returns (ranked, held). Held candidates have unknown counts/years; they are kept for
    review rather than dropped or fetched blindly. `per_source` guarantees each source's
    top entries a slot so very recent releases are not all crowded out by bestsellers.
    """
    eligible, held = [], []
    for candidate in candidates:
        year, ratings = candidate.get('published_year'), candidate.get('ratings_count')
        if year is None or ratings is None:
            held.append({**candidate, 'held_reason': 'unknown publication year' if year is None else 'unknown rating count'})
        elif year >= since_year and ratings >= min_ratings:
            eligible.append(candidate)
    order = lambda c: (-c['ratings_count'], -(c.get('shelved_count') or 0), int(c['book_id']))
    eligible.sort(key=order)
    quota, seen = [], set()
    if per_source:
        by_source = {}
        for candidate in eligible:
            for source in candidate['sources']:
                by_source.setdefault(source['url'], []).append(candidate)
        for url in sorted(by_source):
            for candidate in by_source[url][:per_source]:
                if candidate['book_id'] not in seen:
                    quota.append({**candidate, 'selected_by': 'per-source quota'})
                    seen.add(candidate['book_id'])
    rest = [{**c, 'selected_by': 'rating count'} for c in eligible if c['book_id'] not in seen]
    if limit is not None:
        # Quota slots are guaranteed first; remaining slots go to the highest rating counts.
        quota = sorted(quota, key=order)[:limit]
        rest = rest[:max(0, limit - len(quota))]
    chosen = sorted(quota + rest, key=order)
    for position, candidate in enumerate(chosen, 1):
        candidate['priority'] = position
    return chosen, held
