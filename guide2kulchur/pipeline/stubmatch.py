"""Map book_stubs (books seen in re-pulled feeds / Year in Books but not in alexandria) to an
alexandria edition of the same work, offline, by normalized title + author.

Keys, strongest first: (title, author_id) when the feed gave an author ID; (title, author name);
(title before ':', author name). A stub takes the first key that has any candidate. It matches
only if that key's candidates are a single work (alexandria.sim_books_url_id); otherwise it stays
unmatched rather than guessed. The stored edition is the one edition_exclusions keeps.
"""
from collections import defaultdict
import re
import unicodedata

METHODS = ('title_author_id', 'title_author', 'short_title_author')
_SERIES = re.compile(r'\s*\([^()]*#\s*[\d.\-–]+\)\s*$')     # "(The Series, #2)" / "(Series #1-3)"
_WORD = re.compile(r'[\W_]+')


def title_key(title):
    title = unicodedata.normalize('NFKC', _SERIES.sub('', title or '')).casefold().replace('&', ' and ')
    return _WORD.sub(' ', title).strip() or None


def author_key(name):
    """'J. R. R. Tolkien' and 'J.R.R. Tolkien' -> 'jrrtolkien'."""
    return _WORD.sub('', unicodedata.normalize('NFKC', name or '').casefold()) or None


def stub_keys(title, author_id, author_name):
    full, author = title_key(title), author_key(author_name)
    keys = []
    if full and author_id:
        keys.append(('title_author_id', (full, 'id', str(author_id))))
    if full and author:
        keys.append(('title_author', (full, 'name', author)))
        short = title_key(title.split(':', 1)[0]) if ':' in (title or '') else None
        if short and short != full:
            keys.append(('short_title_author', (short, 'name', author)))
    return keys


def book_keys(title, author, author_id):
    full, name = title_key(title), author_key(author)
    if not full:
        return []
    return ([(full, 'id', str(author_id))] if author_id else []) + ([(full, 'name', name)] if name else [])


class Matcher:
    def __init__(self, stubs):
        """stubs: iterable of (book_id, title, author_id, author_name)."""
        self.plan, self.wanted = {}, set()
        for book_id, title, author_id, author_name in stubs:
            if keys := stub_keys(title, author_id, author_name):
                self.plan[book_id] = keys
                self.wanted.update(key for _, key in keys)
        self.candidates = defaultdict(dict)    # key -> {work: (rank, book_id)}
        self.offered = 0

    def offer(self, book_id, title, author, author_id, work, rating_count, keep=None):
        """One alexandria row; `keep` is edition_exclusions' kept edition for an excluded book."""
        self.offered += 1
        for key in book_keys(title, author, author_id):
            if key not in self.wanted:
                continue
            chosen = keep or book_id
            rank = (keep is None, rating_count or 0)     # a kept edition first, then the most rated
            works = self.candidates[key]
            current = works.get(work or book_id)
            if current is None or rank > current[0]:
                works[work or book_id] = (rank, chosen)

    def matches(self):
        """{stub book_id: (alexandria book_id, method)} and counts by outcome."""
        found, outcomes = {}, defaultdict(int)
        for stub, keys in self.plan.items():
            outcome = 'none'
            for method, key in keys:
                works = self.candidates.get(key)
                if not works:
                    continue
                if len(works) == 1:
                    found[stub] = (next(iter(works.values()))[1], method)
                    outcome = method
                else:
                    outcome = 'ambiguous'
                break
            outcomes[outcome] += 1
        return found, dict(outcomes)
