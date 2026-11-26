"""Edition exclusion list: keep one representative edition per Goodreads work.

`alexandria.sim_books_url_id` is the Goodreads work ID. Engagement stats (ratings, reviews,
shelvings) are work-level and repeated on every edition, so training data should keep one
row per work. The output lists every other book_id with a reason:

extra_edition         another edition of a work whose kept edition is `keep_book_id`
uncombined_duplicate  the kept edition of a small work that duplicates a much larger work by
                      the same author with the same title (Goodreads never combined them)

keep_book_id is the kept edition of the row's own work (for a duplicate, of the larger work).
A duplicate work's extra editions still point at its kept edition, which is itself excluded;
exclude both reasons to drop that work entirely. Books without a work ID are matched by
author, first-published year and rating-count range, otherwise kept as their own work.
"""
from collections import Counter
from dataclasses import dataclass
import re
import sqlite3

EXTRA_EDITION = 'extra_edition'
UNCOMBINED_DUPLICATE = 'uncombined_duplicate'
ENGLISH = 'English'
_SERIES = re.compile(r'\s*\([^)]*#[^)]*\)\s*$')
_NON_ALNUM = re.compile(r'[\W_]+')


@dataclass(frozen=True)
class Edition:
    book_id: str
    work_id: str | None
    author_id: str | None
    author_rating_count: int | None
    title: str
    lang: str | None
    has_descr: bool
    rating_count: int | None
    first_published: object = None


@dataclass(frozen=True)
class Exclusion:
    book_id: str
    work_id: str | None
    keep_book_id: str
    reason: str


def normalize_title(title):
    """Case, punctuation and a trailing series tag only; subtitles are kept on purpose."""
    return _NON_ALNUM.sub(' ', _SERIES.sub('', title or '').lower()).strip()


def _year(value):
    return getattr(value, 'year', None)


def _id_key(book_id):
    return (0, int(book_id), '') if str(book_id).isdigit() else (1, 0, str(book_id))


def majority_author(editions):
    """Most editions wins; ties go to the more-rated author profile (translators lose)."""
    counts = Counter(e.author_id for e in editions if e.author_id)
    if not counts:
        return None
    popularity = {}
    for e in editions:
        if e.author_id:
            popularity[e.author_id] = max(popularity.get(e.author_id, 0), e.author_rating_count or 0)
    return min(counts, key=lambda a: (-counts[a], -popularity[a], _id_key(a)))


def choose_kept(editions):
    """Majority author, English, has description, freshest stats, lowest ID."""
    author = majority_author(editions)
    return min(editions, key=lambda e: (e.author_id != author, e.lang != ENGLISH, not e.has_descr,
                                        -(e.rating_count or 0), _id_key(e.book_id)))


def group_exclusions(editions):
    """One work's editions -> (kept edition, majority author, exclusions)."""
    kept = choose_kept(editions)
    author = majority_author(editions)
    extras = [Exclusion(e.book_id, e.work_id, kept.book_id, EXTRA_EDITION)
              for e in sorted(editions, key=lambda e: _id_key(e.book_id)) if e.book_id != kept.book_id]
    return kept, author, extras


class WorkIndex:
    """Disk-backed one-row-per-work summary for cross-work checks (bounded memory)."""
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute('PRAGMA journal_mode = OFF')
        self.db.execute('PRAGMA synchronous = OFF')
        self.db.execute('CREATE TABLE works (work_id TEXT PRIMARY KEY, author_id TEXT, nt TEXT, '
                        'rc INTEGER, lo INTEGER, hi INTEGER, year INTEGER, keep TEXT)')

    def add(self, work_id, author_id, kept, editions=()):
        # lo/hi: the work's rating counts across editions, captured at different times.
        counts = [e.rating_count for e in editions if e.rating_count] or [kept.rating_count or 0]
        self.db.execute('INSERT INTO works VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                        (work_id, author_id, normalize_title(kept.title), kept.rating_count or 0,
                         min(counts), max(counts), _year(kept.first_published), kept.book_id))

    def finish(self):
        self.db.execute('CREATE INDEX works_title ON works (author_id, nt)')
        self.db.execute('CREATE INDEX works_year ON works (author_id, year)')
        self.db.commit()

    def uncombined_duplicates(self, ratio, min_anchor):
        """Within (author, exact normalized title): works with <= ratio of the largest work's ratings."""
        rows = self.db.execute('''SELECT author_id, nt, work_id, rc, keep FROM works
            WHERE nt <> '' AND author_id IS NOT NULL AND (author_id, nt) IN (
                SELECT author_id, nt FROM works WHERE nt <> '' AND author_id IS NOT NULL
                GROUP BY 1, 2 HAVING count(*) > 1)
            ORDER BY author_id, nt, rc DESC, work_id''')
        anchor_key = anchor = None
        for author_id, nt, work_id, rc, keep in rows:
            if (author_id, nt) != anchor_key:
                anchor_key, anchor = (author_id, nt), (rc, keep)
                continue
            if anchor[0] >= min_anchor and rc <= anchor[0] * ratio:
                yield Exclusion(keep, work_id, anchor[1], UNCOMBINED_DUPLICATE)

    def match_orphan(self, edition, tolerance):
        """Fingerprint an edition without a work ID: same author and first-published year,
        rating count within `tolerance` of the counts captured for that work's editions
        (work-level stats are repeated on every edition, but captures drift over time)."""
        if not (edition.author_id and edition.first_published and edition.rating_count):
            return None
        rc = edition.rating_count
        row = self.db.execute('''SELECT work_id, keep FROM works WHERE author_id = ? AND year = ?
            AND ? BETWEEN lo * (1 - ?) AND hi * (1 + ?) ORDER BY abs(rc - ?), work_id LIMIT 1''',
                              (edition.author_id, _year(edition.first_published), rc, tolerance, tolerance,
                               rc)).fetchone()
        return row

    def close(self):
        self.db.close()


def build(editions, index, stats, *, dup_ratio=0.05, dup_min_anchor=20, orphan_tolerance=0.005):
    """Yield exclusions from editions sorted so each work_id is contiguous (None work IDs
    may appear anywhere); counts accumulate in the `stats` Counter."""
    orphans, group, current = [], [], object()

    def flush():
        if group:
            kept, author, extras = group_exclusions(group)
            index.add(current, author, kept, group)
            stats['works'] += 1
            stats[EXTRA_EDITION] += len(extras)
            return extras
        return []

    for edition in editions:
        stats['books'] += 1
        if edition.work_id is None:
            orphans.append(edition)
            continue
        if edition.work_id != current:
            yield from flush()
            group, current = [], edition.work_id
        group.append(edition)
    yield from flush()
    index.finish()
    for exclusion in index.uncombined_duplicates(dup_ratio, dup_min_anchor):
        stats[UNCOMBINED_DUPLICATE] += 1
        yield exclusion
    for edition in orphans:
        match = index.match_orphan(edition, orphan_tolerance)
        if match:
            stats['orphans_matched'] += 1
            stats[EXTRA_EDITION] += 1
            yield Exclusion(edition.book_id, match[0], match[1], EXTRA_EDITION)
        else:
            stats['orphans_kept'] += 1
