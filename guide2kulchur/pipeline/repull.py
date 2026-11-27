"""Re-pull existing users: profile, Recent Updates, rating distribution, and Year in Books.

Every GET goes through one global pacer (Client.pace), so --rate is the true request rate
across all workers. Workers stream users continuously (no idle batch tails); finished users
are committed every --batch-size users, one transaction per batch, and only then marked done
in the local checkpoint. A challenge/rate limit stops new requests at once; unfinished users
stay pending. Preview by default; --fetch-only fetches without writing; --write writes.
Exit codes: 0 done, 1 error, 2 challenge/rate limit (stop), 3 database unavailable (resumable).
"""
import argparse
import asyncio
from collections import Counter
from datetime import date, datetime, timedelta, timezone
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import random
import re
from pathlib import Path
from urllib.parse import urlparse
import statistics
import sys
import time
import uuid

import aiohttp
from bs4 import BeautifulSoup
import psycopg
from psycopg.types.json import Jsonb

from guide2kulchur.engineer.recruits import FalseBardiya
from .common import add_database, add_mode, atomic_json, database, nonnegative, positive
from .http import DEFAULT_CHALLENGE_COOLDOWN, Client, ResponseError
from .runner import cooldown_remaining
from .sources import file_ids, normalize_id
from .userpages import (is_author_layout, parse_author_layout, parse_profile, parse_rating_distribution,
                        parse_updates, parse_year_in_books, profile_url, rating_distribution_url, updates_url,
                        year_in_books_url)

MAX_RATE = 5.0            # pages/s agreed for the 2026 pilot; raise only deliberately
TERMINAL = {'success', 'private', 'missing'}
VERSION = 1
LOGGER = 'repull'


class PrivateProfile(Exception):
    pass


# Parsing ------------------------------------------------------------------------------

def legacy_fields(html, user_id):
    """The existing false_dmitry columns, parsed by the legacy FalseBardiya getters."""
    soup = BeautifulSoup(html, 'lxml')
    if soup.find('div', id='privateProfile'):
        raise PrivateProfile(user_id)
    canonical = soup.find('link', rel='canonical', href=True)
    if canonical and (found := re.search(r'/user/show/(\d+)', canonical['href'])) and found.group(1) != str(user_id):
        raise ValueError('Profile page is for a different user')
    main = soup.find('div', class_='mainContentFloat')
    if main is None or main.find('div', class_='leftContainer') is None:
        raise ValueError('Unrecognized profile page')
    if is_author_layout(soup):
        # Only the columns this layout shows (LEGACY_AUTHOR_COLUMNS); the rest keep their 2025 values.
        data = {'user_id': str(user_id), 'layout': 'author', **parse_author_layout(soup, user_id)}
    else:
        user = FalseBardiya()
        user.user_url = profile_url(user_id)
        user._soup, user._info_main = soup, main
        user._info_left = main.find('div', class_='leftContainer')
        user._info_right = main.find('div', class_='rightContainer')
        data = user.get_all_data()
    if data.get('user_id') != str(user_id) or not data.get('user_name'):
        raise ValueError('Parser returned missing or mismatched required fields')
    # Same sanitizing as BatchUserPuller: domain types reject these values.
    for key, value in data.items():
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value < 0:
            data[key] = None
    if isinstance(data.get('rating'), (int, float)) and not 1 <= data['rating'] <= 5:
        data['rating'] = None
    return data


def read_shelf_count(profile):
    return next((shelf['count'] for shelf in profile['shelves'] if shelf['name'] == 'read'), None)


# Fetching -----------------------------------------------------------------------------

class Metrics:
    def __init__(self):
        self.requests = []      # (seconds since start, page kind, status, latency seconds, redirects, bytes)
        self.started = time.monotonic()
        self.paused = 0.0

    def add(self, kind, status, latency, redirects=0, size=0):
        self.requests.append((round(time.monotonic() - self.started, 2), kind, status, round(latency, 3), redirects, size))

    def summary(self):
        elapsed = time.monotonic() - self.started
        hits = len(self.requests) + sum(r[4] for r in self.requests)   # every HTTP request, redirects included
        latencies = sorted(r[3] for r in self.requests if r[2] == 200)
        quantile = lambda q: latencies[min(len(latencies) - 1, int(q * len(latencies)))] if latencies else None
        return {
            'requests': len(self.requests), 'http_requests': hits, 'elapsed_s': round(elapsed, 1), 'paused_s': round(self.paused, 1),
            'rate_overall': round(hits / elapsed, 3) if elapsed else None,
            'rate_active': round(hits / max(1e-9, elapsed - self.paused), 3) if elapsed else None,
            'statuses': dict(Counter(str(r[2]) for r in self.requests)),
            'by_page': dict(Counter(r[1] for r in self.requests)),
            'redirects': sum(r[4] for r in self.requests),
            'latency_p50': quantile(0.5), 'latency_p95': quantile(0.95),
            'latency_mean': round(statistics.fmean(latencies), 3) if latencies else None,
            'mean_kb': {kind: round(statistics.fmean(sizes) / 1024, 1) for kind in {r[1] for r in self.requests}
                        if (sizes := [r[5] for r in self.requests if r[1] == kind and r[2] == 200])},
        }


class Retry:
    """Per-user retry budget for network errors/timeouts and 5xx; exponential backoff with jitter.

    Challenges, rate limits and other 4xx are never retried.
    """
    def __init__(self, retries=3, backoff=5.0, log=None):
        self.left, self.used, self.backoff, self.log = retries, 0, backoff, log or logging.getLogger(LOGGER)

    async def wait(self, kind, url, error):
        delay = self.backoff * 2 ** self.used * random.uniform(0.8, 1.2)
        self.left, self.used = self.left - 1, self.used + 1
        self.log.info('RETRY %s %s in %.1fs after %s (retry %s)', kind, urlparse(url).path, delay, error, self.used)
        await asyncio.sleep(delay)


async def get(client, metrics, kind, url, *, allow_missing=False, retry=None, diagnostics=None):
    while True:
        started = time.monotonic()
        try:
            text, found = await client.get_page(url)
            metrics.add(kind, 200, time.monotonic() - started, found.get('redirects', 0), len(text))
            if diagnostics is not None:
                diagnostics.update(found)
            return text
        except ResponseError as exc:
            metrics.add(kind, exc.status, time.monotonic() - started, (exc.diagnostics or {}).get('redirects', 0))
            if allow_missing and exc.missing:
                return None
            if exc.blocked or exc.status < 500:
                raise
            error = exc
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            metrics.add(kind, 'network', time.monotonic() - started)
            error = exc
        if retry is None or retry.left <= 0 or client.blocked:
            raise error
        await retry.wait(kind, url, type(error).__name__ if not isinstance(error, ResponseError) else str(error))


def guess_slug(name):
    """'Rebecca M.' -> 'rebecca-m' (Goodreads' /user/show/{id}-{slug}); None when unsure (non-ASCII)."""
    if not name or not name.isascii():
        return None
    return re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-')[:100] or None


async def collect_user(client, metrics, user_id, years, retry=None, name=None):
    """All pages for one user. Raises PrivateProfile, ResponseError, or a parse/network error.

    With a known name, the profile is requested at its slugged URL: a right guess saves the
    /user/show/{id} -> /user/show/{id}-{slug} redirect; a wrong one is redirected (same cost as no guess).
    """
    guess, diagnostics = guess_slug(name), {}
    try:
        html = await get(client, metrics, 'profile', f'{profile_url(user_id)}-{guess}' if guess else profile_url(user_id),
                         retry=retry, diagnostics=diagnostics)
    except ResponseError as exc:
        if not (guess and exc.missing):
            raise
        guess = None   # never let a guessed URL decide that a user is missing
        html = await get(client, metrics, 'profile', profile_url(user_id), retry=retry, diagnostics=diagnostics)
    found = re.fullmatch(rf'/user/show/{re.escape(str(user_id))}-([^/]+)', diagnostics.get('path') or '')
    slug = {'guess': 'none' if not guess else 'hit' if not diagnostics.get('redirects') else 'miss',
            'actual': found.group(1) if found else None}
    legacy = legacy_fields(html, user_id)
    profile = parse_profile(html)
    updates = await get(client, metrics, 'updates', updates_url(user_id), allow_missing=True, retry=retry)
    events = parse_updates(updates, user_id) if updates else []
    distribution = None
    if legacy.get('rating_count'):
        page = await get(client, metrics, 'rating_distribution', rating_distribution_url(user_id),
                         allow_missing=True, retry=retry)
        distribution = parse_rating_distribution(page) if page else None
    year_books = []
    if read_shelf_count(profile) != 0:   # unknown or positive: the Year in Books pages may have books
        for year in years:
            page = await get(client, metrics, 'year_in_books', year_in_books_url(user_id, year),
                             allow_missing=True, retry=retry)
            if page and (parsed := parse_year_in_books(page, year))['found']:
                year_books.append(parsed)
    return {'user_id': str(user_id), 'fetched_at': datetime.now(timezone.utc), 'legacy': legacy, 'slug': slug,
            'profile': profile, 'events': events, 'rating_dist': distribution, 'year_books': year_books}


# Persistence --------------------------------------------------------------------------

LEGACY_COLUMNS = (('user_name', 'user_name'), ('img_url', 'image_url'), ('rating', 'rating'),
                  ('rating_count', 'rating_count'), ('review_count', 'review_count'),
                  ('favorite_genres', 'favorite_genres'), ('follower_count', 'follower_count'),
                  ('friend_count', 'friend_count'),
                  ('currently_reading_sample_books', 'currently_reading_sample_books'),
                  ('currently_reading_sample_authors', 'currently_reading_sample_authors'),
                  ('featured_shelf_sample_books', 'featured_shelf_sample_books'), ('shelf_names', 'shelves'),
                  ('followings_sample_users', 'followings_sample_users'),
                  ('followings_sample_authors', 'followings_sample_authors'),
                  ('quotes_sample_strings', 'quotes_sample_strings'),
                  ('quotes_sample_author_ids', 'quotes_sample_author_ids'), ('friends_sample', 'friends_sample'),
                  ('cr_recent_update', 'currently_reading_update_time'))

UPDATE_LEGACY = ('UPDATE public.false_dmitry SET '
                 + ', '.join(f'{column} = %s' for column, _ in LEGACY_COLUMNS) + ' WHERE user_id = %s')

# Author-layout member pages ('Name (Author of X)') show only these; other columns are left as they were.
LEGACY_AUTHOR_COLUMNS = (('user_name', 'user_name'), ('rating', 'rating'), ('rating_count', 'rating_count'),
                         ('review_count', 'review_count'), ('follower_count', 'follower_count'),
                         ('friend_count', 'friend_count'))
UPDATE_LEGACY_AUTHOR = ('UPDATE public.false_dmitry SET '
                        + ', '.join(f'{column} = %s' for column, _ in LEGACY_AUTHOR_COLUMNS) + ' WHERE user_id = %s')

UPSERT_PROFILE = '''
INSERT INTO public.user_profiles (user_id, fetched_at, handle, location, total_books, shelves, featured_shelf,
    challenge_year, challenge_read, challenge_goal, is_librarian, ranks, rating_dist, group_ids,
    friends_sample, quotes)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (user_id) DO UPDATE SET fetched_at = EXCLUDED.fetched_at, handle = EXCLUDED.handle,
    location = EXCLUDED.location, total_books = EXCLUDED.total_books, shelves = EXCLUDED.shelves,
    featured_shelf = EXCLUDED.featured_shelf, challenge_year = EXCLUDED.challenge_year,
    challenge_read = EXCLUDED.challenge_read, challenge_goal = EXCLUDED.challenge_goal,
    is_librarian = EXCLUDED.is_librarian, ranks = EXCLUDED.ranks, rating_dist = EXCLUDED.rating_dist,
    group_ids = EXCLUDED.group_ids, friends_sample = EXCLUDED.friends_sample, quotes = EXCLUDED.quotes'''

UPSERT_EVENT = '''
INSERT INTO public.user_book_events (update_id, user_id, event_at, action, book_id, author_id, stars,
    progress_page, progress_percent, group_id, has_text, fetched_at, shelf)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (update_id) DO UPDATE SET stars = EXCLUDED.stars, has_text = EXCLUDED.has_text,
    fetched_at = EXCLUDED.fetched_at, action = EXCLUDED.action, shelf = EXCLUDED.shelf'''

UPSERT_YEAR = '''
INSERT INTO public.user_year_books (user_id, year, books_read, pages_read, avg_rating, book_ids, fetched_at, entries)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (user_id, year) DO UPDATE SET books_read = EXCLUDED.books_read, pages_read = EXCLUDED.pages_read,
    avg_rating = EXCLUDED.avg_rating, book_ids = EXCLUDED.book_ids, fetched_at = EXCLUDED.fetched_at,
    entries = EXCLUDED.entries'''

INSERT_STUBS = '''
INSERT INTO public.book_stubs (book_id, title, author_id, author_name)
SELECT s.book_id, s.title, s.author_id, s.author_name
FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[]) AS s(book_id, title, author_id, author_name)
WHERE NOT EXISTS (SELECT 1 FROM public.alexandria a WHERE a.book_id = s.book_id)
ON CONFLICT (book_id) DO NOTHING'''


def _nonnegative(value):
    return value if isinstance(value, int) and value >= 0 else None


def rows(record):
    """Plain parameter tuples for one user's writes (pure; testable offline)."""
    user_id, fetched_at, legacy, profile = record['user_id'], record['fetched_at'], record['legacy'], record['profile']
    challenge = profile['challenge'] or {}
    distribution = record['rating_dist']
    profile_row = (
        user_id, fetched_at, profile['handle'], profile['location'], _nonnegative(profile['total_books']),
        Jsonb(profile['shelves']), profile['featured_shelf'], challenge.get('year'),
        _nonnegative(challenge.get('read')), _nonnegative(challenge.get('goal')), profile['is_librarian'],
        Jsonb(profile['ranks']), [distribution.get(stars) for stars in range(1, 6)] if distribution else None,
        [group['id'] for group in profile['groups']], Jsonb(profile['friends_sample']),
        Jsonb([{key: quote[key] for key in ('id', 'author_id', 'work_id', 'likes', 'tags')}
               for quote in profile['quotes']]))
    events = [(e['update_id'], user_id, e['event_at'], e['action'], e['book_id'], e['author_id'],
               e['stars'] if e['stars'] and 0.5 <= e['stars'] <= 5 else None, _nonnegative(e['progress_page']),
               e['progress_percent'] if isinstance(e['progress_percent'], int) and 0 <= e['progress_percent'] <= 100 else None,
               e['group_id'], e['has_text'], fetched_at, e.get('shelf')) for e in record['events']]
    years = [(user_id, y['year'], _nonnegative(y['books_read']), _nonnegative(y['pages_read']),
              y['avg_rating'] if y['avg_rating'] is not None and 0 <= y['avg_rating'] <= 5 else None,
              [book['book_id'] for book in y['books']], fetched_at, y.get('entries')) for y in record['year_books']]
    stubs = {}
    for event in record['events']:
        if event['book_id']:
            stubs.setdefault(event['book_id'], (event['book_title'], event['author_id'], event['author_name']))
    for year in record['year_books']:
        for book in year['books']:
            stubs.setdefault(book['book_id'], (book['title'], None, book['author_name']))
    author = legacy.get('layout') == 'author'
    legacy_row = tuple(legacy[key] for _, key in (LEGACY_AUTHOR_COLUMNS if author else LEGACY_COLUMNS)) + (user_id,)
    return {'legacy': None if author else legacy_row, 'legacy_author': legacy_row if author else None,
            'profile': profile_row, 'events': events, 'years': years, 'stubs': stubs}


def persist(conn, records):
    """One transaction per batch: refresh false_dmitry in place and upsert the new tables."""
    prepared = [rows(record) for record in records]
    if not prepared:
        return
    stubs = {}
    for item in prepared:
        for book_id, values in item['stubs'].items():
            stubs.setdefault(book_id, values)
    with conn.transaction(), conn.cursor() as cursor:
        if legacy := [item['legacy'] for item in prepared if item['legacy']]:
            cursor.executemany(UPDATE_LEGACY, legacy)
        if legacy_author := [item['legacy_author'] for item in prepared if item['legacy_author']]:
            cursor.executemany(UPDATE_LEGACY_AUTHOR, legacy_author)
        cursor.executemany(UPSERT_PROFILE, [item['profile'] for item in prepared])
        if events := [event for item in prepared for event in item['events']]:
            cursor.executemany(UPSERT_EVENT, events)
        if years := [year for item in prepared for year in item['years']]:
            cursor.executemany(UPSERT_YEAR, years)
        if stubs:
            ids = sorted(stubs)
            cursor.execute(INSERT_STUBS, (ids, [stubs[i][0] for i in ids], [stubs[i][1] for i in ids],
                                          [stubs[i][2] for i in ids]))


# Selection ----------------------------------------------------------------------------

def sample_users(conn, limit, *, min_ratings, active_since, percent, seed):
    """Random pages of false_dmitry (TABLESAMPLE SYSTEM; bounded I/O) not yet in user_profiles."""
    query = '''SELECT f.user_id FROM public.false_dmitry f TABLESAMPLE SYSTEM (%s) REPEATABLE (%s)
        WHERE f.rating_count >= %s AND (%s::date IS NULL OR f.cr_recent_update >= %s::date)
          AND NOT EXISTS (SELECT 1 FROM public.user_profiles p WHERE p.user_id = f.user_id)
        ORDER BY md5(f.user_id) LIMIT %s'''
    return [row[0] for row in conn.execute(query, (percent, seed, min_ratings, active_since, active_since, limit))]


def user_names(conn, ids):
    """Stored display names (for slug guesses), in bounded chunks."""
    names = {}
    for start in range(0, len(ids), 5000):
        names.update(conn.execute('SELECT user_id, user_name FROM public.false_dmitry WHERE user_id = ANY(%s)',
                                  (ids[start:start + 5000],)).fetchall())
    return names


def known_users(conn, ids, *, skip_done=False):
    query = 'SELECT f.user_id FROM public.false_dmitry f WHERE f.user_id = ANY(%s)'
    if skip_done:
        query += ' AND NOT EXISTS (SELECT 1 FROM public.user_profiles p WHERE p.user_id = f.user_id)'
    found = {row[0] for row in conn.execute(query, (ids,))}
    return [item for item in ids if item in found]


# Run ----------------------------------------------------------------------------------

def pending(state):
    return [item for item in state['ids'] if state['results'].get(item, {}).get('status') not in TERMINAL]


def setup_logging(directory, *, max_bytes=5_000_000, backups=10):
    """Rotating progress (INFO+) and error (ERROR+) logs plus stdout, like the 2025 gen_logger."""
    logger = logging.getLogger(LOGGER)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter('%(asctime)s %(levelname)s := %(message)s', datefmt='%m-%d-%Y %H:%M:%S')
    for handler, level in ((RotatingFileHandler(directory / 'repull_prog.log', maxBytes=max_bytes, backupCount=backups), logging.INFO),
                           (RotatingFileHandler(directory / 'repull_err.log', maxBytes=max_bytes, backupCount=backups), logging.ERROR),
                           (logging.StreamHandler(sys.stdout), logging.INFO)):
        handler.setLevel(level)
        handler.setFormatter(fmt)
        logger.addHandler(handler)
    return logger


async def run(conn, args, state, path, *, client_factory=Client):
    log = logging.getLogger(LOGGER)
    queue = pending(state)[:args.max_users] if args.max_users else pending(state)
    metrics, done, stage = Metrics(), [], {'rate': args.rate, 'concurrency': args.concurrency,
                                           'batch_size': args.batch_size, 'batch_delay': args.batch_delay,
                                           'retries': args.retries, 'years': args.years,
                                           'started_at': datetime.now(timezone.utc).isoformat(), 'users': len(queue)}
    iterator = iter(queue)
    names = user_names(conn, queue) if args.guess_slugs else {}
    cooldown = args.challenge_cooldown if args.challenge_cooldown is not None else DEFAULT_CHALLENGE_COOLDOWN['user']
    counter = {'batch': 0, 'users': 0, 'requests': 0, 'at': time.monotonic()}
    halt = []   # a DB failure: stop taking users, do not acknowledge anything further
    log.info('RUN START %s: %s pending users | rate %s/s | concurrency %s | batch %s | delay %ss | retries %s | years %s',
             path.parent.name, len(queue), args.rate, args.concurrency, args.batch_size, args.batch_delay,
             args.retries, args.years)

    async with client_factory(concurrency=args.concurrency, delay=1 / args.rate, timeout=args.timeout,
                              user_agent=args.user_agent, slack=args.pace_slack) as client:
        def flush(final=False):
            if not done or (len(done) < args.batch_size and not final):
                return
            batch = done[:]
            done.clear()
            started = time.monotonic()
            if args.write:
                persist(conn, [record['data'] for record in batch if record['status'] == 'success'])
            for record in batch:
                state['results'][record['id']] = {k: v for k, v in record.items() if k != 'data'}
            atomic_json(path, state)    # acknowledged only after the DB commit
            # Per-batch progress line, in the spirit of the 2025 logs.
            now, hits = time.monotonic(), len(metrics.requests) + sum(r[4] for r in metrics.requests)
            counter['batch'] += 1
            counter['users'] += len(batch)
            log.info('batch %s: %s users %s | slug hits %s | %s HTTP in %.1fs = %.2f/s | DB %.2fs | run %s/%s users, %.2f users/s',
                     counter['batch'], len(batch), dict(Counter(r['status'] for r in batch)),
                     sum(r.get('slug') == 'hit' for r in batch),
                     hits - counter['requests'], now - counter['at'], (hits - counter['requests']) / max(1e-9, now - counter['at']),
                     now - started, counter['users'], len(queue), counter['users'] / max(1e-9, now - metrics.started))
            counter['requests'], counter['at'] = hits, now
            if args.batch_delay and not final:
                client.hold(args.batch_delay)
                metrics.paused += args.batch_delay

        async def worker():
            for user_id in iterator:
                if client.blocked or halt:
                    return
                retry = Retry(args.retries, args.backoff, log)
                try:
                    data = await collect_user(client, metrics, user_id, args.years, retry, names.get(user_id))
                    record = {'id': user_id, 'status': 'success', 'data': data, 'slug': data['slug']['guess'],
                              'events': len(data['events']), 'years': len(data['year_books'])}
                    if data['slug']['guess'] == 'miss':
                        record['slug_actual'] = data['slug']['actual']   # local diagnostics for the guess rule
                    if layout := data['legacy'].get('layout'):
                        record['layout'] = layout
                    if other := [e['phrase'] for e in data['events'] if e['action'] == 'other']:
                        record['other_phrases'] = other[:5]   # local diagnostics only
                except PrivateProfile:
                    record = {'id': user_id, 'status': 'private'}
                except ResponseError as exc:
                    if exc.blocked:
                        log.critical('BLOCKED on user %s: %s %s', user_id, exc, exc.diagnostics)
                        return   # user stays pending; the run stops below
                    record = ({'id': user_id, 'status': 'missing'} if exc.missing
                              else {'id': user_id, 'status': 'failed', 'error': str(exc)})
                except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                    record = {'id': user_id, 'status': 'failed', 'error': type(exc).__name__}
                except Exception as exc:   # parser problems stay visible and retryable later
                    record = {'id': user_id, 'status': 'failed', 'error': f'{type(exc).__name__}: {str(exc)[:200]}'}
                if client.blocked and record['status'] == 'failed':
                    return
                if retry.used:
                    record['retries'] = retry.used
                if record['status'] == 'failed':
                    log.error('FAILED user %s after %s retries: %s', user_id, retry.used, record['error'])
                if halt:
                    return
                done.append(record)
                try:
                    flush()
                except Exception as exc:
                    log.critical('DB WRITE FAILED (%s); stopping. Unacknowledged users stay pending.', type(exc).__name__)
                    halt.append(exc)
                    return

        await asyncio.gather(*(worker() for _ in range(args.concurrency)))
        if halt:
            raise halt[0]
        flush(final=True)
        stage['slug_guesses'] = dict(Counter(state['results'][item].get('slug', 'none') for item in queue
                                             if state['results'].get(item, {}).get('status') == 'success'))
        stage.update(metrics.summary(), finished_at=datetime.now(timezone.utc).isoformat(),
                     outcomes=dict(Counter(state['results'].get(item, {}).get('status', 'pending') for item in queue)))
        if client.blocked:
            now = datetime.now(timezone.utc)
            wait = max(client.blocked.cooldown, cooldown)
            stage['blocked'] = {'status': client.blocked.status, 'diagnostics': client.blocked.diagnostics}
            state.setdefault('access_restrictions', []).append({
                'at': now.isoformat(), 'not_before': (now + timedelta(seconds=wait)).isoformat(),
                'cooldown_seconds': wait, 'status': client.blocked.status, 'diagnostics': client.blocked.diagnostics})
        state.setdefault('stages', []).append(stage)
        atomic_json(path, state)
        with open(path.with_name('requests.jsonl'), 'a') as requests_log:
            for request in metrics.requests:
                requests_log.write(json.dumps(request) + '\n')
    summary = {k: stage[k] for k in ('rate', 'concurrency', 'users', 'http_requests', 'rate_active', 'statuses', 'slug_guesses',
                                     'latency_p50', 'latency_p95', 'outcomes')}
    log.info('RUN END %s: %s', path.parent.name, json.dumps(summary))
    if client.blocked:
        log.critical('STOPPED: %s. Cooldown until %s; review access before --resume.', client.blocked,
                     state['access_restrictions'][-1]['not_before'])
        return 2
    return 0


def parser():
    cli = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument('--ids', nargs='+', help='existing false_dmitry user IDs or profile URLs')
    source.add_argument('--ids-file', type=Path)
    source.add_argument('--sample', type=positive, help='random existing users not yet re-pulled')
    source.add_argument('--resume', type=Path, help='continue a checkpoint (same write mode)')
    cli.add_argument('--min-ratings', type=int, default=100, help='--sample: rating_count floor')
    cli.add_argument('--active-since', type=date.fromisoformat, default=date(2025, 1, 1),
                     help='--sample: cr_recent_update floor')
    cli.add_argument('--sample-percent', type=float, default=0.5, help='--sample: TABLESAMPLE SYSTEM percent')
    cli.add_argument('--seed', type=int, default=2026)
    cli.add_argument('--years', type=int, nargs='*', default=[2025, 2026], help='Year in Books years')
    cli.add_argument('--max-users', type=positive, help='process at most this many pending users this invocation')
    cli.add_argument('--rate', type=float, default=1.0, help=f'requests per second, globally (max {MAX_RATE:g})')
    cli.add_argument('--concurrency', type=positive, default=2, help='users in flight (and HTTP connections)')
    cli.add_argument('--pace-slack', type=float, default=0.2,
                     help='make up event-loop lateness: gaps may shrink to (1 - slack)/rate, the average stays <= rate')
    cli.add_argument('--batch-size', type=positive, default=25, help='users per committed batch')
    cli.add_argument('--batch-delay', type=nonnegative, default=0, help='global pause after each batch, seconds')
    cli.add_argument('--retries', type=int, default=3, choices=range(0, 6),
                     help='per-user retry budget for network errors/timeouts and 5xx, never challenges (default 3)')
    cli.add_argument('--backoff', type=nonnegative, default=5, help='first retry wait; doubles per retry, with jitter')
    cli.add_argument('--no-guess-slugs', dest='guess_slugs', action='store_false',
                     help='request /user/show/{id} instead of guessing /user/show/{id}-{slug} from the stored name')
    cli.add_argument('--skip-done', action='store_true', help='--ids/--ids-file: skip users already in user_profiles')
    cli.add_argument('--log-dir', type=Path, help='rotating logs (default: the checkpoint directory)')
    cli.add_argument('--timeout', type=positive, default=30)
    cli.add_argument('--challenge-cooldown', type=nonnegative)
    cli.add_argument('--ignore-cooldown', action='store_true')
    cli.add_argument('--user-agent')
    cli.add_argument('--checkpoint', type=Path, help='new checkpoint path (default: logs/repull/<run-id>/checkpoint.json)')
    add_database(cli)
    add_mode(cli)
    return cli


def main(argv=None):
    cli = parser()
    args = cli.parse_args(argv)
    if not (0 < args.rate <= MAX_RATE) or not math.isfinite(args.rate):
        cli.error(f'--rate must be in (0, {MAX_RATE:g}]')
    if not 0 <= args.pace_slack < 1:
        cli.error('--pace-slack must be in [0, 1)')
    if not 0 < args.sample_percent <= 100:
        cli.error('--sample-percent must be in (0, 100]')
    if any(not 2006 <= year <= 2100 for year in args.years) or len(set(args.years)) != len(args.years):
        cli.error('--years must be distinct years from 2006')
    if args.resume and args.checkpoint:
        cli.error('--resume and --checkpoint cannot be combined')
    if args.ignore_cooldown and not args.resume:
        cli.error('--ignore-cooldown requires --resume')
    try:
        if args.resume:
            path = args.resume
            state = json.loads(path.read_text())
            if (state.get('version'), state.get('write')) != (VERSION, args.write):
                raise ValueError('Checkpoint version/write mode does not match this run')
            remaining = cooldown_remaining(state)
            if remaining and (args.fetch_only or args.write) and not args.ignore_cooldown:
                raise ValueError(f'Checkpoint is cooling down ({remaining:.0f}s left); wait or pass --ignore-cooldown')
        else:
            path = args.checkpoint or Path('logs/repull') / uuid.uuid4().hex / 'checkpoint.json'
            if path.exists():
                raise ValueError('Checkpoint already exists; use --resume or choose another path')
        with database(args.env_file, write=args.write) as conn:
            if not args.resume:
                if args.sample:
                    ids = sample_users(conn, args.sample, min_ratings=args.min_ratings, active_since=args.active_since,
                                       percent=args.sample_percent, seed=args.seed)
                else:
                    values = args.ids if args.ids is not None else file_ids(args.ids_file)
                    ids = known_users(conn, list(dict.fromkeys(normalize_id(v, 'user') for v in values)),
                                      skip_done=args.skip_done)
                state = {'version': VERSION, 'write': args.write, 'ids': ids, 'results': {},
                         'created_at': datetime.now(timezone.utc).isoformat(),
                         'selection': {'sample': args.sample, 'min_ratings': args.min_ratings,
                                       'active_since': str(args.active_since), 'percent': args.sample_percent,
                                       'seed': args.seed}}
            if not (args.fetch_only or args.write):
                queue = pending(state)
                print(json.dumps({'mode': 'preview', 'pending': len(queue), 'first_ids': queue[:10],
                                  'requests_per_user': f'2-{3 + len(args.years)}'}, indent=2))
                return 0
            atomic_json(path, state)
            setup_logging(args.log_dir or path.parent)
            logging.getLogger(LOGGER).info('checkpoint %s: %s pending', path, len(pending(state)))
            return asyncio.run(run(conn, args, state, path))
    except psycopg.OperationalError as exc:
        # Lost connection / server restart (e.g. AdminShutdown): transient, pending users kept.
        print(f'Database unavailable ({type(exc).__name__}); pending users kept, safe to --resume.', file=sys.stderr)
        return 3
    except psycopg.Error as exc:
        print(f'Database operation failed ({type(exc).__name__}); check local configuration and schema.', file=sys.stderr)
        return 1
    except (ValueError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print('Interrupted; committed batches remain checkpointed. Pending users can be resumed.', file=sys.stderr)
        return 130


if __name__ == '__main__':
    raise SystemExit(main())
