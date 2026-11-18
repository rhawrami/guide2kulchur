"""Discover new IDs without spending book-page requests; preview unless --execute is supplied.

genres   save genre most-read/top-shelved seed lists (legacy Plotinus pages)
sitemap  diff a Goodreads sitemap against baseline ID lists (resumable; stops on challenge)
cards    fetch listing pages (shelves, author book lists) and save card candidates with counts
rank     anti-join card candidates against the DB (read-only) and rank by rating count
"""
import argparse
import asyncio
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import sys

import aiohttp
import psycopg

from guide2kulchur.engineer.plotinus import Plotinus
from guide2kulchur.pipeline.common import add_database, atomic_json, database, nonnegative, output_path, positive
from guide2kulchur.pipeline.discovery import (
    IdSet, goodreads_url, merge_cards, parse_listing_cards, rank_candidates, sitemap_entries, sitemap_ids, write_ids)
from guide2kulchur.pipeline.http import DEFAULT_CHALLENGE_COOLDOWN, CheckedSession, Client, ResponseError
from guide2kulchur.pipeline.runner import cooldown_remaining
from guide2kulchur.pipeline.sources import missing_ids

# Unverified default: confirm with one live request before a large cards run.
AUTHOR_LIST_TEMPLATE = 'https://www.goodreads.com/author/list/{id}?sort=original_publication_year'


def locations(text):
    return [loc for loc, _ in sitemap_entries(text)]


def sitemap_url(value):
    return goodreads_url(value)


class Work:
    """Resumable local state directory (private permissions, atomic JSON)."""
    def __init__(self, path, identity, resume):
        self.path = Path(path)
        self.state_path = self.path / 'state.json'
        if self.state_path.exists():
            if not resume:
                raise ValueError(f'{self.path} already has state; pass --resume to continue it')
            self.state = json.loads(self.state_path.read_text())
            if {key: self.state.get(key) for key in identity} != identity:
                raise ValueError('Saved state does not match this mode/kind/source; choose another --work-dir')
        else:
            if resume:
                raise ValueError(f'No saved state in {self.path}')
            self.path.mkdir(parents=True, exist_ok=True)
            self.path.chmod(0o700)
            self.state = {'version': 1, **identity, 'done': {}, 'created_at': datetime.now(timezone.utc).isoformat()}
            self.save()

    def save(self):
        atomic_json(self.state_path, self.state)

    def check_cooldown(self, ignore):
        remaining = cooldown_remaining(self.state)
        if remaining and not ignore:
            raise ValueError(f'Cooling down after an access restriction until '
                             f'{self.state["access_restrictions"][-1]["not_before"]} ({remaining:.0f}s left); '
                             'wait, or pass --ignore-cooldown deliberately')

    def record_restriction(self, exc, cooldown):
        now = datetime.now(timezone.utc)
        seconds = max(exc.cooldown, cooldown)
        self.state.setdefault('access_restrictions', []).append({
            'at': now.isoformat(), 'not_before': (now + timedelta(seconds=seconds)).isoformat(),
            'cooldown_seconds': seconds, 'status': exc.status, 'diagnostics': exc.diagnostics})
        self.save()


async def fetch(proxy, url, *, binary=False):
    proxy.error = None
    async with proxy.get(goodreads_url(url)) as response:
        return await response.read() if binary else await response.text()


async def genres(args):
    async with Client(delay=args.request_delay, timeout=args.timeout) as client:
        proxy = CheckedSession(client)
        results = {}
        puller = Plotinus()
        method = puller.get_top_shelf if args.shelf == 'top-shelved' else puller.get_most_read_this_week
        for genre in args.genre[:args.limit]:
            proxy.error = None
            values = await method(session=proxy, genre_name=genre, num_attempts=1, see_progress=False)
            if proxy.error:
                raise proxy.error
            if values is None:
                raise ValueError(f'No seed data parsed for {genre}; output not replaced')
            results[genre] = list(dict.fromkeys(values))
        return {'results': results}


async def sitemap(args, work):
    """Fetch child sitemaps once each; keep only IDs absent from every baseline list."""
    baseline = IdSet.from_files(args.baseline, args.kind)
    print(f'Baseline: {len(baseline)} {args.kind} IDs ({baseline.skipped} out-of-range values skipped)', flush=True)
    async with Client(delay=args.request_delay, timeout=args.timeout) as client:
        proxy = CheckedSession(client)
        if work.state.get('children') is None:
            children = [goodreads_url(loc) for loc, _ in sitemap_entries(await fetch(proxy, work.state['index_url']))]
            work.state['children'] = children
            work.save()
        children = work.state['children'][:args.max_pages] if args.max_pages else work.state['children']
        for position, child in enumerate(children):
            if child in work.state['done']:
                continue
            found = sitemap_ids(sitemap_entries(await fetch(proxy, child, binary=True)), args.kind)
            new = sorted((identifier for identifier in found if identifier not in baseline), key=int, reverse=True)
            write_ids(work.path / 'new' / f'{position:05d}.txt', new)
            dates = sorted(value for value in found.values() if value)
            work.state['done'][child] = {'position': position, 'ids': len(found), 'new': len(new),
                                         'lastmod_min': dates[0] if dates else None,
                                         'lastmod_max': dates[-1] if dates else None}
            work.save()
            print(f'{position + 1}/{len(children)} {child}: {len(found)} IDs, {len(new)} new', flush=True)
    return len(children)


def merge_sitemap(work, output):
    ids = set()
    for path in sorted((work.path / 'new').glob('*.txt')):
        ids.update(line.strip() for line in path.read_text().splitlines() if line.strip())
    ordered = sorted(ids, key=int, reverse=True)  # newest (highest) IDs first
    write_ids(output, ordered)
    return len(ordered)


def top_author_urls(args):
    with database(args.env_file) as conn:
        rows = conn.execute('''SELECT author_id FROM public.pound WHERE rating_count >= %s
            ORDER BY rating_count DESC, author_id LIMIT %s''', (args.min_author_ratings, args.top_authors)).fetchall()
    return [args.author_list_template.format(id=row[0]) for row in rows]


async def cards(args, work):
    async with Client(delay=args.request_delay, timeout=args.timeout) as client:
        proxy = CheckedSession(client)
        for position, url in enumerate(work.state['urls']):
            if url in work.state['done']:
                continue
            found, error = None, None
            for _ in range(2):  # one bounded retry for network/server errors, never for challenges
                try:
                    found = parse_listing_cards(await fetch(proxy, url), url)
                    break
                except ResponseError as exc:
                    if exc.blocked:
                        raise
                    error = f'HTTP {exc.status}'
                    if exc.status == 404:
                        break
                except (asyncio.TimeoutError, aiohttp.ClientError) as exc:
                    error = type(exc).__name__
            if found is None:
                # Recorded and skipped; not in `done`, so a later --resume tries it again.
                work.state.setdefault('failed', {})[url] = {'position': position, 'error': error}
                work.save()
                print(f'{position + 1}/{len(work.state["urls"])} {url}: failed ({error})', flush=True)
                continue
            work.state.get('failed', {}).pop(url, None)
            atomic_json(work.path / 'pages' / f'{position:05d}.json', found)
            work.state['done'][url] = {'position': position, 'cards': len(found),
                                       'with_counts': sum(card['ratings_count'] is not None for card in found)}
            work.save()
            print(f'{position + 1}/{len(work.state["urls"])} {url}: {len(found)} cards', flush=True)


def merge_card_pages(work, output, complete):
    found = []
    for path in sorted((work.path / 'pages').glob('*.json')):
        found.extend(json.loads(path.read_text()))
    candidates = merge_cards(found)
    atomic_json(output, {'created_at': datetime.now(timezone.utc).isoformat(), 'complete': complete,
                         'pages': len(work.state['done']), 'candidates': candidates})
    return len(candidates)


def rank(args):
    found = []
    for path in args.input:
        for candidate in json.loads(path.read_text())['candidates']:
            base = {key: value for key, value in candidate.items() if key != 'sources'}
            found.extend({**base, 'source': s['url'], 'rank': s['rank']} for s in candidate['sources'])
    candidates = merge_cards(found)
    ids = [candidate['book_id'] for candidate in candidates]
    with database(args.env_file) as conn:
        missing = set(missing_ids(conn, 'book', ids, len(ids))) if ids else set()
        blacklisted = {row[0] for row in conn.execute(
            "SELECT item_id FROM public.error_id WHERE item_type = 'book' AND item_id = ANY(%s)", (ids,))} if ids else set()
        authors = list(dict.fromkeys(c['author_id'] for c in candidates if c.get('author_id')))
        missing_authors = set(missing_ids(conn, 'author', authors, len(authors))) if authors else set()
    for candidate in candidates:
        if candidate.get('author_id'):
            candidate['author_in_db'] = candidate['author_id'] not in missing_authors
    ranked, held = rank_candidates([c for c in candidates if c['book_id'] in missing], since_year=args.since_year,
                                   min_ratings=args.min_ratings, per_source=args.per_source, limit=args.limit)
    # Historic blacklist entries are not purged, but high-value ones are surfaced for review.
    review = sorted((c for c in candidates if c['book_id'] in blacklisted), key=lambda c: -(c.get('ratings_count') or 0))
    new_authors = list(dict.fromkeys(c['author_id'] for c in ranked if c.get('author_id') and not c.get('author_in_db')))
    prefix = args.output_prefix
    atomic_json(prefix.with_name(prefix.name + '.json'), {
        'created_at': datetime.now(timezone.utc).isoformat(),
        'params': {'since_year': args.since_year, 'min_ratings': args.min_ratings,
                   'per_source': args.per_source, 'limit': args.limit, 'inputs': [str(p) for p in args.input]},
        'counts': {'candidates': len(candidates), 'already_stored_or_blacklisted': len(candidates) - len(missing),
                   'ranked': len(ranked), 'held_for_review': len(held), 'blacklisted_review': len(review),
                   'new_authors': len(new_authors)},
        'ranked': ranked, 'held': held, 'blacklisted_review': review})
    write_ids(prefix.with_name(prefix.name + '_book_ids.txt'), [c['book_id'] for c in ranked])
    write_ids(prefix.with_name(prefix.name + '_new_author_ids.txt'), new_authors)
    return len(ranked), len(held), len(new_authors)


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    subs = parser.add_subparsers(dest='mode', required=True)
    for mode in ('genres', 'sitemap', 'cards'):
        sub = subs.add_parser(mode)
        sub.add_argument('--output', type=Path, required=True)
        sub.add_argument('--request-delay', type=nonnegative, default=5)
        sub.add_argument('--timeout', type=positive, default=30)
        sub.add_argument('--execute', action='store_true', help='enable network requests and write output files')
        sub.add_argument('--overwrite', action='store_true')
        if mode == 'genres':
            sub.add_argument('--limit', type=positive, default=10)
            sub.add_argument('--genre', nargs='+', required=True)
            sub.add_argument('--shelf', choices=('top-shelved', 'most-read'), default='most-read')
            continue
        sub.add_argument('--work-dir', type=Path, help='resumable state directory (default: <output>.work)')
        sub.add_argument('--resume', action='store_true', help='continue the saved state in --work-dir')
        sub.add_argument('--ignore-cooldown', action='store_true')
        sub.add_argument('--challenge-cooldown', type=nonnegative, default=DEFAULT_CHALLENGE_COOLDOWN['author'])
        if mode == 'sitemap':
            sub.add_argument('--kind', choices=('author', 'user', 'book'), required=True)
            sub.add_argument('--index-url', help='default: https://www.goodreads.com/siteindex.<kind>.xml')
            sub.add_argument('--baseline', type=Path, nargs='*', default=[],
                             help='ID lists (text/gzip/JSON) to exclude, e.g. the 2025 sitemap files')
            sub.add_argument('--max-pages', type=positive, help='only the first N child sitemaps (default: all)')
        else:
            sub.add_argument('--url', nargs='*', default=[], help='listing page URLs (shelves, author lists)')
            sub.add_argument('--urls-file', type=Path, help='one listing URL per line')
            sub.add_argument('--top-authors', type=int, default=0,
                             help='add author book-list pages for the N stored authors with most ratings (read-only DB)')
            sub.add_argument('--min-author-ratings', type=int, default=1000)
            sub.add_argument('--author-list-template', default=AUTHOR_LIST_TEMPLATE,
                             help='URL template with {id} (default verified 2026-11-18: 30 cards per page, newest first)')
        add_database(sub)
    sub = subs.add_parser('rank', help='offline ranking plus read-only DB anti-join; no network requests')
    sub.add_argument('--input', type=Path, nargs='+', required=True, help='cards output JSON file(s)')
    sub.add_argument('--output-prefix', type=Path, required=True,
                     help='writes <prefix>.json, <prefix>_book_ids.txt and <prefix>_new_author_ids.txt')
    sub.add_argument('--since-year', type=int, required=True, help='keep candidates published in/after this year')
    sub.add_argument('--min-ratings', type=int, default=1)
    sub.add_argument('--per-source', type=int, default=0, help='guarantee each source its top N candidates')
    sub.add_argument('--limit', type=positive, help='maximum ranked candidates')
    sub.add_argument('--overwrite', action='store_true')
    add_database(sub)
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.mode == 'rank':
        if args.min_ratings < 0 or args.per_source < 0 or not 1900 <= args.since_year <= date.today().year + 2:
            parser.error('invalid --min-ratings, --per-source or --since-year')
        outputs = [args.output_prefix.with_name(args.output_prefix.name + suffix)
                   for suffix in ('.json', '_book_ids.txt', '_new_author_ids.txt')]
        if any(path.exists() for path in outputs) and not args.overwrite:
            parser.error('rank outputs exist; choose another prefix or --overwrite')
        try:
            ranked, held, authors = rank(args)
        except psycopg.Error as exc:
            print(f'Database operation failed ({type(exc).__name__}); check local configuration.', file=sys.stderr)
            return 1
        print(json.dumps({'ranked': ranked, 'held_for_review': held, 'new_authors': authors,
                          'output_prefix': str(args.output_prefix)}))
        return 0
    if args.mode == 'genres' and args.output.suffix != '.json':
        parser.error('genre output must have a .json suffix')
    if args.mode == 'sitemap' and args.output.suffix not in ('.txt', '.gz'):
        parser.error('sitemap output must have a .txt or .gz suffix')
    if args.mode == 'cards':
        if args.output.suffix != '.json':
            parser.error('cards output must have a .json suffix')
        if args.top_authors < 0 or args.min_author_ratings < 0 or '{id}' not in args.author_list_template:
            parser.error('invalid --top-authors, --min-author-ratings or --author-list-template')
        try:
            for url in args.url:
                goodreads_url(url)
            goodreads_url(args.author_list_template.format(id=1))
        except ValueError as exc:
            parser.error(str(exc))
    if not args.execute:
        print(json.dumps({'mode': 'preview', 'operation': args.mode, 'output': str(args.output)}))
        return 0
    if args.output.exists() and not args.overwrite:
        parser.error('output exists; choose another path or --overwrite')
    try:
        if args.mode == 'genres':
            data = asyncio.run(genres(args))
            output_path(args.output, overwrite=args.overwrite).write_text(json.dumps(data, ensure_ascii=False, indent=2))
            print(f'Saved {args.output}')
            return 0
        work_dir = args.work_dir or args.output.with_name(args.output.name + '.work')
        if args.mode == 'sitemap':
            index = goodreads_url(args.index_url or f'https://www.goodreads.com/siteindex.{args.kind}.xml')
            work = Work(work_dir, {'mode': 'sitemap', 'kind': args.kind, 'index_url': index}, args.resume)
            work.check_cooldown(args.ignore_cooldown)
            try:
                asyncio.run(sitemap(args, work))
            except ResponseError as exc:
                if exc.blocked:
                    work.record_restriction(exc, args.challenge_cooldown)
                print(f'{exc}; progress kept in {work.path}', file=sys.stderr)
                return 2 if exc.blocked else 1
            print(f'Saved {merge_sitemap(work, args.output)} new IDs to {args.output}')
            return 0
        if args.resume:
            urls = None
        else:
            urls = list(dict.fromkeys(args.url + (
                [line.strip() for line in args.urls_file.read_text().splitlines() if line.strip()] if args.urls_file else [])
                + (top_author_urls(args) if args.top_authors else [])))
            if not urls:
                parser.error('supply --url, --urls-file or --top-authors')
            for url in urls:
                goodreads_url(url)
        work = Work(work_dir, {'mode': 'cards'}, args.resume)
        if urls is not None:
            work.state['urls'] = urls
            work.save()
        work.check_cooldown(args.ignore_cooldown)
        try:
            asyncio.run(cards(args, work))
        except ResponseError as exc:
            if exc.blocked:
                work.record_restriction(exc, args.challenge_cooldown)
            count = merge_card_pages(work, args.output, complete=False)
            print(f'{exc}; saved {count} partial candidates; progress kept in {work.path}', file=sys.stderr)
            return 2 if exc.blocked else 1
        print(f'Saved {merge_card_pages(work, args.output, complete=True)} candidates to {args.output}')
        return 0
    except psycopg.Error as exc:
        print(f'Database operation failed ({type(exc).__name__}); check local configuration.', file=sys.stderr)
        return 1
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
