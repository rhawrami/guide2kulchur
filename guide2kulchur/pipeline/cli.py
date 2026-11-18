"""Command-line collection: preview by default, fetch/write only when requested."""
import argparse
import asyncio
from datetime import date, datetime, timezone
import json
from pathlib import Path
import sys

import psycopg

from .activity import activity_policy
from .common import add_database, add_mode, database, nonnegative, positive
from .http import DEFAULT_CHALLENGE_COOLDOWN
from .runner import cooldown_remaining, load_checkpoint, pending, run
from .sources import SOURCES, discover, file_ids, missing_ids, similar_ids


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest='command', required=True)
    for name in ('collect', 'similar'):
        cmd = commands.add_parser(name, help='collect records' if name == 'collect' else 'fill recommendation arrays')
        cmd.add_argument('--kind', choices=('book', 'author', 'user') if name == 'collect' else ('book', 'author'), required=True)
        source = cmd.add_mutually_exclusive_group(required=name == 'collect')
        if name == 'collect':
            source.add_argument('--ids', nargs='+', help='Goodreads IDs or HTTPS URLs')
            source.add_argument('--ids-file', type=Path, help='text/gzip or saved genre/awards JSON')
            source.add_argument('--source', choices=sorted(SOURCES))
        source.add_argument('--resume', type=Path, help='resume a local checkpoint with the same operation/write mode')
        cmd.add_argument('--active-since', type=date.fromisoformat, help='filter user-* discovery sources by reading update date')
        cmd.add_argument('--source-page-size', type=positive, default=200)
        cmd.add_argument('--source-pages', type=positive, default=5, help='maximum parent pages to scan for this candidate snapshot')
        cmd.add_argument('--source-after', default='', help='source primary-key cursor, only after finishing the preceding checkpoint')
        cmd.add_argument('--min-source-ratings', type=int, default=0, help='activity floor for database discovery parents')
        cmd.add_argument('--min-ratings', type=int, help='minimum rating count (collect default: 1; zero disables this threshold)')
        cmd.add_argument('--min-reviews', type=int, help='minimum review count (collect default: 1 for books/authors, 0 for users)')
        cmd.add_argument('--activity-policy', choices=('any', 'all'),
                         help='require any/all enabled thresholds (collect default: any for books/authors, all for users)')
        cmd.add_argument('--batches', type=positive, default=1)
        cmd.add_argument('--batch-size', type=positive, default=10)
        cmd.add_argument('--concurrency', type=positive, default=1)
        cmd.add_argument('--request-delay', type=nonnegative, default=5, help='seconds between top-level requests, globally (redirects automatic; default: 5)')
        cmd.add_argument('--batch-delay', type=nonnegative, default=15, help='seconds between batches (default: 15)')
        cmd.add_argument('--attempts', type=positive, default=2, help='bounded retries for network/5xx errors, never challenges')
        cmd.add_argument('--timeout', type=positive, default=30)
        cmd.add_argument('--backoff', type=nonnegative, default=15)
        cmd.add_argument('--challenge-cooldown', type=nonnegative,
                         help='minimum seconds to wait after a challenge before --resume is allowed '
                              f'(default: {DEFAULT_CHALLENGE_COOLDOWN["book"]} for books, '
                              f'{DEFAULT_CHALLENGE_COOLDOWN["author"]} for authors/users)')
        cmd.add_argument('--ignore-cooldown', action='store_true',
                         help='explicitly resume before the recorded cooldown has elapsed')
        if name == 'collect':
            cmd.add_argument('--published-since', type=date.fromisoformat,
                             help='books only: insert only records first published on/after this date; '
                                  'unknown dates are held as "review", never inserted')
        cmd.add_argument('--user-agent', help='override the fixed user agent (default: G2K_USER_AGENT, else the built-in profile)')
        cmd.add_argument('--checkpoint', type=Path, help='new checkpoint path (default: logs/runs/<run-id>/checkpoint.json)')
        add_database(cmd)
        add_mode(cmd)
    return root


def main(argv=None):
    cli = parser()
    args = cli.parse_args(argv)
    if args.command == 'similar':
        if any(value is not None for value in (args.min_ratings, args.min_reviews, args.activity_policy)):
            cli.error('activity thresholds apply to collect, not similar')
        args.min_ratings, args.min_reviews, args.activity_policy = 0, 0, 'all'
    else:
        policy = activity_policy(args.kind, args.min_ratings, args.min_reviews, args.activity_policy)
        args.min_ratings, args.min_reviews, args.activity_policy = policy.min_ratings, policy.min_reviews, policy.mode
    if args.min_ratings < 0 or args.min_reviews < 0 or args.min_source_ratings < 0:
        cli.error('rating/review thresholds must be nonnegative')
    if (args.source_after or args.min_source_ratings) and not getattr(args, 'source', None):
        cli.error('--source-after and --min-source-ratings require --source')
    if args.source_after and (not args.source_after.isascii() or not args.source_after.isdigit()):
        cli.error('--source-after must be a source ID')
    if args.active_since and not (getattr(args, 'source', '') or '').startswith('user-'):
        cli.error('--active-since requires a user-* discovery source')
    if getattr(args, 'published_since', None) and args.kind != 'book':
        cli.error('--published-since applies to books')
    if args.ignore_cooldown and not args.resume:
        cli.error('--ignore-cooldown requires --resume')
    if args.resume and args.checkpoint:
        cli.error('--resume and --checkpoint cannot be combined')
    if getattr(args, 'source', None) and SOURCES[args.source][0] != args.kind:
        cli.error(f'{args.source} discovers {SOURCES[args.source][0]} records')
    try:
        if args.resume:
            state = load_checkpoint(args.resume, args.kind, args.command == 'similar', args.write)
            if (state.get('min_ratings', 0), state.get('min_reviews', 0), state.get('activity_policy', 'all')) != (
                    args.min_ratings, args.min_reviews, args.activity_policy):
                raise ValueError('Checkpoint activity policy differs; supply the original --min-ratings, --min-reviews and --activity-policy')
            since = getattr(args, 'published_since', None)
            if state.get('published_since') != (since.isoformat() if since else None):
                raise ValueError('Checkpoint --published-since differs; supply the original value')
            remaining = cooldown_remaining(state)
            if remaining and (args.fetch_only or args.write) and not args.ignore_cooldown:
                raise ValueError(f'Checkpoint is cooling down after an access restriction until '
                                 f'{state["access_restrictions"][-1]["not_before"]} ({remaining:.0f}s left); '
                                 'wait, or pass --ignore-cooldown deliberately')
        with database(args.env_file, write=args.write) as conn:
            if not args.resume:
                limit = args.batches * args.batch_size
                progress = {}
                if args.command == 'similar':
                    ids = similar_ids(conn, args.kind, limit)
                elif args.source:
                    ids = discover(conn, args.kind, args.source, limit, args.active_since,
                                   page_size=args.source_page_size, pages=args.source_pages,
                                   after=args.source_after, min_ratings=args.min_source_ratings, progress=progress)
                else:
                    values = args.ids if args.ids is not None else file_ids(args.ids_file)
                    ids = missing_ids(conn, args.kind, values, limit)
                state = {'version': 1, 'kind': args.kind, 'similar': args.command == 'similar',
                         'write': args.write, 'min_ratings': args.min_ratings, 'min_reviews': args.min_reviews,
                         'activity_policy': args.activity_policy, 'ids': ids, 'results': {}, 'discovery': progress,
                         'published_since': args.published_since.isoformat() if getattr(args, 'published_since', None) else None,
                         'created_at': datetime.now(timezone.utc).isoformat(),
                         'selection': {'source': getattr(args, 'source', None),
                                       'active_since': str(args.active_since) if args.active_since else None,
                                       'min_source_ratings': args.min_source_ratings}}
            if not (args.fetch_only or args.write):
                print(json.dumps({'mode': 'preview', 'kind': args.kind, 'operation': args.command,
                                  'ids': pending(state)[:args.batches * args.batch_size],
                                  'queued_candidates': len(pending(state)), 'discovery': state.get('discovery', {}),
                                  'activity': {'min_ratings': args.min_ratings, 'min_reviews': args.min_reviews,
                                               'policy': args.activity_policy}}, indent=2))
                return 0
            if not pending(state):
                print(json.dumps({'pending': 0, 'discovery': state.get('discovery', {})}))
                return 0
            return asyncio.run(run(conn, args, state))
    except psycopg.Error as exc:
        # Do not leak a password-bearing conninfo string in diagnostics.
        print(f'Database operation failed ({type(exc).__name__}); check local configuration and schema.', file=sys.stderr)
        return 1
    except (ValueError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print('Interrupted; committed batches remain checkpointed. Pending work can be resumed.', file=sys.stderr)
        return 130


if __name__ == '__main__':
    raise SystemExit(main())
