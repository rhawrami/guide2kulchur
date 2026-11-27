"""Match unmatched public.book_stubs to alexandria editions (offline; no network). Preview by default.

One read-only pass over alexandria (title/author only, server-side cursor) keeps just the keys the
stubs need; --write then fills book_stubs.match_book_id/match_method/matched_at for unique matches
in batches of ordinary transactions. Re-runnable: already matched stubs are skipped. Rules:
guide2kulchur/pipeline/stubmatch.py. Needs db/migrations/016.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

import psycopg

from guide2kulchur.pipeline.common import add_database, add_mode, atomic_json, database, output_path, positive
from guide2kulchur.pipeline.stubmatch import Matcher

STUBS = '''SELECT book_id, title, author_id, author_name FROM public.book_stubs
    WHERE match_book_id IS NULL AND title IS NOT NULL'''
EXCLUSIONS = 'SELECT book_id, keep_book_id FROM public.edition_exclusions'
BOOKS = 'SELECT book_id, title, author, author_id, sim_books_url_id, rating_count FROM public.alexandria'
UPDATE = '''UPDATE public.book_stubs SET match_book_id = %s, match_method = %s, matched_at = %s
    WHERE book_id = %s AND match_book_id IS NULL'''


def scan(conn):
    matcher = Matcher(conn.execute(STUBS).fetchall())
    keep = dict(conn.execute(EXCLUSIONS).fetchall())
    with conn.transaction(), conn.cursor(name='alexandria_titles') as cursor:
        cursor.itersize = 50_000
        cursor.execute(BOOKS)
        for book_id, title, author, author_id, work, rating_count in cursor:
            matcher.offer(book_id, title, author, author_id, work, rating_count, keep.get(book_id))
    return matcher


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    cli.add_argument('--batch-size', type=positive, default=5000)
    cli.add_argument('--summary', type=Path, help='summary JSON (default: logs/enrichment/stub-matches-<UTC time>.json)')
    add_database(cli)
    add_mode(cli)
    args = cli.parse_args(argv)
    if args.fetch_only:
        cli.error('--fetch-only does not apply; preview is the default')
    started = time.monotonic()
    stamp = datetime.now(timezone.utc)
    try:
        path = output_path(args.summary or Path('logs/enrichment') / f'stub-matches-{stamp:%Y%m%dT%H%M%SZ}.json')
        with database(args.env_file, write=args.write) as conn:
            matcher = scan(conn)
            found, outcomes = matcher.matches()
            summary = {'mode': 'write' if args.write else 'preview', 'at': stamp.isoformat(),
                       'unmatched_stubs': len(matcher.plan), 'alexandria_rows': matcher.offered,
                       'outcomes': outcomes, 'matched': len(found), 'updated': 0}
            if args.write:
                rows = [(book, method, stamp, stub) for stub, (book, method) in sorted(found.items())]
                for start in range(0, len(rows), args.batch_size):
                    with conn.transaction(), conn.cursor() as cursor:
                        cursor.executemany(UPDATE, rows[start:start + args.batch_size])
                    summary['updated'] += len(rows[start:start + args.batch_size])
            summary['seconds'] = round(time.monotonic() - started, 1)
            atomic_json(path, summary)
            print(json.dumps(summary, indent=2))
            return 0
    except psycopg.Error as exc:
        print(f'Database operation failed ({type(exc).__name__}); check local configuration and schema.', file=sys.stderr)
        return 1
    except (ValueError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
