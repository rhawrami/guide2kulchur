"""Build a read-only edition exclusion list (one kept edition per Goodreads work).

Writes a gzip CSV (book_id, work_id, keep_book_id, reason) and a JSON summary. Use it to
filter training data, e.g. WHERE NOT EXISTS (SELECT 1 FROM exclusions x WHERE x.book_id = b.book_id).
The database is only read (read-only session, one sorted pass); nothing is written to it.
"""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
import gzip
from pathlib import Path
import tempfile

from guide2kulchur.pipeline.common import add_database, atomic_json, database, nonnegative, output_path
from guide2kulchur.pipeline.editions import Edition, WorkIndex, build

QUERY = '''SELECT b.book_id, b.sim_books_url_id, b.author_id, p.rating_count, b.title, b.lang,
    b.descr IS NOT NULL, b.rating_count, b.first_published
    FROM public.alexandria b LEFT JOIN public.pound p ON p.author_id = b.author_id
    ORDER BY b.sim_books_url_id NULLS LAST'''


def fraction(value):
    number = nonnegative(value)
    if number >= 1:
        raise argparse.ArgumentTypeError('must be below 1')
    return number


def editions(conn, itersize):
    with conn.transaction(), conn.cursor(name='edition_scan') as cursor:
        cursor.itersize = itersize
        cursor.execute(QUERY)
        for row in cursor:
            yield Edition(*row)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True, help='gzip CSV path under logs/')
    parser.add_argument('--overwrite', action='store_true')
    parser.add_argument('--dup-ratio', type=fraction, default=0.05,
                        help='flag a same-author same-title work at or below this share of the largest one\'s ratings')
    parser.add_argument('--dup-min-anchor', type=int, default=20,
                        help='the larger work needs at least this many ratings before anything is flagged')
    parser.add_argument('--orphan-tolerance', type=fraction, default=0.005,
                        help='rating-count tolerance when matching books that have no work ID')
    parser.add_argument('--statement-timeout', default='45min')
    parser.add_argument('--itersize', type=int, default=20000)
    add_database(parser)
    args = parser.parse_args(argv)
    try:
        path = output_path(args.output, overwrite=args.overwrite)
    except ValueError as error:
        parser.error(str(error))

    stats, reasons = Counter(), Counter()
    temporary = path.with_name('.' + path.name + '.tmp')
    with tempfile.TemporaryDirectory(dir=path.parent) as scratch, database(args.env_file) as conn:
        conn.execute('SELECT set_config(%s, %s, false)', ('statement_timeout', args.statement_timeout))
        index = WorkIndex(Path(scratch) / 'works.sqlite')
        try:
            with gzip.open(temporary, 'wt', newline='') as stream:
                writer = csv.writer(stream)
                writer.writerow(['book_id', 'work_id', 'keep_book_id', 'reason'])
                for exclusion in build(editions(conn, args.itersize), index, stats, dup_ratio=args.dup_ratio,
                                       dup_min_anchor=args.dup_min_anchor, orphan_tolerance=args.orphan_tolerance):
                    reasons[exclusion.reason] += 1
                    writer.writerow([exclusion.book_id, exclusion.work_id, exclusion.keep_book_id, exclusion.reason])
        finally:
            index.close()
    temporary.replace(path)
    summary = {'created_at': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'output': str(path),
               'params': {k: v for k, v in vars(args).items() if k in ('dup_ratio', 'dup_min_anchor', 'orphan_tolerance')},
               'counts': dict(stats), 'rows_by_reason': dict(reasons),
               'books_kept': stats['books'] - sum(reasons.values())}
    atomic_json(path.with_name(path.name.removesuffix('.csv.gz') + '_summary.json'), summary)
    print(summary)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
