"""Edition exclusion list: one kept edition per Goodreads work.

build  read-only scan of alexandria -> gzip CSV (book_id, work_id, keep_book_id, reason) + summary JSON
load   validate that CSV and insert it into public.edition_exclusions in ONE transaction.
       --dry-run runs every step and check, then rolls back; --write commits. The first load
       passes --create-table (applies db/migrations/012 in the same transaction); a later
       refresh passes --replace (ordinary DELETE + INSERT). Any failed check rolls back.

Filter training data with:
  WHERE NOT EXISTS (SELECT 1 FROM public.edition_exclusions x WHERE x.book_id = b.book_id)
"""
import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import tempfile

from guide2kulchur.pipeline.common import add_database, atomic_json, database, nonnegative, output_path
from guide2kulchur.pipeline.editions import Edition, LoadError, WorkIndex, build, load_exclusions, read_exclusions

QUERY = '''SELECT b.book_id, b.sim_books_url_id, b.author_id, p.rating_count, b.title, b.lang,
    b.descr IS NOT NULL, b.rating_count, b.first_published
    FROM public.alexandria b LEFT JOIN public.pound p ON p.author_id = b.author_id
    ORDER BY b.sim_books_url_id NULLS LAST'''
MIGRATION = Path(__file__).resolve().parents[2] / 'db' / 'migrations' / '012_add_TABLEedition_exclusions.sql'


def fraction(value):
    number = nonnegative(value)
    if number >= 1:
        raise argparse.ArgumentTypeError('must be below 1')
    return number


def summary_path(path):
    return path.with_name(path.name.removesuffix('.csv.gz') + '_summary.json')


def editions(conn, itersize):
    with conn.transaction(), conn.cursor(name='edition_scan') as cursor:
        cursor.itersize = itersize
        cursor.execute(QUERY)
        for row in cursor:
            yield Edition(*row)


def run_build(args):
    path = output_path(args.output, overwrite=args.overwrite)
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
               'params': {k: getattr(args, k) for k in ('dup_ratio', 'dup_min_anchor', 'orphan_tolerance')},
               'counts': dict(stats), 'rows_by_reason': dict(reasons),
               'books_kept': stats['books'] - sum(reasons.values())}
    atomic_json(summary_path(path), summary)
    print(json.dumps(summary))
    return 0


def run_load(args):
    summary = json.loads(summary_path(args.input).read_text())
    rows = read_exclusions(args.input, summary)  # offline validation first
    create_sql = MIGRATION.read_text() if args.create_table else None
    # A dry run needs a writable session to rehearse the DDL and INSERT; it always rolls back.
    with database(args.env_file, write=True) as conn:
        conn.execute('SELECT set_config(%s, %s, false)', ('statement_timeout', args.statement_timeout))
        report = load_exclusions(conn, rows, summary, create_sql=create_sql, replace=args.replace,
                                 dry_run=not args.write)
    report['at'] = datetime.now(timezone.utc).isoformat(timespec='seconds')
    print(json.dumps(report))
    return 0 if 'error' not in report else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)

    make = commands.add_parser('build', help='read-only scan -> CSV + summary')
    make.add_argument('--output', type=Path, required=True, help='gzip CSV path under logs/')
    make.add_argument('--overwrite', action='store_true')
    make.add_argument('--dup-ratio', type=fraction, default=0.05,
                      help="flag a same-author same-title work at or below this share of the largest one's ratings")
    make.add_argument('--dup-min-anchor', type=int, default=20,
                      help='the larger work needs at least this many ratings before anything is flagged')
    make.add_argument('--orphan-tolerance', type=fraction, default=0.005,
                      help='rating-count tolerance when matching books that have no work ID')
    make.add_argument('--itersize', type=int, default=20000)

    put = commands.add_parser('load', help='validate a built CSV and insert it (one transaction)')
    put.add_argument('--input', type=Path, required=True, help='CSV written by build (its summary JSON sits beside it)')
    put.add_argument('--create-table', action='store_true', help=f'apply {MIGRATION.name} in the same transaction')
    put.add_argument('--replace', action='store_true', help='refresh existing rows (DELETE + INSERT)')
    mode = put.add_mutually_exclusive_group(required=True)
    mode.add_argument('--dry-run', action='store_true', help='run everything, then roll back')
    mode.add_argument('--write', action='store_true', help='commit (explicit permission required)')

    for sub in (make, put):
        sub.add_argument('--statement-timeout', default='45min')
        add_database(sub)
    args = parser.parse_args(argv)
    try:
        return run_build(args) if args.command == 'build' else run_load(args)
    except (ValueError, LoadError, OSError) as error:
        parser.error(str(error))


if __name__ == '__main__':
    raise SystemExit(main())
