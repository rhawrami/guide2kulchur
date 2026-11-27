"""VACUUM (ANALYZE) tables the user re-pull updates in place; preview (dead-tuple counts) by default.

At the default autovacuum_vacuum_scale_factor (0.2), false_dmitry (~6M rows) is not auto-vacuumed
until ~1.2M dead tuples, i.e. near the end of the re-pull; a vacuum per chunk keeps bloat small.
Plain VACUUM (never FULL): it does not block reads or writes. Each run appends one line to --log.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

import psycopg
from psycopg import sql

from guide2kulchur.pipeline.common import add_database, database

TABLES = ('false_dmitry', 'user_profiles', 'user_book_events', 'user_year_books', 'book_stubs')
STATS = 'SELECT n_live_tup, n_dead_tup FROM pg_stat_user_tables WHERE schemaname = %s AND relname = %s'


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    cli.add_argument('tables', nargs='+', choices=TABLES)
    cli.add_argument('--write', action='store_true', help='run VACUUM (ANALYZE); otherwise only report dead tuples')
    cli.add_argument('--log', type=Path, default=Path('logs/maintenance/vacuum.jsonl'))
    add_database(cli)
    args = cli.parse_args(argv)
    try:
        with database(args.env_file, write=args.write) as conn:
            conn.execute("SET statement_timeout = '30min'")
            for table in dict.fromkeys(args.tables):
                before = conn.execute(STATS, ('public', table)).fetchone()
                entry = {'at': datetime.now(timezone.utc).isoformat(), 'table': table, 'live': before[0],
                         'dead_before': before[1], 'vacuumed': args.write}
                if args.write:
                    started = time.monotonic()
                    conn.execute(sql.SQL('VACUUM (ANALYZE) {}').format(sql.Identifier('public', table)))
                    entry['seconds'] = round(time.monotonic() - started, 1)
                    entry['dead_after'] = conn.execute(STATS, ('public', table)).fetchone()[1]
                    args.log.parent.mkdir(parents=True, exist_ok=True)
                    with open(args.log, 'a') as log:
                        log.write(json.dumps(entry) + '\n')
                print(json.dumps(entry))
        return 0
    except psycopg.Error as exc:
        print(f'Database operation failed ({type(exc).__name__}).', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
