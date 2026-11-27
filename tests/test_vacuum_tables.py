import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location(
    'vacuum_tables', Path(__file__).parents[1] / 'scripts' / 'maintenance' / 'vacuum_tables.py')
vacuum_tables = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(vacuum_tables)


class VacuumCliTests(unittest.TestCase):
    def test_only_listed_tables_and_offline_help(self):
        with patch.object(vacuum_tables, 'database') as database:
            for argv in (['--help'], ['alexandria'], ['false_dmitry; DROP TABLE x']):
                with self.subTest(argv=argv), self.assertRaises(SystemExit), patch('sys.stdout'), patch('sys.stderr'):
                    vacuum_tables.main(argv)
            database.assert_not_called()

    def test_preview_does_not_vacuum(self):
        with patch.object(vacuum_tables, 'database') as database, patch('sys.stdout'):
            conn = database.return_value.__enter__.return_value
            conn.execute.return_value.fetchone.return_value = (10, 2)
            self.assertEqual(vacuum_tables.main(['false_dmitry']), 0)
            database.assert_called_once_with(Path('.env'), write=False)
            self.assertFalse(any('VACUUM' in str(call.args[0]) for call in conn.execute.call_args_list))


if __name__ == '__main__':
    unittest.main()
