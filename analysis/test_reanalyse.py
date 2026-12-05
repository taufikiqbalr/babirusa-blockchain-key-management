"""Adapter regression checks; these do not test scientific superiority."""
import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('review_adapter', Path(__file__).with_name('reanalyse.py'))
adapter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(adapter)


class TableChecks(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / 'expected.csv'

    def tearDown(self):
        self.temp.cleanup()

    def test_column_order_and_numeric_serialization(self):
        self.path.write_text('flag,delta,n,missing,group\nTrue,0.1,48,,[]\n')
        self.assertEqual(adapter.compare_table(
            [dict(n=48, delta=.1, flag=True, missing=None, group=[])], self.path), 5)

    def test_changed_effect_rejected(self):
        self.path.write_text('delta\n0.1\n')
        with self.assertRaisesRegex(ValueError, 'mismatch'):
            adapter.compare_table([dict(delta=.11)], self.path)

    def test_missing_case_rejected(self):
        self.path.write_text('delta\n0.1\n0.2\n')
        with self.assertRaisesRegex(ValueError, 'row count'):
            adapter.compare_table([dict(delta=.1)], self.path)

    def test_missing_field_rejected(self):
        self.path.write_text('holm_p\n0.03\n')
        with self.assertRaisesRegex(ValueError, 'mismatch'):
            adapter.compare_table([dict(p=.03)], self.path)

    def test_empty_descriptive_comparisons(self):
        adapter.write_csv(self.path, [])
        self.assertEqual(adapter.compare_table([], self.path), 0)

    def test_previous_output_not_overwritten(self):
        adapter.write_csv(self.path, [dict(delta=.1)])
        with self.assertRaises(FileExistsError):
            adapter.write_csv(self.path, [dict(delta=.2)])


if __name__ == '__main__':
    unittest.main()
