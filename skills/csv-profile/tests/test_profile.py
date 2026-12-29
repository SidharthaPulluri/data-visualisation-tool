import importlib.util
from pathlib import Path
import tempfile
import unittest

HERE = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('profile_csv', HERE / 'scripts/profile_csv.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class FreshInputTests(unittest.TestCase):
    def run_input(self, content, delimiter=','):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'input.csv'
            path.write_text(content, encoding='utf-8', newline='')
            original = path.read_bytes()
            result = module.profile(path, delimiter)
            self.assertEqual(path.read_bytes(), original, 'audit must not modify input')
            return result

    def test_new_tsv_keeps_leading_zero_ids(self):
        r = self.run_input('\ufeffid\tvalue\n0007\t2\n0008\t3\n', '\t')
        self.assertEqual(r['records'], 2)
        self.assertIn('leading-zero', r['columns'][0]['likely_type'])
        self.assertEqual(r['columns'][1]['likely_type'], 'numeric candidate')

    def test_quoted_delimiter_and_multiline_are_one_record(self):
        r = self.run_input('label,value\n"a,b\nc",2\n')
        self.assertEqual(r['records'], 1)
        self.assertEqual(r['malformed_records'], [])

    def test_ragged_row_is_reported_without_column_corruption(self):
        r = self.run_input('a,b\nx,1\nx,1,extra\ny\n')
        self.assertEqual(r['well_formed_records'], 1)
        self.assertEqual(r['malformed_records'], [{'record': 2, 'fields': 3}, {'record': 3, 'fields': 1}])

    def test_same_named_columns_stay_separate(self):
        r = self.run_input(' a ,a,\n1,2,3\n')
        self.assertEqual(r['duplicate_headers'], ['a'])
        self.assertEqual(r['blank_header_indexes'], [2])
        self.assertEqual(len(r['columns']), 3)

    def test_missing_is_not_zero_and_duplicates_are_exact(self):
        r = self.run_input('value,note\n0,x\n ,x\n0,x\n')
        self.assertEqual(r['columns'][0]['missing'], 1)
        self.assertEqual(r['exact_duplicate_records'], 1)
        self.assertEqual(r['columns'][0]['nonempty_distinct'], 1)

    def test_nonfinite_and_mixed_columns_are_text(self):
        r = self.run_input('a,b,c,d\nNaN,1,$2,0\nInfinity,missing,$3,1\n')
        self.assertEqual([c['likely_type'] for c in r['columns']], ['text','text','text','numeric candidate'])

    def test_header_only_has_empty_columns(self):
        r = self.run_input('name,score\n')
        self.assertEqual(r['records'], 0)
        self.assertEqual([c['likely_type'] for c in r['columns']], ['empty','empty'])

    def test_numeric_separator_requires_an_explicit_interpretation(self):
        r = self.run_input('amount\n1_000\n2_000\n')
        self.assertEqual(r['columns'][0]['likely_type'], 'text')

    def test_empty_and_broken_quoting_fail_instead_of_inventing_data(self):
        with self.assertRaises(ValueError): self.run_input('')
        with self.assertRaises(module.csv.Error): self.run_input('a,b\n"unfinished,2\n')


if __name__ == '__main__':
    unittest.main()
