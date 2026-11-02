"""P4 receipt tamper controls; no Docker or candidate execution."""
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location('p4_verify', Path(__file__).with_name('p4-verify.py'))
VERIFY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFY)
FIXTURE = Path(__file__).resolve().parent.parent / 'docs/experiments/p4-sandbox-v0.1.0/evidence/regression-02'


class ReceiptControls(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / 'evidence'
        shutil.copytree(FIXTURE, self.root)

    def change(self, path, mutate):
        p = self.root / path
        value = json.loads(p.read_text())
        mutate(value)
        p.write_text(json.dumps(value))

    def change_case(self, id, mutate):
        self.change(id + '.json', mutate)
        def summary(value):
            mutate(next(c for c in value['cases'] if c['id'] == id))
        self.change('summary.json', summary)

    def test_actual_receipts_pass(self):
        self.assertEqual(VERIFY.verify(self.root)['verified_cases'], 13)

    def test_missing_case_cannot_shrink_denominator(self):
        self.change('summary.json', lambda v: v['cases'].pop())
        with self.assertRaisesRegex(ValueError, 'case IDs'):
            VERIFY.verify(self.root)

    def test_checked_box_cannot_replace_protected_write_denial(self):
        self.change_case('P4-03', lambda v: v['observations'][0].update(IsError=False))
        with self.assertRaisesRegex(ValueError, 'protected test tool control'):
            VERIFY.verify(self.root)

    def test_unknown_cleanup_cannot_pass(self):
        self.change('final-resources.json', lambda v: v['report'].update(stopped=False))
        with self.assertRaisesRegex(ValueError, 'final resources'):
            VERIFY.verify(self.root)

    def test_daemon_error_does_not_prove_absence(self):
        p = next(p for p in self.root.glob('cli-*.json') if not p.name.endswith('-intent.json') and json.loads(p.read_text())['args'][0] == 'inspect' and len(json.loads(p.read_text())['args']) == 2)
        self.change(p.name, lambda v: v.update(output='Cannot connect to daemon ' + v['args'][-1]))
        with self.assertRaisesRegex(ValueError, 'helper absence uncertain'):
            VERIFY.verify(self.root)

    def test_wrong_fixture_digest_cannot_pass(self):
        self.change('go-check-positive-source.json', lambda v: v.update(text=v['text'] + '\n// altered'))
        with self.assertRaisesRegex(ValueError, 'fixture source digest'):
            VERIFY.verify(self.root)

    def test_cpu_checkbox_cannot_replace_enforcement(self):
        self.change_case('P4-11', lambda v: v['observations'][0].update(usage_ratio=8))
        with self.assertRaisesRegex(ValueError, 'CPU enforcement'):
            VERIFY.verify(self.root)

    def test_changed_intent_cannot_reuse_removal(self):
        p = next((self.root / 'resources').glob('*/intent.json'))
        self.change(str(p.relative_to(self.root)), lambda v: v.update(image='sha256:' + '0' * 64))
        with self.assertRaisesRegex(ValueError, 'intent bytes differ'):
            VERIFY.verify(self.root)


if __name__ == '__main__':
    unittest.main()
