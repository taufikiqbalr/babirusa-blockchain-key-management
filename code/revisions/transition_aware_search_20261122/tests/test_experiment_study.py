"""Experiment controls: no timing-dependent quality assertions."""
from pathlib import Path
from tempfile import TemporaryDirectory
import copy
import unittest
from unittest.mock import patch

import experiment_study as study


class DesignTests(unittest.TestCase):
    def test_balanced_independent_cases_and_paired_inputs(self):
        blocks, runs = study.design('validation', 4)
        self.assertEqual(len(blocks), 48)
        self.assertEqual(len(runs), 48 * 8 * 2 * 2)
        self.assertEqual(len({row['seed'] for row in blocks}), 48)
        for block in blocks:
            subset = [row for row in runs if row['block'] == block['index']]
            self.assertEqual(len(subset), 32)
            self.assertEqual(len({row['seed'] for row in subset}), 1)
            self.assertEqual({(row['arm'], row['workload'], row['allowance']) for row in subset},
                {(arm, workload, allowance) for arm in study.ARMS
                 for workload in study.WORKLOADS for allowance in study.ALLOWANCES})

    def test_disjoint_development_validation(self):
        left = study.design('development', 1)
        right = study.design('validation', 4)
        def namespaces(design):
            blocks, runs = design
            return ({row['seed'] for row in blocks} |
                    {row['seed'] + study.stress_scenarios.FUTURE_SEED_OFFSET for row in blocks} |
                    {row['seed'] + epoch for row in runs for epoch in range(4)})
        self.assertFalse(namespaces(left) & namespaces(right))

    def test_separate_stopping_rules(self):
        self.assertEqual(study.ALLOWANCES['evaluation'], dict(budget=256, cpu_limit_ms=None))
        self.assertEqual(study.ALLOWANCES['processor_time'], dict(budget=1000000, cpu_limit_ms=80.))

    def test_source_guard_rejects_tampering(self):
        with TemporaryDirectory() as directory:
            source = Path(directory) / 'source.py'
            source.write_text('original\n')
            plan = dict(sources={str(source): study.sha(source)}, blocks=[])
            self.assertTrue(study.guard(plan)['valid'])
            source.write_text('changed\n')
            with self.assertRaisesRegex(RuntimeError, 'Frozen source changed'):
                study.guard(plan)

    def test_existing_native_output_is_never_replaced(self):
        with TemporaryDirectory() as directory:
            source = Path(directory) / 'started.json'
            source.write_text('{}')
            with self.assertRaisesRegex(RuntimeError, 'Preserve existing native'):
                study.run(directory)

    def test_seed_collection_handles_nested_sources(self):
        value = dict(seed=1, future_seed=2, other_seeds=[3, 4], nested=[dict(seed=5)])
        self.assertEqual(study._seeds(value), {1, 2, 3, 4, 5})


if __name__ == '__main__':
    unittest.main()
