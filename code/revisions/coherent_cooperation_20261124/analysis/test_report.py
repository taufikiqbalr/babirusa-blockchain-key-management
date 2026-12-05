"""Small synthetic contract tests; no optimizer/model/native timing calls."""
import copy
import unittest

import report


class StatisticalContracts(unittest.TestCase):
    def test_holm_family_and_exact_sign_flip(self):
        self.assertEqual(report.holm([.01, .04, .03]), [.03, .06, .06])
        p, mode = report.sign_flip([1., 1., 1.], 7)
        self.assertEqual((p, mode), (.25, 'exact_sign_flip'))

    def test_interval_does_not_collapse_underpopulated_stratum(self):
        row = report.estimate([1., 2., 3.], [dict(site_count=8), dict(site_count=8), dict(site_count=16)])
        self.assertIsNone(row['ci_low'])
        self.assertEqual(row['mean'], 2.)

    def test_missing_predeclared_endpoint_retains_holm_slot(self):
        blocks = {i: dict(index=i, site_count=8, profile='b', load_multiplier=1) for i in range(6)}
        comparisons = [dict(task='snapshot', allowance='evaluation', comparator=m,
                           metric='x', higher_is_better=True, family='primary') for m in ('old', 'missing')]
        plan = dict(methods=['new', 'old', 'missing'], analysis_seed=4,
                    analysis_plan=dict(focal_method='new', comparisons=comparisons),
                    runs=[dict(task='snapshot', allowance='evaluation', method=m, block=i)
                          for i in blocks for m in ('new', 'old', 'missing')])
        lookup = {('snapshot', 'evaluation', m, i): dict(x=1 if m == 'new' else 0)
                  for i in blocks for m in ('new', 'old')}
        rows, paired = report.comparisons(plan, lookup, blocks, True)
        self.assertEqual(rows[0]['holm_family_size'], 2)
        self.assertEqual(rows[0]['p_value'], .03125)
        self.assertEqual(rows[0]['holm_p'], .0625)
        self.assertFalse(rows[0]['supports_advantage'])
        self.assertEqual(rows[1]['holm_p'], 1.)
        self.assertEqual(len(paired), 12)


class PairContracts(unittest.TestCase):
    def engine(self):
        def row(i, value, member=None):
            return dict(call_id=i, score=value, feasible=True, objective_cpu_ms=.1,
                        pair=None if member is None else dict(member=member), operator='family_honing',
                        parent_call_ids=[] if i == 0 else [0], plan=dict(id=i), proposal={})
        trace = [row(0, 100), row(1, 80, 'donor'), row(2, 90, 'local')]
        return dict(assignment=dict(task='snapshot', allowance='evaluation', method='new', block=0),
            epoch=None, raw_path='synthetic', engine=dict(evaluation_log=trace, cpu_ms=1.,
                paired_auditions=[dict(pair_id=0, call_ids=[1, 2], complete=True, recipient_call_id=0,
                                      frozen_team_best_call_id=0)],
                efficiency_observations=[dict(action='donation', call_ids=[1, 2], normalized_gain=.1,
                                             cpu_ms=.5, paid_evaluations=2)]))

    def test_local_donor_order_keeps_frozen_baseline(self):
        pairs, _, _, _ = report.mechanism_tables([self.engine()])
        self.assertEqual(pairs[0]['signed_local_minus_donor'], 10.)
        self.assertEqual(pairs[0]['raw_marginal_gain'], 10.)

    def test_censored_and_infeasible_labels_remain_undefined(self):
        item = self.engine()
        item['engine']['evaluation_log'][1]['feasible'] = False
        item['engine']['efficiency_observations'][0]['normalized_gain'] = 0.
        pairs, _, _, _ = report.mechanism_tables([item])
        self.assertIsNone(pairs[0]['signed_local_minus_donor'])
        self.assertIsNone(pairs[0]['raw_marginal_gain'])
        item = self.engine()
        item['engine']['paired_auditions'][0].update(complete=False, call_ids=[1])
        item['engine']['efficiency_observations'] = []
        pairs, _, _, _ = report.mechanism_tables([item])
        self.assertEqual(pairs[0]['outcome_status'], 'censored')
        self.assertIsNone(pairs[0]['signed_local_minus_donor'])

    def test_learning_adequacy_deduplicates_cross_arm_triples(self):
        first = self.engine(); second = copy.deepcopy(first)
        second['assignment']['method'] = 'old'
        pairs, _, _, _ = report.mechanism_tables([first, second])
        gate, triples = report.learning_gate([first, second], pairs)
        self.assertEqual(gate['counts']['all_finite_observations'], 2)
        self.assertEqual(gate['counts']['unique_finite_same_parent_triples'], 1)
        self.assertEqual(triples[0]['occurrences'], 2)
        self.assertFalse(gate['eligible_for_separate_model_development'])

    def test_infeasible_local_still_credits_feasible_donor_against_incumbent(self):
        item = self.engine()
        item['engine']['evaluation_log'][2]['feasible'] = False
        item['engine']['efficiency_observations'][0]['normalized_gain'] = .2
        pairs, _, _, _ = report.mechanism_tables([item])
        self.assertIsNone(pairs[0]['signed_local_minus_donor'])
        self.assertEqual(pairs[0]['raw_marginal_gain'], 20.)
        self.assertEqual(pairs[0]['normalized_marginal_gain'], .2)

    def test_learning_context_includes_forecast_queue_and_transition_snapshot(self):
        first=self.engine(); second=copy.deepcopy(first)
        second['assignment']['method']='old'
        for item in (first,second):
            item['engine']['case_digest']='same-network-telemetry'
            for row in item['engine']['evaluation_log']:
                row['evaluation_result']={'transition_search':{'snapshot_digest':'same-context'}}
        second['engine']['evaluation_log'][1]['score']=70.
        second['engine']['efficiency_observations'][0]['normalized_gain']=.2
        pairs,_,_,_=report.mechanism_tables([first,second])
        with self.assertRaisesRegex(ValueError,'changed objective utility'):
            report.learning_gate([first,second],pairs)
        for row in second['engine']['evaluation_log']:
            row['evaluation_result']['transition_search']['snapshot_digest']='different-queue-and-transition-context'
        gate,triples=report.learning_gate([first,second],pairs)
        self.assertEqual(gate['counts']['unique_finite_same_parent_triples'],2)
        second['engine']['evaluation_log'][1]['evaluation_result']['transition_search']['snapshot_digest']='mismatched-child'
        with self.assertRaisesRegex(ValueError,'different objective snapshots'):
            report.learning_gate([first,second],pairs)


if __name__ == '__main__':
    unittest.main()
