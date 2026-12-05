from copy import deepcopy
import unittest
from sequence_metrics import sequence_tables


class SequenceMetricsContracts(unittest.TestCase):
    def item(self):
        calls=[dict(call_id=0,score=100.,feasible=True,parent_call_ids=[]),
            dict(call_id=1,score=90.,feasible=True,parent_call_ids=[0]),
            dict(call_id=2,score=80.,feasible=True,parent_call_ids=[1,0],genuine_trait_transfer=True)]
        return dict(assignment=dict(task='snapshot',allowance='evaluation',method='coherent_sequential',block=0),epoch=None,
            engine=dict(config=dict(cooperation_mode='sequential_donor'),cpu_ms=2.,evaluation_log=calls,
                cooperation_episodes=[dict(episode_id=0,call_ids=[1,2],complete=True,initial_recipient_call_id=0,
                    intermediate_parent_call_id=1,frozen_team_best_call_id=0,second_kind='donor',normalized_allocation_gain=.1,genuine_trait_transfer=True)],
                episode_clock_observations=[dict(episode_id=0,call_ids=[1,2],first_stage_cpu_ms=.5,second_stage_cpu_ms=.4,completion_cpu_ms=.1,cpu_ms=1.)]))

    def test_realized_increment_and_exclusive_cost(self):
        rows,cases=sequence_tables([self.item()])
        self.assertEqual((rows[0]['first_gain'],rows[0]['second_gain']),(.1,.1))
        self.assertAlmostEqual(cases[0]['episode_gain_per_cpu_ms'],.2)
        self.assertAlmostEqual(cases[0]['second_gain_per_cpu_ms'],.2)
        self.assertFalse(rows[0]['counterfactual_donor_advantage_estimated'])

    def test_infeasible_local_parent_retained_and_donor_still_improves(self):
        item=self.item();item['engine']['evaluation_log'][1]['feasible']=False
        item['engine']['evaluation_log'][2]['parent_call_ids'][0]=0
        item['engine']['cooperation_episodes'][0].update(intermediate_parent_call_id=0,normalized_allocation_gain=.2)
        rows,_=sequence_tables([item]);self.assertEqual(rows[0]['second_gain'],.2)

    def test_interrupted_work_cost_retained_without_second_counterfactual(self):
        item=self.item();engine=item['engine'];engine['evaluation_log'].pop()
        engine['cooperation_episodes'][0].update(call_ids=[1],complete=False,second_kind=None,normalized_allocation_gain=None,genuine_trait_transfer=False)
        engine['episode_clock_observations'][0]['call_ids']=[1]
        rows,cases=sequence_tables([item])
        self.assertEqual(cases[0]['censored'],1);self.assertEqual(rows[0]['second_gain'],0)
        self.assertEqual(cases[0]['episode_cpu_ms'],1.)

    def test_local_control_is_not_genuine_donor_evidence(self):
        item=self.item();item['engine']['cooperation_episodes'][0]['second_kind']='local_control'
        with self.assertRaisesRegex(ValueError,'labelled genuine'):sequence_tables([item])
        item['engine']['cooperation_episodes'][0]['genuine_trait_transfer']=False
        item['engine']['evaluation_log'][2]['genuine_trait_transfer']=False
        rows,cases=sequence_tables([item]);self.assertEqual(cases[0]['donor_gain'],0.)
        self.assertEqual(rows[0]['second_gain'],.1)

    def test_wrong_credit_parent_and_clock_rejected(self):
        for target,key,value in [('episode','normalized_allocation_gain',.2),('episode','intermediate_parent_call_id',0),('clock','cpu_ms',2.)]:
            item=self.item();section='cooperation_episodes' if target=='episode' else 'episode_clock_observations'
            item['engine'][section][0][key]=value
            with self.assertRaises(ValueError):sequence_tables([item])

    def test_zero_episode_cases_retained(self):
        item=self.item();item['engine']['cooperation_episodes']=[];item['engine']['episode_clock_observations']=[]
        rows,cases=sequence_tables([item]);self.assertEqual(rows,[]);self.assertEqual(len(cases),1)
        self.assertEqual(cases[0]['episodes'],0);self.assertIsNone(cases[0]['second_gain_per_cpu_ms'])


if __name__=='__main__':unittest.main()
