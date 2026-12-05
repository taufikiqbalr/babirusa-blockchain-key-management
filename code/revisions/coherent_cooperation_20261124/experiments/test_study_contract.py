"""Design/provenance tests; native timing campaigns are never launched here."""
from collections import Counter,defaultdict
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import engine_adapter
import extended_workload
import paired_study as study
import refined_controller as frozen_controller
from select_revision import characterize,CANDIDATE


class StudyContract(unittest.TestCase):
    def test_balanced_complete_paired_design_and_disjoint_seeds(self):
        prior=set()
        for stage,methods,n in [('development',study.stage_methods('development')[0],24),
                ('validation',('coherent_sequential','coherent_stable','matched_local','greedy','ga','pso','gwo','coherent_local_control'),48),
                ('stress',('coherent_sequential','coherent_stable','matched_local'),12)]:
            blocks,runs=study.design(stage,methods)
            self.assertEqual((blocks,runs),study.design(stage,methods))
            self.assertEqual(len(blocks),n)
            self.assertEqual(len(runs),n*len(methods)*(1 if stage=='stress' else 3))
            self.assertEqual({b['duration_ms'] for b in blocks},{120000. if stage=='stress' else 48000.})
            self.assertEqual({b['load_multiplier'] for b in blocks},{4.} if stage=='stress' else {1.,2.})
            groups=defaultdict(list)
            for r in runs:groups[(r['block'],r['task'],r['allowance'])].append(r)
            for group in groups.values():
                self.assertEqual({r['method'] for r in group},set(methods))
                self.assertEqual(len(group),len(methods));self.assertEqual(len({r['seed'] for r in group}),1)
            seeds={b['seed'] for b in blocks}|{b['seed']+study.stress_scenarios.FUTURE_SEED_OFFSET for b in blocks}
            seeds|={r['seed']+i for r in runs for i in range(4)}
            seeds|={study.STAGE_SEEDS[stage]-1,study.STAGE_SEEDS[stage]+950000}
            self.assertFalse(seeds&prior);prior|=seeds
        self.assertFalse(prior&set(study.SMOKE_SEEDS.values()))

    def test_candidate_fixed_even_if_development_worse(self):
        rows=characterize({'coherent_stable':dict(search=30.,service=500.),CANDIDATE:dict(search=10.,service=800.)})
        self.assertFalse(rows[0]['search_effect_target_met']);self.assertFalse(rows[0]['service_effect_target_met'])
        self.assertEqual(CANDIDATE,'coherent_sequential')

    def test_dispatch_does_not_mutate_frozen_controller_or_baselines(self):
        for method in engine_adapter.METHODS:
            self.assertNotIn(method,frozen_controller.METHODS)
            module,kwargs=engine_adapter.engine_definition(method)
            self.assertEqual(kwargs['method'],module.METHOD)
        for method in ('matched_local','greedy','ga','pso','gwo'):
            self.assertEqual(engine_adapter.engine_definition(method),frozen_controller._engine_definition(method))
        module,kwargs=engine_adapter.engine_definition('coherent_stable')
        self.assertIs(module,engine_adapter.stable);self.assertEqual(kwargs['config'],module.configuration())
        module,kwargs=engine_adapter.engine_definition('coherent_simultaneous')
        self.assertIs(module,engine_adapter.simultaneous)
        self.assertEqual(kwargs['config'],module.configuration(cooperation_geometry='triplet'))

    def test_declared_inferential_families_and_descriptive_stress(self):
        methods=('coherent_sequential','coherent_stable','matched_local','greedy','ga','pso','gwo','coherent_local_control')
        plan=study.analysis_plan('validation',methods)
        self.assertEqual(Counter(r['family'] for r in plan['comparisons']),
            dict(primary_service=2,secondary_service=4,secondary_search=12,attribution_service=1,attribution_search=2))
        self.assertIsNone(plan['selection_rule'])
        self.assertEqual(study.analysis_plan('development',methods)['comparisons'],[])
        stress=study.analysis_plan('stress',methods[:3])
        self.assertFalse(stress['confirmatory']);self.assertEqual(len(stress['comparisons']),2)

    def test_progression_binds_exact_audited_development_campaign(self):
        with TemporaryDirectory() as directory:
            root=Path(directory);campaigns=[]
            for label in ('first','second'):
                campaign=root/label;campaign.mkdir()
                study.save(campaign/'plan.json',dict(stage='development'))
                study.save(campaign/'terminal.json',dict(scientific_complete=True))
                (campaign/'metrics.csv').write_text('method,mean\ncoherent_sequential,1\n')
                study.save(campaign/'audit.json',dict(valid=True,plan_sha256=study.sha(campaign/'plan.json'),terminal_sha256=study.sha(campaign/'terminal.json')))
                study.save(campaign/'metrics_receipt.json',dict(valid=True,sha256=study.sha(campaign/'metrics.csv'),audit_sha256=study.sha(campaign/'audit.json')))
                campaigns.append(campaign)
            first,second=campaigns
            row=dict(schema='coherent-cooperation/development-selection/v1',stage='development',selected_method=CANDIDATE,
                prospectively_fixed_candidate=True,evidence={str(first/name):study.sha(first/name) for name in study.DEVELOPMENT_EVIDENCE})
            selection=root/'selection.json';study.save(selection,row)
            evidence=study.verify_selection_campaign(row,first)
            with self.assertRaisesRegex(ValueError,'not associated'):study.verify_selection_campaign(row,second)
            revision=dict(selection_sha256=study.sha(selection),selection_path=str(selection),development_path=str(second),development_evidence=evidence)
            with self.assertRaisesRegex(ValueError,'not associated'):study.stage_methods('validation',selection,revision)
            revision['development_path']=str(first)
            self.assertEqual(len(study.stage_methods('validation',selection,revision)[0]),8)
            self.assertEqual(len(study.stage_methods('stress',selection,revision)[0]),3)
            row['selected_method']='coherent_simultaneous'
            with patch.object(study,'read',return_value=row):
                with self.assertRaisesRegex(ValueError,'declared before'):study.stage_methods('validation',selection,revision)


class ExtendedWorkloadContracts(unittest.TestCase):
    def test_old_durations_are_exact_and_old_module_unmodified(self):
        self.assertEqual(study.stress_scenarios.DURATIONS_MS,(12000.,48000.))
        for duration in (12000.,48000.):
            public,futures=extended_workload.make_inputs(2210810100,'balanced',8,1.,duration)
            expected=study.stress_scenarios.duration_trace(public['base'],public['cases'],2210810100+study.stress_scenarios.FUTURE_SEED_OFFSET,duration)
            self.assertEqual(futures['ordinary'],expected)
            if duration==48000.:
                self.assertEqual((public,futures),study.service.make_inputs(2210810100,'balanced',8,1.,duration))
        self.assertEqual(study.stress_scenarios.DURATIONS_MS,(12000.,48000.))

    def test_long_duration_adds_lifecycles_and_four_public_epochs(self):
        public,long=extended_workload.make_inputs(2210810200,'mobile',8,4.,120000.)
        _,short=extended_workload.make_inputs(2210810200,'mobile',8,4.,48000.)
        trace=long['ordinary'];records=trace['records']
        self.assertEqual(public['epochs'],(0.,30000.,60000.,90000.))
        self.assertEqual(trace['cutoff_ms'],130000.)
        self.assertGreater(len(records),len(short['ordinary']['records']))
        self.assertTrue(any(r['kind']=='register' and r['issued_ms']>48000. for r in records))
        self.assertEqual(records,sorted(records,key=lambda r:(r['issued_ms'],r['operation_id'])))
        owners=defaultdict(list)
        for row in records:owners[row['owner_id']].append(row)
        for lifecycle in owners.values():
            self.assertEqual([r['kind'] for r in lifecycle],['register','rotate','revoke'])
            self.assertEqual([r['version'] for r in lifecycle],[1,2,3])
            self.assertTrue(0<=lifecycle[0]['issued_ms']<lifecycle[1]['issued_ms']<lifecycle[2]['issued_ms']<=120000.)
        self.assertEqual([r['next_boundary_ms'] for r in study.prior.requests(public,120000.)],[30000.,60000.,90000.,120000.])
        copied=deepcopy(trace);stored=copied.pop('trace_digest')
        self.assertEqual(stored,study.digest(copied))
        self.assertFalse(trace['announced_process_generation']['realized_trace_visible_to_selector'])


if __name__=='__main__':unittest.main()
