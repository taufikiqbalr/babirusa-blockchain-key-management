"""Semantic transfer and control contract; no performance assertions."""
from pathlib import Path
import sys
ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "revisions/coherent_cooperation_20261124/engine")]
from copy import deepcopy
import random
import unittest
from unittest.mock import patch

from abobft.stage6ad import architecture
import coherent_transfer as linked


class LinkedCooperationTests(unittest.TestCase):
    def setUp(self):
        self.case = architecture.make_case(246810, site_count=8)
        self.case['resource_budget'] = 500.
        self.recipient = self.row(architecture.initial_vector(self.case), 0)
        values = architecture.encode(self.case, self.recipient['plan'])
        fields = architecture.layout(self.case)
        for tier in ('local', 'regional', 'global'):
            rows = [r for r in linked.chains(self.recipient['plan']).values()
                    if r['tier'] == tier]
            for index, row in enumerate(rows):
                axis = fields['global_hub'][0] if tier == 'global' else fields[tier + '_hubs'][index]
                values[axis] = ((row['hub'] + 1) % len(self.case[tier + '_hubs']) + .5) / len(self.case[tier + '_hubs'])
        self.donor = self.row(values, 1)

    def row(self, values, call_id):
        return dict(call_id=call_id, vector=values, plan=architecture.decode(self.case, values))

    def apply(self, description):
        values = architecture.encode(self.case, self.recipient['plan'])
        for index, target in zip(description['indices'], description['targets']):
            values[index] = target
        return architecture.decode(self.case, values)

    def test_triplets_transfer_exact_decoded_committees(self):
        rows = linked.descriptors(self.case, self.recipient, self.donor, mode='triplet')
        self.assertEqual(len(rows), 7)
        for description in rows:
            self.assertEqual(len(description['indices']), 3)
            child = self.apply(description)
            self.assertTrue(linked.genuine_transfer(self.recipient['plan'], self.donor['plan'], child, description))
            architecture.validate_plan(self.case, child)

    def test_linked_pairs_interleave_with_singles(self):
        rows = linked.descriptors(self.case, self.recipient, self.donor)
        self.assertEqual([row['changed_chain_count'] for row in rows], [2, 1] * 6 + [1])
        for description in rows:
            self.assertTrue(linked.genuine_transfer(self.recipient['plan'], self.donor['plan'], self.apply(description), description))

    def test_parent_relation_must_match(self):
        values = architecture.encode(self.case, self.donor['plan'])
        fields = architecture.layout(self.case)
        for shard in range(self.donor['plan']['S']):
            values[fields['shard_regions'][shard]] = (1 - self.donor['plan']['shard_to_region'][shard] + .5) / 2
        donor = self.row(values, 2)
        rows = linked.descriptors(self.case, self.recipient, donor)
        self.assertFalse(any(row['block_kind'] == 'local_regional' for row in rows))
        self.assertTrue(any(row['block_kind'] == 'regional_global' for row in rows))

    def test_pair_requires_both_chains_to_change(self):
        values = architecture.encode(self.case, self.recipient['plan'])
        values[2] = self.donor['vector'][2]
        rows = linked.descriptors(self.case, self.recipient, self.row(values, 2))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['chain_ids'], ['global-0'])

    def test_shared_physical_chains_allow_different_counts(self):
        values = architecture.encode(self.case, self.donor['plan'])
        values[0] = (0 + .5) / 3  # two rather than four local shards
        donor = self.row(values, 2)
        self.assertNotEqual(self.recipient['plan']['S'], donor['plan']['S'])
        rows = linked.descriptors(self.case, self.recipient, donor)
        self.assertTrue(rows)
        for description in rows:
            self.assertNotIn('local-2', description['chain_ids'])
            child = self.apply(description)
            self.assertEqual(child['S'], self.recipient['plan']['S'])
            self.assertTrue(linked.genuine_transfer(self.recipient['plan'], donor['plan'], child, description))

    def test_reject_outside_changes_counts_routes_and_forged_donor(self):
        description = linked.descriptors(self.case, self.recipient, self.donor, mode='triplet')[0]
        good = self.apply(description)
        for key in ('S', 'R'):
            child = deepcopy(good)
            child[key] += 1
            self.assertFalse(linked.genuine_transfer(self.recipient['plan'], self.donor['plan'], child, description))
        child = deepcopy(good)
        child['site_to_shard'][0] = (child['site_to_shard'][0] + 1) % child['S']
        self.assertFalse(linked.genuine_transfer(self.recipient['plan'], self.donor['plan'], child, description))
        child = deepcopy(good)
        child['global_chain'] = deepcopy(self.donor['plan']['global_chain'])
        self.assertFalse(linked.genuine_transfer(self.recipient['plan'], self.donor['plan'], child, description))
        forged = deepcopy(description)
        name = forged['chain_ids'][0]
        forged['expected_chain_traits'][name] = deepcopy(self.recipient['plan']['local_chains'][0])
        self.assertFalse(linked.genuine_transfer(self.recipient['plan'], self.donor['plan'], good, forged))

    def test_resource_repair_cannot_silently_modify_transfers(self):
        values = architecture.encode(self.case, self.donor['plan'])
        fields = architecture.layout(self.case)
        values[fields['global_size'][0]] = (2 + .5) / 3
        donor = self.row(values, 2)
        description = next(row for row in linked.descriptors(self.case, self.recipient, donor, mode='triplet')
                           if row['chain_ids'] == ['global-0'])
        self.case['resource_budget'] = self.recipient['plan']['resource_units']
        child = self.apply(description)
        architecture.validate_plan(self.case, child)
        self.assertFalse(linked.genuine_transfer(self.recipient['plan'], donor['plan'], child, description))

    def test_canonical_coordinates_ignore_raw_donor_genes(self):
        modified = deepcopy(self.donor)
        modified['vector'] = [0.] * len(modified['vector'])
        self.assertEqual(linked.descriptors(self.case, self.recipient, self.donor),
                         linked.descriptors(self.case, self.recipient, modified))

    def test_random_control_is_seeded_changed_and_feasible(self):
        rows = linked.descriptors(self.case, self.recipient, self.donor)
        for description in rows:
            control = linked.random_control(self.case, self.recipient, description, random.Random(42))
            self.assertEqual(control, linked.random_control(self.case, self.recipient, description, random.Random(42)))
            self.assertEqual(control['chain_ids'], description['chain_ids'])
            self.assertEqual(control['changed_chain_count'], description['changed_chain_count'])
            self.assertTrue(control['random_control'])
            self.assertNotIn('donor_call_id', control)
            child = self.apply(control)
            self.assertTrue(linked.genuine_transfer(self.recipient['plan'], self.donor['plan'], child, control))
            architecture.validate_plan(self.case, child)

    def test_random_values_do_not_use_donor_triplets(self):
        description = linked.descriptors(self.case, self.recipient, self.donor)[0]
        other = deepcopy(description)
        other['targets'] = [0.] * len(other['targets'])
        other['expected_chain_traits'] = {}
        actual = linked.random_control(self.case, self.recipient, description, random.Random(4321))
        expected = linked.random_control(self.case, self.recipient, other, random.Random(4321))
        self.assertEqual(actual['targets'], expected['targets'])
        self.assertEqual(actual['expected_chain_traits'], expected['expected_chain_traits'])

    def test_descriptor_generation_and_random_control_never_decode(self):
        with patch.object(architecture, 'decode', side_effect=AssertionError('Uncharged decode')):
            rows = linked.descriptors(self.case, self.recipient, self.donor)
            control = linked.random_control(self.case, self.recipient, rows[0], random.Random(7))
        self.assertTrue(control)


if __name__ == '__main__':
    unittest.main()
