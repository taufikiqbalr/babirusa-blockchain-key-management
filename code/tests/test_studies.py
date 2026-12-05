import pytest

from abobft.studies import exercise_hierarchy


def test_all_tiers_reconfigure_and_old_parent_receipts_remain_valid():
    result=exercise_hierarchy(2026102901)
    assert all(result["checks"].values())
    assert result["global_operations"] == result["original_operations"] == 3
    assert set(result["final_epochs"].values()) == {1}


@pytest.mark.parametrize("variant",["family","none","local","greedy4"])
def test_search_proposals_integrate_with_all_three_certified_tiers(variant):
    pytest.importorskip("li_bft.deadline_search")
    result=exercise_hierarchy(2026102901,variant)
    assert all(result["checks"].values())
    assert result["selector_proposal"]["variant"] == variant
    assert not result["selector_proposal"]["cooperative_multitier_search_implemented"]
