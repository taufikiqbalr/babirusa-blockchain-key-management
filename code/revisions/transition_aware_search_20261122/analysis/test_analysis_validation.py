"""Prospective analysis tests added after development, before validation."""
import numpy as np
import experiment_report as report


def test_stratified_resampling_preserves_fixed_composition():
    strata=[('balanced',8,12000.)]*4+[('hotspot',16,48000.)]*4
    indexes=report.bootstrap_indexes(np.random.default_rng(1),8,200,strata)
    assert indexes.shape==(200,8)
    assert ((indexes<4).sum(axis=1)==4).all()
    assert ((indexes>=4).sum(axis=1)==4).all()


def test_stratified_pairing_preserves_constant_effect():
    strata=[('balanced',8,12000.)]*4+[('hotspot',16,48000.)]*4
    control=np.array([10,20,30,40,200,220,240,260.])
    result=report.paired_interval(control-3,control,seed=99,draws=2000,strata=strata)
    assert result['reduction_ci_low_ms']==result['reduction_ci_high_ms']==3.


def test_fixed_stratum_mean_difference_has_zero_bootstrap_variation():
    strata=[('balanced',8,12000.)]*4+[('hotspot',16,48000.)]*4
    control=np.array([10.]*4+[200.]*4)
    proposed=np.array([5.]*4+[185.]*4)
    result=report.paired_interval(proposed,control,seed=99,draws=2000,strata=strata)
    assert result['reduction_ci_low_ms']==result['reduction_ci_high_ms']==10.
