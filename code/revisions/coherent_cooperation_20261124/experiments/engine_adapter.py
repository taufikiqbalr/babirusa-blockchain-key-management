"""Dispatch isolated family variants through the unchanged common controller."""
from copy import copy
import importlib.util
from pathlib import Path
import sys

import refined_controller as frozen_controller
import family_cooperation_search as stable
import linked_family_search as simultaneous
import coherent_family_search as revised

ROOT = Path(__file__).resolve().parents[3]
EXPECTED = ROOT/'revisions/transition_aware_search_20261122/refinement/refined_controller.py'
if Path(frozen_controller.__file__).resolve() != EXPECTED:
    raise RuntimeError('Unexpected frozen controller dependency')
VARIANTS = {'coherent_sequential': 'sequential_donor', 'coherent_local_control': 'sequential_local'}
METHODS = ('coherent_stable','coherent_simultaneous',*VARIANTS)
spec = importlib.util.spec_from_file_location('_coherent_cooperation_common_controller', EXPECTED)
controller = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = controller
spec.loader.exec_module(controller)
controller.METHODS = (*METHODS,*controller.METHODS)
controller.FAMILY_METHODS = (*METHODS,*controller.FAMILY_METHODS)
_original_definition, _original_run, _original_audit = controller._engine_definition, controller._run, controller.audit_decision


def engine_definition(method):
    if method == 'coherent_stable':
        return stable, dict(method=stable.METHOD,config=stable.configuration())
    if method == 'coherent_simultaneous':
        return simultaneous, dict(method=simultaneous.METHOD,
                                  config=simultaneous.configuration(cooperation_geometry='triplet'))
    if method in VARIANTS:
        return revised, dict(method=revised.METHOD,
                             config=revised.configuration(cooperation_mode=VARIANTS[method]))
    return _original_definition(method)


def run(*args,**kwargs):
    result = _original_run(*args,**kwargs)
    native = result['native_audit']
    method = native['configuration']['method']
    if method in METHODS:
        module, _ = engine_definition(method)
        native['family_operators_unchanged'] = False
        native['engine_revision'] = module.SCHEMA
    return result


def audit_decision(case,installed,observation,result):
    native=result['native_audit']; method=native['configuration']['method']
    if method not in METHODS:
        return _original_audit(case,installed,observation,result)
    module,_=engine_definition(method)
    if native['family_operators_unchanged'] is not False or native.get('engine_revision') != module.SCHEMA:
        raise ValueError('Incorrect isolated-engine provenance')
    view=copy(result);view['native_audit']=copy(native)
    view['native_audit']['family_operators_unchanged']=True
    receipt=_original_audit(case,installed,observation,view)
    return dict(receipt,revised_engine=module.SCHEMA,historical_scope_assertion_normalized=True)


controller._engine_definition=engine_definition
controller._run=run
controller.audit_decision=audit_decision
