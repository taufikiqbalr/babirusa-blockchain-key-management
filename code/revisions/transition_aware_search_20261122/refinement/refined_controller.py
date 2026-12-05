"""Common Level 2 controller with optional reconfiguration-aware search fitness.

Derived from the frozen paid controller. All selectors share the seven pilots,
mode selection, physical replay and actual-time final gate. Family operators are
unchanged; only the common scalar search score can include recovery waiting.
"""
from copy import deepcopy
import math
from time import process_time, perf_counter

from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import architecture, model
from abobft.stage6ae import search as ae
from abobft.stage6ak import adapter, service_model
import babirusa_search as babirusa
import warm_start
import controller_modes as modes
import bulk_forecast as forecast
import refined_objective as transition_objective

SCHEMA='transition-aware-search/prepared-duration-controller/v1'
METHODS=('babirusa','babirusa_no_donation','matched_local','greedy','ga','pso','gwo')
FAMILY_METHODS=('babirusa','babirusa_no_donation','matched_local')
POLICIES=('paid_arbitration','best_pilot')
PILOT_CLOCKS={'objective_cpu_ms','objective_wall_ms','call_start_cpu_ms'}


def _require(value,message):
    if not value:raise ProtocolRejected('common controller: '+message)


def _finite(value,minimum=0.):
    return type(value) in (int,float) and math.isfinite(value) and value>=minimum


def configuration(method,variant='transition',*,budget=256,cpu_limit_ms=80,seed=0,forecast_kind='causal',policy='best_pilot'):
    _require(method in METHODS and variant in transition_objective.VARIANTS and forecast_kind=='causal' and policy in POLICIES,'declared method/variant/forecast/policy')
    _require(type(budget) is int and budget>=7,'budget supports the common seven-pilot design')
    _require(cpu_limit_ms is None or _finite(cpu_limit_ms) and cpu_limit_ms>0,'positive CPU limit')
    _require(type(seed) is int and seed>=0,'nonnegative integer seed')
    return dict(schema=SCHEMA,method=method,variant=variant,forecast_kind=forecast_kind,policy=policy,budget=budget,
        transition_preparation='exact_duration_with_installed_state_preparation',
        transition_audit='full_original_ledger_recomputed_for_every_feasible_changed_engine_candidate' if variant=='transition' else 'not_applicable_to_steady_score',
        search_score='steady_latency_resource_plus_recovery_wait' if variant=='transition' else 'steady_latency_resource',
        operator_ablation='donation_disabled_only' if method=='babirusa_no_donation' else None,
        cpu_limit_ms=None if cpu_limit_ms is None else float(cpu_limit_ms),seed=seed,
        maximum_pilot_calls=7,objective_configuration=service_model.configuration(),
        forecast_variant='release_aware',final_eligibility='all_feasible_paid_pilots_and_domain_valid_engine_rows',
        search_mode_scope='Installed-relative domain of new engine proposals; all existing paid pilots remain installation options',
        installation_mode_scope='Smallest installed-relative domain containing the actual installed choice; None means retain',
        cpu_scope='Pre-final-gate controller CPU including public pilots, mode assessment, setup and search; soft between complete calls. Final all-candidate gate and minimal returned action validation are additional measured service cost; detached full-journal persistence is excluded.',
        selection_cost_scope='Entire callback wall plus minimal action validation charged by causal online harness; no free pilot, retained decision or gate. Post-callback full native-journal copying/serialization is detached and excluded.')


def _engine_definition(method):
    if method in ('greedy','ga','pso','gwo'):return ae,dict(method=method)
    config=babirusa.configuration(cooperation=method!='babirusa_no_donation')
    if method=='matched_local':config=babirusa.configuration(max_families=1,adaptive_families=False,
        cooperation=False,cost_scheduler=False,scouts=False,swimming=False)
    return babirusa,dict(method=babirusa.METHOD,config=config)


def _pilot_pay(case,installed,spec,call_id,start_cpu,cpu_limit_ms=None):
    begin,wall=process_time(),perf_counter()
    if call_id and cpu_limit_ms is not None and 1000*(begin-start_cpu)>=cpu_limit_ms:return None
    values=deepcopy(spec['vector']);plan=evaluation=error=None;called=False
    try:
        with modes.context(case,installed,spec['mode']):
            plan=architecture.decode(case,values)
            called=True
            evaluation=model.evaluate(case,plan)
            _require(type(evaluation) is dict and type(evaluation.get('feasible')) is bool and
                _finite(evaluation.get('score')),'finite complete pilot objective')
    except Exception as exc:
        error=type(exc).__name__+': '+str(exc)[:256]
    return dict(call_id=call_id,vector=values,operator='incumbent' if call_id==0 else 'public_pilot',
        parent_call_ids=[] if call_id==0 else [0],proposal=deepcopy(spec),family_id=None,
        plan=deepcopy(plan),evaluation_result=deepcopy(evaluation),error=error,model_called=called,
        feasible=error is None and evaluation['feasible'],score=float(evaluation['score']) if error is None else None,
        objective_cpu_ms=1000*(process_time()-begin),objective_wall_ms=1000*(perf_counter()-wall),
        call_start_cpu_ms=1000*(begin-start_cpu),ledger_source='pilot',mode=spec['mode'])


def _minimum_mode(case,installed,plan):
    for mode in modes.MODES:
        if modes.allowed(case,plan,installed,mode):return mode
    raise ProtocolRejected('common controller: installation is not globally feasible')


def _mode_choice(case,installed,rows,assessment,policy):
    _require(policy in POLICIES,'declared mode-selection policy')
    if assessment['reason']=='expired_public_horizon':return None,'expired_public_horizon'
    by_id={row['call_id']:row for row in rows}
    worthwhile=[]
    for entry in assessment['candidate_assessments']:
        _require(entry['call_id'] in by_id,'pilot assessment references an actual paid row')
        if not entry['changed']:continue
        retain=assessment['retain_cost_ms']
        if retain is None or retain-entry['predicted_cost_ms']>assessment['threshold_ms']+1e-9:
            worthwhile.append(entry)
    if not worthwhile:return None,'no_paid_pilot_justifies_adaptation'
    if policy=='best_pilot':
        best=min(worthwhile,key=lambda entry:(entry['predicted_cost_ms'],entry['call_id']))
        return _minimum_mode(case,installed,by_id[best['call_id']]['plan']),'smallest_domain_of_best_worthwhile_paid_pilot'
    # The paid-arbitration arm deliberately preserves the previous search rule.
    for mode in modes.MODES:
        for entry in worthwhile:
            if modes.allowed(case,by_id[entry['call_id']]['plan'],installed,mode):
                return mode,'least_permissive_worthwhile_paid_pilot'
    return None,'no_paid_pilot_justifies_adaptation'


def _combined_rows(pilots,engine):
    rows=[dict(row) for row in pilots]
    if engine is not None:
        offset=len(rows)
        for native in engine['evaluation_log']:
            row=dict(native)
            row.update(engine_call_id=native['call_id'],ledger_source='engine',call_id=offset+native['call_id'])
            row['parent_call_ids']=[offset+i for i in native['parent_call_ids']]
            rows.append(row)
    return rows


def _eligible(case,installed,rows,mode):
    """Every eligible option is already paid; no reconstruction/evaluation here."""
    eligible=[]
    for row in rows:
        _require(row.get('ledger_source') in ('pilot','engine'),'known paid ledger source')
        if row['ledger_source']=='engine' and row.get('plan') is not None:
            _require(mode is not None,'engine candidates require a declared search domain')
            modes.check(case,row['plan'],installed,mode)
        evaluation=row.get('evaluation_result')
        if (row.get('model_called') is not True or row.get('feasible') is not True or
            row.get('error') is not None or not isinstance(evaluation,dict) or
            evaluation.get('feasible') is not True or not _finite(evaluation.get('score')) or
            forecast.metrics(row) is None or row.get('plan') is None):continue
        if modes.allowed(case,row['plan'],installed,'full'):eligible.append(row)
    return eligible


def _selection_provenance(case,installed,mode,final,pilots,engine):
    """Validate a genuine paid source separately from its installation domain."""
    combined=_combined_rows(pilots,engine)
    by_id={row['call_id']:row for row in combined}
    chosen=final['chosen_row'];identity=chosen.get('call_id')
    _require(type(identity) is int and identity in by_id and chosen==by_id[identity],
        'selected option is an unchanged actual paid ledger row')
    _require(chosen['plan']==final['chosen_plan'],'selected ledger plan equals installed action')
    changed=chosen['plan']!=installed
    _require(changed==final['changed'],'gate action matches installed plan identity')
    architecture.validate_plan(case,chosen['plan'])
    installation_mode=_minimum_mode(case,installed,chosen['plan']) if changed else None
    outside=changed and (mode is None or not modes.allowed(case,chosen['plan'],installed,mode))
    if changed:
        _require(any(row['call_id']==identity for row in _eligible(case,installed,[chosen],mode)),
            'selected change has a complete feasible paid objective')
    if chosen['ledger_source']=='engine':
        _require(engine is not None and mode is not None and not outside,'selected engine option obeys its search domain')
    if outside:
        _require(chosen['ledger_source']=='pilot' and identity<len(pilots) and chosen==pilots[identity],
            'outside-domain installation must be an original paid pilot')
    return dict(search_mode=mode,installation_mode=installation_mode,
        candidate_source=chosen['ledger_source'],candidate_global_call_id=identity,
        candidate_engine_call_id=chosen.get('engine_call_id'),
        candidate_pilot_name=chosen['proposal']['name'] if chosen['ledger_source']=='pilot' else None,
        installation_outside_search_mode=outside)


def make_controller(method,variant='transition',budget=256,cpu_limit_ms=80,seed=0,*,forecast_kind='causal',policy='best_pilot'):
    """Return callback(case, actually_installed_plan, whitelisted_observation)."""
    cfg=configuration(method,variant,budget=budget,cpu_limit_ms=cpu_limit_ms,seed=seed,forecast_kind=forecast_kind,policy=policy)
    invocation=0
    def callback(public_case,installed_plan,observation):
        nonlocal invocation
        serial=invocation;invocation+=1
        return _run(public_case,installed_plan,observation,cfg,serial)
    callback.configuration=deepcopy(cfg)
    return callback


def _run(case,installed,observation,cfg,serial):
    start_cpu,start_wall=process_time(),perf_counter()
    elapsed_cpu=lambda:1000*(process_time()-start_cpu)
    elapsed_wall=lambda:1000*(perf_counter()-start_wall)
    architecture.validate_plan(case,installed)
    _require(observation.get('installed_plan_digest')==digest(installed),'observation belongs to actual installed plan')
    specs=modes.pilot_specs(case,installed)
    _require(len(specs)==cfg['maximum_pilot_calls'],'fixed common pilot design')
    pilots=[];pilot_stop='completed_common_pilots'
    with adapter.context(cfg['objective_configuration']):
        for spec in specs:
            if pilots and cfg['cpu_limit_ms'] is not None and elapsed_cpu()>=cfg['cpu_limit_ms']:
                pilot_stop='cpu_ceiling_between_pilots';break
            row=_pilot_pay(case,installed,spec,len(pilots),start_cpu,cfg['cpu_limit_ms'])
            if row is None:
                pilot_stop='cpu_ceiling_between_pilots';break
            pilots.append(row)
    pilot_stop_cpu_ms=elapsed_cpu()
    _require(pilots and pilots[0]['plan']==installed,'mandatory complete installed pilot')
    prepared=forecast.prepare(case,pilots[0],observation,kind=cfg['forecast_kind'])
    pilot_prepare_begin_cpu,pilot_prepare_begin_wall=process_time(),perf_counter()
    pilot_options=forecast.prepare_candidates(case,pilots,prepared)
    pilot_preparation_cpu_ms=1000*(process_time()-pilot_prepare_begin_cpu)
    pilot_preparation_wall_ms=1000*(perf_counter()-pilot_prepare_begin_wall)
    pilot_gate_wall=elapsed_wall();gate_begin_cpu,gate_begin_wall=process_time(),perf_counter()
    pilot_assessment=forecast.choose(case,pilots,prepared,pilot_gate_wall,candidates=pilot_options)
    pilot_gate_cpu_ms=1000*(process_time()-gate_begin_cpu);pilot_gate_wall_ms=1000*(perf_counter()-gate_begin_wall)
    mode,mode_reason=_mode_choice(case,installed,pilots,pilot_assessment,cfg['policy'])
    engine=None;engine_parameters=None;engine_skip=None;engine_budget_checkpoint_cpu_ms=None;search_snapshot=None
    search_decision_cpu_ms=elapsed_cpu();search_decision_wall_ms=elapsed_wall()
    if mode is None:engine_skip='conditional_retention'
    elif observation.get('horizon_ms',0)<=search_decision_wall_ms:engine_skip='public_horizon_exhausted'
    elif cfg['cpu_limit_ms'] is not None and search_decision_cpu_ms>=cfg['cpu_limit_ms']:engine_skip='controller_cpu_exhausted'
    elif cfg['budget']<=len(pilots):engine_skip='paid_budget_exhausted'
    else:
        module,kwargs=_engine_definition(cfg['method'])
        vector=architecture.encode(case,installed)
        search_snapshot=transition_objective.prepare(case,prepared,search_decision_wall_ms)
        with modes.context(case,installed,mode),warm_start.context(case,vector),adapter.context(cfg['objective_configuration']),transition_objective.context(case,prepared,search_snapshot,cfg['variant']):
            engine_budget_checkpoint_cpu_ms=elapsed_cpu()
            remaining_cpu=None if cfg['cpu_limit_ms'] is None else cfg['cpu_limit_ms']-engine_budget_checkpoint_cpu_ms
            if remaining_cpu is not None and remaining_cpu<=0:
                engine_skip='controller_cpu_exhausted_during_setup'
            else:
                kwargs.update(budget=cfg['budget']-len(pilots),seed=cfg['seed']+serial,cpu_limit_ms=remaining_cpu)
                if cfg['method'] in FAMILY_METHODS:kwargs['initial_vector']=vector
                engine_parameters=deepcopy(kwargs)
                engine=module.optimize(case,**kwargs)
                _require(engine['evaluation_log'][0]['plan']==installed,'engine incumbent is freshly paid actual installed plan')
                for row in engine['evaluation_log']:
                    if row['plan'] is not None:modes.check(case,row['plan'],installed,mode)
    combined=_combined_rows(pilots,engine)
    eligible=_eligible(case,installed,combined,mode)
    final_prepare_begin_cpu,final_prepare_begin_wall=process_time(),perf_counter()
    final_options=forecast.prepare_candidates(case,eligible,prepared)
    final_preparation_cpu_ms=1000*(process_time()-final_prepare_begin_cpu)
    final_preparation_wall_ms=1000*(perf_counter()-final_prepare_begin_wall)
    final_gate_wall=elapsed_wall();pre_final_gate_cpu_ms=elapsed_cpu()
    final_begin_cpu,final_begin_wall=process_time(),perf_counter()
    final=forecast.choose(case,eligible,prepared,final_gate_wall,candidates=final_options)
    final_gate_cpu_ms=1000*(process_time()-final_begin_cpu);final_gate_wall_ms=1000*(perf_counter()-final_begin_wall)
    provenance=_selection_provenance(case,installed,mode,final,pilots,engine)
    changed=final['changed']
    paid=len(pilots)+(engine['objective_calls'] if engine else 0)
    _require(paid<=cfg['budget'],'one shared paid ceiling')
    timing=dict(pilot_stop_cpu_ms=pilot_stop_cpu_ms,search_decision_cpu_ms=search_decision_cpu_ms,search_decision_wall_ms=search_decision_wall_ms,
        pilot_preparation_cpu_ms=pilot_preparation_cpu_ms,pilot_preparation_wall_ms=pilot_preparation_wall_ms,
        final_preparation_cpu_ms=final_preparation_cpu_ms,final_preparation_wall_ms=final_preparation_wall_ms,
        pilot_gate_snapshot_wall_ms=pilot_gate_wall,pilot_gate_cpu_ms=pilot_gate_cpu_ms,pilot_gate_wall_ms=pilot_gate_wall_ms,
        final_gate_snapshot_wall_ms=final_gate_wall,pre_final_gate_cpu_ms=pre_final_gate_cpu_ms,
        final_gate_cpu_ms=final_gate_cpu_ms,final_gate_wall_ms=final_gate_wall_ms,
        controller_internal_cpu_ms=elapsed_cpu(),controller_internal_wall_ms=elapsed_wall())
    audit=dict(schema=SCHEMA,configuration=deepcopy(cfg),invocation_index=serial,
        case_digest=digest(case),installed_plan_digest=digest(installed),observation_digest=digest(observation),
        pilot_rows=pilots,pilot_stop=pilot_stop,prepared_forecast=prepared,pilot_assessment=pilot_assessment,
        selected_mode=mode,search_mode=mode,selection_provenance=provenance,mode_reason=mode_reason,engine_parameters=engine_parameters,engine_result=engine,engine_skip_reason=engine_skip,
        engine_budget_checkpoint_cpu_ms=engine_budget_checkpoint_cpu_ms,search_objective_snapshot=search_snapshot,
        final_gate=final,eligible_global_call_ids=[row['call_id'] for row in eligible],
        pilot_calls=len(pilots),engine_calls=0 if engine is None else engine['objective_calls'],total_paid_calls=paid,
        total_model_calls=sum(row['model_called'] for row in pilots)+(engine['actual_model_calls'] if engine else 0),timing=timing,
        objective_unchanged=cfg['variant']=='steady',service_model_unchanged=True,family_operators_unchanged=True,fitness_cache=False)
    metadata=_metadata(audit)
    return dict(action='switch' if changed else 'retain',candidate_plan=deepcopy(final['chosen_plan']),decision_metadata=metadata,native_audit=audit)


def _metadata(audit):
    cfg=audit['configuration'];final=audit['final_gate']
    return dict(schema=SCHEMA,method=cfg['method'],variant=cfg['variant'],policy=cfg['policy'],forecast_kind=cfg['forecast_kind'],
        selected_mode=audit['selected_mode'],search_mode=audit['search_mode'],
        installation_mode=audit['selection_provenance']['installation_mode'],
        selection_provenance=deepcopy(audit['selection_provenance']),forecast_variant=cfg['forecast_variant'],
        mode_reason=audit['mode_reason'],pilot_calls=audit['pilot_calls'],engine_calls=audit['engine_calls'],total_paid_calls=audit['total_paid_calls'],
        predicted_drain_ms=final['predicted_drain_ms'],forecast_cost_ms=final['forecast_cost_ms'],retain_cost_ms=final['retain_cost_ms'],
        benefit_ms=final['benefit_ms'],threshold_ms=final['threshold_ms'],horizon_ms=final['horizon_ms'],
        final_gate_reason=final['reason'],engine_skip_reason=audit['engine_skip_reason'],timing=deepcopy(audit['timing']))


def audit_decision(case,installed,observation,result):
    """Recompute every paid objective and decision under the recorded contexts.

    Native measured clocks are validated and supplied to deterministic forecasts;
    the engine's own audit replays its recorded CPU-conditioned family schedule.
    No physical wall-clock recreation or omitted paid-call substitution occurs.
    """
    native=result['native_audit'];cfg=native['configuration']
    expected_config=configuration(cfg['method'],cfg['variant'],budget=cfg['budget'],cpu_limit_ms=cfg['cpu_limit_ms'],seed=cfg['seed'],forecast_kind=cfg['forecast_kind'],policy=cfg['policy'])
    _require(cfg==expected_config and native['schema']==SCHEMA,'configuration/schema')
    _require(native['case_digest']==digest(case) and native['installed_plan_digest']==digest(installed) and native['observation_digest']==digest(observation),'causal context digests')
    pilots=native['pilot_rows'];specs=modes.pilot_specs(case,installed)
    _require(1<=len(pilots)<=7,'paid pilot count')
    timing=native['timing']
    _require(all(_finite(value) for value in timing.values()),'finite measured controller timings')
    _require(timing['pilot_gate_snapshot_wall_ms']<=timing['final_gate_snapshot_wall_ms']<=timing['controller_internal_wall_ms'],'gate wall chronology')
    _require(timing['final_gate_snapshot_wall_ms']+timing['final_gate_wall_ms']<=timing['controller_internal_wall_ms']+1e-6,'final gate contained in wall')
    _require(timing['pilot_stop_cpu_ms']<=timing['search_decision_cpu_ms']<=timing['pre_final_gate_cpu_ms'],'pre-search CPU chronology')
    _require(timing['pilot_gate_snapshot_wall_ms']<=timing['search_decision_wall_ms']<=timing['final_gate_snapshot_wall_ms'],'mode/search wall chronology')
    _require(native['pilot_stop']==('completed_common_pilots' if len(pilots)==7 else 'cpu_ceiling_between_pilots'),'pilot stopping reason')
    _require(len(pilots)==7 or cfg['cpu_limit_ms'] is not None and timing['pilot_stop_cpu_ms']>=cfg['cpu_limit_ms'],'censored pilot CPU exhaustion')
    previous=-1.
    with adapter.context(cfg['objective_configuration']):
        for i,row in enumerate(pilots):
            _require(all(_finite(row.get(key)) for key in PILOT_CLOCKS),'finite pilot clocks')
            _require(previous<=row['call_start_cpu_ms']<=timing['pre_final_gate_cpu_ms'],'pilot CPU chronology')
            _require(i==0 or cfg['cpu_limit_ms'] is None or row['call_start_cpu_ms']<cfg['cpu_limit_ms'],'pilot starts within soft CPU ceiling')
            previous=row['call_start_cpu_ms']
            expected=_pilot_pay(case,installed,specs[i],i,process_time())
            _require({k:v for k,v in row.items() if k not in PILOT_CLOCKS}=={k:v for k,v in expected.items() if k not in PILOT_CLOCKS},'exact independently paid pilot')
            if row['plan'] is not None:modes.check(case,row['plan'],installed,specs[i]['mode'])
    prepared=forecast.prepare(case,pilots[0],observation,kind=cfg['forecast_kind'])
    _require(prepared==native['prepared_forecast'],'prepared causal forecast')
    pilot_options=forecast.prepare_candidates(case,pilots,prepared)
    assessment=forecast.choose(case,pilots,prepared,timing['pilot_gate_snapshot_wall_ms'],candidates=pilot_options)
    _require(assessment==native['pilot_assessment'],'pilot gate')
    mode,reason=_mode_choice(case,installed,pilots,assessment,cfg['policy'])
    _require((mode,reason)==(native['selected_mode'],native['mode_reason']) and native['search_mode']==mode,'common conditional search-mode rule')
    engine=native['engine_result']
    search_snapshot=native['search_objective_snapshot']
    if search_snapshot is not None:
        _require(search_snapshot==transition_objective.prepare(case,prepared,timing['search_decision_wall_ms']),'stationary public-state search objective')
    expected_skip=('conditional_retention' if mode is None else
        'public_horizon_exhausted' if observation.get('horizon_ms',0)<=timing['search_decision_wall_ms'] else
        'controller_cpu_exhausted' if cfg['cpu_limit_ms'] is not None and timing['search_decision_cpu_ms']>=cfg['cpu_limit_ms'] else
        'paid_budget_exhausted' if cfg['budget']<=len(pilots) else None)
    checkpoint=native['engine_budget_checkpoint_cpu_ms']
    if expected_skip is None and checkpoint is not None and cfg['cpu_limit_ms'] is not None and checkpoint>=cfg['cpu_limit_ms']:
        expected_skip='controller_cpu_exhausted_during_setup'
    _require(native['engine_skip_reason']==expected_skip and (engine is None)==(expected_skip is not None),'recorded-clock search dispatch')
    if engine is None:_require(native['engine_parameters'] is None,'unstarted engine has no allocation')
    if engine is not None:
        _require(mode is not None and native['engine_skip_reason'] is None,'engine is authorized by mode')
        module,kwargs=_engine_definition(cfg['method']);parameters=native['engine_parameters']
        vector=architecture.encode(case,installed)
        _require(parameters['budget']==cfg['budget']-len(pilots) and parameters['seed']==cfg['seed']+native['invocation_index'],'remaining shared budget and invocation seed')
        _require(parameters['method']==kwargs['method'] and parameters.get('config')==kwargs.get('config'),'unchanged family/matched configuration')
        _require(parameters['cpu_limit_ms'] is None if cfg['cpu_limit_ms'] is None else _finite(parameters['cpu_limit_ms']) and 0<parameters['cpu_limit_ms']<=cfg['cpu_limit_ms'],'remaining positive CPU allocation')
        checkpoint=native['engine_budget_checkpoint_cpu_ms']
        _require(_finite(checkpoint) and checkpoint<=timing['pre_final_gate_cpu_ms'],'engine budget checkpoint')
        _require(cfg['cpu_limit_ms'] is None or parameters['cpu_limit_ms']==cfg['cpu_limit_ms']-checkpoint,'assessment/setup CPU deducted from engine cap')
        _require(cfg['method'] not in FAMILY_METHODS or parameters['initial_vector']==vector,'fresh installed engine initial vector')
        _require(engine['budget']==parameters['budget'] and engine['cpu_limit_ms']==parameters['cpu_limit_ms'] and engine['seed']==parameters['seed'],'engine parameters')
        _require(search_snapshot is not None,'started engine has a frozen search objective')
        with modes.context(case,installed,mode),warm_start.context(case,vector),adapter.context(cfg['objective_configuration']),transition_objective.context(case,prepared,search_snapshot,cfg['variant'],audit_full=True):
            _require(module.audit_result(engine,case)['valid'],'independent engine audit')
            for row in engine['evaluation_log']:
                if row['plan'] is not None:modes.check(case,row['plan'],installed,mode)
    combined=_combined_rows(pilots,engine);eligible=_eligible(case,installed,combined,mode)
    _require(native['eligible_global_call_ids']==[row['call_id'] for row in eligible],'complete feasible paid candidate set across declared search domains')
    final_options=forecast.prepare_candidates(case,eligible,prepared)
    final=forecast.choose(case,eligible,prepared,timing['final_gate_snapshot_wall_ms'],candidates=final_options)
    _require(final==native['final_gate'],'final all-paid-candidate gate')
    provenance=_selection_provenance(case,installed,mode,final,pilots,engine)
    _require(native['selection_provenance']==provenance,'actual paid source and installation domain provenance')
    _require(result['candidate_plan']==final['chosen_plan'] and result['action']==('switch' if final['changed'] else 'retain'),'returned installation action')
    engine_calls=0 if engine is None else engine['objective_calls']
    _require(native['pilot_calls']==len(pilots) and native['engine_calls']==engine_calls and native['total_paid_calls']==len(pilots)+engine_calls<=cfg['budget'],'complete shared paid accounting')
    _require(native['total_model_calls']==sum(row['model_called'] for row in pilots)+(engine['actual_model_calls'] if engine else 0),'model call accounting')
    _require(result['decision_metadata']==_metadata(native),'decision metadata matches paid audited result')
    _require(native['objective_unchanged']==(cfg['variant']=='steady') and native['service_model_unchanged'] and native['family_operators_unchanged'] and not native['fitness_cache'],'scope claims')
    return dict(valid=True,schema=SCHEMA+'/audit',total_paid_calls=native['total_paid_calls'],pilot_calls=len(pilots),engine_calls=engine_calls,selected_mode=mode,
        search_mode=mode,installation_mode=provenance['installation_mode'],
        scope='Exact paid objectives, engine search domains, paid-pilot installation exceptions, and saved-clock gate decisions; measured native clocks are interval-checked, not recreated.')
