#!/usr/bin/env python3
"""Verify closed fit/calibration evidence, then freeze one Stage 6 profile.

Validation outcomes are not accepted by this command. Unsupported measured
profiles are saved without weakening their gate or changing planned splits.
"""
from __future__ import annotations

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import shutil
import time

from abobft.common import ProtocolRejected, canonical, digest
from abobft.stage5c.audit import audit_prefix
from abobft.stage5b.calibration import COMPONENTS, fit as fit_stage_components
from abobft.stage6.calibration_service import calibration_plan
from abobft.stage6.measurements import extract_case, paired_observation
from abobft.stage6.model import fit_profile, summarize_pair


ROOT = Path(__file__).resolve().parents[1]
PHASE_PAIR_COUNTS = dict(fit=6, calibration=3, validation=3)
AUDIT_FIELDS = ("actual_finalized_orders", "all_offered_count", "chains", "completed",
    "configuration_sha256", "final_chain_heads", "independently_checked_commit_proofs",
    "individually_checked_ready_checkpoint_attestations", "outbound_rows",
    "raw_journal_sha256", "replayed_order_instances", "replica_journals",
    "service_observations_verified")
DERIVED_CASE_FILES = {"archive_manifest.json", "prefix_audit.json", "measurements.json"}


def require(value, message):
    if not value:
        raise ProtocolRejected("Stage 6 evidence verification: " + message)


def read_json(path):
    return json.loads(Path(path).read_text())


def file_sha(path):
    hasher = sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(block)
    return hasher.hexdigest()


def write_json(path, value):
    with Path(path).open("xb") as stream:
        stream.write(canonical(value) + b"\n")


def relative_file(directory, name):
    relative = Path(name)
    require(isinstance(name, str) and not relative.is_absolute()
        and bool(relative.parts) and ".." not in relative.parts,
        "manifest path must stay inside its directory")
    path = Path(directory) / relative
    require(path.is_file(), "missing manifest file " + str(path))
    return path


def verify_source(directory, manifest, *, compare_current=True):
    require(isinstance(manifest, dict) and bool(manifest), "nonempty frozen source manifest")
    frozen_names = {str(path.relative_to(Path(directory) / "source"))
        for path in (Path(directory) / "source").rglob("*") if path.is_file()}
    require(frozen_names == set(manifest), "frozen source inventory differs from manifest")
    for name, expected in manifest.items():
        require(file_sha(relative_file(Path(directory) / "source", name)) == expected,
            "copied source hash mismatch: " + name)
        if compare_current:
            require(file_sha(relative_file(ROOT, name)) == expected,
                "current executing library differs from frozen source: " + name)
    return dict(files=len(manifest), manifest_digest=digest(manifest),
        frozen_copies_verified=True, executing_libraries_match=compare_current)


def verify_closed_case(directory, row, item, *, recheck_signed_prefix=True):
    directory = Path(directory)
    manifest = read_json(directory / "archive_manifest.json")
    archive = row["archive"]
    require(isinstance(manifest, dict) and bool(manifest), "closed archive inventory")
    require(archive["after_processes_stopped"] is True
        and archive["files"] == len(manifest) and archive["sha256"] == digest(manifest),
        "closed archive receipt and original inventory disagree")
    # Audit/extraction outputs are intentionally generated after byte archival.
    # Every original file remains checked; unexpected later files are rejected.
    present = {str(path.relative_to(directory)) for path in directory.rglob("*") if path.is_file()}
    require(set(manifest).issubset(present)
        and present-set(manifest) <= DERIVED_CASE_FILES,
        "unexpected post-archive file or missing original evidence")
    for name, expected in manifest.items():
        require(file_sha(relative_file(directory,name)) == expected, "original closed bytes changed: " + name)
    require(row["case_sha256"] == file_sha(directory / "case.json")
        == manifest.get("case.json"), "case hash does not match phase/archive receipt")
    case = read_json(directory / "case.json")
    require(case["prespecified_item"] == item, "actual case differs from exact frozen treatment item")
    require(case["completed"] is True and case["all_processes_stopped"] is True
        and not case["runtime_errors"], "failed or live case cannot enter this complete calibration phase")
    require(case["seed"] == item["seed"] and case["split"] == item["split"]
        and case["pair_id"] == item["pair_id"] and case["arm"] == item["arm"],
        "actual arm identity differs from frozen plan")
    audit = read_json(directory / "prefix_audit.json")
    require(audit["completed"] is True and audit["original_journals_unchanged"] is True
        and audit["chains"] == 3 and audit["replica_journals"] == 24,
        "incomplete signed-prefix audit")
    for node, expected in audit["raw_journal_sha256"].items():
        name = node.replace("/", "_") + "/replica.sqlite"
        require(manifest.get(name) == expected, "audit did not cover the archived original journal")
    if recheck_signed_prefix:
        verified = audit_prefix(case,directory)
        for key in AUDIT_FIELDS:
            require(verified[key] == audit[key], "fresh signed-prefix audit differs: " + key)
        require(verified["original_journals_unchanged"] is True,
            "fresh audit changed original journals")
    measurement = extract_case(directory)
    require(canonical(measurement) == canonical(read_json(directory / "measurements.json")),
        "fresh timing extraction differs from stored derived measurements")
    # Repeat original byte checks after any SQLite-copy audit/extraction.
    for name, expected in manifest.items():
        require(file_sha(directory / name) == expected, "verification modified original bytes: " + name)
    proof = dict(name=directory.name, case_sha256=row["case_sha256"],
        original_inventory_digest=digest(manifest), files=len(manifest),
        prefix_audit_sha256=file_sha(directory / "prefix_audit.json"),
        measurements_sha256=file_sha(directory / "measurements.json"),
        signed_prefix_rechecked_on_copies=recheck_signed_prefix,
        original_bytes_unchanged=True)
    return case, measurement, proof


def load_phase(directory, phase, *, expected_plan=None, expected_source=None,
        recheck_signed_prefix=True):
    """Require one exact complete audited phase and reconstruct every raw pair.

    No selection of successful blocks or replacement seeds is accepted. The
    optional disabled audit switch exists for isolated synthetic unit fixtures;
    neither public CLI uses it. Original evidence is never opened writable.
    """
    directory = Path(directory)
    require(phase in PHASE_PAIR_COUNTS, "fit, calibration or validation phase required")
    receipt = read_json(directory / "receipt.json")
    require(receipt.get("schema") == "stage6/calibration-phase-receipt/v1"
        and receipt["phase"] == phase and receipt.get("excluded_from_fit") is False,
        "wrong phase receipt or smoke evidence")
    require(all(receipt.get(name) is True for name in
        ("completed_declared_phase", "all_runs_valid", "source_dependencies_unchanged")),
        "phase did not complete all predeclared valid cases with unchanged source")
    plan = read_json(directory / "plan.json")
    require(plan == calibration_plan(), "phase differs from exact complete predeclared matrix")
    if expected_plan is not None:
        require(plan == expected_plan, "phase plans differ")
    items = [item for item in plan["runs"] if item["split"] == phase]
    pair_ids = list(dict.fromkeys(item["pair_id"] for item in items))
    expected_count = PHASE_PAIR_COUNTS[phase]
    require(len(pair_ids) == expected_count and len(items) == 2*expected_count,
        "predeclared phase pair count")
    require(receipt["declared_phase_runs"] == len(items)
        and receipt["paired_blocks"] == expected_count, "receipt omits declared phase runs/pairs")
    rows = receipt["runs"]
    require(isinstance(rows,list) and len(rows) == len(items), "complete phase run denominator")
    manifest = read_json(directory / "source_manifest.json")
    require(receipt["source_manifest_digest"] == digest(manifest), "receipt source digest differs")
    if expected_source is not None:
        require(manifest == expected_source, "source changed between independently scheduled phases")
    source_proof = verify_source(directory,manifest)
    cases, measurements, proofs, paths = {}, {}, [], {}
    for row, item in zip(rows,items):
        expected_name = f"{item['index']:02d}_{item['seed']}_{item['arm']}"
        require(row["name"] == expected_name and row["index"] == item["index"]
            and row["pair_id"] == item["pair_id"] and row["seed"] == item["seed"]
            and row["arm"] == item["arm"] and row["split"] == phase,
            "case order or identities changed from predeclaration")
        require(row["completed"] is True and row["prefix_audit_passed"] is True
            and row["extraction_passed"] is True and row["error"] is None,
            "phase contains an unaudited or failed case")
        case, measurement, proof = verify_closed_case(directory / expected_name,row,item,
            recheck_signed_prefix=recheck_signed_prefix)
        cases[expected_name], measurements[expected_name] = case, measurement
        proofs.append(proof)
        paths.setdefault(item["pair_id"],{})[item["arm"]] = directory / expected_name
    reconstructed = []
    for identity in pair_ids:
        first_arm = next(item["arm"] for item in items if item["pair_id"] == identity)
        row = paired_observation(paths[identity],first_arm=first_arm,plan=plan)
        summarize_pair(row)
        reconstructed.append(row)
    stored_pairs = read_json(directory / "paired_observations.json")
    require(canonical(stored_pairs) == canonical(reconstructed),
        "stored paired rows differ from fresh public/certified reconstruction")
    proof = dict(phase=phase, directory=str(directory.resolve()),
        receipt_sha256=file_sha(directory / "receipt.json"),
        plan_sha256=file_sha(directory / "plan.json"), plan_digest=digest(plan),
        source=source_proof, paired_rows_sha256=file_sha(directory / "paired_observations.json"),
        observation_digests=[digest(row) for row in reconstructed], cases=proofs,
        exact_complete_phase=True)
    return dict(plan=plan, source_manifest=manifest, receipt=receipt, pairs=reconstructed,
        cases=cases, measurements=measurements, verification=proof)


def freeze_profile(fit_directory, calibration_directory, output):
    fit = load_phase(fit_directory,"fit")
    calibration = load_phase(calibration_directory,"calibration",expected_plan=fit["plan"],
        expected_source=fit["source_manifest"])
    plan = {split:[block["pair_id"] for block in fit["plan"]["blocks"] if block["split"] == split]
        for split in PHASE_PAIR_COUNTS}
    observations = fit["pairs"]+calibration["pairs"]
    profile = fit_profile(observations,plan)
    components = fit_component_profiles(fit)
    output = Path(output)
    output.mkdir(parents=True,exist_ok=False)
    write_json(output / "frozen_profile.json",profile)
    write_json(output / "frozen_component_profiles.json",components)
    write_json(output / "fit_calibration_observations.json",observations)
    write_json(output / "plan.json",fit["plan"])
    write_json(output / "source_manifest.json",fit["source_manifest"])
    write_json(output / "input_verification.json",[fit["verification"],calibration["verification"]])
    shutil.copyfile(__file__,output / "fit_stage6_profile.py")
    receipt = dict(schema="stage6/model-fit-receipt/v1", profile_id=profile["profile_id"],
        profile_sha256=file_sha(output / "frozen_profile.json"),
        component_profile_set_id=components["profile_set_id"],
        component_profile_sha256=file_sha(output / "frozen_component_profiles.json"),
        fit_script_sha256=file_sha(__file__),source_manifest_digest=digest(fit["source_manifest"]),
        plan_digest=digest(fit["plan"]), input_verification_digest=digest([fit["verification"],calibration["verification"]]),
        observation_digests=[digest(row) for row in observations],
        fit_blocks=len(fit["pairs"]), calibration_blocks=len(calibration["pairs"]),
        validation_blocks_declared=plan["validation"], validation_outcomes_read=False,
        frozen_before_validation_use=True, frozen_at_unix=time.time(),
        supported=profile["supported"], unsupported_reasons=profile["unsupported_reasons"],
        scope="restricted H8 global record-QoS contrast, not all transition resource/economic cost",
        uncertainty="maximum error of three calibration blocks is empirical, not a 95% interval",
        no_refit_or_outcome_dependent_tuning=True)
    write_json(output / "fit_receipt.json",receipt)
    return receipt


def fit_component_profiles(fit):
    """Descriptive measured stage quantiles, fit phase only, never role pooled.

    The unchanged Stage 5b minimum and engineering allowance are predeclared.
    Partial stages remain explicit coverage failures outside the quantile fit;
    repeated observations within a live arm are not independent trial counts.
    """
    groups = []
    for arm in ("retain","switch"):
        trace_ids = sorted(case["trace_id"] for case in fit["cases"].values() if case["arm"] == arm)
        for chain in ("local-0","regional-0","global-0"):
            observations,partial = [],[]
            invalid_boundaries = Counter()
            for name,case in fit["cases"].items():
                if case["arm"] != arm:
                    continue
                measured = fit["measurements"][name]["stage_measurements"]
                observations += [row for row in measured["observations"] if row["chain"] == chain]
                partial += [row for row in measured["partial_stages"] if row.get("chain") == chain]
                for component in COMPONENTS:
                    # The older extractor's rejection counters are case-wide.
                    # Without a tier label conservatively close every matching
                    # tier/component mask instead of dropping a rejected pair.
                    invalid_boundaries[component] += sum(measured["coverage"].get(prefix+component,0)
                        for prefix in ("negative_or_discontinuous_","late_completion_"))
            engines = {row["engine"] for row in observations}
            require(len(engines) <= 1,"mixed protocol engines inside one component construct")
            fitted = fit_stage_components(observations,trace_ids,
                engine=next(iter(engines),None),min_samples=3,safety_factor=1.25)
            partial_counts = Counter(row["component"] for row in partial)
            coverage = []
            for component in COMPONENTS:
                actual = [row for row in observations if row["component"] == component]
                complete_count = sum(row.get("event_observed",True) for row in actual)
                censored_count = len(actual)-complete_count
                descriptive = [row for row in fitted["components"] if row["component"] == component]
                reasons = []
                if not descriptive:
                    reasons.append("no matching measured construct")
                if any(not row["pooled"]["supported"] for row in descriptive):
                    reasons.append("insufficient complete same-scope measurements")
                if partial_counts[component]:
                    reasons.append("matching unidentified partial stages retained")
                if censored_count:
                    reasons.append("matching right-censored durations retained")
                if invalid_boundaries[component]:
                    reasons.append("case-wide matching negative/discontinuous/late boundaries rejected")
                coverage.append(dict(component=component,complete_count=complete_count,
                    censored_count=censored_count,partial_count=partial_counts[component],
                    invalid_casewide_boundary_count=invalid_boundaries[component],
                    descriptive_scope_support={row["scope"]:row["pooled"]["supported"] for row in descriptive},
                    deployment_support_mask=not reasons,unsupported_reasons=reasons,
                    mask_scope="necessary complete-measurement coverage only; actual query size/scope, held-out error, and applicability checks still required"))
            groups.append(dict(chain=chain,tier=chain.split("-")[0],arm=arm,
                profile=fitted,fit_trace_ids=trace_ids,
                partial_evidence=partial,partial_component_counts=dict(partial_counts),
                component_coverage=coverage,
                actual_view_recovery_observations=sum(row["component"] == "view_recovery" for row in observations),
                scope="same tier, arm, engine, component and measurement scope only; observed within-arm epoch mixture retained",
                caution="complete quantiles condition on available measured rows; explicit partial coverage can still preclude deployment support"))
    result = dict(schema="stage6/compact-component-profile-set/v1",training_split="fit",
        source_manifest_digest=digest(fit["source_manifest"]),profiles=groups,
        minimum_samples=3,safety_factor=1.25,
        fitting="unchanged Stage 5b empirical quantiles, separate from paired contrast regression",
        independence="multiple within-arm/component samples are repeated measurements, not independent live trials",
        censoring="right-censored observations retained; unidentified partial stages are coverage failures, not zero durations",
        deployment_masks="component coverage closes on every matching partial or censored row; complete-only nested quantiles do not override this mask",
        missing_view_recovery="primary campaign injects no fault; no supported recovery-cost model is inferred",
        frozen_before_validation=True)
    result["profile_set_id"] = digest(result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fit-phase",type=Path,required=True)
    parser.add_argument("--calibration-phase",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    args = parser.parse_args()
    receipt = freeze_profile(args.fit_phase,args.calibration_phase,args.output)
    print(json.dumps(receipt,sort_keys=True))


if __name__ == "__main__":
    main()
