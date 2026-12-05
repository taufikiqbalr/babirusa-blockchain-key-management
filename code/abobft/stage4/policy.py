"""Shared, overhead-aware invocation and switch decisions.

The same rules apply to Babirusa and every comparator. They are advisory and
cannot authorize, sign, or install a consensus configuration.
"""
from __future__ import annotations

from collections import Counter
import math
from statistics import median

from abobft.common import Configuration, ProtocolRejected


_BUDGETS = (0, 40, 120, 240)


def _number(policy, key, default, *, minimum=0):
    value = policy.get(key, default)
    if type(value) not in (int, float) or not math.isfinite(value) or value < minimum:
        raise ValueError(f"invalid finite policy {key}")
    return float(value)


def _elapsed(policy):
    # A newly attached controller has no proven residence age. Callers should
    # supply age from the persisted, certified activation observation.
    return _number(policy, "elapsed_since_activation_ms", 0)


def _residence(policy):
    if "minimum_residence_ms" in policy:
        return _number(policy, "minimum_residence_ms", 5000)
    return _number(policy, "min_residence_ms", 5000)


def choose_budget(snapshot, policy):
    """Choose 0/40/120/240 using only present, public observations.

    A zero budget means retain without evaluating candidates. ``fixed_budget``
    supports predeclared equal-evaluation experiments; safety/availability gates
    and residence still apply. No evaluation outcome is remembered here.
    """
    minimum = policy.get("min_budget", 40)
    maximum = policy.get("max_budget", 240)
    fixed = policy.get("fixed_budget")
    if (type(minimum) is not int or type(maximum) is not int
            or minimum not in _BUDGETS or maximum not in _BUDGETS or minimum > maximum):
        raise ValueError("invalid policy evaluation budget range")
    if fixed is not None and (type(fixed) is not int or fixed not in _BUDGETS):
        raise ValueError("invalid fixed policy evaluation budget")
    residence = _residence(policy)
    parent_gate = policy.get("parent_availability_gate", True)
    if type(parent_gate) is not bool:
        raise ValueError("invalid policy parent availability gate")
    minimum_observations = policy.get("min_observations", 1)
    if type(minimum_observations) is not int or minimum_observations < 1:
        raise ValueError("invalid policy observation count")
    if not snapshot.get("ledger_available", True) or _elapsed(policy) < residence:
        return 0
    if parent_gate and not snapshot.get("parent", {}).get("available", True):
        return 0
    if fixed is not None:
        return fixed
    nodes = snapshot.get("nodes", [])
    if not isinstance(nodes, list) or not nodes:
        return 0
    if any(type(item.get("observations")) is not int
           or item["observations"] < minimum_observations for item in nodes):
        return 0
    observed = []
    failures = []
    for item in nodes:
        observed.append(_number(item, "rtt_ms", 0))
        failure = _number(item, "failure_rate", 0)
        if failure > 1:
            raise ValueError("invalid policy observed failure probability")
        failures.append(failure)
    healthy = [rtt for item, rtt in zip(nodes, observed) if item.get("available")]
    if not healthy:
        return 0
    spread = max(observed) - min(healthy)
    relative = spread / max(median(healthy), 0.1)
    minimum_spread = _number(policy, "min_rtt_spread_ms", 1)
    failure_trigger = _number(policy, "failure_trigger", 0.1)
    if failure_trigger > 1:
        raise ValueError("invalid policy failure trigger")
    if max(failures) < failure_trigger and spread < minimum_spread:
        return 0
    pending = _number(snapshot, "pending_originals", 0)
    oldest = _number(snapshot, "oldest_age_ms", 0)
    severe = max(failures) >= 0.5 or relative >= 4 or (pending >= 8 and oldest >= 1000)
    moderate = max(failures) >= failure_trigger or relative >= 1.5 or pending >= 4
    desired = 240 if severe else 120 if moderate else 40
    allowed = [budget for budget in _BUDGETS if minimum <= budget <= maximum]
    return min(allowed, key=lambda budget: (abs(budget-desired), budget)) if allowed else 0


def accept_switch(snapshot, active, search_result, policy):
    """Compare horizon costs after search, with measured search CPU charged once.

    Search CPU has already been spent at this point. It is a sunk cost included
    once in *both* alternatives. Candidate state transfer/activation is included
    once only in the switch alternative. The invocation policy controls whether
    spending that CPU was justified before search; this comparison never refunds
    it. The caller must repeat its certified-prefix compare-and-swap afterwards.
    """
    result = {"accept": False, "reason": "not evaluated", "retained_cost": None,
              "forecast_evaluations": 0,
              "candidate_cost": None, "observed_search_cpu_ms": None,
              "forecast_margin_ms": None, "required_margin_ms": None,
              "cost_unit": "forecast horizon milliseconds",
              "scope": "advisory; certified active-prefix CAS and transition still required"}
    absolute = _number(policy, "min_gain_ms", 1)
    relative = _number(policy, "min_relative_gain", .01)
    residence = _residence(policy)
    parent_gate = policy.get("parent_availability_gate", True)
    if type(parent_gate) is not bool:
        raise ValueError("invalid policy parent availability gate")
    if relative > 1:
        raise ValueError("invalid relative policy improvement threshold")
    try:
        # The controller's outer timer includes the entire invocation, including
        # final accounting construction. Standalone optimizer calls expose only
        # their internal timer; retain that as the explicit fallback.
        cpu_key = "invocation_cpu_ms" if "invocation_cpu_ms" in search_result else "cpu_ms"
        cpu = _number(search_result, cpu_key, 0)
        result["observed_search_cpu_ms"] = cpu
        active = active if isinstance(active, Configuration) else Configuration.from_dict(active)
        candidate = Configuration.from_dict(search_result["candidate"])
    except (ValueError, ProtocolRejected, KeyError, TypeError):
        result["reason"] = "invalid candidate or measured computation cost"
        return result
    if (candidate.chain != active.chain or candidate.epoch != active.epoch+1
            or candidate.previous != active.digest or len(candidate.members) != len(active.members)):
        result["reason"] = "candidate does not extend current fixed-security configuration"
        return result
    if candidate.members == active.members and candidate.leader == active.leader:
        result["reason"] = "retained configuration selected"
        return result
    rows = {item.get("node"): item for item in snapshot.get("nodes", [])}
    admitted = set(rows)
    if not set(candidate.members) <= admitted:
        result["reason"] = "candidate contains unobserved or unadmitted identities"
        return result
    if any(rows[node].get("available") is not True for node in candidate.members):
        result["reason"] = "candidate contains an unavailable observed identity"
        return result
    cap = policy.get("domain_cap", 1)
    if type(cap) is not int or cap < 1:
        raise ValueError("invalid policy domain capacity")
    domains = [rows[node].get("domain") for node in candidate.members]
    if (any(type(domain) not in (str, int) or domain == "" for domain in domains)
            or max(Counter(domains).values()) > cap):
        result["reason"] = "candidate violates observed domain capacity"
        return result
    if not snapshot.get("ledger_available", True):
        result["reason"] = "no current public ledger observation"
        return result
    if _elapsed(policy) < residence:
        result["reason"] = "minimum committee residence not reached"
        return result
    if (parent_gate
            and not snapshot.get("parent", {}).get("available", True)):
        result["reason"] = "parent service unavailable; avoid speculative local churn"
        return result
    try:
        from abobft.stage4.selection import forecast
        result["forecast_evaluations"] += 1
        retained = forecast(snapshot, active, active.members, active.leader, policy,
                            switching=False, search_cpu_ms=cpu)
        result["forecast_evaluations"] += 1
        switched = forecast(snapshot, active, candidate.members, candidate.leader, policy,
                            switching=True, search_cpu_ms=cpu)
        before = _number(retained, "score_ms", -1)
        after = _number(switched, "score_ms", -1)
    except (ValueError, ProtocolRejected, KeyError, TypeError, ArithmeticError) as exc:
        result["reason"] = "forecast unavailable or nonfinite: " + type(exc).__name__
        return result
    margin = before-after
    required = max(absolute, relative*before)
    result.update(retained_cost=before, candidate_cost=after,
                  forecast_margin_ms=margin, required_margin_ms=required,
                  retained_forecast=retained, candidate_forecast=switched,
                  accept=margin > required,
                  reason="forecast gain exceeds switching threshold" if margin > required
                         else "forecast gain does not repay switching and hysteresis")
    return result
