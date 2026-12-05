# Executed service model and parameter specification

This specification describes the independent cooperation experiment executed in `revisions/coherent_cooperation_20261124`, not a new calibrated distributed deployment. It was checked against `Manuscript_Revision009_Revised.docx` and the executed source paths in `validation001/plan.json`. Line references below refer to those unchanged files. The search is sequential; the modeled infrastructure has local, regional and global chains. Changes are Level 2 architecture decisions, not changes to BFT agreement, authentication or cryptographic key management.

## 1. Physical world and architecture

`src/abobft/stage6ad/architecture.py:57` generates each public case with a local `random.Random(seed)`. Eight or sixteen sites occupy a four-column synthetic square. For site index i, x=12.5+25(i mod 4)+U(-5,5); y=25+50 floor(i/4)+U(-5,5) for eight sites and y=12.5+25 floor(i/4)+U(-5,5) for sixteen sites. These are arbitrary distance units, not calibrated kilometres. There are eight local hub locations on a 4×2 grid, four regional hubs on a 2×2 grid, and three global hubs at (50,50), (20,50), (80,50). Site count is the number of traffic-generating administrative sites, not the number of devices or validators.

Every potential `(chain identity, hub)` pair has twelve synthetic admitted validators on a radius-six circle around its hub. Each slot has a distinct administrative domain. CPU multiplier is U(0.75,1.3). Responsiveness probability is U(0.93,0.995), or U(0.78,0.97) in the mobile profile. Pools are specific to the physical chain and hub: resizing keeps the first n pool entries. The method does not choose an arbitrary subset from a large validator population. This restricted membership construction must remain explicit.

The architecture is `(S,R,a,b,h,n,l)`: S∈{2,4,8} local shards, R∈{1,2,4} regions with R≤S; surjective site-to-shard assignment a and shard-to-region assignment b; a hub h, committee size n∈{4,7,10}, and leader l for every active chain. For each committee, n=3f+1 and q=2f+1. Local f≥1, global f≥2; regional f≥2 for hotspot cases or odd public seeds and f≥1 otherwise. There is one member per administrative domain within each committee; all admitted validator identities are distinct across chains. Static constraints do not establish safe live membership changes.

Weighted committee membership is U(x)=Σ_c w_t(c)n_c, with weights (1,1.5,2) for local, regional and global tiers. U(x)≤100, or ≤112 for hotspot cases. These weights and budgets are study assumptions, not measured energy or monetary prices (`architecture.py:192`, `:239`).

The common initial architecture has four local shards and two regions, global hub0 and global size7, local hubs0/2/4/6 and size4, regional hubs0/3 and sizes at the regional floor, site assignment i mod4, shard assignment s mod2, and first admitted member as leader (`architecture.py:148`).

## 2. Common decoded representation and repair

A bounded vector has 49+site_count coordinates. Categories are encoded at bin midpoints `(j+0.5)/m` and decoded by `min(m−1,floor(m*clip(z,0,1)))`. Inactive chain coordinates remain latent. Decoding performs these deterministic operations in order (`architecture.py:196`):

1. Decode S, then limit R to S.
2. Repair each assignment to be surjective. Missing labels are filled in increasing order by moving the last item, among those belonging to the most populated group that has more than one item (`:168`).
3. Decode hubs, raise committee sizes to tier fault floors, choose canonical first-n members, then decode leader within those members.
4. If the resource inequality is violated, repeatedly shrink an eligible committee by one size step, maximizing `(weighted resource decrease, active-chain list index)`. All size steps reduce n by3, so higher-tier weights are preferred and equal reductions choose the later chain in local-then-regional-then-global list order (`architecture.py:215`). Leaders are retained by their previous slot if possible, otherwise clipped to the final slot of the smaller pool.
5. Reject if no permitted reduction can satisfy the budget. There is no fitness-aware repair.

All optimizers share this decoder, feasibility test and objective; their proposal generators need not have identical engineering guidance.

## 3. Link and normal-order service equations

The executed evaluator is `src/abobft/stage6ak/service_model.py`, installed through `stage6ak/adapter.py`. It supersedes the older half-timer approximation in `stage6ad/model.py`. The underlying normal-order primitive has the same implementation in both modules.

For endpoints u,v and B bytes, link duration in milliseconds is

\[d(u,v,B)=d_0+\eta\lVert u-v\rVert_2+B/W.\]

For a batch of b application packets in committee c, let B=b×512 at the local tier or b×2048 upstream. Validator i's work estimate is

\[c_i(b)=\kappa_i\{b v_o+(3n+2q)v_s+B v_b\}.\]

For installed leader l, let `os_q` denote the q-th smallest value among the responsive validators, including the leader. The normal order estimate is

\[P=\operatorname{os}_q[0.25c_i+\mathbf1_{i\ne l}d(l,i,B)],\]
\[V=\operatorname{os}_q[0.15c_i+\mathbf1_{i\ne l}2d(l,i,B_v)],\]
\[O=\operatorname{os}_q[0.25c_i+\mathbf1_{i\ne l}d(i,l,B+qB_v)],\]
\[s_c=P+2V+O+c_l.\]

Service is unavailable if the installed leader is absent or fewer than q members respond. The installed quorum is never lowered (`service_model.py:158–199`). This deterministic PBFT-inspired service primitive accounts for proposal, two voting phases and a stable ordering exchange. It does not execute authenticated voting, malicious equivocation, or view changes. The coefficients are synthetic engineering assumptions.

## 4. Responsiveness, batching and steady-state forecast

With independent responsiveness probabilities p_i, the probability that the installed leader and quorum respond is

\[p_c=p_l\Pr\left(\sum_{i\ne l}\mathrm{Bernoulli}(p_i)\ge q-1\right).\]

The implementation evaluates the Poisson-binomial tail by dynamic programming, not by sampling (`service_model.py:202`). Responsiveness is not the probability that a validator is honest.

A batch timer starts with its first packet. Incoming rates λ_c are expressed in packets/s. For the batching formulas only, define λ=λ_c/1000 in packets/ms; timer T is in milliseconds and L is the batch cap. Set Q_j=Pr{Poisson(λT)≥j}. The exact capped first-arrival batch moments used in the forecast are

\[\bar b=1+\sum_{j=1}^{L-1}Q_j,\qquad w_b=\frac{\sum_{j=1}^{L-1}jQ_j}{\lambda\bar b}.\]

For L=1, the batch contains its first packet immediately, so `(bar b,w_b)=(1,0)` at every rate. For L>1, the λ→0 limit after a first arrival is `(bar b,w_b)=(1,T)`. For checkpoint accumulation, incoming application rate λ_app is in packets/s and application-block rate is λ_app/ bar b in blocks/s. The same batching formula therefore uses λ=λ_app/(1000 bar b) in blocks/ms, limit K=2 and timer KT (`service_model.py:46`, `:221`). Treating checkpoint arrivals as Poisson is an approximation; complete record lifecycles are not independent Poisson records.

Local incoming rates sum site rates; local output rate is λ_local/(bar b_local bar k_local). Regional rates sum child outputs; global rate sums regional outputs (`:240`). A non-global server's expected order amplification is A=1+2/bar k, accounting for its application orders and export/receipt work; A=1 globally.

For a public responsiveness window Δ=500ms, recovery wait is

\[r_c=\Delta(1-p_c)(1/p_c-1/2).\]

Expected path order delay is e_c=s_c/p_c+r_c. Capacity work is a_c=s_c/p_c, which excludes repeatedly charging shared residual-outage wait as fresh work for every queued order. For order rate ν_c=(λ_c/bar b_c)A_c in orders/s, utilization is ρ_c=ν_c a_c/1000 and the M/D/1 closure is w_q=ρ_c a_c/[2(1−ρ_c)]. Candidate feasibility requires every chain utilization and per-tier hub CPU-work/budget ratio to be below0.95. Hub work is Σ_i c_i ×ν_c/p_c summed across chains at that tier/hub. This is an approximate homogeneous work closure for APP/EXPORT/RECEIPT jobs, not a multiclass queue or vacation-queue solution (`:269–332`).

The forecast for a site's global visibility adds its access link, two upward checkpoint links, the three application-order waits `(e+w_q+w_b)`, and at local and regional tiers both residual checkpoint wait and export-order wait `(e+w_q)`. The scalar forecast L(x) is the site-rate-weighted average. The steady objective is

\[F_0(x)=L(x)+\alpha U(x),\qquad\alpha=0.5\;\mathrm{ms/unit}.\]

The historical separate availability penalty is recorded diagnostically but **not added** in this evaluator (`:337–365`). Structural/parameter invalidity receives10^9; capacity violation receives10^9+10^6 min(max utilization,10^6). Search accepts only feasible candidates.

## 5. Dynamic workload

`/mnt/hdd/taufik_abobft_family_efficiency_20261103/public_scenarios.py:11` creates four announced public snapshots. At epoch e, site rates rotate by e×max(1,site_count/4); responsiveness loses0.04 at hubs satisfying `(hub_index+e) mod3=0`, clipped to[0.75,0.999]. These changes expose expectations only. Future responsive sets and record events remain unavailable to the selector.

Balanced and mobile base site rates are U(18,30)records/s. Hotspot first max(2,site_count/4) sites are U(65,90), others U(8,16). Validation multiplies rates by1 or2, stress by4. Fresh validation has48 independent cases:2sitecounts×3profiles×2loads×4replicates. Each case serves48s of offered records with requests at0,12,24,36s and10s additional draining. The forecast horizon is the remaining time until the next request boundary, initially12s. The separate12case stress condition has120s offers,30s requests/horizon,load4,10s follow-up. These jointly changed factors are not a factorial load test.

For each site, owner interarrivals are exponential at the mean announced record rate/3. Each admitted owner registers, rotates600–1000ms later, and revokes another600–1000ms later. Admit a lifecycle only if all three operations fit the offered interval. The timestamps then undergo a site-specific inverse cumulative-rate mapping into the four public phases. This preserves order while implementing announced rate changes; it is not an exact nonstationary Poisson record process. For mobile records whose pre-mapping generation time is at least6s, x,y independently move by U(−35,35) and clip to[0,100]. Each record retains its originating site for shard assignment; its coordinates alter the access link. It does not simulate a network handover protocol or continuous mobility trace (`stress_scenarios.py:33–145`).

Responsiveness is sampled independently for all admitted node identities in absolute500ms windows using a separate RNG with seed XOR0xAFA11. Each window uses the corresponding announced phase probabilities; phase3 persists during follow-up. All methods receive the same offered records and physical windows.

## 6. Discrete-event service and visibility

`revisions/release_aware_drain_20261114/observed_service.py:59` is the executed online service loop. Each chain is a non-preemptive FIFO server for APP, EXPORT and RECEIPT jobs; different chains can progress concurrently. The event heap orders by timestamp then monotonically increasing insertion serial. Initial request events precede equal-time ingress.

Incoming packets accumulate until the tier cap or first-arrival flush timer. A full application batch becomes an APP job. A non-global chain accumulates application-block identifiers until two blocks or a timer of two tier flush intervals, then enqueues an EXPORT job. EXPORT completion sends one2048-byte checkpoint packet upward. Its parent's APP completion records the corresponding originals' visibility at that tier and sends a2048-byte acknowledgement packet downward. The child enqueues a one-packet RECEIPT order, whose completion clears checkpoint debt. APP size is the number of incoming packets, not necessarily the number of original records represented by upstream commitments. EXPORT and RECEIPT each have service batch size1. Cross-layer links are reliable and deterministic; there is no shared physical-link queue (`:174–225`, `:427–460`).

Before dispatch the simulator finds a window with an installed responsive leader/quorum. It intersects responsive sets over all windows covered by the prospective service interval, recomputes service up to four times, and advances to the next window if no stable quorum is found. No leader replacement is executed. These future physical checks are private simulator machinery and never exposed to search (`:128–154`). Per-chain queues are simulated; shared hub CPU contention is constrained in the forecast but no shared hub CPU queue is executed in this service loop.

Visibility times are cumulative from the original record's issue time to APP completion at local/regional/global tiers. Global revocation visibility means a revocation commitment reached the global chain; it does not measure enforcement at every relying device. For all offered originals, the endpoint is min(actual delay,8000ms); missing records receive8000ms. Means are calculated within case, then case means are averaged. Records and repeated controller decisions are not independent experimental replicates.

## 7. Selection, drainage and administrative handover

At a request, a callback obtains the latest announced case and causal queue/link state. Its **entire elapsed wall time**, including input copying, observation construction, search, candidate preparation and validation, is charged to service. Journal copying/export and simulator execution are excluded. The80ms CPU ceiling applies before final controller assessment and is soft between complete calls. It is not the full wall delay charged to service. The first incumbent is paid even at a tiny limit.

During selection, new ingress is buffered while admitted work progresses. Retaining releases buffered ingress without forced flush. Switching forces application/export flushes and waits until every chain is idle, queues/pending blocks/debts are empty and all in-flight packets have arrived. This is the **actual drain** in the service experiment. Only then does modeled administrative handover occur; requests remain buffered, and a new generation starts after installation (`observed_service.py:287`, `:318`, `:390`).

For changed paths, handover duration is the sum of: maximum old affected committee control-order duration; endpoint-scheduled state transfer; maximum new affected committee control-order duration; maximum routing acknowledgement RTT. Control orders assume all members responsive and one-packet service. Per site, the old local leader transfers256×512bytes of current key state to each new local member lacking it; upstream state is one2048-byte checkpoint per site per tier. Flows aggregate by old leader/new member. Each flow adds256header bytes. Source serialization and transmission serialize on source egress; destination transmission/deserialization serialize on recipient ingress; these are independent full-duplex endpoint resources. Disjoint flows overlap; no shared physical-link or host CPU contention is modeled. Routing acknowledgements use4096-byte control messages over site→local, local→regional and regional→global edges. Unchanged architectures incur zero handover (`/mnt/hdd/taufik_abobft_confirmatory_20261103/deployment.py:47`, `:84`, `:122`). Inventory is fixed, not cumulative event history.

For a pause P, utilizationρ<1 and forecast horizon H, the fluid waiting approximation is

\[a=\min\{H,P/(1-\rho)\},\qquad W(P,\rho,H)=[Pa-(1-\rho)a^2/2]/H.\]

Within search, a stationary snapshot fixes selection time already spent and projects remaining drain from public release state. A changed candidate uses P=elapsed_at_search_start+predicted_remaining_drain+modeled_handover; retaining uses P=elapsed_at_search_start+transient_backlog_excess. Search minimizes F(x)=F_0(x)+W(P,ρ_max,H). This stationary approximation does not include later realized search duration (`transition_objective.py:33`; `refined_objective.py:23`).

The final gate reassesses all distinct evaluated feasible installation options with actual elapsed selection time so far. It minimizes **latency plus waiting cost**, excluding the resource penalty from the gate's comparison. It accepts only when predicted retain cost minus selected cost exceeds max(5ms,2% of retain cost)+10^−9ms; expired forecast horizons retain. The release-aware drain projection propagates queues and already sent packets, remaining timers and order dependencies without consulting actual future finishes. Its predictions are distinct from actual simulated drain and their errors must remain reportable (`causal_forecast.py:149`; `release_forecast.py:19`; `release_scheduler.py`).

## 8. Consolidated parameters

| Quantity | Value and unit | Status/source |
|---|---:|---|
| Site count |8,16|Synthetic cases; architecture.py:57|
| Hub counts, local/regional/global |8/4/3|Fixed candidate locations|
| Admitted validators per chain/hub |12|Canonical first-n subset|
| Committee choices |4,7,10|n=3f+1|
| Shards / regions |2,4,8 /1,2,4|R≤S, occupied assignments|
| Resource tier weights |1/1.5/2|Assumed committee-membership weights|
| Resource limit |100;112 hotspot|Assumed feasibility bound|
| Resource coefficient |0.5ms/unit|Study objective preference|
| Network base / distance slope |0.4ms /0.15ms per unit|Synthetic deterministic link|
| Bandwidth |100000bytes/ms =100MB/s|No shared-link contention|
| Key / checkpoint / vote bytes |512/2048/160|Synthetic encoded sizes|
| Signature / operation work |0.065/0.045ms|Synthetic workload coefficients|
| Serialization work |0.000003ms/byte|Scaled by node CPU multiplier|
| CPU multiplier |U(0.75,1.3)|Dimensionless|
| Hub CPU budget local/regional/global |5000/7000/9000CPU-ms/s|Aggregate forecast constraint|
| Utilization feasibility limit |0.95|Strict upper bound|
| APP batch caps local/regional/global |16/8/8packets|Packets can represent multiple originals upstream|
| APP timers local/regional/global |120/140/180ms|First-arrival timers|
| Checkpoint cap local/regional |2/2APP blocks|Idle export timeout240/280ms|
| Responsiveness window |500ms|Independent synthetic windows|
| Historical retry timeout |60ms|Unused in default recovery-aware objective; used if recovery_aware=False|
| Historical availability coefficient |1200ms|Diagnostic only in executed stage6ak objective|
| Key-state inventory |256keys/site|Fixed current-state snapshot, not actual workload owner count|
| Upstream snapshot |1checkpoint/site/tier|Fixed assumption|
| Transfer header / routing control |256/4096bytes|Synthetic handover constants|
| Gate absolute / relative threshold |5ms /2%|Both apply via maximum|
| Completed-service prior / residual floor |4jobs /25%|Causal backlog estimates|
| Search budget |256calls or80msCPU|Separate snapshot settings|
| Service budget |80msCPU before final assessment|Full elapsed callback still charged|
| Core offered/follow-up interval |48000/10000ms|4decision times|
| Global delay cap |8000ms|All offered originals retained|

These assumptions make the model executable; they do not calibrate it to a physical blockchain deployment. Focused sensitivity experiments should vary preferences and uncertain transition costs without changing the frozen historical results.
