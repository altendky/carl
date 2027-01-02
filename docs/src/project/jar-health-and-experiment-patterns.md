# Jar health, pool scheduling, and ongoing pattern experiments

Status: design and tracking plan. Records decisions agreed so far, empirical baselines from
measured runs (with their limits), and the catalog of experiment patterns we want to keep
observing over time. It is not a claim that the health tables or automated scheduler are
implemented yet. See also [marketplace session approaches](marketplace-session-approaches.md)
and [network session pool design](session-pool-design.md).

## Purpose: why an ongoing pattern program

A single batch can give us 50 data points in a day. Those points describe that day's proxy
pools, that day's exit ASN mix, that day's eBay/Akamai posture, and the few jar lineages we
happened to draw. They are observations with timestamps and conditions, not permanent proof.
Proxy pools rotate, upstream sub-pools shift carriers or reputation, and eBay admission rules
change without announcing it.

So the long-term goal is a system that regularly exercises a diverse catalog of patterns over
weeks and months and stores everything in the experiment journal. Two explicit requirements:

- Include patterns Carl production already exercises as well as patterns outside production.
  Production-like patterns give us the control baseline telling us whether findings on other
  patterns also hold for what Carl actually runs. Non-production patterns let us explore
  mechanisms, schedules, and cross-provider combinations that production does not use today.
- Do not decide up front that every pattern must run all the time. Later we choose which
  patterns to run next based on what data we lack in the journal (coverage, sample size,
  staleness since last observation, and A/B balance). The catalog below defines the space;
  selection is driven by measured gaps.

## Empirical baseline: count vs. time vs. rate in jar degradation

Question: does cumulative query count, elapsed wall-clock time (age), or request rate cause jar
degradation? Exact journal timestamps from our gentle longevity run (2027-01-01, `wreq` Chrome154
seeded with Chrome-minted jars, 2 queries/min per strand = 1 query start every 30s on separate
pinned Decodo mobile target exits, `jar_longevity_query` rows):

- AT&T sibling `A_S3` (jar `b1419d98…`, lineage mint `18:26:31.547Z`, origin `166.137.115.17`):
  started run at `18:48:25Z` (initial age **21.89 min**), 47 consecutive `200 usable_results`,
  first failure at `19:11:54.995Z` (**elapsed run time 23.499 min**, **age at first failure 45.39 min**).
- AT&T sibling `B_S4` (jar `f7b9d5ab…`, same origin `166.137.115.17`, lineage mint `18:27:59.419Z`):
  started at same wall-clock `18:48:25Z` (initial age **20.43 min**), 47 consecutive `200 usable_results`,
  first failure at `19:11:54.974Z` (**elapsed run time 23.499 min**, **age at first failure 43.93 min**).
  First failures were **21 ms apart** on different target exits. Both still failed `403,403` on fresh
  targets in post-batch recheck ~3 minutes later.
- Idle control `S2` (`d6adfa60…`, first seen `15:36:47Z`): passed checks at `15:40`, then **no requests
  between `15:40:04Z` and `18:48:35Z`**. Passed at age **191.8 min** (~3.2 h), at **216.5 min** (~3.6 h),
  and on post-batch recheck at **~218 min** (~3.64 h) — all `200`.
- Older active strand `C_smoke_old1` (`56f1bc52…`, initial age **192.58 min**): 16 consecutive `200`,
  then 3×`403` over 90s on its one pinned target, then passed `2×200` on a fresh target ~12s later and
  `200,200` again ~17 min later. Its failure burst was target-specific, not jar death.

What this establishes and what it does not:

- **Idle wall-clock age over ~3.6 hours did not kill an idle jar.** Pure age alone over hours is not
  an immediate death timer.
- **The two AT&T siblings died at identical elapsed run time (23.499 min) and identical query count
  (47), but different ages since mint (45.39 vs 43.93 min).** That leans away from a pure age-since-mint
  timer and toward count, time-since-use-started, or shared origin-session/lineage state. But n = 2
  siblings sharing origin IP and mint cookies is tiny; it is a hypothesis, not proof.
- **Count vs. elapsed active time cannot be separated at a fixed rate.** Because `T = N / rate`, at
  2/min a fixed count N implies a fixed elapsed time T. Isolating count vs. time requires designs that
  hold one fixed while varying the other, and holding rate fixed while varying age.
- **Rate itself is only lightly sampled.** We have small 2-query bursts with 5s gaps (passed at small N)
  and sustained 2/min runs. We do not yet have matched same-lineage runs at several sustained rates.

## Health model (agreed design direction)

Keep **what we think a jar can do** separate from **whether we choose to schedule it now**.

### Lifecycle states for a capability

First capability key: `carl_ebay_search` (string field, so other capabilities such as other sites or
other clients can be added later without changing the model). States:

- `unproven`: candidate jar not yet verified for this capability. Scheduled only for verification.
- `liked`: verified good for this capability. Eligible for normal use scheduling, still subject to
  cooldowns, budgets, and pool leases.
- `suspect`: hit failures that are not yet conclusive about the jar. Not scheduled for normal searches;
  scheduled only for bounded recheck probes on fresh targets.
- `given_up`: we judge continuing to spend effort on this jar for this capability less effective than
  creating a new jar.

`given_up` is an **operational economic decision, not proof of permanent death**. Its threshold is a
policy parameter (a simple **probe budget** to start: max probes and/or fresh-target count before
giving up). Later the policy function can compute that budget from fluctuating estimated cost of
minting a new jar versus expected cost/risk of more probes — without changing the state machine.

Evidence and reversibility: store judgments in `assessments` (verdict, capability, jar/activity links,
assessor, timestamps, `supersedes_id`) so superseded judgments remain in history. Current-state views
resolve the latest non-superseded verdict per capability. Absence semantics stay explicit: never
conflate `never_assessed` with `assessed_and_failed` or `assessed_and_passed`.

### Identity: current leaf and linear chains for pool use

- The pool selects the **current leaf** of a jar chain, never an ancestor snapshot. Resuming from an
  old ancestor is an untested, unrealistic behavior for real browsing; we test it only as an explicit
  research experiment (see catalog group D), not as pool selection policy.
- To avoid forks in production-like use, `liked` standing attaches to the chain and carries to the new
  leaf snapshot as cookies update. Per-snapshot `jar_id` evidence stays recorded on activities.

### Pool concurrency rule: one user at a time (not absolute protection)

- The pool never schedules the same jar chain simultaneously for two uses: `max_in_flight = 1` per
  chain, enforced by an **atomic lease in the pool's own SQLite store** (holder token, fencing epoch,
  lease expiry for crashed holders — never a lock only in process memory).
- A lease makes one chain yield **linear history**: leaf in → request → new leaf out → next use of
  that leaf. Two concurrent users on different IPs would otherwise produce two competing children
  and unknown burn effects.
- Pool rule limits **only this pool's borrowers**. It is explicitly not absolute protection:
  - other proxy-pool customers sharing an exit cannot see our lease;
  - other local scripts or processes not using this pool DB can still send traffic with the same jar;
  - non-pool Carl code paths do not automatically honor pool leases unless wired through the pool.
  Activities outside pool scheduling that touch a jar still get recorded in the journal with their
  own source label so analysis sees concurrent-use windows when they happened.
- Sibling jars from the same origin are **separate chains**: our pool lease limits concurrency per
  chain, not per origin lineage (sibling correlation itself is an experimental variable to study).

## Scheduling alongside health (cooldowns despite `liked`)

Three distinct cooldown/budget scopes keep causes from being muddled:

1. **End-to-start spacing per chain (`not_before`):** minimum gap from `ended_at` of previous query to
   next start (`min_gap_seconds`), matching our 5s end-to-start convention. Surfaces as `not_before`
   timestamp; a jar can be `liked` and still `not_before` in the future.
2. **Burst / rest / window budgets per chain:** spacing alone did not prevent the AT&T sibling burn at
   query 47, so volume per burst and per window are tracked separately: `burst_limit` /
   `rest_after_queries`, `rest_seconds` after a burst, and optional rolling-window ceilings (queries
   per hour). Start with explicit fixed policy knobs; adaptive allowance (Carl `WorkLimit` style) is
   an optional policy variant we also test in the catalog.
3. **Target-scoped cooldowns, distinct from chain cooldowns:** failure on target exit T is often T's
   problem (`C_smoke_old1`). Record avoid/cooldown state per **(chain, target exit)** (and use target
   pool `not_before` / `cooling` on the exit side), rather than imposing a global jar cooldown from a
   single-target failure.

Probe scheduling for `suspect` chains uses its own small probe budget and probe spacing, never normal
search scheduling. Every scheduled activity stores the exact `schedule_policy` parameters in force
in its recorded `data_json` so analyses can segment by schedule instead of treating time schedule as
hidden metadata.

## Pattern descriptor and journal linkage (proposed convention)

Give each catalog pattern a stable `pattern_id` plus a versioned parameter object. Every activity
belonging to a pattern batch stores `pattern_id`, `pattern_version`, and resolved `pattern_params`
in `data_json`, linked via `parent_id` batch → session/strand → step activities and `input_jar_id` /
`output_jar_id` chains. Coverage queries then run directly against the journal rather than external
spreadsheets.

Core pattern dimensions (all explicit in resolved params):

- Origin pool/provider for minting (`provider`, `pool`, `country`, optional region/ASN policy).
- Mint method and warm-up sequence, client browser/compositor and network transport (`tun_socks5`,
  netns relay with proxy flag, etc.), pacing profile.
- Consumer for use (`carl_wreq` profile version, `chrome`), target pool/provider and target relation
  to origin: `same_exit_pinned`, `fresh_same_pool`, `cross_pool`, `cross_provider`.
- Chain selection mode (`leaf` for pool; `ancestor_reuse` only in non-pool group D).
- Capability (`carl_ebay_search` etc.), schedule policy knobs, verification/probe policy knobs,
  and `pool_schedulable` boolean.

## Pattern catalog: patterns we want to make sure we observe

`pool` below means the pattern is safe and allowed for the automatic pool/background scheduler
(linear leaf chains, `max_in_flight = 1`). `manual` means research-only outside pool scheduling;
never auto-scheduled into normal production traffic.

### A. Minting and warm-up patterns (how candidate jars are born)

| Pattern ID | Pool or manual | What varies / why we track it |
| --- | --- | --- |
| `mint_litport_mobile_random_us` | pool | Current best random-US Litport mobile Chrome TUN mint (6/12 first sample). Re-measure over time to track yield drift. |
| `mint_litport_mobile_region` | pool | `_region-` / `_city-` targeting within US on mobile: does geography change carrier mix or pass rate vs random US? |
| `mint_litport_mobile_asn_filter` | manual or pool (screened) | Optional preflight ASN prefilter (e.g. AT&T-first) vs unfiltered random draws: compare yield per MB and per $, and false-skip cost. |
| `mint_litport_kilo_random_us` | pool | Residential `kilo` baseline (0/6 sample). Keep sampled periodically in case residential posture improves or worsens. |
| `mint_litport_isp_random_us` | pool | ISP pool baseline (0/5 sample, low subnet diversity). Measure subnet diversity alongside pass rate. |
| `mint_decodo_mobile_random_us` | pool | Decodo mobile random baseline. Our long-running reference pool for continuity with older experiments. |
| `mint_decodo_mobile_at_family` | pool | Decodo mobile ASN-targeted AT&T family (`AS20057` / carrier targeting where available): reference high-yield control from earlier runs. |
| `mint_carl_wreq_direct` | pool | Pure Carl `wreq` mint without Chrome (currently ~0/6 on Litport). Cheap to sample occasionally so we notice if it starts working again. |
| `mint_warmup_non_ebay_first` | pool | Visit other sites / third-party tracking sites before eBay. Tests user's question whether non-eBay tracking cookies before eBay help. |
| `mint_warmup_category_before_search` | pool | Home → category browse (e.g. category 200s) vs home straight to search box. Compare pass rate and cookie profiles. |
| `mint_search_box_vs_direct_url` | pool | Typed search box exercise vs direct `/sch/i.html` URL navigation from same home jar. Compare status, redirect URL differences, and jar deltas (user's earlier comparison). |
| `mint_pacing_paced_v1_vs_legacy` | pool (interleaved A/B) | Pacing profiles with NetLog sensor POST abort counts: pacing reduced sensor aborts earlier without proving search gain; keep matched pairs over time. |
| `mint_transport_tun_vs_proxy_flag` | pool (separate runs) | Transparent TUN SOCKS5/UDP (no browser proxy flag) vs netns local relay with `--proxy-server` flag (contained so no home IP leak): does server observable behavior differ? |

### B. Verification and screening patterns (what makes a jar `liked`)

| Pattern ID | Pool or manual | What varies / why we track it |
| --- | --- | --- |
| `verify_carl_1q_vs_2q_fresh` | pool (paired follow-up) | Run 1-query gate and 2-query gate, then track later real performance to measure false-positive rate of cheaper gates. |
| `verify_same_exit_vs_cross_exit` | pool | Verify on mint origin exit vs fresh cross-exit. Tells us how often mint-origin-only jars exist and whether cross-exit verification is needed. |
| `verify_target_kilo_vs_mobile` | pool | Verify/screen using cheap `residential-kilo` targets vs mobile targets. Cheap targets passed 12/12 for 6 winners; check whether they pass jars that mobile targets reject (or vice versa). |
| `verify_cross_provider_targets` | pool | Use jar minted on Litport on Decodo targets, and jars minted on Decodo on Litport targets. Track cross-provider portability rate over time, not just one sample. |
| `verify_target_count_1_vs_2_vs_3` | pool | Different fresh-target counts in verification. Estimates false-trust and false-reject rates of verification depth. |
| `verify_samesite_seed_ab` | pool (interleaved A/B) | Seed Carl `wreq` with `sameSite` preserved (post PR #270 `seed_wreq_jar`) vs stripped `sameSite` dicts, from the **same source jar**. Measures whether `sameSite` seeding affects Carl pass rate. |

### C. Count, time, rate, target, and longevity patterns (linear leaf chains)

| Pattern ID | Pool or manual | What varies / why we track it |
| --- | --- | --- |
| `use_gap_5s` / `use_gap_15s` / `use_gap_30s` | pool (matched cohorts) | Fixed end-to-start spacing with otherwise identical flow and cumulative query cap. Measures spacing/rate effects. |
| `life_iso_count_diff_rate` | pool | Hold cumulative successful query count N fixed (e.g. N = 40–60); vary rate (e.g. 0.5/min vs 2/min vs 6/min). Directly tests rate independent of count. |
| `life_iso_time_diff_count` | pool | Hold active run window T fixed (e.g. 30 min); vary query count N (e.g. 15 vs 45 vs 90 by spacing). Tests count/density at fixed window duration. |
| `use_burst_then_rest` | pool | Fixed gap inside burst of B queries, then rest R seconds (e.g. B = 10, R = 60–300s). Tests whether rest windows reset degradation compared to continuous flow. |
| `use_adaptive_allowance` | pool | Carl pool `WorkLimit`-style allowance starting low and expanding on good runs with `rest_after` cycles vs fixed schedules. |
| `life_paired_idle_sibling` | pool | Mint pair of sibling jars from one origin session; use one on schedule and leave the other idle, testing both at matched calendar ages. Cleanest separator of age vs cumulative use. |
| `life_idle_horizon_spotchecks` | pool | Idle control jars spot-checked at long horizons (e.g. 1h, 6h, 12h, 24h, 72h, 7d) with tiny query counts per check. Extends age baseline past 3.6h. |
| `life_target_pin_vs_rotate` | pool | Same pinned target exit for whole run vs rotate to fresh target every query vs every K queries, same jar and rate. Separates target IP degradation from jar degradation. |
| `life_target_sticky_duration` | pool | Target `_sttl` / `sessionduration` shorter (e.g. 10–15 min) vs longer (60 min). Checks whether target sticky session expiry was mistaken for jar degradation. |
| `use_cross_pool_search` | pool | Mobile-minted jar used on cheap residential `kilo` targets for real multi-day workloads vs mobile targets (already 12/12 in spot check). Tracks long-run pass rate and volume per target pool. |

### D. Non-linear, merge, and client-continuity patterns (`pool_schedulable: false`)

Never auto-scheduled by the pool (pool keeps `max_in_flight = 1` and leaf-only selection). Run only as
explicit, labelled research batches whose graph branching/merges are recorded as activities with
exact input/output jar snapshots and algorithm notes.

| Pattern ID | Why we want occasional data |
| --- | --- |
| `x_ancestor_reuse_vs_leaf` | User's open Q1: branch from an older ancestor snapshot of a chain vs continuing from current leaf on comparable fresh targets. Tests whether snapshot rollback is penalized at all. Manual research branch only. |
| `x_merge_same_site_jars` | Merge two jars from the same site (different origins) as an explicit merge action (`is_network = false`) recording exact input/output jars and merge algorithm note (e.g. last-write-wins by domain/name/path). Tests whether merged jars are useful or harmful. |
| `x_merge_cross_site_jars` | Merge e.g. an eBay jar and a Facebook Marketplace jar (overlapping third-party domains like `doubleclick`/Akamai cookies, CHIPS `partition_key` differences). Record overlay conflict policy used and subsequent pass rates. |
| `x_chrome_after_carl_continuity` | Hand chain leaf from Chrome → Carl `wreq` uses → back into Chrome. Tests cross-client cookie chain continuity (client switching mid-chain). |
| `x_same_jar_parallel_manual` | Forbidden in the pool. Listed for completeness only so coverage reports never confuse its absence from pool logs with lack of pool data. Any manual run would require an explicit separate decision and must be tagged non-pool. |

### E. Production baseline, time drift, and provider drift patterns

These make sure we include patterns Carl production already exercises rather than only exotic
research patterns, and that one-time results are re-measured across calendar time.

| Pattern ID | Pool or manual | Purpose |
| --- | --- | --- |
| `prod_carl_pool_session_search` | pool (baseline control) | The exact pattern Carl's production pool exercises today (Decodo `SessionPool` / `DefaultPoolPolicy` work limits and channel flow), run regularly as reference control. |
| `prod_carl_direct_pooled_stack` | pool (baseline control) | Carl's current production `PooledStacks` / pooled session client path with channel-bound cookies, so we compare channel-bound jar persistence against standalone chain jars. |
| `prod_search_box_real_workload_mix` | pool | Realistic mix of query lengths/categories/pages Carl workloads generate (not just 2 canned queries per check), tracked separately from 2-query probes. |
| `drift_time_of_day_cohort` | pool | Same mint/use pattern sampled across different times of day (morning, evening US peak, overnight). Separates eBay load-time effects from pool/provider changes. |
| `drift_day_over_day_same_recipe` | pool | Identical pattern descriptor re-run on fixed cadence (e.g. every few hours or daily) for weeks. Tracks slow provider/eBay posture drift and distinguishes recipe changes from environment changes. |
| `exit_sticky_redial_lifetime` | pool | Pin a sticky session token + gateway port and re-dial after 15m, 30m, 60m, 2h to measure how long the provider holds the promised sticky IP (`sttl`/`sessionduration` vs actual IP retention). Exit health, not jar health. |

### F. Health-transition, give-up calibration, and sibling correlation patterns

| Pattern ID | Pool or manual | Purpose |
| --- | --- | --- |
| `probe_delay_cadence_ab` | pool | For `suspect` jars, compare immediate recheck vs delayed recheck (e.g. 5–15 min) on fresh targets before deciding `given_up`. Measures how many single-burst failures self-resolve with time and prevents premature give-up. |
| `given_up_audit_sample` | manual or tightly capped pool | Tiny random sample (e.g. 5%, max per week) of `given_up` jars re-tested after 24h–72h. Measures our own false give-up rate and calibrates the give-up threshold. |
| `sibling_origin_spillover` | pool | Whenever a jar in a lineage is confirmed burned on fresh targets, immediately check sibling jars and jars later minted on that same origin IP on fresh targets. Continuously tests whether burning one burns siblings, burns future mints on that origin, or leaves them unaffected. |
| `target_reputation_after_jar_burn` | pool | When a jar dies while on target exit T, test an unrelated known-good jar on T to measure whether burned-jar traffic burned target T too (or T was already bad). Feeds exit health tracking. |

## Coverage inventory and gap-driven pattern selection

### What coverage we compute from the journal

For each `pattern_id` (and important strata such as target pool, consumer client, and carrier ASN
bucket), compute directly from activities and jars:

- Number of runs (batches/sessions), number of distinct chains (`lineage`/chain leaf IDs), number of
  distinct origin exit IPs, number of distinct target exit IPs, and distinct target ASNs/subnets.
  Track **distinct `/24` subnets and ASN counts, not just session count**, because adjacent draws in
  one `/24` (which we observed repeatedly on Litport) are correlated observations, not independent ones.
- Last run timestamp and age since last run (`staleness`), plus sample sizes in rolling windows (last
  24h, 7d, 30d) so "50 points today" is visible separately from long-run depth.
- Outcome rates **with binomial confidence intervals** (Wilson 95% interval), not bare percentages.
  For example, 6/12 has a 95% interval of roughly 25%–75%; 12/12 has roughly 74%–100%. Reporting
  intervals keeps us honest when a single day's batch looks decisive.
- Explicit coverage meanings for empty cells: `never_run`, `ran_but_zero_jars_minted` (pattern ran and
  produced no passing jars), `ran_but_steps_unrecorded` (data gap), `ran_and_measured` — never a bare
  `0%` that hides "pattern never ran".

### How a selector chooses what to run next (conceptual policy)

1. **Freshness horizon per pattern family.** Give each family a desired max age of its latest data
   (e.g. hours for volatile mint-yield checks, days for slow multi-day longevity cohorts). Overdue
   patterns become candidates automatically.
2. **Under-sampled cells and A/B balance.** Prefer patterns (or pattern-vs-control pairs) with small
   effective sample size (counting correlated same-subnet draws conservatively) or imbalanced arms
   relative to their control. For causal comparisons always run **interleaved/paired A/B** arms close
   together in time so provider pool drift between hours does not masquerade as treatment effect.
3. **Stratified exit sampling.** Randomize sticky tokens and gateway ports, and prefer target draws
   whose exit IP/`/24` is not already over-represented in the current cohort's recent draws. Record
   observed exit IP and ASN every run; never rely on token name alone for exit identity.
4. **Hard budget governors and priorities.**
   - Separate budgets for baseline/production control patterns versus exploratory patterns so
     neither starves the other and exploration can never consume the control budget.
   - Hard `allowanceBytes` caps on Litport PPG tokens per batch/pattern, `externalRef` idempotent
     creates, and a daily/hourly spend ceiling read from balance/usage (`usage` queries must pass an
     explicit current-day `from`/`to`, because the default usage window excludes the current UTC day).
   - Production-like pool patterns respect the pool's `max_in_flight = 1` chain leases. Group D manual
     experiments require explicit runs and never run through pool leases.

## Measurement and anti-confounding rules to keep applying

- Never send marketplace traffic from home IP; browser runs stay in fail-closed netns/TUN containment
  with recorded WebRTC candidate checks (distinguishing home-ISP leaks from same-carrier secondary
  `srflx` candidates on mobile).
- Keep failure shapes separate: eBay `403 error_page` vs JS `challenge` interstitial vs proxy
  `transport` failure/tunnel drop (proxy transport failures are not eBay 403s; Carl `ManagedDecodoWreqSession`
  disables a session on transport `AcquisitionFailure`, which can look like jar failure if not tagged).
- Keep jar identities explicit: `content_sha256` unchanged by attribute recording; use
  `jar_tracking` (`full_snapshot` vs legacy `base_only_unexported_wreq` etc.) on every row.
  `v_jar_summary` pass rate is a lifetime mixed-context aggregate today — pattern-segmented rates
  should come from activities grouped by `pattern_id` and context rather than that one lifetime ratio.
- Distinguish `ns1` as a post-search-success marker in observed data, not a pre-search requirement
  (winners had `ns1 = False` on home steps and `True` after passing search).
- Record policy parameters in effect per activity so later analysis can slice by exact schedule,
  probe budget, and verification rule rather than assuming one uniform health policy across time.

## Open design choices still to settle

- Whether pattern coverage fields live only in `data_json` with a generated view, or get first-class
  columns / a `patterns` registry table in a journal schema v6 migration. Registry table makes SQL
  filtering and absence-meaning labels cleaner; `data_json` alone needs no migration.
- Pool lease table placement: pool leases belong in the transactional pool store (or a small dedicated
  pool-state SQLite DB) with atomic compare-and-swap leases, while experiment journal remains the
  append-only evidence record. Writing pool lease heartbeats into the evidence journal on every
  renewal would mix operational lock churn into long-term observations.
- Exact initial numeric defaults for spacing, burst/rest, probe budgets, and coverage freshness
  horizons — deliberately treated as versioned policy parameters in runs, not baked-in truths.
- Cadence and compute/bandwidth envelope of background runs (e.g. scheduled small interleaved runs
  every few hours vs continuous gentle drip), including whether background runs may share TUN slots
  with interactive experiments (TUN supervisor already has a 2-slot flock).
