---
name: helix-sim
description: >-
  Simulate Helix rebalancing for a cluster (WAGED, DelayedAuto, Auto, SemiAuto, Customized or
  user-defined rebalancers) and report how placement and top-state (leader) load evolve. Use when the user asks to "simulate WAGED", "what happens to leader skew if ...",
  "copy cluster X locally", "run a rebalance scenario", "replay a cluster's placement", "why is
  top-state skewed", "try a constraint weight / preferredScoringKeys change", "kill or disable nodes
  and see where partitions go", "how many nodes can we remove / scale down", "capacity headroom",
  "can the cluster lose a zone (MZ)", or wants a local Helix cluster built from a real one. Sets up a
  cluster from helix-rest, a ZooKeeper dump at a point in time, a local folder of copied data, or a spec of
  nodes/resources/partitions; runs scenario rounds either as a dry run (production controller code in
  process) or on a real local cluster (embedded ZooKeeper, real controller, simulated participants);
  stops on exit criteria (rounds, a condition, a timeout, or a mix), or searches for the most
  instances that can be removed while WAGED still places every replica (fault-zone aware); and writes
  Markdown/HTML (and optional xlsx) reports with per-round stats and the final result.
allowed-tools: Bash
---

# helix-sim: Helix simulation tool

The work is done by the `helix-sim` command line (module `helix-sim` in the Helix repo). This
skill turns a request into a cluster setup and a scenario file, runs the tool, and explains the
result. Run everything through `scripts/helix-sim` in this skill folder: it finds the Helix repo,
builds the package on first use and whenever the sources are newer than it, and sets `JAVA_HOME`.

## Guardrails (always)

- Read-only toward real clusters. Never write to production ZooKeeper or helix-rest. The local cluster
  binds to localhost only.
- Captured data contains real host and cluster names. Keep it in the workspace (`~/.helix-sim`, or
  `HELIX_SIM_HOME`). Never copy it into a repository or commit it.
- Dumps of production ZooKeeper (or its backups) are made with the user's own access and tools. That is
  privileged: get the user's OK for the environment, and never drive their interactive login.
- Publish a report (Google Sheet or Doc) only when the user asks.

## Workflow

1. **Pick the cluster source.** Ask only if it is not clear from the request.
   - helix-rest: `scripts/helix-sim setup --from rest --url <base before /clusters> --cluster <NAME>`
     (add `--header 'Name: value'` for auth). The REST source does not read the WAGED baseline and
     best possible yet, so the report flags that the first rounds start from the served layout. A
     REST copy is many requests, not one point in time; the setup summary flags it when the cluster
     changed during the copy. Then suggest a ZooKeeper dump, or copying again when the cluster is quiet.
   - A ZooKeeper dump (includes the WAGED assignments; one point in time, now or in the past when the
     user's tooling reads backups): `scripts/helix-sim setup --from zk-dump --dump <folder>`. The folder
     holds `*.jsonl` znodes (`{"path": ..., "data": ...}` or `"dataBase64"`) and an optional `dump.json`
     with `cluster`, `capturedAt` and `covers`; the format is in the README. If the user's environment
     has its own pull tooling or skill that writes this format, use it.
   - Local folder of copied data (a cluster folder, a ZooKeeper dump folder, or a legacy single-file
     snapshot): `scripts/helix-sim setup --from folder --path <PATH>`.
   - A spec (nodes, resources, partitions, configs) from the user's words: write a spec YAML in the
     workspace (format below), show it, then `scripts/helix-sim setup --from spec --spec <FILE>`.
   Show the setup summary, including any fidelity notes. If it says the cluster was in maintenance
   mode, the copy is too, and the controller moves nothing until a `maintenance: off` event.
2. **Look at the starting point:** `scripts/helix-sim inspect <cluster folder> --focus-key <KEY>`.
   The focus key is the capacity key the user cares about (often CU); default is the first key.
3. **Write the scenario** as YAML in the workspace (format below) from the request, or use a preset
   (`scripts/helix-sim presets`). Show it before running.
4. **Run:** `scripts/helix-sim run <cluster folder> --scenario <FILE|preset:NAME> [--mode local] [-j 4]`.
   Use `--mode local` only to check a result with real messages, transitions and throttling (rounds still
   report the settled layout, not the messages); the dry run is faster and repeatable, but its rounds are
   not production time (each serves the best possible at once). For clusters with more than about 100
   instances prefer the dry run.
   Exit code 0 means every variant passed, 1 a variant failed its criteria, 2 an error.
5. **Report back from `summary.json`** in the run folder (the console prints its path). It holds the
   summary at the top of the report: `answer` (sentences made from the numbers), `keyNumbers` (each with
   the raw `stats` behind it), `compared` (one row per variant) and `goodToKnow` (at most three caveats).
   - Answer the user's exact question in two to four sentences, quoting only numbers that are in
     `summary.json`; never compute or round new ones. Then add its `goodToKnow` items that matter for the
     question, and the paths of `report.html` and `report.md`.
   - Say "leader (top state)" and "node", as the report does.
   - Judge the busiest node only against a limit the user gave ("stay under 85% disk"): pass it as
     `--capacity-limit 85` on `run` (or `report.capacityLimit: 85` in the scenario), and the summary
     marks the busiest node against it. Without one, report the busiest node as it is. To change the
     limit afterwards, re-render with `scripts/helix-sim report <run folder> --capacity-limit 85`.
   - The first variant is the headline answer of a scale-down: put the one the user asked about first.
   - Offer xlsx (`python3 scripts/render_xlsx.py <run folder>`) or a Google Sheet only if useful.

### Scale-down questions

"How many nodes can we remove?" is a search, not rounds: `scripts/helix-sim run <cluster folder>
--scenario preset:scale-down -j 4`. Probes evacuate instances (EVACUATE) as a real scale-down does.
The old replicas keep serving until their replacements are up, and the instances are removed once
empty.

Batches stay within `MAX_OFFLINE_INSTANCES_ALLOWED`, since more puts the cluster into maintenance mode
and stalls everything. Mention the batch size and any wait for a down instance's delay window that the
report notes. `removeNodes.as: delete` is several times faster when only the placement limit matters. Report per variant: how many instances can be removed, how many from
each zone, and why one more fails (the WAGED failure: a capacity deficit, or a replica no instance can
take, with the hard constraints that blocked it, such as FAULT_ZONE and NODE_CAPACITY). Point out:

- `mz-balanced` is the plan to follow (zones stay even). `mz-single` shows what emptying one zone
  does.
- If the scale-down cannot choose which instances go (the usual case), run
  `--scenario preset:scale-down-worst-case` and report the lowest answer per setting. The report's
  "Across removal orders" table has it. `mz-tightest` is the adversarial order: removals pile up in
  the tightest zone. With as many zones as replicas the lowest answer can be far below mz-balanced.
  With many small zones and equal instances, plain placement depends only on the count.
- If the user can choose how many instances leave each zone, add a `searchStrategy: mz-flatten` variant:
  it shrinks the largest zones first, the best case for surviving a zone loss. Its `removedPerZone` (and
  `servingPerZoneAfter`) is the per-zone plan; if even it fails, no split of that size works for the
  check, and the failure says why (for example a CU deficit after losing the largest zone).
- Give both answers for surviving the largest zone going down and let the user decide:
  - `mz-balanced-zone-outage`: the zone comes back within the delay window. WAGED keeps its replicas
    and only restores `MIN_ACTIVE_REPLICAS`, which defaults to all replicas. With a minimum of 2 of 3
    this usually costs nothing.
  - The outage passes when every partition keeps its minimum active replicas serving. WAGED's
    temporary-replica pass weighs every replica against the instances that are up, so partitions
    already short (another instance down) can fail it early.
  - `mz-balanced-zone-loss`: the zone stays down past the window, and WAGED re-places everything.

  Mention the delay window and `MIN_ACTIVE_REPLICAS` of the cluster, and the top-state load during the
  outage. With as many zones as replicas no zone can be lost; say so rather than calling it a failure
  of the plan.
- Disabled or offline instances count as capacity for WAGED. If the report says WAGED keeps replicas
  on them, also give the answer without them (`search: {nonServing: remove}`). If they are only down
  for a short maintenance (for example a disable reason from an automated disruption), give the answer
  with them back up (`nonServing: revive`). When some are briefly down and others long gone,
  `nonServing: window` brings back only those WAGED still assigns replicas to and removes the rest.
- The search assumes that if removing k fails, removing more fails too; `method: linear` checks every
  step when that matters.
- If the failure names drain blockers (replicas in ERROR, or whose partition has a replica in ERROR, on an
  instance being evacuated), say that the limit is those replicas, not capacity: list them (the report's
  per-node table counts them, and `left_on_evacuating_<variant>.csv` in the run folder lists every replica
  left, with resource, partition and state) and give the answer again once they are reset or dropped, or
  with a removal list that skips those instances. SEMI_AUTO and CUSTOMIZED replicas do not hold up an
  evacuation; `evacuation.operatorPlacedReplicas` says how many the operator must move.
- Report the hottest instance after the removal and the in-flight peak (an instance holding old and
  new replicas while they move) from the verdict. If the user wants headroom, rerun with
  `search: {reserve: {CU: 10}}`: WAGED then places against 90% of each instance's CU.
- For an actual removal plan, pass the instances in order with `removeNodes: {nodes: [a, b, c]}`.

## Spec format (cluster from given constraints)

```yaml
cluster:
  name: SIM_A
  capacityKeys: [CU, DISK, PARTCOUNT]
  instanceCapacity: {CU: 10000, DISK: 2000000, PARTCOUNT: 600}
  defaultPartitionWeight: {CU: 10, DISK: 1000, PARTCOUNT: 1}
  rebalancePreference: {EVENNESS: 1, LESS_MOVEMENT: 2}
  delayRebalance: {enabled: true, time: 16h}
  topology: {faultZoneType: zone, path: /zone/instance}
  # preferredScoringKeys: [CU]       maxOfflineInstancesAllowed: 10     config: {simpleFields: {...}}
instances:
  - {count: 100, prefix: node, zones: 20}
  - {count: 10, prefix: big, zones: 20, capacity: {CU: 20000}}
resources:
  - {count: 10, prefix: db, partitions: 256, replicas: 3, stateModel: MasterSlave,
     weights: {CU: "lognormal(40, 1.0)", DISK: "uniform(100, 4000)"}, outliers: {count: 2, factor: 20, key: CU}}
  - {name: hot, partitions: 16, replicas: 3, weights: {CU: 4000}}
  - {name: crush, partitions: 64, replicas: 3, rebalancer: delayed-auto, strategy: crush-ed}
  - {name: semi, partitions: 16, replicas: 3, rebalancer: semi-auto}   # preference lists spread over zones
liveness: {down: 0, disabled: 0}       # counts or lists of instance names
initialPlacement: cold-start           # cold-start | random | none
seed: 7
```

`rebalancer` per resource: `waged` (default), `delayed-auto` or `auto` (FULL_AUTO, optional `strategy`:
`auto`, `crush`, `crush-ed`, `multi-round-crush` or a class name), `semi-auto` or `customized`
(preference lists or state maps generated across zones), `user-defined` (with `class`). Capacity
settings (`capacityKeys`, `instanceCapacity`) and `weights` are needed only for WAGED resources; a
cluster without them gets replica and leader counts instead of capacity stats.

Weights: a number, `constant(v)`, `uniform(min, max)`, `normal(mean, sd)`, `lognormal(median, sigma)`,
or a list. Zones must be at least the replica count for fault-zone-aware placement.

## Scenario format

```yaml
name: kill-hot-nodes
mode: dry-run                  # or local
focusKey: CU
settings:                      # optional
  pass: auto                   # auto (controller decides) | partial | global | cold (forced WAGED pass)
  activeNodes: delay-aware     # or enabled-live (forced passes only)
  firstRound: steady           # or restart (controller starts fresh: global pass first)
  constraintWeights: {TopState: 3}
  local: {timeCompression: 3600, roundTimeout: 5m, settleQuiet: 2s, transitionLatency: 0ms}
clusterConfig: {}              # overrides for every variant (friendly keys or raw simpleFields)
variants:                      # optional; each runs independently on its own copy
  prod: {}
  ts-x4: {constraintWeights: {TopState: 12}}       # controller-wide weight
  tse-4:                       # the per-cluster equivalent, plus the top-state scoring settings
    clusterConfig: {rebalancePreference: {TOP_STATE_EVENNESS: 4}, topStateScoringKeys: [CU], topStateScoringAlpha: 10}
  focus-keys: {clusterConfig: {preferredScoringKeys: ["${focusKey}"]}}
events:
  - at: 2
    kill: hottest-top:3
  - at: 3
    advanceClock: 16h
  - at: 4
    revive: previously-killed
  - every: 2
    from: 6
    times: 3
    restart: random:1
exit:
  until: "skew.top.CU <= 1.10 and missingTopState == 0"
  stableFor: 2                 # consecutive rounds; without until it means "nothing moved"
  failIf: "violations.capacity > 0"
  minRounds: 4                 # first round the streak counts; default: the last event's round
  maxRounds: 30                # without until/stableFor the run is exactly maxRounds rounds and passes;
                               # events or minRounds after it are rejected
  timeout: 20m                 # wall clock
  maxSimTime: 3d               # virtual time
  failOnRebalanceFailure: true
report: {formats: [md, html], stats: [skew.top.CU, moves.topState], perNode: [start, end],
         capacityLimit: 85}       # optional: mark the busiest node against 85% (CLI: --capacity-limit)
```

Events: `disable`, `enable`, `setOperation {nodes, operation, source}` (source `ADMIN` by default, which
overrides every other source; `USER` or `AUTOMATION` act as Helix does for those), `kill`, `revive`, `restart`,
`addNode {count, prefix, zone|zones, capacity, like}`, `removeNode`, `capacity {nodes, set|factor}`,
`weights {resource, partitions, key, factor|set}`, `addResource {name, partitions, replicas, weights}`,
`removeResource`, `partitions {resource, count}`, `replicas {resource, count}`, `clusterConfig {...}`,
`constraintWeights {...}` (restarts the controller, as in production), `maintenance: on|off`,
`advanceClock: 16h`, `restartController: true`, `onDemandRebalance: true`, `random {kind, count}`.

Node selectors: a name or list, `all`, `hottest-top:N`, `hottest-all:N`, `random:N`, `zone:<z>`,
`re:<regex>`, `previously-disabled`, `previously-killed`, the removal orders `mz-balanced:N`,
`mz-tightest:N`, `mz-single:N`, `least-loaded:N`, `most-loaded:N` (serving instances only), or
`{pick, count, key, zone, names, pattern}`: `zone` and `pattern` narrow the instances, then `pick` (default
`all`) chooses among them. `count` takes that many: the pick's first, or the first by name when only `zone`
or `pattern` is given. `key` needs a ranking `pick`, and `names` takes no other field. The removal orders
follow instance group tags when resources use them.

A scale-down search replaces `events` and `exit` (except `timeout`) with a `search` block:

```yaml
search:
  removeNodes: {strategy: mz-balanced, method: binary, step: 1, max: 50, as: evacuate}   # as: delete is faster
                               # or nodes: [a, b, c]: remove these, in this order, instead of a strategy
  feasibleIf: "rebalanceFailures == 0 and evacuationStuck == 0 and unplacedReplicas.added == 0 and overCapacityInstances.added == 0 and zoneConflicts.added == 0"
  tolerateZoneOutage: none     # largest | every: zone back within the delay window
  outageFeasibleIf: "belowMinActive.added == 0 and noLiveReplica.added == 0"   # add "rebalanceFailures == 0" to be strict
  tolerateZoneLoss: none       # largest | every: zone down past the window
  nonServing: keep             # remove (gone for good), revive (back from a short maintenance), window (as WAGED sees them)
  requireAtLeast: 4            # optional; FAIL below it
  reserve: {CU: 10}            # optional; percent of each instance's capacity held back from WAGED
variants:                      # per variant: searchStrategy, tolerateZoneOutage, outageFeasibleIf, tolerateZoneLoss, nonServing, seed, scaleCapacity, reserve
  mz-balanced: {}
  mz-tightest: {searchStrategy: mz-tightest}
  random-1: {searchStrategy: random, seed: 1}
  resized: {scaleCapacity: {key: CU, factor: 1.2, min: 15000}}   # capacity recomputed for the instances left
```

`scaleCapacity` is for clusters whose operator recomputes instance capacity as instances go: before
each probe removes k instances, the default capacity of `key` (and that of instances that set their own)
becomes max(`min`, floor(`factor` x total requirement / instances left)). Without it, a search keeps
today's capacity and answers "how many can go before anyone resizes?". `nonServing: revive` and `window`
never revive evacuating, `UNKNOWN` or swapping-in instances.

Strategies: `mz-balanced` (zones kept even), `mz-tightest` (worst case for zones), `mz-flatten` (largest
zones first: best case for surviving a zone loss when instances can be chosen), `mz-single`,
`least-loaded`, `most-loaded`, `random`, `name`; `mz-balanced`, `mz-tightest`, `least-loaded` and
`most-loaded` interleave instance group tags by headroom when resources use tags. A search on a cluster
in maintenance mode, or with a `scaleCapacity` key the cluster lacks, is an error. Zone checks take out
every instance of the zone, down and disabled ones included.

Probe stats when `feasibleIf` judges a probe (on WAGED's assignment): the stats below except the
round-only ones (`moves.cumulative`, `round`, `maintenance`, `time.roundMs`, `simTime.hours`);
`unplacedReplicas`, `overCapacityInstances`, `zoneConflicts`, `belowMinActive`, `noLiveReplica` (on what
the controller serves), each also with `.added` (problems relative to removing nothing, counted per
instance and per partition), as are `underReplicated.added` and `missingTopState.added`;
`replicasOnNonServing`, `zones.serving`, `rebalanceFailures`, `passes.overwrite`, `rounds`,
`evacuationStuck`, `inflight.maxUtil.all.K` and `inflight.peak.K` (an instance holding its old and new
replicas while they move, over every evacuation batch, against full capacity); when the search
evacuates, `evacuation.rounds`, `.batches`, `.batchSize`, `.operatorPlacedReplicas`, `.waitedForDelayWindow`,
`.waitingOnDownInstances` and `.maintenance` (all 0 for the probe that removes nothing), and
`evacuation.drainBlockers` when it got stuck. An outage
check adds `outage.missingTopState`, `outage.maxUtil.top.K`, `outage.maintenance` and
`outage.rebalanceFailures` for `outageFeasibleIf`. A probe's summary also shows `search.k`,
`search.feasible`, `capacity.resized.K` and the outage results, which come after it is judged and so are
not for conditions.

Stats usable in conditions (per capacity key K): `skew.top.K`, `skew.all.K` (max/mean of utilization
over serving instances), `maxUtil.top.K`, `maxUtil.all.K`, `util.top.K`, `util.all.K`,
`util.required.K`, `capacity.K`, `load.top.K`, `load.all.K`, `required.all.K`, `exposure.K`,
`cv.top.K`, `cv.all.K`, `floor.top.<focus>`, `peak.top.<focus>`, `skew.topCount`, `skew.replicaCount`,
`nodes.serving`, `nodes.total`, `moves.replicas`, `moves.topState`, `moves.kept`, `moves.roleSwap`,
`moves.toNonHolder`, `moves.cumulative`, `drift.baseline`, `yardstick.targetKey`,
`yardstick.misrated`, `yardstick.misratedShare`, `missingTopState`, `underReplicated`,
`violations.capacity`, `passes.global`, `passes.partial`, `rebalanceFailures`, `maintenance`, `round`,
`time.roundMs`, `simTime.hours`. K can also be a capacity key a scenario, variant or event cluster config
adds. A comparison with a missing stat is false. A condition naming a stat that is never there when it is
judged (usually a typo) is an error before anything runs; one that is only absent this time
(`drift.baseline` without WAGED resources, the evacuation stats when the search deletes) keeps the verdict
and adds a warning; a probe that fails for it names the stat in its reason. Rebalance failures include resources the
controller computed no assignment for and resources instance tag isolation skipped.

## Presets

`replay` (no changes until stable), `rca` (root-cause probes: anchors, TopState weight, scoring keys,
MaxCapacityUsage, cold starts), `levers` (configuration changes with a controller restart, including
the per-cluster `TOP_STATE_EVENNESS`, `topStateScoringKeys` and `topStateScoringAlpha`), `rehome`
(kill the 3 hottest, wait out the delay, revive), `converge` (controller restart churn),
`restart-all` (rolling restarts), `scale-down` (how many instances can be removed: mz-balanced, plus
riding out an outage of the largest zone within the delay window and surviving its loss past the
window, least-loaded, mz-single), `scale-down-worst-case` (the same question when the instances that go
cannot be chosen: best, adversarial and random orders, with and without zone outage, zone loss and
down instances).

`rca`, `levers`, `scale-down` and `scale-down-worst-case` need WAGED resources (they say `requires:
waged`) and stop with that reason on other clusters; the rest work with any rebalancer. In a dry run a
round is one controller pipeline: DelayedAuto and other rebalancers that hand over in steps can take
several rounds to settle, so allow enough `maxRounds`.
