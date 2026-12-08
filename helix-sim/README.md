# helix-sim: Helix simulation tool

`helix-sim` sets up a Helix cluster locally, runs a scenario of changes in rounds, stops on exit
criteria, and writes an analysis report. It runs the production controller code with each resource's own
rebalancer (WAGED, DelayedAuto, Auto, SemiAuto, Customized or a user-defined class), either in process
(dry run) or on a real local cluster (embedded ZooKeeper, the real controller, simulated participants).

Architecture and capabilities overview: [ARCHITECTURE.md](ARCHITECTURE.md).

## Build

```bash
mvn -pl helix-sim -am install -DskipTests
export JAVA_HOME=$(/usr/libexec/java_home)        # macOS; any JDK 11+
helix-sim/target/helix-sim-pkg/bin/helix-sim.sh presets
```

For large clusters give the JVM more heap: `JAVA_OPTS=-Xmx8g helix-sim.sh ...`.

The Copilot skill in [skill/](skill/) wraps the command line: `helix-sim/skill/install.sh` copies it
to `~/.copilot/skills/helix-sim` and records where this repository is.

## Quick start

```bash
helix-sim.sh setup --from spec --spec helix-sim/src/main/resources/examples/spec-small.yaml
helix-sim.sh inspect ~/.helix-sim/clusters/SIM_SMALL
helix-sim.sh run ~/.helix-sim/clusters/SIM_SMALL --scenario helix-sim/src/main/resources/examples/scenario-small.yaml
open ~/.helix-sim/runs/SIM_SMALL-*/report.html
```

## Commands

| Command | What it does |
|---|---|
| `setup --from spec --spec FILE` | Generates a cluster from given constraints (nodes, resources, partitions, weights, configs) |
| `setup --from folder --path PATH` | Opens copied data: a cluster folder, a Pensieve dump folder, or a legacy single-file snapshot |
| `setup --from rest --url BASE --cluster NAME` | Copies a cluster through helix-rest (`BASE` is the URL part before `/clusters`); `--current-states` fetches per-instance current states instead of deriving them from external views; `--header 'Name: value'` for auth. Also copies the maintenance signal, counts pending messages and flags a copy taken while the cluster changed (through helix-rest's ZooKeeper endpoint) |
| `setup --from pensieve --dump DIR` | Imports a Pensieve pull (see `pensieve-script`), including the WAGED baseline and best possible, the maintenance signal and, with `INCLUDE_INSTANCES=1`, pending messages |
| `pensieve-script --cluster NAME --time 'YYYY-MM-DD HH:MM:SS' --backup-dir DIR` | Prints the pod-side pull script for a ZooKeeper backup pod |
| `inspect DIR` | Stats of the cluster as it is, with no simulation |
| `run DIR --scenario FILE\|preset:NAME` | Runs every variant of a scenario; `--mode local` for a real local cluster; `-j N` runs variants in parallel |
| `report RUN_DIR` | Re-renders the reports from the raw results |
| `up DIR` | Starts the cluster as a real local Helix cluster and keeps it running |
| `presets` | Lists the bundled scenarios |

`setup` takes `-o DIR` (default `~/.helix-sim/clusters/<cluster>`) and `--set key=value` for cluster config
overrides. `run` takes `--until COND`, `--fail-if COND`, `--max-rounds N`, `--timeout 20m`, `--variant NAME`,
`--focus-key KEY`, `--format md,html` and `-o RUN_DIR` (default `~/.helix-sim/runs/...`). Exit codes for
`run`: 0 every variant passed, 1 a variant failed, 2 an error. Set `HELIX_SIM_HOME` to move the workspace.

## Cluster folder

Every source writes the same layout: one ZNRecord JSON file per znode at its ZooKeeper path relative to
the cluster root (`CONFIGS/CLUSTER/<cluster>.json`, `CONFIGS/PARTICIPANT/<instance>.json`,
`CONFIGS/RESOURCE/<resource>.json`, `IDEALSTATES/`, `STATEMODELDEFS/`, `LIVEINSTANCES/`, `EXTERNALVIEW/`,
`INSTANCES/<instance>/HISTORY.json`, `INSTANCES/<instance>/CURRENTSTATES/<resource>.json` without the
session level), plus `ASSIGNMENT_METADATA/BASELINE.json` and `BEST_POSSIBLE.json` as plain
resource → partition → instance → state maps, and `manifest.json` (source, capture time, versions,
fidelity flags, content hash). Names that are not file-safe are percent-encoded.

Fidelity flags say what the source could not provide: no WAGED assignments (helix-rest), current states
derived from external views, or no participant history (offline times unknown). They also say when
messages were pending at capture (the copy starts with no transition in flight), when the source could
not tell whether the cluster was in maintenance mode, and when a helix-rest copy saw the cluster change
while it ran. A helix-rest copy is many requests, not one point in time; a Pensieve pull is one.

A copy in maintenance mode stays in it: the controller moves nothing until a `maintenance: off` event.

## Engines

| | dry run (`--mode dry-run`, default) | local cluster (`--mode local`) |
|---|---|---|
| What runs | The controller's resource, current-state and best-possible stages with each resource's own rebalancer, on an in-memory copy | Embedded ZooKeeper, the production controller in a child JVM, in-process participants |
| One round | Apply the events due, run the stages once, complete every transition instantly | Apply the events, then wait until no messages are pending and nothing changes for the settle window |
| Time | Virtual clock starting at the capture time; `advanceClock` shifts the recorded offline and disable times | Delay settings divided by `timeCompression`; `advanceClock` waits the compressed time |
| Constraint weights | Explicit per variant, in process | `soft-constraint-weight.properties` on the controller's classpath; a change restarts the controller, as in production |
| Use for | Placement and evenness questions; large clusters; repeatable results (the same copy and scenario give the same result) | Checking a result with real messages, transitions and throttling (rounds report the settled layout, not message counts); clusters up to about 100 instances |

Both engines simulate every resource except task framework resources. In a dry run a round runs the
stages up to best possible, which is served at once: no intermediate states, throttling or messages, so
rounds are not production time. Rebalancers that hand over in steps take a few rounds to settle. A forced pass
(`settings.pass: partial | global | cold`) runs one WAGED pass directly, which is how the `rca` preset
probes the causes of top-state skew.

WAGED's own failure logs are off (see `src/main/config/log4j2.properties`): every failure is recorded
per round in `rounds.jsonl` and in the report.

## Scenarios

See [skill/SKILL.md](skill/SKILL.md) for the full scenario format, the event and selector vocabulary, and
the stat names usable in `until` and `failIf`. Exit criteria:

- `until` (+ `stableFor`, `minRounds`): PASS when the condition holds; FAIL if `maxRounds` comes first.
- `stableFor` without `until`: PASS when nothing moved for that many rounds.
- Neither: exactly `maxRounds` rounds; PASS when they complete.
- Always: FAIL on `failIf`, a WAGED rebalance failure (unless `failOnRebalanceFailure: false`), `timeout`
  (wall clock) or `maxSimTime` (virtual time).

## Scale-down search

A scenario with a `search` block answers "how many instances can be removed before WAGED can no longer
place every replica?" instead of running rounds. `preset:scale-down` is the ready-made version.

```yaml
name: scale-down
search:
  removeNodes: {strategy: mz-balanced, method: binary, as: evacuate}   # as: delete; linear also takes step; max caps the search;
                                # nodes: [a, b, c] removes these, in this order, instead of a strategy
  tolerateZoneOutage: none      # largest | every: also ride out a zone outage within the delay window
  tolerateZoneLoss: none        # largest | every: also survive a zone staying down past the window
  nonServing: keep              # remove: plan without disabled and offline instances; revive: bring them back up;
                                # window: revive those within the delay window, remove the rest
  requireAtLeast: 4             # optional: FAIL when fewer can be removed
  reserve: {CU: 10}             # optional: hold back 10% of each instance's CU from WAGED
variants:                       # per variant: searchStrategy, tolerateZoneOutage, tolerateZoneLoss, nonServing, seed,
                                # scaleCapacity, reserve
  mz-balanced: {}
  survive-zone-outage: {tolerateZoneOutage: largest}
  survive-zone-loss: {tolerateZoneLoss: largest}
  worst-case: {searchStrategy: mz-tightest}
  resized: {scaleCapacity: {key: CU, factor: 1.2, min: 15000}}
```

- **Probe.** Each probe starts from the cluster as it is and takes out the first k serving instances
  of a removal order the way a scale-down does: the EVACUATE operation.
  - The instances stay up but are no longer assignable, so WAGED computes a new baseline over the
    others. That fails with a capacity deficit or an unplaceable replica if they cannot hold
    everything.
  - The controller keeps each old replica serving until its replacement is up (n + 1), hands top
    states over, then drops it.
  - Instances are evacuated in batches. Each batch keeps the instances unable to take replicas
    (down, disabled, evacuating) within `MAX_OFFLINE_INSTANCES_ALLOWED`; past it the controller enters
    maintenance mode and stops moving replicas.
  - Controller rounds run until a batch holds nothing, at most `maxEvacuationRounds` (20) per batch or
    until there is no progress. Then it is removed and one more round runs.
  - WAGED can give a replacement to an instance that is down but still within its delay window. The
    replacement cannot come up there, so the evacuation waits out the window once (the virtual clock
    jumps past it) and reports that it had to.
  - An evacuation that still never empties the instances counts against the probe (`evacuationStuck`).
    The replicas left on the evacuating instances are listed with resource, partition and state. ERROR
    replicas are drain blockers: the controller never moves them, so the instance cannot go until they
    are reset or dropped, whatever the capacity. The failure reason says so and names them.
  - `as: delete` removes the instances at once instead: faster, and the same placement answer.
- **Feasible** (default `feasibleIf`): no rebalance failure, the evacuation finishes, and WAGED's
  assignment (its best possible state) puts every replica on an instance, within capacity, with no two
  replicas of a partition in one fault zone: `rebalanceFailures == 0 and evacuationStuck == 0 and
  unplacedReplicas.added == 0 and overCapacityInstances.added == 0 and zoneConflicts.added == 0`.
  `.added` counts only problems the probe that removes nothing did not have, per instance and per
  partition, so one that recovers does not hide another that breaks. The probe is judged on the
  assignment, not the transient layout while replicas move.
- **Hottest instance and in-flight load.** Next to the answer: the instance with the highest utilization
  after the removal, and the highest utilization any instance reaches while replicas move, when it holds
  both what it served at the start and what WAGED assigns it (`inflight.maxUtil.all.<key>`, also a stat
  for `feasibleIf`). Utilizations are against full capacity.
- **Reserve.** `reserve: {KEY: percent}` (search or variant) lowers every instance's capacity of the key
  by that percent before WAGED places anything, so the answer keeps that headroom on every instance: the
  capacity WAGED places against, not a check afterwards.
- **A fixed list.** `removeNodes.nodes: [a, b, c]` removes those instances in that order instead of a
  removal strategy: the search answers how many of them, from the start of the list, can go.
- **Search.** Binary search assumes that if removing k fails, removing more fails too. Its first guess
  is the most instances the remaining capacity allows (WAGED's own cluster-wide capacity check), then
  one more to confirm, so a capacity-bound cluster takes about three probes. `linear` checks every step.
- **Removal orders.**
  - `mz-balanced` (default): the next instance comes from the zone that stays least utilized without
    it, smallest instance first, so zones stay even. This is the best case.
  - `mz-tightest`: the opposite. Removals pile up in the zone that is most utilized without the
    instance (usually the smallest), largest and busiest instance first, until it is empty. This is
    the worst case for zone spread and for surviving a zone loss.
  - `mz-flatten`: the next instance comes from the zone with the most capacity left, so the largest
    zones shrink first and zones end up as even as possible. This is the best case for surviving a
    zone loss when the scale-down can choose its instances: the search's `removedPerZone` is the
    per-zone plan to follow.
  - `mz-single`: empties the largest zone first.
  - `least-loaded`, `most-loaded`, `random` (per-variant `seed`) and `name`: ignore zones.

  The same orders are event selectors: `removeNode: mz-balanced:3`.
- **Worst case.** A real scale-down usually cannot choose which instances go. `preset:scale-down-worst-case`
  runs the best, the adversarial and three random orders, with and without a zone outage, a zone loss
  and down instances. The report's "Across removal orders" table shows the lowest answer per setting, which is
  what such a scale-down can count on.
  - With as many zones as replicas, the answer depends heavily on the order. Every zone must hold one
    replica of each partition, so piling removals into the tightest zone breaks it soonest.
  - With many zones each holding far less than one replica of every partition, and equal instance
    sizes, plain placement depends only on how many instances go. Surviving a zone loss still depends
    on which zone is left largest.
- **Fault zones.** WAGED places at most one replica of a partition per fault zone (a hard constraint).
  With fewer zones left than replicas, it does not fail: it places fewer replicas. Unplaced replicas
  catch that.
- **Surviving a zone going down: two answers.** Both take out the zone with the most capacity left
  after the removal (`largest`), or each zone in turn (`every`).
  - `tolerateZoneOutage`: the zone goes offline and comes back within the delay window. The removal
    settles first (two controller rounds). Then the zone's instances go offline and one more round
    runs. WAGED keeps their replicas in place and only adds temporary replicas where a partition falls
    below its minimum active replicas (`MIN_ACTIVE_REPLICAS`, which defaults to all replicas).
    - Passes when `outageFeasibleIf` holds, counted on what the controller serves. The default
      (`min-active`) is `belowMinActive.added == 0 and noLiveReplica.added == 0`: every partition keeps
      its minimum active replicas serving, for example 2 of 3. Add `rebalanceFailures == 0` to also
      require that WAGED reports no failure. Variants can set their own condition.
    - With 2 of 3 replicas as the minimum, an outage usually costs no capacity. With the default
      minimum (all replicas), it costs as much as losing the zone.
    - When WAGED does add temporary replicas, its capacity check weighs every replica against the
      instances that are up. Partitions already short because another instance is down can make an
      outage fail early.
    - The top-state utilization on the instances that stay up is reported too, since they take over
      the down zone's top states.
  - `tolerateZoneLoss`: the zone stays down past the window, or never comes back. Its instances are
    removed on top of the k, and WAGED must re-place all of their replicas. With as many zones as
    replicas no zone can be lost, and the search says so.
- **Disabled and offline instances** stay by default, as WAGED counts them: their capacity for the
  baseline, and as active while within the delay window. The report says how many replicas WAGED keeps
  on them.
  - `nonServing: remove` plans without them, for nodes that are gone for good.
  - `nonServing: revive` brings them back up and enables them first, for nodes that are briefly down
    (for example in an automated maintenance).
  - `nonServing: window` follows WAGED: it revives the ones WAGED still assigns replicas to (down within
    the delay window) and removes the ones it has moved replicas off (down longer).

- **Capacity resized with the scale-down.** Some operators recompute instance capacity when instances
  go, so that the same total requirement spreads over fewer instances. `scaleCapacity: {key, factor,
  min}` does that per probe: before taking out k instances, the cluster's default capacity of `key`
  becomes max(`min`, floor(`factor` x total requirement of `key` / instances left)). The instances left
  are the serving ones plus those brought back by `nonServing`, minus k. Instance configs that set the
  key keep their own value. Each probe records the value as `capacity.resized.<key>`, and the capacity
  bound ignores the key.

The report's "Scale-down search" section has the answer per variant, why the next removal fails (the
WAGED failure and the hard constraints that blocked it), every probe, and instances and utilization per
zone. `run.json` has the same under `variants[].search`. Searches run in dry-run mode only.

## Reports

Each run folder holds `run.json`, `rounds.jsonl` (one record per variant and round with every stat),
`nodes_<variant>_<round>.csv` (per-instance loads), `report.md` and `report.html` (self-contained, with
inline SVG charts and no external resources). `skill/scripts/render_xlsx.py <run folder>` writes a
colour-coded `report.xlsx`.

Capacity-weighted stats cover WAGED resources and use the same WAGED code that resolves weights and
capacities; replica and leader counts cover every resource. Skew is max/mean of utilization (load ÷
capacity) over serving instances (enabled, live, assignable), including empty ones.

## Data hygiene

Copied clusters contain real host and cluster names. Keep them in the workspace (outside any repository)
and do not commit them. Sources are only read; the local cluster binds to localhost. `run --mode local`
deletes its ZooKeeper data when the run ends; `up` keeps it in `~/.helix-sim/local/<cluster>`.
