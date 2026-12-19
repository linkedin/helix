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

`skill/scripts/helix-sim` runs the same command line and rebuilds the package when the sources are newer
than it (after a pull or a branch switch). `HELIX_SIM_REBUILD=1` forces a build, `HELIX_SIM_REBUILD=0`
never rebuilds an existing one.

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
| `setup --from folder --path PATH` | Opens copied data: a cluster folder, a ZooKeeper dump folder, or a legacy single-file snapshot |
| `setup --from rest --url BASE --cluster NAME` | Copies a cluster through helix-rest (`BASE` is the URL part before `/clusters`); `--current-states` fetches per-instance current states instead of deriving them from external views; `--header 'Name: value'` for auth. Also copies the maintenance signal, counts pending messages and flags a copy taken while the cluster changed (through helix-rest's ZooKeeper endpoint) |
| `setup --from zk-dump --dump DIR` | Imports a ZooKeeper dump of the cluster (format below), including the WAGED baseline and best possible, the maintenance signal and pending messages; `--cluster NAME` when it holds several, `--captured-at TIME` to set the capture time |
| `inspect DIR` | Stats of the cluster as it is, with no simulation |
| `run DIR --scenario FILE\|preset:NAME` | Runs every variant of a scenario; `--mode local` for a real local cluster; `-j N` runs variants in parallel |
| `report RUN_DIR` | Re-renders the reports from the raw results |
| `up DIR` | Starts the cluster as a real local Helix cluster and keeps it running |
| `presets` | Lists the bundled scenarios |

`setup` takes `-o DIR` (default `~/.helix-sim/clusters/<cluster>`) and `--set key=value` for cluster config
overrides. `run` takes `--until COND`, `--fail-if COND`, `--max-rounds N`, `--timeout 20m`, `--variant NAME`,
`--focus-key KEY`, `--format md,html` and `-o RUN_DIR` (default `~/.helix-sim/runs/...`; a run folder used
before loses the earlier run's output files, and a folder that holds files with those names but is not a
run folder is refused). Exit codes for `run`: 0 every variant passed, 1 a variant failed, 2 an error. An
option a command does not take, a `--mode` other than `dry-run` or `local`, an unknown report format, or a
scenario mistake (an unknown stat in a condition, a run that cannot pass within `maxRounds`, variant names
that map to the same file name) is an error before anything runs or is written. Set `HELIX_SIM_HOME` to move
the workspace. A cluster folder may be a symlink to a folder.

## ZooKeeper dump format

`setup --from zk-dump` reads one Helix cluster's znodes at one point in time, written by any tool that
can read ZooKeeper or its snapshots:

- One or more `*.jsonl` files, read in name order. Each line is one znode:
  `{"path": "/MyCluster/IDEALSTATES/db", "data": "<text>"}`, or `"dataBase64"` for binary data. Data may
  be gzip-compressed, as Helix writes large records. A path may appear once. A live instance may carry
  its session as `"ephemeralOwner"` (the znode's stat, decimal or `0x` hex); otherwise its `SESSION_ID`.
- An optional `dump.json`: `{"cluster": "MyCluster", "capturedAt": "2026-12-01T10:00:00Z", "covers":
  ["/MyCluster/CONTROLLER", "/MyCluster/INSTANCES"]}`. `covers` lists the subtrees the dump holds
  completely, so a znode missing there did not exist: without the maintenance signal under a covered
  `CONTROLLER`, the cluster was not in maintenance mode; otherwise the copy says it cannot tell. Without a
  `capturedAt` (or `--captured-at`), the simulation starts at the current time and the copy flags it:
  delay windows and maintenance expiries recorded long before may already have run out.

It reads, under `/<cluster>`: `CONFIGS` (cluster, participants, resources), `IDEALSTATES`, `EXTERNALVIEW`,
`STATEMODELDEFS`, `LIVEINSTANCES`, `INSTANCES/<instance>/HISTORY`, the current states of each live
instance's live session (other sessions' are left-overs and skipped), `INSTANCES/<instance>/MESSAGES`
(counted), `CONTROLLER/LEADER` and `CONTROLLER/MAINTENANCE`, and the WAGED assignments under
`ASSIGNMENT_METADATA/BASELINE` and `BEST_POSSIBLE` as ZkBucketDataAccessor writes them
(`LAST_SUCCESSFUL_WRITE`, `<version>/METADATA`, buckets `0..n-1`). Bucketized ideal states, external views
and current states are merged from their bucket znodes. Znodes it cannot read as Helix records are
skipped and flagged.

## Cluster folder

Every source writes the same layout: one ZNRecord JSON file per znode at its ZooKeeper path relative to
the cluster root (`CONFIGS/CLUSTER/<cluster>.json`, `CONFIGS/PARTICIPANT/<instance>.json`,
`CONFIGS/RESOURCE/<resource>.json`, `IDEALSTATES/`, `STATEMODELDEFS/`, `LIVEINSTANCES/`, `EXTERNALVIEW/`,
`INSTANCES/<instance>/HISTORY.json`, `INSTANCES/<instance>/CURRENTSTATES/<resource>.json` without the
session level), plus `ASSIGNMENT_METADATA/BASELINE.json` and `BEST_POSSIBLE.json` as plain
resource → partition → instance → state maps, and `manifest.json` (source, capture time, versions,
fidelity flags, content hash). Names that are not file-safe are percent-encoded.

Fidelity flags say what the source could not provide: no WAGED assignments (helix-rest), current states
derived from external views (for every live instance, or for the ones the source had none for), or no
participant history (offline times unknown). They also say when messages were pending at capture (the
copy starts with no transition in flight), when the source could not tell whether the cluster was in
maintenance mode, when bucketized records came without their bucket znodes or znodes could not be read,
and when a helix-rest copy saw the cluster change while it ran. A helix-rest copy is many requests, not
one point in time; it reads the version of every config, ideal state and external view before reading
it and again at the end, and the live instances' child version for restarts (about four extra requests
per resource and two per instance). A dump of a ZooKeeper snapshot is one point in time.

A copy in maintenance mode stays in it: the controller moves nothing until a `maintenance: off` event.

## Engines

| | dry run (`--mode dry-run`, default) | local cluster (`--mode local`) |
|---|---|---|
| What runs | The controller's resource, current-state and best-possible stages with each resource's own rebalancer, on an in-memory copy | Embedded ZooKeeper, the production controller in a child JVM, in-process participants |
| One round | Apply the events due, run the stages once, complete every transition instantly | Apply the events, then wait until no messages are pending and nothing changes for the settle window |
| Time | Virtual clock starting at the capture time, still between `advanceClock` events (the recorded offline and disable times move with the wall clock, so computing time does not count) | Delay settings divided by `timeCompression`; `advanceClock` waits the compressed time |
| Constraint weights | Explicit per variant, in process | `soft-constraint-weight.properties` on the controller's classpath; a change restarts the controller, as in production |
| Use for | Placement and evenness questions; large clusters; repeatable results (the same copy and scenario give the same result) | Checking a result with real messages, transitions and throttling (rounds report the settled layout, not message counts); clusters up to about 100 instances |

Both engines simulate every resource except task framework resources. A disabled resource is simulated
(the controller keeps its replicas in the initial state) but the health stats skip it. In a dry run a round runs the
stages up to best possible, which is served at once: no intermediate states, throttling or messages, so
rounds are not production time. Rebalancers that hand over in steps take a few rounds to settle. A forced pass
(`settings.pass: partial | global | cold`) runs one WAGED pass directly, which is how the `rca` preset
probes the causes of top-state skew; its result is served through the same state mapping as the
controller's, and resources instance tag isolation skips keep their previous assignment.

WAGED's own failure logs are off (see `src/main/config/log4j2.properties`): every failure is recorded
per round in `rounds.jsonl` and in the report. Rebalance failures are WAGED's failures, resources the
controller computed no assignment for (`RESOURCE_NOT_COMPUTED`, for example a user-defined rebalancer class
that is missing) and resources instance tag isolation skipped (`ISOLATION_SKIPPED`). The dry run also
leaves a maintenance mode the controller entered by itself once `NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT`
allows, and enters and leaves it for `MAX_PARTITIONS_PER_INSTANCE` (an instance that would hold more
replicas; WAGED itself treats that limit as a hard constraint), as the controller does: while an instance
would be over the limit, nothing moves.

Local mode registers a simulated state model for every state model and `STATE_MODEL_FACTORY_NAME` the
resources use, including resources added during the run. Its participants start with no current states,
so WAGED starts from the copied assignment (the served layout when the source has none); other
rebalancers place again, and round 1 notes when the start differs from the copy. A rebalance that fails
during the start counts as a round 1 failure, as the dry run would compute it there (the controller does
not retry it by itself), unless round 1 changes the cluster and the controller's pass then succeeds. A
round also waits while a WAGED baseline or partial pass runs in the background, however long it takes. A
WARN the controller logs for a retry it recovered from is not a rebalance failure. A local run
cleans up its temporary ZooKeeper data on Ctrl-C too.

## Scenarios

See [skill/SKILL.md](skill/SKILL.md) for the full scenario format, the event and selector vocabulary, and
the stat names usable in `until` and `failIf`. Exit criteria:

- `until` (+ `stableFor`, `minRounds`): PASS when the condition holds for `stableFor` rounds counted from
  `minRounds` (default: the last event's round) on; FAIL if `maxRounds` comes first.
- `stableFor` without `until`: PASS when nothing moved for that many rounds, counted the same way.
- Neither: exactly `maxRounds` rounds; PASS when they complete.
- A scenario that cannot pass within `maxRounds` (`stableFor` counted from its last event or
  `minRounds`) is an error before anything runs.
- Always: FAIL on `failIf`, a rebalance failure (unless `failOnRebalanceFailure: false`), a round that
  did not settle, `timeout` (wall clock) or `maxSimTime` (virtual time).
- A comparison with a stat that is missing is false. A condition naming a stat that is never there when
  it is judged is an error before anything runs: a misspelled name, a capacity key that neither the
  cluster nor the scenario has, or in `feasibleIf` a stat a probe only gets afterwards (`search.k`,
  `capacity.resized.<key>`; the `outage.*` stats are for `outageFeasibleIf`). A stat that is simply
  absent this time, such as `drift.baseline` without WAGED resources or `evacuation.rounds` for the probe
  that removes nothing, keeps the verdict and adds a warning.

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
    until two rounds in a row change nothing. A round that only hands top states over counts as
    progress: a replacement may need room that those handoffs make. Then the batch is removed and one
    more round runs.
  - WAGED can give a replacement to an instance that is down but still within its delay window. The
    replacement cannot come up there, so the evacuation waits out the window once (the virtual clock
    jumps past it) and reports that it had to.
  - Only replicas of FULL_AUTO resources must leave an evacuating instance. SEMI_AUTO and CUSTOMIZED
    replicas stay where the operator put them; they go with the instance, and the probe counts them
    (`evacuation.operatorPlacedReplicas`).
  - An evacuation that still never empties the instances counts against the probe (`evacuationStuck`).
    The replicas left on the batch that did not finish are listed with resource, partition and state.
    Drain blockers are replicas in ERROR and replicas whose partition has a replica in ERROR elsewhere:
    the controller does not move them, so the instance cannot go until that is reset or dropped,
    whatever the capacity. The failure reason says so and names them.
  - `as: delete` removes the instances at once instead: faster, and the same placement answer.
- **Feasible** (default `feasibleIf`): no rebalance failure, the evacuation finishes, and WAGED's
  assignment (its best possible state; other resources as served) puts every replica on an instance, within capacity, with no two
  replicas of a partition in one fault zone: `rebalanceFailures == 0 and evacuationStuck == 0 and
  unplacedReplicas.added == 0 and overCapacityInstances.added == 0 and zoneConflicts.added == 0`.
  `.added` counts only problems the probe that removes nothing did not have, per instance and per
  partition, so one that recovers does not hide another that breaks. The probe is judged on the
  assignment, not the transient layout while replicas move.
- **Hottest instance and in-flight load.** Next to the answer: the instance with the highest utilization
  after the removal, and the highest utilization any instance reaches while replicas move, when it holds
  both what it served before and what WAGED assigns it, the highest over every evacuation batch and the
  whole removal (`inflight.maxUtil.all.<key>`, also a stat for `feasibleIf`). Utilizations are against full
  capacity.
- **Reserve.** `reserve: {KEY: percent}` (search or variant) lowers every instance's capacity of the key
  by that percent before WAGED places anything, so the answer keeps that headroom on every instance: the
  capacity WAGED places against, not a check afterwards.
- **A fixed list.** `removeNodes.nodes: [a, b, c]` removes those instances in that order instead of a
  removal strategy: the search answers how many of them, from the start of the list, can go.
- **Search.** Binary search assumes that if removing k fails, removing more fails too. Its first guess
  is the most instances the remaining capacity allows, over all instances and for each instance group
  tag's resources on that tag's instances, then one more to confirm, so a capacity-bound cluster takes
  about three probes. `linear` checks every step.
- **Removal orders.** When resources keep to instance group tags, each tag group is ordered on its own
  and the next instance comes from the group that stays least utilized without it (most utilized for
  `mz-tightest` and `most-loaded`), so one tight group does not cap the answer while others have room.
  `mz-single` and `mz-flatten` are about whole zones, so they keep to zones and ignore tags, as do
  `random` and `name`.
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
  after the removal (`largest`), or each zone in turn (`every`), with every instance in it: down and
  disabled ones go with their zone too.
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
      the down zone's top states: with `every`, from the zone where it is highest.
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
    the delay window) and removes the ones it has moved replicas off (down longer). Without a saved best
    possible (a helix-rest copy), one controller round computes it.
  - `revive` and `window` leave instances that are evacuating, not yet admitted (`UNKNOWN`) or swapping
    in as they are: neither revived nor removed.

- **Capacity resized with the scale-down.** Some operators recompute instance capacity when instances
  go, so that the same total requirement spreads over fewer instances. `scaleCapacity: {key, factor,
  min}` does that per probe: before taking out k instances, the cluster's default capacity of `key`
  becomes max(`min`, floor(`factor` x total requirement of `key` / instances left)). The instances left
  are the serving ones plus those brought back by `nonServing`, minus k. Instances that set their own
  capacity of the key get the same value. Each probe records the value as `capacity.resized.<key>`, and
  the capacity bound ignores the key. A key the cluster does not have is an error.
- **Maintenance mode.** A cluster in maintenance mode moves no replica, so a search on it is an error
  rather than an answer of 0: search a copy taken out of maintenance mode.

The report's "Scale-down search" section has the answer per variant, why the next removal fails (the
WAGED failure and the hard constraints that blocked it), every probe, and instances and utilization per
zone. `run.json` has the same under `variants[].search`. Searches run in dry-run mode only.

## Reports

Each run folder holds `run.json`, `rounds.jsonl` (one record per variant and round with every stat),
`nodes_<variant>_<round>.csv` (per-instance loads), `report.md` and `report.html` (self-contained, with
inline SVG charts and no external resources), and `summary.json`. `skill/scripts/render_xlsx.py <run
folder>` writes a colour-coded `report.xlsx`.

Reports are written for the team that runs the service, not only for Helix developers. Every report
starts with a summary:

- **The answer** in a few sentences, made from templates per kind of run: events (did any partition lose
  its leader, what moved, the busiest node), a replay, a comparison of variants (the most even leader
  load, the least movement, what changes nothing) or a scale-down (how many nodes can go, from which
  zones, and why one more fails, in plain words).
- **Key numbers:** six tiles, such as partitions without a leader (top state), data moved, leader balance
  and the busiest node, each with start, worst and end.
- **Compared:** one row per variant, with the best (or, for a scale-down, the headline) row highlighted.
- **Good to know:** at most three caveats picked by rules, such as a fidelity flag of the copy, rounds in
  maintenance mode, `MIN_ACTIVE_REPLICAS` not set, a different controller version, a generated cluster
  or a dry run.

Everything else follows under Details (folded in HTML), with plain labels and the stat names as hover
text and in the glossary. The busiest node is marked good or bad only against a limit the user gives
(`report.capacityLimit: 85` in the scenario, or `--capacity-limit 85` on `run` and `report`); without one
it is reported as it is. The first variant of a scale-down is its headline answer. `summary.json` holds
the same summary as data, with the raw stats behind each key number, for tools and the Copilot skill.

Utilization in the summary is a share of full capacity; a scale-down's reserve is shown on its own. The
replicas still on the instances being removed when a scale-down probe fails are counted per instance in
the report and listed in full in `left_on_evacuating_<variant>.csv`.

Capacity-weighted stats cover WAGED resources and use the same WAGED code that resolves weights and
capacities; replica and leader counts cover every resource. Skew is max/mean of utilization (load ÷
capacity) over serving instances (enabled, live, assignable), including empty ones. Health stats count
the states a resource's `ACTIVE_STATES_FOR_MIN_ACTIVE_REPLICA_CHECK` lists (by default every state but
the initial state, ERROR and DROPPED). A partition is under-replicated with fewer of those than its
replicas, or than the instances that could hold it (live or not) when there are fewer, and with none at
all; `ANY_LIVEINSTANCE` wants one per serving instance. The top-state
floor counts the top states on serving instances, and is reported only when they have equal capacity
on the focus key.

The report's setup section lists the copy's notes and, per variant, the rounds in maintenance mode and
the round notes. Its "Cluster at start" is the cluster before any variant's changes (overrides,
weights, a scale-down reserve).

## Data hygiene

Copied clusters contain real host and cluster names. Keep them in the workspace (outside any repository)
and do not commit them. Sources are only read; the local cluster binds to localhost. `run --mode local`
deletes its ZooKeeper data when the run ends; `up` keeps it in `~/.helix-sim/local/<cluster>`.
