# helix-sim: architecture and capabilities

`helix-sim` answers "what would the controller do?" questions about a Helix cluster without touching the
cluster. It copies or generates the cluster on your machine, applies a scenario of changes in rounds, and
runs the **production** controller stages on each round, with each resource's own rebalancer: WAGED,
DelayedAuto, Auto, SemiAuto, Customized or a user-defined class. It then writes a report of what moved
and how even the load is. Some capabilities are WAGED-specific: forced passes, the root-cause and lever
presets, and the scale-down search.

This page explains what the tool can do and how it is built. For commands and file formats, see the
[README](README.md) and the [skill](skill/SKILL.md).

## Contents

- [What it answers](#what-it-answers)
- [How a question flows through the tool](#how-a-question-flows-through-the-tool)
- [Architecture](#architecture)
  - [Packages](#packages)
  - [Cluster folder](#cluster-folder)
  - [Sources](#sources)
  - [Engines](#engines)
  - [Runner, variants and exit criteria](#runner-variants-and-exit-criteria)
  - [Stats](#stats)
  - [Scale-down search](#scale-down-search)
  - [Reports and raw outputs](#reports-and-raw-outputs)
  - [The helix-core seam](#the-helix-core-seam)
  - [Copilot skill](#copilot-skill)
- [Capabilities reference](#capabilities-reference)
- [Fidelity: what to trust](#fidelity-what-to-trust)
- [Performance and sizing](#performance-and-sizing)
- [Safety and data hygiene](#safety-and-data-hygiene)
- [Not built yet](#not-built-yet)

## What it answers

| Question | How |
|---|---|
| Why is top-state (leader) load uneven on this cluster? | `preset:rca`: one WAGED pass per probe, with one setting changed each time (movement anchors off, a heavier TopState weight, other scoring keys, cold starts). The difference from the replay shows what holds the skew. |
| What would a configuration change do, and how much would it move? | `preset:levers`, or your own variants: constraint weights, `TOP_STATE_EVENNESS`, top-state scoring keys and alpha, preferred scoring keys, `LESS_MOVEMENT`, capacities, partition weights. |
| What happens when nodes go down, come back, or restart? | Events (`kill`, `revive`, `restart`, `disable`, `advanceClock`) on the delay window's virtual clock; `preset:rehome`, `preset:restart-all`. |
| Does the cluster settle, and how much does a controller restart churn? | `preset:replay`, `preset:converge`. |
| How many instances can we remove? Can we survive losing a zone? | `preset:scale-down` and `preset:scale-down-worst-case`: a fault-zone-aware search with real evacuation. |
| What would a cluster of a given shape look like? | `setup --from spec`: nodes, zones, resources with any rebalancer, partition-weight distributions and configs, generated from a seed. |
| Does a result hold with the real controller, messages, transitions and throttling? | `--mode local`: a real local cluster with the production controller. Rounds report the settled layout; message and transition counts are not reported yet. `up` keeps such a cluster running for inspection. |

Every run ends with a verdict per variant (PASS, FAIL or ERROR) and a report. That makes the tool usable
by hand, from scripts or CI (exit codes 0, 1, 2), and from the Copilot skill.

## How a question flows through the tool

```mermaid
flowchart LR
    REST[helix-rest] --> SETUP
    PEN[ZooKeeper dump] --> SETUP
    DIR[Local folder] --> SETUP
    SPEC[Spec YAML] --> SETUP
    SETUP[setup] --> CF[(Cluster folder)]
    CF --> INSPECT[inspect]
    CF --> RUN[run]
    SCN[Scenario YAML or preset] --> RUN
    RUN --> DRY[Dry-run engine]
    RUN --> LOCAL[Local-cluster engine]
    RUN --> SEARCH[Scale-down search]
    DRY --> OUT[(run.json, rounds.jsonl, nodes CSVs)]
    LOCAL --> OUT
    SEARCH --> OUT
    OUT --> REP[report: md, html, xlsx]
    SKILL[Copilot skill] -.-> SETUP
    SKILL -.-> RUN
    SKILL -.-> REP
```

1. **`setup`** turns any source into one normalized **cluster folder**.
2. **`inspect`** prints the starting stats with no simulation.
3. **`run`** loads the folder and a scenario, then runs each variant on its own copy with the chosen
   engine until the exit criteria decide.
4. **`report`** renders Markdown, HTML (or xlsx) and `summary.json` from the raw results; it can
   re-render without re-running.

## Architecture

### Packages

All code is in module `helix-sim`, package `org.apache.helix.sim`. It depends only on
`helix-core` (plus snakeyaml and Jackson, already in the build).

| Package | Role | Main classes |
|---|---|---|
| `cli` | Command line: `setup`, `inspect`, `run`, `report`, `up`, `presets` | `SimCli`, `Args` |
| `source` | Turn a source into a cluster definition | `RestSource`, `ZkDumpImporter`, `FolderSource`, `LegacySnapshotConverter`, `SpecSource`, `WeightDistribution` |
| `cluster` | The cluster definition in memory and on disk | `ClusterState`, `ClusterFolder`, `Manifest`, `ClusterNormalizer`, `Layouts` |
| `scenario` | Scenario model, YAML loading, events, selectors, overrides | `Scenario`, `ScenarioLoader`, `EventSpec`, `Events`, `RemovalOrder`, `ClusterConfigOverrides` |
| `engine` | One round of controller behaviour on a cluster | `Engine`, `EngineSettings`, `RoundResult`, `StateOps` |
| `engine.dryrun` | In-process controller stages with the production rebalancer | `DryRunEngine`, `SimWagedRebalancer`, `SwappableAlgorithm`, `InMemoryBaseDataAccessor` |
| `engine.local` | A real local cluster | `LocalCluster`, `LocalClusterEngine`, `ControllerMain`, `SimulatedStateModelFactory` |
| `run` | Rounds, variants, exit criteria, verdicts, the scale-down search | `Runner`, `ExitCriteria`, `Condition`, `Verdict`, `RunOutput`, `ScaleDownSearch` |
| `stats` | Per-round stats, computed with WAGED's own model | `StatsCollector`, `NodeStats`, `Floor` |
| `report` | One report model, two renderers; a summary in plain words on top | `ReportBuilder`, `SummaryBuilder`, `Plain`, `ReportContent`, `MarkdownReport`, `HtmlReport`, `RunData` |

Two rules shape the whole design:

- **Never re-implement WAGED.** Placement, the delay window, change detection, weight and capacity
  resolution all come from production helix-core code. The tool only builds inputs, applies events and
  measures outputs.
- **One normalized cluster folder.** Every source writes it, and every engine reads it. Adding a source
  or an engine does not touch the other side.

### Cluster folder

A cluster folder mirrors the cluster's ZooKeeper tree: one ZNRecord JSON file per znode, at its path
relative to the cluster root. Loading it into a local ZooKeeper is a direct copy.

| Path | Content |
|---|---|
| `manifest.json` | Format version, cluster name, source, capture time, controller `HELIX_VERSION`, fidelity flags, content hash |
| `CONFIGS/CLUSTER/`, `CONFIGS/PARTICIPANT/`, `CONFIGS/RESOURCE/` | Cluster, instance and resource configs (capacities, partition weights) |
| `IDEALSTATES/`, `STATEMODELDEFS/`, `LIVEINSTANCES/`, `EXTERNALVIEW/` | As in ZooKeeper |
| `INSTANCES/<instance>/HISTORY.json` | Participant history: offline times for the delay window |
| `INSTANCES/<instance>/CURRENTSTATES/<resource>.json` | Current states, without the session level |
| `ASSIGNMENT_METADATA/BASELINE.json`, `BEST_POSSIBLE.json` | WAGED's stored assignments, decoded to resource, partition, instance, state |

**Fidelity flags** in the manifest record what a source could not provide: no WAGED assignments,
current states derived from external views, or no participant history. Reports repeat them, so a reader
knows how far to trust a replay.

`ClusterState` is the in-memory form. It holds the znodes keyed by relative path plus the two
assignments, and it is what events change between rounds.

### Sources

| Source | Command | Gives | Missing |
|---|---|---|---|
| helix-rest | `setup --from rest --url BASE --cluster NAME` | Configs, ideal states, external views, live instances, history, the controller's `HELIX_VERSION`, the maintenance signal; current states with `--current-states`. Through helix-rest's ZooKeeper endpoint: pending message counts, and a check that flags a copy taken while the cluster config, instance configs, ideal states, resource configs or external views changed, or live instances joined, left or restarted | WAGED baseline and best possible (helix-rest serves them under `/clusters/{c}/wagedAssignment`, but the source does not read them yet): the first round starts from the served layout, as the controller does when they are absent. One point in time: a copy is many requests. Pending messages themselves (counted and flagged) |
| ZooKeeper dump | `setup --from zk-dump --dump DIR`: the cluster's znodes at one point in time, from any tool that reads ZooKeeper or its snapshots (format in the [README](README.md#zookeeper-dump-format)) | Configs, ideal states, external views, live instances, the controller's `HELIX_VERSION`, the maintenance signal and the WAGED assignments (the importer follows `LAST_SUCCESSFUL_WRITE` to the buckets); participant history, the live sessions' current states and pending message counts when the dump has `INSTANCES`. Bucketized and gzip-compressed records are merged and decoded | Whatever the dump leaves out, flagged in the manifest (for example the maintenance signal or pending messages when `dump.json` does not say the dump covers them). Pending messages themselves |
| Folder | `setup --from folder --path PATH` | A cluster folder, a ZooKeeper dump folder, or a legacy single-file snapshot | Whatever the folder lacks |
| Spec | `setup --from spec --spec FILE` | A generated cluster: node groups and zones; resources with a `rebalancer` (`waged`, `delayed-auto`, `auto`, `semi-auto`, `customized`, `user-defined`) and optional `strategy` (`auto`, `crush`, `crush-ed`, `multi-round-crush` or a class); weight distributions for WAGED resources (`constant`, `uniform`, `normal`, `lognormal`, a list, outliers); configs; liveness. Capacity settings are needed only for WAGED resources | Nothing; initial placement is `cold-start` (one controller round), `random` or `none` |

Every source accepts `--set key=value` config overrides. All sources only read.

### Engines

Both engines implement `Engine`: apply the events due, call `runRound`, get a `RoundResult` (layout,
WAGED pass counts, failures, blocking hard constraints, timings). Both feed every resource to the
controller, except task framework resources, which the controller's task pipeline handles.

#### Dry-run engine (default)

The dry run mirrors what the controller's pipeline does, in process. `BestPossibleStateCalcStage` picks
each resource's rebalancer exactly as the controller does; WAGED resources get the simulator's WAGED
instance:

```mermaid
sequenceDiagram
    participant S as ClusterState
    participant M as In-memory ZK tree
    participant P as ResourceControllerDataProvider
    participant G as Stages (production)
    participant W as SimWagedRebalancer (production WAGED)
    S->>M: sync changed znodes (new versions only for changes)
    M->>P: refresh, as the controller's cache does
    P->>G: ResourceComputation, CurrentStateComputation, BestPossibleStateCalc
    G->>W: computeNewIdealStates
    W-->>G: global, partial or emergency pass as WAGED decides
    G-->>S: best possible becomes the served layout (instant transitions)
    W-->>S: baseline and best possible kept for the next round
```

- `InMemoryBaseDataAccessor` is a ZooKeeper-like tree in memory, with versions and times, so the
  controller's change detection and caches behave as they do against ZooKeeper.
- `SimWagedRebalancer` is the production `WagedRebalancer`, built through its protected constructor with
  an in-memory assignment store and an explicit algorithm. It runs global passes synchronously and
  records every rebalance failure.
- `SwappableAlgorithm` holds the constraint-based algorithm built with the scenario's weights. A
  preference or weight change rebuilds it, as the controller does. It also counts which hard
  constraints blocked placements and which resources instance tag isolation skipped, for failure reports.
- **Virtual clock.** The engine starts at the capture time, and time stands still until `advanceClock`.
  The controller compares recorded times with the wall clock, so the engine moves the recorded offline
  times, enable times, maintenance expiries and the last on-demand rebalance time forward by the wall
  time that passes, and back by each `advanceClock`.
- **Maintenance.** The controller enters maintenance mode by itself as in production: too many instances
  unable to take replicas, or an instance over `MAX_PARTITIONS_PER_INSTANCE` (checked on the round's
  layout, which stands for the intermediate state since nothing is throttled; while an instance would be
  over the limit, the round serves what it started with, as the controller sends no message). Leaving it mirrors
  `MaintenanceRecoveryStage` (which needs a connected manager): once few enough instances are unable to
  take replicas and `NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT` is set, or once no instance is over the limit.
- **Forced passes.** `settings.pass: partial | global | cold` runs one WAGED pass directly on the
  cluster model, which is how the `rca` probes work. Like the controller, it keeps the previous
  assignment of resources tag isolation skips, and serves the result through `WagedRebalancer`'s state
  mapping (preference lists by state priority, then `DelayedAutoRebalancer`). Other resources keep their
  replicas.
- **A round runs the stages up to best possible**, and the best possible is served at once: no
  intermediate states, throttling or messages, so rounds are not production time. Rebalancers that hand
  over in steps (add a replica, move the top state, then drop the old replica) take several rounds to
  settle, and the per-round `moves.*` count each step.
  The local cluster runs pipelines until quiet, so its round reports the net change. Both reach the same
  layout (checked on DelayedAuto, SemiAuto and Customized resources).
- **Resources the controller cannot compute** (for example a user-defined class that isn't on the
  classpath) keep their replicas, as in production; the round notes them and records a rebalance failure.
- **Repeatable.** No randomness or wall-clock input reaches placement, so the same cluster folder and
  scenario give byte-identical results. A fresh copy of a live cluster can differ, for example near the
  end of a delay window.

#### Local-cluster engine

- `LocalCluster` starts an embedded ZooKeeper on 127.0.0.1, writes the cluster folder into it (WAGED
  assignments through the bucket accessor; the served layout when the copy has none, since participants
  start with no current states), starts the production controller in a child JVM (`ControllerMain`), and
  starts in-process participants whose state model completes every transition after a configurable
  latency. They register it for every state model and factory name the resources use, including
  resources added during the run. Round 1 notes when the start differs from the copy, and counts a
  rebalance that failed during the start (the controller does not retry it by itself) unless round 1
  changes the cluster and the controller's pass then succeeds.
- Constraint weights reach the controller the production way: a generated
  `soft-constraint-weight.properties` at the front of its classpath. A weight change restarts it.
- Each round writes the changed configuration, starts or stops participants to match liveness, then
  waits until the cluster is quiet: no pending messages, no WAGED baseline or partial pass running (the
  controller logs when each starts and ends), and current states and assignments unchanged for the settle
  window (or `roundTimeout`). Rebalance failures are the controller's ERROR records (a WARN with a
  rebalance exception is a retry it recovered from) and the instance tag isolation warnings.
- Time-based settings (delay window, rebalance timer) are divided by `timeCompression` (default 3600,
  so one hour takes one second). `advanceClock` waits the compressed time.
- `up` starts the same cluster and keeps it running, for helix-rest or helix-front.

| | Dry run | Local cluster |
|---|---|---|
| Fidelity | Placement by every rebalancer, plus WAGED orchestration: change detection, global, partial and emergency passes, delay window, state mapping, maintenance entry and automatic exit | Also messages, throttling, intermediate states, P2P relay, transition timing |
| Transitions | Instant | Simulated participants, configurable latency |
| Time | Virtual clock | Compressed wall clock |
| Repeatable | Byte-identical for the same copy and scenario | Best effort |
| Size | Hundreds of nodes, 100k+ replicas | About 100 instances |

### Runner, variants and exit criteria

```mermaid
sequenceDiagram
    participant R as Runner
    participant E as Engine
    participant C as StatsCollector
    participant X as ExitCriteria
    R->>E: start(copy of cluster, variant settings and overrides)
    loop each round
        R->>E: apply events due this round
        R->>E: runRound()
        E-->>R: RoundResult
        R->>C: stats for the new layout
        R->>X: evaluate(stats, round, elapsed, simTime)
        X-->>R: continue, PASS or FAIL(reason)
    end
    R->>R: write run.json and rounds.jsonl
```

- **Variants** run the same scenario under different settings: constraint weights, cluster config
  overrides, pass type, first round. Each gets its own copy and its own engine, so `-j N` runs them in
  parallel threads with no shared state.
- **Events** fire at a round (`at`) or on a schedule (`every`, `from`, `times`) and pick nodes with
  selectors (by name, hottest, random with a seed, zone, removal order, previously killed or disabled).
- **Exit criteria** decide the verdict:
  - `until` (with `stableFor`, `minRounds`): PASS when the condition holds long enough, counted from
    `minRounds` (default: the last event's round) on.
  - `stableFor` alone: PASS when nothing moved for that many rounds.
  - Neither: exactly `maxRounds` rounds. A scenario that cannot pass within `maxRounds` is rejected up
    front.
  - FAIL on `failIf`, a rebalance failure (WAGED's, a resource the controller could not compute, or one
    instance tag isolation skipped; unless turned off), a round that did not settle, `maxRounds`,
    `timeout` (wall clock) or `maxSimTime` (virtual time). ERROR means the tool or its input failed.
  - Conditions are checked against the stat names (`StatNames`) before anything runs: an unknown name
    is an error; a known stat the cluster does not report only adds a warning.
- **Conditions** are parsed by a small grammar (`and`, `or`, `not`, parentheses, comparisons on stat
  names), not evaluated as code.

### Stats

`StatsCollector` measures every layout over the **serving** instances (enabled, live, assignable),
including empty ones. The top state comes from each resource's state model definition.
Health counts the states `ACTIVE_STATES_FOR_MIN_ACTIVE_REPLICA_CHECK` lists, skips disabled resources,
and counts a partition with no instance left to serve it as under-replicated.

- **Counts, movement and health** cover every simulated resource.
- **Capacity-weighted loads** cover WAGED resources, the ones WAGED's capacity model accounts for.
  Weights resolve per partition, then the resource default, then the cluster default, and only
  `INSTANCE_CAPACITY_KEYS` count, as in the rebalancer. A cluster without capacity keys gets counts
  only, and selectors such as `hottest-top` rank by replica and leader counts.

The main families (per capacity key `K`):

- **Evenness:** `skew.top.K`, `skew.all.K` (max/mean utilization), `maxUtil.*`, `util.*`, `cv.top.K`,
  `skew.topCount`, `skew.replicaCount`.
- **Bounds:** `floor.top.<focus>`, a pigeonhole lower bound on top-state skew: no layout of the same
  replicas on the same instances can be more even. It counts the top states on serving instances, and
  is reported when they have equal capacity on the focus key.
- **Movement:** `moves.replicas`, `moves.topState`, `moves.kept`, `moves.roleSwap`, `moves.toNonHolder`,
  `moves.cumulative`, `drift.baseline`.
- **Yardstick:** `exposure.K`, `yardstick.targetKey`, `yardstick.misrated`: which key sets WAGED's
  top-state target (its top-state scoring keys, else its preferred scoring keys), and how many nodes it
  rates wrongly.
- **Health:** `missingTopState`, `underReplicated`, `violations.capacity`, `rebalanceFailures`,
  `maintenance`.
- **Passes and time:** `passes.global`, `passes.partial`, `round`, `simTime.hours`.

Every stat can be used in `until` and `failIf`. The full list is in the [skill](skill/SKILL.md).

### Scale-down search

A scenario with a `search` block replaces rounds with **probes** and answers "how many instances can
be removed before WAGED can no longer place every replica?" (dry run only).

- **Probe k** starts a fresh engine on the cluster as it is and takes out the first k serving instances
  of a removal order, the way a real scale-down does. It sets them to EVACUATE, in batches that keep
  `MAX_OFFLINE_INSTANCES_ALLOWED`, and runs controller rounds until they are empty. The old replicas
  serve until their replacements are up, as the controller's n + 1 logic does.
- **Feasible** when the evacuation finishes and WAGED's assignment (its best possible state) has no
  rebalance failure, no unplaced replica, no instance over capacity and no two replicas of a partition
  in one fault zone. The check counts only problems added by the removal, per instance and per
  partition, so one that recovers does not hide another that breaks.
- **Drain blockers:** when an evacuation stops, the replicas left on the batch that did not finish are
  listed with resource, partition and state. Replicas in ERROR, and replicas whose partition has one in
  ERROR elsewhere, are drain blockers: the controller does not move them, so the failure says the
  instance cannot go until they are fixed, whatever the capacity. Only FULL_AUTO replicas must leave; the
  operator's SEMI_AUTO and CUSTOMIZED replicas are counted, not waited for.
- **Load next to the answer:** the hottest instance after the removal, and the in-flight peak, the
  highest utilization of an instance holding both its old and its new replicas while they move, over
  every evacuation batch.
- **Reserve:** `reserve: {KEY: percent}` lowers every instance's capacity before WAGED places anything,
  so the answer keeps that headroom.
- **A fixed list:** `removeNodes.nodes` removes given instances in a given order instead of a strategy.
- **Search:** binary by default, starting from a capacity bound (all instances, and each instance group
  tag's instances), then bisecting. `linear` checks every step.
- **Removal orders:** `mz-balanced` (zones stay even), `mz-tightest` (adversarial),
  `mz-flatten` (largest zones first), `mz-single`, `least-loaded`, `most-loaded`, `random`, `name`.
  `preset:scale-down-worst-case` runs several orders, because a real scale-down usually cannot choose.
- **Zones going down:** `tolerateZoneOutage` (the zone returns within the delay window, judged on
  `MIN_ACTIVE_REPLICAS` serving) and `tolerateZoneLoss` (the zone is gone, WAGED re-places everything).
- **Down and disabled instances:** keep them, remove them, revive them, or follow WAGED's delay window
  (`nonServing: keep | remove | revive | window`). Evacuating, `UNKNOWN` and swapping-in instances are
  never revived.
- **Resized capacity:** `scaleCapacity` recomputes an instance capacity from the instances left (the
  cluster default and instances' own), for operators that resize capacity as the cluster shrinks.
- **Failure detail:** the innermost WAGED failure and the hard constraints that blocked the failing
  replica (for example `FAULT_ZONE`, `NODE_CAPACITY`).

### Reports and raw outputs

A run folder holds:

| File | Content |
|---|---|
| `run.json` | Scenario, variants, settings, verdicts, start and end stats, search results, tool and source Helix versions, cluster and scenario hashes, seed |
| `rounds.jsonl` | One record per variant and round (or probe): events, passes, failures, every stat |
| `nodes_<variant>_<round>.csv` | Per-instance load and utilization at the start and the end |
| `report.md`, `report.html` | A summary (answer, six key numbers, variants compared, caveats), then details: event by event, timeline, per-round tables, scale-down probes, final state, variant comparison, cluster at the start, setup and fidelity notes, reproducibility, glossary |
| `summary.json` | The report's summary as data, with the raw stats behind each key number |
| `left_on_evacuating_<variant>.csv` | Scale-down only: every replica still on the instances being removed when the first failing removal stopped |

`ReportBuilder` builds one `ReportContent` model, and both renderers read it, so Markdown and HTML always
show the same numbers. `SummaryBuilder` fills the summary from templates per kind of run (events, replay,
comparison, scale-down), so every sentence comes from the raw numbers; `Plain` holds the plain labels of
the stats and turns WAGED failures into the reason in plain words. The HTML is one self-contained file: inline SVG charts, no scripts, nothing
loaded from the network. `report RUN_DIR` re-renders from the raw files (`RunData`), and
`skill/scripts/render_xlsx.py` writes a colour-coded `report.xlsx`.

### The helix-core seam

The only helix-core change is an additive overload:

```java
ConstraintBasedAlgorithmFactory.getInstance(preferences, constraintWeightOverrides)
```

Production weights live in a static map, overridden once per JVM from
`soft-constraint-weight.properties`. The overload builds an algorithm with given base weights without
touching that map, so variants with different weights run side by side in one JVM. Preference
multipliers still apply on top, including `TOP_STATE_EVENNESS` (the TopState weight is base × `EVENNESS`
× `TOP_STATE_EVENNESS`). The existing method delegates with no overrides, so controller behaviour is
unchanged.

### Copilot skill

`skill/SKILL.md` (installed with `skill/install.sh` to `~/.copilot/skills/helix-sim`) turns a request
in plain words into a setup, a scenario file and a run, then explains the verdict. Its launcher
`skill/scripts/helix-sim` finds the repository, builds the package on first use and when the sources
changed, and runs it. The skill is read-only toward real clusters, keeps data in the workspace, never
drives a user's interactive login, and publishes reports only when asked.

## Capabilities reference

**Events** (in `events:`, at a round or on a schedule):

| Group | Events |
|---|---|
| Liveness | `kill`, `revive`, `restart`, `disable`, `enable`, `setOperation` (EVACUATE, SWAP_IN, UNKNOWN, ENABLE; from `ADMIN` by default, or another `source`), `maintenance: on/off` |
| Topology | `addNode` (count, zone(s), capacity, like another node; a domain value for every `TOPOLOGY` key), `removeNode`, `capacity` (set or factor) |
| Resources | `addResource`, `removeResource`, `partitions`, `replicas`, `weights` (per resource or partition, set or factor) |
| Settings | `clusterConfig` (any field, see below), `constraintWeights` (restarts the controller, as in production) |
| Controller and time | `advanceClock: 16h`, `restartController`, `onDemandRebalance` |
| Randomized | `random {kind, count}`, seeded |

**Selectors:** names or a list, `all`, `hottest-top:N`, `hottest-all:N`, `random:N`, `zone:<z>`,
`re:<regex>`, `previously-disabled`, `previously-killed`, the removal orders (`mz-balanced:N`, ...), or a
map `{pick, count, key, zone, names, pattern}`: `zone` and `pattern` narrow the instances, then `pick`
(default `all`) chooses among them; `names` takes no other field.

**Cluster config overrides** (scenario `clusterConfig`, a variant's `clusterConfig`, or the
`clusterConfig` event): `rebalancePreference` (`EVENNESS`, `LESS_MOVEMENT`, `TOP_STATE_EVENNESS`, ...),
`preferredScoringKeys`, `topStateScoringKeys`, `topStateScoringAlpha`, `delayRebalanceEnabled`,
`delayRebalanceTime`, `instanceCapacityKeys`, `defaultInstanceCapacity`, `defaultPartitionWeight`,
`maxOfflineInstancesAllowed`, `topologyAwareEnabled`, `topology`, `faultZoneType`, and raw
`simpleFields`, `listFields`, `mapFields`. `${focusKey}` in a value becomes the run's focus key.

**Engine settings:** `pass` (`auto`, `partial`, `global`, `cold`), `activeNodes` (`delay-aware`,
`enabled-live`), `firstRound` (`steady`; `restart` to model a deploy or leader change),
`constraintWeights` (short names such as `TopState`, `MaxCapacityUsage`, `PartitionMovement`), and for
local mode `timeCompression`, `roundTimeout`, `settleQuiet`, `transitionLatency`.

**Presets:**

| Preset | What it does |
|---|---|
| `replay` | The normal pipeline on the cluster as copied until nothing moves: would the controller move anything? |
| `rca` (WAGED) | Root-cause probes for top-state skew (one forced partial pass per probe) |
| `levers` (WAGED) | Configuration changes from a controller restart until stable: TopState weight, `TOP_STATE_EVENNESS` with and without top-state scoring keys and alpha, `LESS_MOVEMENT`, preferred scoring keys |
| `rehome` | Take the three hottest instances down, wait out the delay window, bring them back |
| `converge` | Controller restart churn: does the cluster settle? |
| `restart-all` | A rolling restart, one instance per round |
| `scale-down` (WAGED) | How many instances can go, with zone outage and zone loss checks |
| `scale-down-worst-case` (WAGED) | The same when the instances that go cannot be chosen |

Presets marked WAGED say `requires: waged`; on a cluster without WAGED resources they stop with that
reason instead of running.

## Fidelity: what to trust

**Checked so far:**

- **RCA parity:** the `rca` preset reproduced the probe values of an earlier hand-built investigation
  exactly on two captured production snapshots (180 and 245 nodes).
- **Sources:** an import of a ZooKeeper backup snapshot gave the same stats as an independent snapshot
  of the same capture, and the same cluster folder, znode for znode, as the earlier snapshot importer on
  18 production snapshots.
- **Engines:** the local cluster and the dry run (started with a controller restart) gave the same best
  possible placement. On DelayedAuto (CRUSH-ED), SemiAuto and Customized resources they reach the same
  layouts through a kill, the delay window running out and a revive.
- **All rebalancers:** running every resource through the controller left all capacity-weighted stats
  and verdicts of the `rca`, `replay` and `levers` presets unchanged on two captured clusters.
- **Scale-down:** answers matched hand-computed limits on generated clusters, and the capacity bound on a
  230-instance production snapshot.
- **Production replays** built on the dry-run engine matched the production target exactly on a
  cluster whose global rebalance runs synchronously.

**Known gaps** (the report states the ones that apply):

- **Asynchronous global rebalance.** The dry run computes the new baseline before any partial pass, as
  with `GLOBAL_REBALANCE_ASYNC_MODE=false`. With the default (asynchronous), the controller runs partial
  passes with the new settings while the baseline is computed. Its target and the amount moved can then
  differ from the dry run; differences of -5% to +30% in replicas moved have been seen. Balance agreed.
- **Task framework resources** are not simulated; they stay in the folder untouched.
- **Persisted assignments.** The dry run does not write the best possible back into ideal states
  (`PERSIST_BEST_POSSIBLE_ASSIGNMENT`). That changes no placement: the FULL_AUTO rebalancers recompute
  preference lists from current states every pipeline, and SemiAuto reads only the operator's lists.
- **Maintenance mode.** Entering it and the automatic exit for offline instances are modelled; a copy
  taken in maintenance mode stays in it until then or a `maintenance: off` event. The exit after too many
  partitions per instance is not.
- **Pending messages** at capture are not simulated: a copy starts with no transition in flight. The
  manifest says how many were pending.
- **helix-rest copies are not one point in time.** The copy reads the version of each config, ideal state
  and external view before reading it, checks again at the end, and flags the copy when the cluster
  changed meanwhile, or live instances joined, left or restarted. A dump of a ZooKeeper snapshot is one
  point in time.
- **"Stable" is not a fixed point.** Rounds stop when incremental passes change nothing. A later global
  pass (controller restart, config change) can still move leftovers. Use `preset:converge` or a
  `restartController` event to check.
- **helix-rest copies** have no WAGED assignments; replays start from the served layout. Use a ZooKeeper
  dump when the stored baseline matters.
- **Version skew.** The tool runs the WAGED code it was built with. The report shows the source
  controller's `HELIX_VERSION` next to the tool's and warns when they differ: build the tool at the
  controller's version when the difference matters.
- **Local mode** compresses time, which changes timer and throttle behaviour, and transitions do no real
  work. Its participants start empty: WAGED starts from the copied assignment, other rebalancers place
  again (round 1 notes any difference).

## Performance and sizing

- Dry-run rounds take milliseconds on small clusters, about 5 s for a full pipeline round on a 245-node,
  19k-partition cluster, and about 20 s on a cluster with about 115k replicas.
- 12 `rca` probes on the 245-node cluster take about 40 s with `-j 4`. A four-variant scale-down search
  on a 230-instance cluster takes about 75 s.
- Large clusters need heap: `JAVA_OPTS=-Xmx8g`. Each parallel variant holds its own copy, so `-j` costs
  memory; keep it at 2 to 4 for the largest clusters.
- Local mode starts one participant per instance, which is practical up to about 100 instances.

## Safety and data hygiene

- Sources are only read. Nothing writes to a real cluster.
- The local cluster binds to 127.0.0.1. `run --mode local` deletes its ZooKeeper data when the run
  ends; `up` keeps it in `~/.helix-sim/local/<cluster>`.
- Captured data contains real host and cluster names. It stays in the workspace (`~/.helix-sim`, or
  `HELIX_SIM_HOME`), outside any repository, and must not be committed.
- ZooKeeper dumps of production clusters are made with the user's own access and tools; the tool only
  imports them.

## Not built yet

- A single-process participant simulator, to run local mode above about 100 instances.
- `trace` (per-candidate constraint scores for one placement), `--anonymize`, `--scale`, and
  `up --rest` (`up` prints the command to start helix-rest instead).
- Asynchronous WAGED passes in the dry run. Production always runs partial passes asynchronously, and
  global ones too unless `GLOBAL_REBALANCE_ASYNC_MODE` is false; the dry run runs both synchronously.
- The remaining controller stages in the dry run (intermediate states, throttling, messages), so rounds
  could map to production time.
- Deriving a scenario's events from the ZooKeeper history between two snapshots, and comparing a run's
  end with the later snapshot.
- Reading WAGED assignments through helix-rest, which now exposes them, so REST copies match dumps.
- Scenario events for config rewrites in a chain and for host swaps (delete plus re-add with the same
  logical ID), and a "restart until nothing moves" step before measuring a change.
