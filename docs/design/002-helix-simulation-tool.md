# Helix simulation tool (`helix-sim`): local cluster setup, scenarios, exit criteria and reports

| Field       | Value |
|-------------|-------|
| **Authors** | sacchoud, Copilot |
| **Status**  | In Review (built and validated; under review as a stack of PRs, see Implementation Plan) |
| **Created** | 2026-10-08 |
| **Updated** | 2026-12-08 |
| **Modules** | helix-sim (new), helix-core (one additive seam) |
| **JIRA**    | Not assigned |

---

## Table of Contents

- [Summary](#summary)
- [Problem Statement](#problem-statement)
- [Goals / Non-Goals](#goals--non-goals)
- [Background](#background)
- [Design](#design)
- [Implementation status](#implementation-status)
- [API Changes](#api-changes)
- [Data / State Changes](#data--state-changes)
- [Implementation Plan](#implementation-plan)
- [Testing Strategy](#testing-strategy)
- [Rollout Plan](#rollout-plan)
- [Risks and Mitigations](#risks-and-mitigations)
- [Open Questions](#open-questions)

---

## Summary

`helix-sim` is a command-line tool with a thin Copilot skill on top. It does four things.

1. **Sets up a cluster locally** from one of four sources:
   - helix-rest;
   - a Pensieve point-in-time dump;
   - a local folder of already-copied data;
   - a direct spec (nodes, resources, partitions and other configs).
2. **Runs a scenario of changes in rounds**, in one of two modes:
   - **dry run**: runs the controller's pipeline stages in process, with each resource's own rebalancer (WAGED, DelayedAuto, Auto, SemiAuto, Customized or user-defined);
   - **local cluster**: a real local Helix cluster with embedded ZooKeeper, the real controller and simulated participants.
3. **Stops on exit criteria**: a number of rounds, a condition, a wall-clock timeout, or a mix.
4. **Writes an analysis report** (Markdown, HTML or xlsx) with predefined stats for every round and the final verdict.

It turns the one-off tooling built for a WAGED top-state skew investigation on production clusters into something any Helix engineer can run, for every rebalancer the controller runs. A few analyses are WAGED-specific: root-cause probes for leader skew, WAGED constraint-weight levers, and the scale-down capacity search.

## Problem Statement

Answering one WAGED placement question took weeks of one-off work. Examples of such questions: why is top-state load skewed on this cluster, and what would a weight or config change do?

```
T0: Pull ZK state from backup pods by hand (Pensieve shell scripts per batch of clusters)
T1: Decode with Python into a single JSON per cluster (no ExternalView, no participant history)
T2: Run a TestNG harness driven by -D flags; weights changed by reflection on a static map
T3: Regex-parse stdout lines (LEVER / ATTR / COLDLIVE) with about 80 Python scripts
T4: Build sheets and docs by hand; repeat T2-T4 for every new question
```

Concrete problems with that workflow:

- **Duplicated weight and capacity resolution in Python.** This is the source of "default vs per-partition weight" mistakes.
- **No parallel runs.** Weights live in the static `ConstraintBasedAlgorithmFactory.MODEL` map and are changed by reflection, so runs cannot be parallel in one JVM.
- **No delay window.**
  - The replay treated every enabled node as active.
  - As a result it overstated leader skew by 0.06 to 0.13 on 3 of the 22 captured clusters.
- **No orchestration fidelity** (messages, throttling, transitions, missing top state). Questions such as "what happens during a rolling restart" cannot be answered.
- **No standard stats or report.** Every question needs new scripts, and the results are hard to compare.

## Goals / Non-Goals

### Goals

- **Every rebalancer the controller runs**: WAGED, DelayedAuto, Auto, SemiAuto, Customized and user-defined, through the production stages, never re-implemented.
- **Local cluster setup** from helix-rest, Pensieve, a local folder, or a direct spec. All four produce one normalized cluster folder.
- **Two run modes from the same inputs.**
  - Dry run: deterministic, with a target of under 1 minute per round at the largest captured size (356 nodes, 38,556 partitions).
  - Local cluster: a real controller and ZooKeeper, with simulated participants.
- **Scenario file** with:
  - initial overrides;
  - events at rounds, with virtual time moved by `advanceClock` events;
  - variants that run the same scenario under different settings.
- **Exit criteria**: `maxRounds`, `until` (with `stableFor` and `minRounds`), `failIf`, wall-clock `timeout`, and `maxSimTime`. Each run gets a PASS, FAIL or ERROR verdict and a matching exit code.
- **Report** in Markdown (default), self-contained HTML, or xlsx, with predefined stats per round and the final result. The raw data is kept so a report can be re-rendered without re-running.
- **Fidelity checks:**
  - Dry run reproduces the published RCA results: the replay lands within 0.03 of the served layout on 19 of 22 clusters, probe values match within 0.001, and the categories are the same.
  - Both modes produce the same best-possible placement for placement-only scenarios.
- **Read-only toward source clusters.** All data stays on the local machine.

### Non-Goals

- Not a load generator. Participants do not run real storage or real state transitions.
- No writes to any real cluster, and no automatic tuning or recommendations: v1 reports facts.
- No Helix task-framework resources.
- The skill is not published to a public skills catalog in v1.

## Background

**Existing pieces this design builds on (all verified in source):**

- `HelixUtil.getTargetAssignmentForWagedFullAuto` (`helix-core/src/main/java/org/apache/helix/util/HelixUtil.java`) is the canonical what-if.
  - It builds a `ResourceControllerDataProvider` from a `ZKHelixDataAccessor`.
  - It uses a `ReadOnlyWagedRebalancer` and runs `ResourceComputationStage`, `CurrentStateComputationStage` and `BestPossibleStateCalcStage` through `RebalanceUtil.runStage`.
  - It needs ZooKeeper and computes a single answer: no rounds, events or stats.
- `WagedRebalancer` has a protected constructor that takes an `AssignmentMetadataStore` and a `RebalanceAlgorithm`. `AssignmentMetadataStore` has a protected constructor that takes a `BucketDataAccessor`. Together they allow an in-memory metadata store; `MockAssignmentMetadataStore` in the tests is a precedent.
- `AssignmentManager` fills any resource missing from the stored baseline or best possible with the current state. This is the controller's own fallback when assignment metadata is absent.
- Delay window inputs (`DelayedRebalanceUtil.getInactiveTime`):
  - the ParticipantHistory offline time;
  - `InstanceConfig.getInstanceEnabledTime()`;
  - `ClusterConfig.getLastOnDemandRebalanceTimestamp()`;
  - all compared with `System.currentTimeMillis()`.
- Soft-constraint weights come from the static `MODEL` map, overridden once per JVM by `soft-constraint-weight.properties` on the classpath. `ConstraintBasedAlgorithm`'s constructor, `SoftConstraint` and `UsageSoftConstraint` are package-private.
- Local cluster building blocks in main code:
  - `ZkServer` (zookeeper-api);
  - `HelixControllerMain.startHelixController`;
  - `BestPossibleExternalViewVerifier` and `StrictMatchExternalViewVerifier` (`helix-core/.../tools/ClusterVerifiers/`).
- `commons-cli` (a helix-core dependency) and `snakeyaml` (managed in the root `pom.xml`, used by helix-rest) are already in the build, so the CLI and the YAML files need no new libraries.
- **helix-rest read endpoints** cover nearly everything:
  - cluster configs, state model definitions, and the controller (the leader's simple fields include `HELIX_VERSION`);
  - instances with `online`/`disabled` lists;
  - per-instance configs, history and current states;
  - resources with ideal states, external views and configs.
  - Decoded WAGED assignments are readable through `/clusters/{cluster}/wagedAssignment/baseline` and `/bestPossible` (added to dev in #222). The REST source does not use them yet (see Not built yet).
- The investigation prototype (untracked test code) has the core logic this tool productizes: `WagedLocalSimulationSupport`, `TestWagedSnapshotLeverSweep`, `WagedFixVariants` and `WagedDecisionTrace`.

**Related analysis** (kept outside this change): a WAGED top-state assignment explainer, an evenness
analysis, and a proposal for a weighted top-state bound.

**Lessons from the investigation that shape this design:**

1. Place replicas only through production code; never re-implement scoring. This fidelity is why the replay matched the served layout.
2. Each pass has its own anchors and node set:
   - global: anchored to the previous baseline, over all assignable nodes;
   - partial: anchored to the served layout plus BaselineInfluence, over the active nodes;
   - emergency;
   - cold start.
3. The delay window needs offline times, disable timestamps and a clock.
4. Resolve weights the way WAGED does: per partition, then the resource `DEFAULT`, then the cluster default. Only `INSTANCE_CAPACITY_KEYS` count.
5. Measure every capacity key, for top-state replicas and for all replicas, over the serving node set including empty nodes. A highest-key composite hides imbalance.
6. One-setting-at-a-time probes on the captured state attribute causes. In this tool they become variants.

## Design

### Overview

```mermaid
flowchart LR
    REST[helix-rest] --> SETUP
    PEN[Pensieve dump] --> SETUP
    DIR[Local folder] --> SETUP
    SPEC[Spec YAML] --> SETUP
    SETUP[helix-sim setup] --> CF[(Cluster folder)]
    CF --> RUN[helix-sim run]
    SCN[Scenario YAML] --> RUN
    RUN --> DRY[Dry-run engine<br/>in-process controller stages]
    RUN --> LOCAL[Local cluster engine<br/>embedded ZK, real controller,<br/>simulated participants]
    DRY --> OUT[(run.json, rounds.jsonl,<br/>nodes CSV)]
    LOCAL --> OUT
    OUT --> REP[helix-sim report<br/>md, html, xlsx]
    SKILL[Copilot skill] -.-> SETUP
    SKILL -.-> RUN
    SKILL -.-> REP
```

### CLI

| Command | Purpose |
|---|---|
| `setup --from rest\|pensieve\|folder\|spec ... -o <cluster-dir>` | Create a local cluster folder |
| `inspect <cluster-dir>` | Static stats card, no simulation |
| `run <cluster-dir> --scenario <file> --mode dry-run\|local [-j N] [-o <run-dir>]` | Run rounds until the exit criteria are met. Exit code 0 PASS, 1 FAIL, 2 ERROR. |
| `report <run-dir> --format md,html,xlsx` | Render or re-render the report from the raw data |
| `up <cluster-dir> [--rest]` | Start a real local cluster and keep it running for inspection with helix-rest or helix-front (`--rest` not built yet: `up` prints the command to start helix-rest) |
| `trace <cluster-dir> --replica <resource>/<partition>/<state>` | Per-candidate scores for one placement: x, sigmoid and every constraint (not built yet) |

The default workspace is `~/.helix-sim/`, outside any repository, because captured data contains real host and cluster names.

### Cluster folder (the normalized local cluster)

Every source writes the same layout. It mirrors the ZooKeeper paths, with one ZNRecord JSON file per znode, so loading it into a local ZooKeeper is a direct copy.

| Path | Content | Sources |
|---|---|---|
| `manifest.json` | Format version, cluster name, source, capture time, controller `HELIX_VERSION`, fidelity flags, counts | all |
| `CONFIGS/CLUSTER/<cluster>.json` | ClusterConfig | all |
| `CONFIGS/PARTICIPANT/<instance>.json` | InstanceConfig | all |
| `CONFIGS/RESOURCE/<resource>.json` | ResourceConfig (partition weights) | all |
| `IDEALSTATES/<resource>.json` | IdealState | all |
| `STATEMODELDEFS/<model>.json` | StateModelDefinition | all (spec: built-in models) |
| `LIVEINSTANCES/<instance>.json` | LiveInstance (session ids synthesized when missing) | all |
| `EXTERNALVIEW/<resource>.json` | Served layout | rest, pensieve, folder |
| `INSTANCES/<instance>/HISTORY.json` | ParticipantHistory (offline times) | rest, pensieve (pulled with `INCLUDE_INSTANCES=1`), folder |
| `INSTANCES/<instance>/CURRENTSTATES/<resource>.json` | CurrentState, with the session level collapsed | rest (`--current-states`), pensieve (`INCLUDE_INSTANCES=1`), folder (optional) |
| `ASSIGNMENT_METADATA/BASELINE.json`, `BEST_POSSIBLE.json` | Decoded WAGED assignments | pensieve, folder. Absent for rest: the controller fallback (current state) applies, with flag `assignmentMetadata=seeded-from-current-state`. |

### Sources (`helix-sim setup`)

- **`--from rest --url <helix-rest> --cluster <name>`**
  - Copies everything through the read endpoints listed in Background.
  - Without WAGED assignment metadata, a replay starts from the served layout. The report states this. Use Pensieve when the stored baseline matters.
- **`--from pensieve --dump <dir>`**
  - Imports a Pensieve output directory offline, including `ASSIGNMENT_METADATA`. The importer follows `LAST_SUCCESSFUL_WRITE`, then the version, then the buckets, and decompresses the ZNRecord.
  - The pull runs where the ZooKeeper backups are, with the user's own access:
    - access to production backups is privileged and needs the user's OK;
    - the tool never drives the user's login;
    - the CLI only generates the pull script and imports the result.
- **`--from folder --path <dir>`** validates and normalizes an existing cluster folder. It also converts the investigation's legacy single-file snapshots.
- **`--from spec --spec <file>`** generates a cluster from given constraints with a seeded generator:

```yaml
cluster:
  name: SIM_A
  capacityKeys: [CU, DISK, PARTCOUNT]
  instanceCapacity: {CU: 10000, DISK: 2000000, PARTCOUNT: 600}
  defaultPartitionWeight: {CU: 10, DISK: 1000, PARTCOUNT: 1}
  rebalancePreference: {EVENNESS: 1, LESS_MOVEMENT: 2}
  delayRebalance: {enabled: true, time: 16h}
  topology: {faultZoneType: zone, path: /zone/instance}
instances:
  - {count: 100, prefix: node, zones: 20}
  - {count: 10, prefix: big, zones: 20, capacity: {CU: 20000}}
resources:
  - {count: 10, prefix: db, partitions: 256, replicas: 3, stateModel: MasterSlave,
     weights: {CU: "lognormal(40, 1.0)", DISK: "uniform(100, 4000)"}}
  - {name: hot, partitions: 16, replicas: 3, weights: {CU: 4000}, outliers: {count: 2, factor: 20, key: CU}}
  - {name: crush, partitions: 64, replicas: 3, rebalancer: delayed-auto, strategy: crush-ed}
  - {name: semi, partitions: 16, replicas: 3, rebalancer: semi-auto}
liveness: {down: 0, disabled: 0}
initialPlacement: cold-start        # cold-start (one controller round) | random | none
seed: 7
```

`rebalancer` per resource: `waged` (default), `delayed-auto` or `auto` (with an optional `strategy`), `semi-auto` or `customized` (preference lists or state maps generated across zones), `user-defined` (with `class`). Capacity settings and weights are needed only for WAGED resources.

Weight distributions: `constant`, `uniform`, `normal`, `lognormal` and an explicit list. A resource's `outliers` block makes a few partitions heavier by a factor.

Transforms, available for every source:
- `--set <key>=<value>`: cluster config overrides;
- `--anonymize` (not built yet): stable hashing of host, resource and cluster names;
- `--scale <f>` (not built yet): proportional down-sampling, flagged in the manifest because it changes lumpiness.

### Scenario file

```yaml
name: restart-hot-nodes
mode: dry-run                     # dry-run | local (CLI flag overrides)
focusKey: CU                      # key used by default stats and selectors
variants:                         # optional; each variant runs independently, compared in the report
  prod: {}
  ts-x4: {constraintWeights: {TopStateMaxCapacityUsageInstanceConstraint: 12}}
  cu-ts-x4:
    constraintWeights: {TopStateMaxCapacityUsageInstanceConstraint: 12}
    clusterConfig: {preferredScoringKeys: [CU]}
events:
  - at: 2
    disable: {pick: hottest-top, count: 3}
  - at: 4
    advanceClock: 16h             # delay window expires
  - at: 5
    enable: previously-disabled
  - every: 2
    from: 6
    times: 5
    restart: {pick: random, count: 1}   # seeded by the scenario's (or the variant's) seed
exit:
  until: "skew.top.CU <= 1.10"
  stableFor: 2
  failIf: "violations.capacity > 0"
  maxRounds: 30
  timeout: 20m
report: {formats: [md, html], stats: [skew.top.CU, moves.topState], perNode: [start, end]}
```

**Events**

| Event | Parameters | Dry run | Local cluster |
|---|---|---|---|
| `disable` / `enable` | nodes or selector | InstanceConfig flag and timestamp | `HelixAdmin` |
| `setOperation` | `EVACUATE`, `SWAP_IN`, `UNKNOWN`, `ENABLE` | InstanceConfig | `HelixAdmin` |
| `kill` / `revive` / `restart` | nodes or selector | remove or add the LiveInstance; record the offline time | stop or start the participant |
| `addNode` / `removeNode` | spec or names | InstanceConfig and liveness | `HelixAdmin`, then start the participant |
| `capacity` | nodes, map | InstanceConfig | `ConfigAccessor` |
| `addResource` / `removeResource` / `partitions` / `replicas` | resource spec | IdealState and ResourceConfig | `HelixAdmin` |
| `weights` | resource or partitions, a key, and a factor or a value | ResourceConfig | `ConfigAccessor` |
| `clusterConfig` | any ClusterConfig field (preferences, `preferredScoringKeys`, delay, ...) | ClusterConfig | `ConfigAccessor` |
| `constraintWeights` | per soft constraint | algorithm rebuilt with explicit weights | controller restarted with a regenerated `soft-constraint-weight.properties`, as in production |
| `maintenance` | on / off | maintenance signal | `HelixAdmin` |
| `advanceClock` | duration | timestamps shifted (see below) | wait for duration ÷ compression factor |
| `random` | seeded choice of any event above | yes | yes |

**Selectors**:
- explicit names, `all`, `re:<regex>`;
- `hottest-top` / `hottest-all` (by the focus key; by replica and leader counts on a cluster without capacity keys);
- `random` (seeded);
- `zone:<z>`;
- `previously-disabled`, `previously-killed`;
- the removal orders (`mz-balanced:N` and the others listed under Scale-down search);
- a map `{pick, count, key, zone, names, pattern}`. Without `pick`, `names`, `zone` or `pattern` says what
  to select; `count` and `key` need a `pick`.

**Pass override (dry run only)**: `pass: auto | partial | global | cold`. It forces a pass type, which is how the investigation's probes (anchors off, TopState x4, CU keys and so on) become one-round variants of a `rca` preset.

**Presets** ship as scenario files:
- for any rebalancer: `replay`, `rehome`, `converge`, `restart-all`;
- WAGED only (they say `requires: waged`): `rca` (root-cause probes and cold starts), `levers` (WAGED weights and settings), `scale-down` and `scale-down-worst-case`.

### Rounds and time in each mode

| | Dry run | Local cluster |
|---|---|---|
| One round | Apply the events due, run the real stages once, then set the served layout to the best possible (instant transitions). Each resource's rebalancer reacts as in the controller; WAGED itself decides global, partial or emergency from the changes. Rebalancers that hand over in steps (add a replica, move the top state, drop the old one) take a few rounds to settle. | Apply the events due through ZK and the admin APIs, then wait until settled: no messages pending and nothing changed for the settle window, or `roundTimeout` expires. |
| Time | Virtual clock. `advanceClock Δ` subtracts Δ from recorded offline times, disable timestamps and the last on-demand rebalance time, which is what `DelayedRebalanceUtil` compares with the wall clock. | Compressed wall clock. Time-based configs (delay, rebalance timer) are divided by a factor k (`timeCompression`, default 3600, so 1 h becomes 1 s). |
| Transitions | Instant | Simulated participants: configurable latency |
| Fidelity | Placement by every rebalancer, plus WAGED orchestration (change detection, delay window, state mapping) | Also messages, throttling, intermediate states, P2P relay and missing top state |
| Determinism | Byte-identical output | Best effort (timing) |

```mermaid
sequenceDiagram
    participant R as Runner
    participant E as Engine
    participant S as StatsCollector
    participant X as ExitCriteria
    loop each round
        R->>E: apply events due this round
        R->>E: runRound()
        E-->>R: RoundResult (assignments, timings, failures)
        R->>S: collect(RoundResult)
        S-->>R: stats
        R->>X: evaluate(stats, round, elapsed, simTime)
        X-->>R: continue, PASS or FAIL(reason)
    end
    R->>R: write run.json and rounds.jsonl
```

### Engines

**Dry-run engine** (`engine/dryrun`), which mirrors `getAssignmentForWagedFullAutoImpl` for every resource:
1. Load the cluster folder into an in-memory `BaseDataAccessor<ZNRecord>`. Every resource except task framework resources is loaded.
2. Wrap it in a `ZKHelixDataAccessor` and refresh a real `ResourceControllerDataProvider`.
3. Run `ResourceComputationStage`, `CurrentStateComputationStage` and `BestPossibleStateCalcStage`. The stage picks each resource's rebalancer as the controller does (DelayedAuto, Auto, SemiAuto, Customized, a user-defined class). WAGED resources get a `SimWagedRebalancer`: it subclasses `WagedRebalancer` through the protected constructor, and uses:
   - an in-memory `AssignmentMetadataStore`, seeded from `ASSIGNMENT_METADATA`;
   - an algorithm built with explicit weights through the new factory seam;
   - synchronous global rebalance.
4. Write the best possible back as current states for the next round. A resource the stage could not compute keeps its replicas, as in production.

Variants run in parallel threads with no shared mutable state.

Forced WAGED passes (`pass: partial | global | cold`) build the cluster model directly with `ClusterModelProvider` and run the algorithm; other resources keep their replicas.

**Local cluster engine** (`engine/local`):
1. Start an embedded `ZkServer` on 127.0.0.1 at a free port.
2. Write the cluster folder to ZooKeeper. `ASSIGNMENT_METADATA` goes through `ZkBucketDataAccessor`.
3. Start the controller with `HelixControllerMain.startHelixController` in a child JVM. Its classpath carries the generated `soft-constraint-weight.properties`, the production mechanism for weights; a weight change restarts it, as in production.
4. Start the participant simulator:
   - Real `HelixManager` participants with a simulated state model that accepts any transition after a configurable latency, for clusters of up to 100 instances. This keeps the full participant-side fidelity, including P2P relay.
   - A single-process simulator above that size (not built yet). It owns the LiveInstance nodes, watches `MESSAGES` and writes `CURRENTSTATES`. P2P messaging is turned off in the copy and flagged.
5. Detect a settled round: no pending messages, and the served layout and assignment versions unchanged for the settle window.
6. Read stats from `EXTERNALVIEW`, `CURRENTSTATES` and `ASSIGNMENT_METADATA`.

`helix-sim up` stops after step 4 and prints the ZooKeeper address. With `--rest` (not built yet) it would also start a local helix-rest pointed at it.

### Exit criteria

| Field | Meaning | Default |
|---|---|---|
| `maxRounds` | Hard stop; with neither `until` nor `stableFor`, the fixed length of the run | 20 |
| `until` | Success condition, evaluated after each round | none |
| `stableFor` | Consecutive rounds `until` must hold; without `until`, rounds in which nothing moved | 1 |
| `minRounds` | Earliest round at which the run may stop | round of the last scheduled event |
| `failIf` | Early failure condition | none |
| `timeout` | Wall-clock limit for the whole run | 30m |
| `roundTimeout` | Local mode: maximum wait for a round to settle | 5m |
| `maxSimTime` | Virtual-time limit | none |

`stableFor` must be at least 1. A scenario with an event or `minRounds` after `maxRounds` is rejected
before it runs.

Verdicts, one per variant:
- **PASS (round r)**: `until` held for `stableFor` consecutive rounds ending at r, and r ≥ `minRounds`.
  - Without `until` but with `stableFor`: no replica or top state moved for `stableFor` rounds.
  - With neither: the run is exactly `maxRounds` rounds and passes when they complete ("number of runs").
- **FAIL** with a reason:
  - `maxRounds`, `timeout`, `maxSimTime` or `roundTimeout`;
  - `failIf@r`;
  - `rebalanceFailure: <failure>` (unless `failOnRebalanceFailure: false`). A WAGED failure such as `CAPACITY_DEFICIT` is a simulation outcome, not a tool error.
- **ERROR**: a tool or infrastructure problem, such as invalid input or a ZooKeeper failure. Partial results are kept.

Condition grammar: a small parser in the tool (no `eval`).

```
cond := or ; or := and ('or' and)* ; and := unary ('and' unary)*
unary := 'not' unary | '(' cond ')' | stat op number
op := '<' | '<=' | '>' | '>=' | '==' | '!='
stat := name ('.' name)*            e.g. skew.top.CU, moves.replicas
```

### Stats catalog

Stats are measured over the serving node set (enabled, live and assignable, including empty nodes); the top state comes from each resource's state model definition. Counts, movement and health cover every simulated resource. Capacity-weighted loads cover WAGED resources, with weights and capacities resolved by WAGED's own code (`WagedValidationUtil`): per partition, then the resource `DEFAULT`, then the cluster default, on `INSTANCE_CAPACITY_KEYS` only.

| Stat | Meaning |
|---|---|
| `skew.top.<KEY>`, `skew.all.<KEY>` | Max/mean of top-state (or all-replica) utilization on KEY |
| `maxUtil.top.<KEY>`, `maxUtil.all.<KEY>` | Highest node load ÷ that node's capacity, % |
| `util.all.<KEY>`, `util.top.<KEY>` | Cluster load ÷ cluster capacity, % |
| `exposure.<KEY>` | `util.top.<KEY>` ÷ `util.top.<focusKey>`. Above 1, KEY sets the TopState target. |
| `skew.topCount`, `skew.replicaCount` | Max/mean of counts |
| `moves.replicas`, `moves.topState`, `moves.cumulative` | Changes vs the previous round |
| `moves.kept`, `moves.roleSwap`, `moves.toNonHolder` | What happened to each top-state replica vs the previous round |
| `drift.baseline` | Fraction of replicas whose node or state differs from the baseline |
| `yardstick.targetKey`, `yardstick.misrated` | The key that sets the TopState target, and how many nodes below the mean on the focus key are rated at or above target |
| `floor.top.<KEY>` | Pigeonhole lower bound on `skew.top.<KEY>` |
| `violations.capacity`, `missingTopState`, `underReplicated`, `rebalanceFailures`, `maintenance` | Health |
| `passes.global`, `passes.partial`, `round`, `simTime.hours`, `time.roundMs` | Passes and time |

The cluster card (capacity vs required and util % per key, max host %, skew for all replicas and for top-state replicas) is shown at the start and the end.

### Report

- **Markdown (default) and HTML sections:**
  1. Verdict for each variant: round reached, elapsed time, reason.
  2. Setup: source, fidelity flags, cluster card at the start.
  3. Scenario: overrides and the event timeline.
  4. Per-round table: events, passes run, selected stats, condition status.
  5. Charts (HTML only): stats across rounds with event markers; per-node distributions at the start and the end.
  6. Final state: start vs end; the k hottest nodes and what they hold.
  7. Variant comparison.
  8. Reproducibility: tool and Helix versions (tool and source controller), cluster folder and scenario hashes, seed, command line.
- **HTML** is a single self-contained file with inline SVG charts and no external scripts or CDNs.
- **xlsx** uses the colour scales of the investigation sheets. It is rendered from the raw data by the skill's Python script, and the skill can upload it as a Google Sheet on request.
- **Raw data**: `run.json`, `rounds.jsonl`, `nodes_<variant>_<round>.csv`.

### Scale-down search

A scenario with a `search` block answers "how many instances can be removed before WAGED can no longer place every replica?" (`preset:scale-down`). It replaces events and rounds with probes and runs in dry-run mode only.

- **Probe k.** A fresh engine starts from the cluster as it is and takes out the first k serving instances of a removal order the way a scale-down does. Disabled or offline instances are deleted first with `nonServing: remove`, or enabled and brought back up first with `nonServing: revive`; `nonServing: window` brings back those WAGED still assigns replicas to (down within the delay window) and deletes the rest.
  - It sets the EVACUATE operation on them. EVACUATE instances are not assignable, so WAGED places their replicas on the others (a new baseline). The controller's n + 1 logic (`DelayedAutoRebalancer.computeBestPossibleStateForPartitionInternal`) keeps the old replica serving until the replacement reaches its state, then drops it.
  - Evacuation runs in batches. Each batch keeps `InstanceUtil.getInstancesUnableToAcceptOnlineReplicas` (down, disabled and EVACUATE instances) within `MAX_OFFLINE_INSTANCES_ALLOWED`; past it, `BestPossibleStateCalcStage` puts the cluster into maintenance mode and WAGED stops moving replicas.
  - Rounds run until a batch holds nothing (`isEvacuateFinished` checks for no current states), then its instances are removed and one more round runs.
  - WAGED's partial pass treats instances that are down but within their delay window as active, so it can give them replacements that cannot come up. When an evacuation stalls on those, the probe advances the virtual clock past the delay window once and records it.
  - An evacuation that still stops making progress, or exceeds `maxEvacuationRounds`, counts as `evacuationStuck`.
  - **Drain blockers (planned).** A replica that cannot leave an evacuating instance, for example one in ERROR, stops the evacuation. Today the probe then fails as `evacuationStuck`, so that removal sets the answer even when capacity is fine. The probe will list the replicas left on the evacuating instances (resource, partition, instance, state) and report ERROR and other unmovable replicas as drain blockers, apart from the capacity limit.
  - `removeNodes.as: delete` instead deletes them and runs one round: the same placement answer, faster.
- **Judged on WAGED's assignment** (its best possible state), because the served layout of a single round still holds the old copies of moved replicas and omits replicas on instances that are down within the delay window. Default `feasibleIf`: `rebalanceFailures == 0 and evacuationStuck == 0 and unplacedReplicas.added == 0 and overCapacityInstances.added == 0 and zoneConflicts.added == 0`, where `.added` is relative to the probe that removes nothing.
- **Why unplaced replicas matter.** WAGED sizes each partition's replica set by the number of active fault zones (`StateModelDefinition.getStateCountMap(activeFaultZoneCount, replicas)`). With fewer zones than replicas it places fewer replicas instead of failing, so a removal that empties a zone can pass every capacity check. A failed rebalance falls back to the last good assignment, whose replicas on removed instances also count as unplaced.
- **Search.** Binary by default: probe 0; then the capacity bound (the most instances whose removal keeps the capacity of every assignable instance, as WAGED's baseline counts it, at or above what all replicas require) and the bound plus one; then bisect. It assumes feasibility is monotonic in k. `linear` steps from 0 to the first failure.
- **Removal orders.** `mz-balanced` takes the next instance from the zone that stays least utilized without it (load over remaining capacity on the tightest key; with equal instances, the zone with the most instances left), smallest first. `mz-tightest` is its opposite: the zone that is most utilized without the instance, largest and busiest first, which piles removals into the tightest zone. `mz-flatten` takes the next instance from the zone with the most capacity left, so the largest zones shrink first: the best case for surviving a zone loss when the scale-down can choose its instances, and its `removedPerZone` is the plan. `mz-single` empties the largest zone first. Then `least-loaded`, `most-loaded`, `random` (per-variant `seed`) and `name`. The orders are also event selectors (`removeNode: mz-balanced:3`).
- **Capacity resized with the scale-down.** Per-variant `scaleCapacity: {key, factor, min}` models an operator that recomputes instance capacity when instances go (for example, a CU capacity sized as a factor of the total requirement over the instances left). Before probe k removes its instances, the default instance capacity of `key` is set to max(`min`, floor(`factor` x the key's total requirement / (instances holding capacity - k))). Instance configs that set the key keep their value. The probe records it as `capacity.resized.<key>`, and the capacity bound skips the key.
- **Worst case.** A scale-down usually cannot choose its instances, so `preset:scale-down-worst-case` runs best, adversarial and random orders, with and without zone loss and down instances (per-variant `tolerateZoneLoss` and `nonServing`). The report shows the lowest and highest answer per setting.
- **Zone outage (within the delay window).** `tolerateZoneOutage: largest | every`:
  - After the removal settles (two controller rounds), the zone's instances go offline (live instance and current states gone, offline time now) and a third round runs.
  - WAGED keeps their replicas while the window lasts. Its delayed-rebalance overwrite adds temporary replicas only where a partition falls below `MIN_ACTIVE_REPLICAS` (`DelayedRebalanceUtil.getMinActiveReplica`, which defaults to the replica count). The overwrite is in the controller's output, not the stored assignment.
  - So the outage is judged on what is served: `outageFeasibleIf`, default `belowMinActive.added == 0 and noLiveReplica.added == 0` ("min-active"), meaning every partition keeps its minimum active replicas serving. Adding `rebalanceFailures == 0` also forbids WAGED failures. It also records the top-state utilization on the instances still up, WAGED failures, and whether the controller entered maintenance mode (`MAX_OFFLINE_INSTANCES_ALLOWED`).
  - The overwrite's cluster model holds every replica, so `ConstraintBasedAlgorithm`'s cluster-wide check weighs all of them against the capacity of the live instances. It fails with `CAPACITY_DEFICIT` once those can't hold the whole cluster, even though only a few replicas need a temporary home.
- **Zone loss (past the window).** `tolerateZoneLoss: largest | every` also requires the removal to survive losing the zone with the most capacity left (or each zone) as if it stayed down past the delay window: its instances are removed and WAGED re-places their replicas. With as many zones as replicas no zone can be lost.
- **Fault zones as WAGED sees them.** Without topology awareness WAGED treats every instance as its own fault zone, so the search ignores domain zones there: no zone conflicts, no zone-loss check, and the zone-aware orders fall back to the smallest and least loaded instances.
- **Failure detail.** The innermost WAGED failure message and the hard constraints that blocked the failing replica (`FAULT_ZONE`, `NODE_CAPACITY`, ...), from a failure reporter installed on the algorithm.
- **Output.** `run.json` `variants[].search` (answer, per-zone removal and utilization, first failure, probes); one `rounds.jsonl` record per probe; per-node CSVs for the start and the largest feasible removal; a "Scale-down search" report section.

### Copilot skill (thin)

`SKILL.md` lives at `helix-sim/skill/` and is installed to `~/.copilot/skills/helix-sim`. Its workflow:

1. **Pick the source.** A helix-rest URL; a Pensieve pull (the user approves access to the backups and does their own login); a local folder; or a spec built from the user's words, with the key numbers confirmed.
2. **Set up.** Run `helix-sim setup` and show the stats card.
3. **Build the scenario.** Turn the request into a scenario file and show it before running.
4. **Run and report.** Run in the requested mode, summarize the verdict and key stats, and link the report. Offer xlsx or a Google Sheet only on request.

Guardrails:
- read-only toward real clusters;
- the local cluster binds to localhost;
- data stays in `~/.helix-sim`;
- captured data is never committed.

## Implementation status

Built on 2026-10-08 as module `helix-waged-sim` (CLI, both engines, all four sources, reports, presets,
skill) plus the helix-core seam. The scale-down search was added on 2026-10-09. Its worst-case orders,
zone-outage check and evacuation-based probes followed on 2026-10-11. On 2026-11-30 the branch was
brought up to date with dev (1.6.79): minimum active replicas are read from the IdealState, and the
per-cluster `TOP_STATE_EVENNESS`, top-state scoring keys and alpha are supported in scenarios and the
`levers` preset. On 2026-12-03 the tool was renamed `helix-sim` (Helix simulation tool) and opened to
every rebalancer: DelayedAuto, Auto, SemiAuto, Customized and user-defined resources run through the
production stages next to WAGED ones, generated specs can use any of them, and WAGED-only presets say
`requires: waged`. 73 of the 74 module tests pass and one is skipped unless a real Pensieve pull is
given; the seam has its own test in helix-core. An overview for users is in
[helix-sim/ARCHITECTURE.md](../../helix-sim/ARCHITECTURE.md).

**Validated:**
- **RCA parity.** The `rca` preset reproduces the published probe values exactly on the two captured
  production snapshots tried (180 and 245 nodes): replay, anchors off, TopState x4, CU keys, CU keys +
  TopState x4, the cold starts and the yardstick effects. 12 probes on a 245-node, 19k-partition cluster take
  about 40 seconds with `-j 4`; a full-pipeline round takes about 5 seconds.
- **Sources.** A real Pensieve pull imports to the same stats as the legacy snapshot of the same capture.
  REST and Pensieve imports are also covered by tests on generated data (an HTTP stub; generated dumps).
- **Engines.** The local cluster (embedded ZooKeeper, controller in a child JVM, real participants)
  settles, honours the compressed delay window, and gives the same best possible placement as the dry
  run started with a controller restart.
- **Scale-down search.** On generated clusters the answers match hand-computed limits: 3 zones of 4
  instances at 70% load allow one removal per zone (3) with balanced removal but only 1 from a single
  zone; 3 uneven zones (10/8/6) allow 9 balanced versus 5 ignoring zones; 5 zones allow 3 when the
  largest zone must also be survivable. On a captured 230-instance, 20-zone production snapshot at 84%
  CU, four variants take about 75 seconds with `-j 4`: 38 removable (capacity bound, confirmed by WAGED's
  capacity deficit at 39), 37 without a disabled instance WAGED still counts, and 26 when the largest
  zone must also be survivable (24 when removal ignores zones).
- **Worst case (instances not chosen).** On generated 3-zone clusters the adversarial order
  (`mz-tightest`) drops the answer from 9 to 1 (zones of 10/8/6) and from 3 to 1 (equal zones); with 5
  zones every order gives 6. On the captured 20-zone snapshot all 7 orders give 38. Instance sizes are
  equal and every zone holds far less than one replica of each partition, so only the count matters.
  Surviving the loss of the largest zone drops from 26 (balanced) to 24 (adversarial): k_cap minus
  the 14-instance zone that the adversary leaves whole.

**Deviations from the design:**
- Both engines simulate every resource except task framework resources (WAGED resources only until 2026-12-03). The dry run does not emulate `PersistAssignmentStage`: the FULL_AUTO rebalancers recompute preference lists every pipeline, so persisted lists change no placement.
- Constraint weights in a variant apply from round 1. To model deploying new weights (which recomputes
  the baseline through a controller restart), set `firstRound: restart`.
- The local cluster starts participants before the controller, so the controller's first pipeline sees
  every live instance.
- `report.xlsx` is rendered by the skill's `render_xlsx.py`, not by the Java tool.
- The tool's own log turns WAGED's failure logs off (every failure is in the results). The local
  controller gets its own log configuration that keeps them, because local mode reads rebalance
  failures from the controller's log.
- Local mode waits until the controller leads and has written an external view for every simulated
  resource that has one before the first settle, so a slow controller start is not taken for a quiet cluster.

**Not built yet:**
- The single-process participant simulator for clusters over about 100 instances. Local mode uses real
  participants for every instance.
- `trace`, `--anonymize`, `--scale`, and `up --rest`. `up` prints the command to start helix-rest instead.
- Reading the WAGED baseline and best possible through helix-rest (`/wagedAssignment`), so REST copies match Pensieve.
- An asynchronous global-rebalance mode for the dry run (see Risks).
- An RC classification table for the `rca` preset (the variant comparison table shows the probe values).
- Message, transition and throttle counts from local mode. Its rounds report the settled layout only.
- Drain blockers in the scale-down search: ERROR or otherwise unmovable replicas on evacuating instances show only as `evacuationStuck`, without the partition.

## API Changes

- **No REST or ZooKeeper API changes.**
- **Java, helix-core, additive.** One overload, so callers can build an algorithm with explicit weights without touching the static `MODEL` map:

```java
// Existing (unchanged behavior; delegates with an empty override map)
public static RebalanceAlgorithm getInstance(
    Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> preferences);

// New
public static RebalanceAlgorithm getInstance(
    Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> preferences,
    Map<String, Float> constraintWeightOverrides);
```

- **New CLI**, described in Design.

## Data / State Changes

- **No changes to cluster data, znodes or configs.**
- New local file formats, documented in `helix-sim/README.md`:
  - the cluster folder, versioned by the manifest's `format` field (1);
  - the scenario file;
  - the run output (`run.json`, `rounds.jsonl`, nodes CSV).

## Implementation Plan

The change is reviewed as a stack of draft PRs, bottom to top. Every step builds and passes its tests on its own;
the top of the stack is the whole tool. This design doc is its own PR (step 1), independent of the stack.

Package root: `org.apache.helix.sim`, under `helix-sim/src/main/java/org/apache/helix/sim/` (shortened to `.../sim/` below).
Validation commands run on JDK 11 from the repository root.

| Step | Branch | Lines | Stacked on |
|---|---|--:|---|
| 1 | `sacchoud/helix-sim-01-design-doc` | this doc | none |
| 2 | `sacchoud/helix-sim-02-explicit-weights` | +133 | none |
| 3 | `sacchoud/helix-sim-03-cluster-model` | +1745 | step 2 |
| 4 | `sacchoud/helix-sim-04-stats` | +801 | step 3 |
| 5 | `sacchoud/helix-sim-05-dry-run-engine` | +2616 | step 4 |
| 6 | `sacchoud/helix-sim-06-scenario` | +1799 | step 5 |
| 7 | `sacchoud/helix-sim-07-runner` | +1188 | step 6 |
| 8 | `sacchoud/helix-sim-08-reports` | +1595 | step 7 |
| 9 | `sacchoud/helix-sim-09-folder-pensieve` | +804 | step 8 |
| 10 | `sacchoud/helix-sim-10-rest-source` | +308 | step 9 |
| 11 | `sacchoud/helix-sim-11-local-cluster` | +1164 | step 10 |
| 12 | `sacchoud/helix-sim-12-cli` | +1024 | step 11 |
| 13 | `sacchoud/helix-sim-13-scale-down` | +1741 | step 12 |
| 14 | `sacchoud/helix-sim-14-docs-skill` | +1158 | step 13 |

Later work, not in this stack: an asynchronous global-rebalance mode for the dry run, reading WAGED assignments through helix-rest, the single-process participant simulator, message and transition counts from local mode, `trace`, `--anonymize` and `--scale`.

### Step 1: Design doc
- **Module**: docs
- **Branch**: `sacchoud/helix-sim-01-design-doc`
- **Files**:
  - `docs/design/002-helix-simulation-tool.md`
- **What**: This design doc, with the scope (every rebalancer) and this plan.
- **Depends on**: None
- **Validation**: documentation only.

### Step 2: Add explicit WAGED constraint weights to the algorithm factory
- **Module**: helix-core
- **Branch**: `sacchoud/helix-sim-02-explicit-weights`
- **Files**:
  - `helix-core/src/main/java/org/apache/helix/controller/rebalancer/waged/constraints/ConstraintBasedAlgorithmFactory.java`
  - `helix-core/src/test/java/org/apache/helix/controller/rebalancer/waged/constraints/TestConstraintBasedAlgorithmFactoryWeights.java`
- **What**: An overload `getInstance(preferences, constraintWeightOverrides)` builds an algorithm with given base weights without touching the static weight map, so variants run side by side in one JVM. Preference multipliers, including `TOP_STATE_EVENNESS`, apply as before.
- **Depends on**: None
- **Validation**: `mvn test -pl helix-core -Dtest=TestConstraintBasedAlgorithmFactoryWeights`

### Step 3: Module skeleton and the cluster folder
- **Module**: helix-sim, root
- **Branch**: `sacchoud/helix-sim-03-cluster-model`
- **Files**:
  - `helix-sim/pom.xml`
  - `.../sim/cluster/ClusterFolder.java`
  - `.../sim/cluster/ClusterNormalizer.java`
  - `.../sim/cluster/ClusterState.java`
  - `.../sim/cluster/Layouts.java`
  - `.../sim/cluster/Manifest.java`
  - `.../sim/scenario/ClusterConfigOverrides.java`
  - `.../sim/util/Durations.java`
  - `.../sim/util/Json.java`
  - `helix-sim/src/main/resources/log4j2.properties`
  - `helix-sim/src/test/conf/testng.xml`
  - `test .../sim/TestClusters.java`
  - `test .../sim/cluster/TestClusterFolder.java`
  - `pom.xml`
- **What**: The module and its cluster model: `ClusterState`, the cluster folder (one ZNRecord JSON file per znode, plus a manifest), normalization and validation, and cluster config overrides.
- **Temporary cuts**: `helix-sim/pom.xml`, `test .../sim/cluster/TestClusterFolder.java` land in a reduced form here and in full in a later step.
- **Depends on**: Step 2
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestClusterFolder' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 4: Stats for every resource, capacity-weighted for WAGED
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-04-stats`
- **Files**:
  - `.../sim/stats/Floor.java`
  - `.../sim/stats/NodeStats.java`
  - `.../sim/stats/StatsCollector.java`
  - `test .../sim/stats/TestStatsCollector.java`
- **What**: Stats for a layout: counts, movement and health for every resource; capacity-weighted loads for WAGED resources; the top-state floor.
- **Depends on**: Step 3
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestStatsCollector' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 5: Dry-run engine and generated clusters
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-05-dry-run-engine`
- **Files**:
  - `.../sim/engine/Engine.java`
  - `.../sim/engine/EngineSettings.java`
  - `.../sim/engine/RoundResult.java`
  - `.../sim/engine/StateOps.java`
  - `.../sim/engine/dryrun/DryRunEngine.java`
  - `.../sim/engine/dryrun/InMemoryBaseDataAccessor.java`
  - `.../sim/engine/dryrun/SimWagedRebalancer.java`
  - `.../sim/engine/dryrun/SwappableAlgorithm.java`
  - `.../sim/source/SpecSource.java`
  - `.../sim/source/WeightDistribution.java`
  - `test .../sim/engine/dryrun/TestDryRunEngine.java`
  - `test .../sim/source/TestSpecSource.java`
- **What**: The dry-run engine (the controller's stages in process, each resource's own rebalancer, the delay window on a virtual clock, forced WAGED passes) and clusters generated from a spec.
- **Depends on**: Step 4
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestDryRunEngine,TestSpecSource' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 6: Scenario model, conditions and exit criteria
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-06-scenario`
- **Files**:
  - `.../sim/run/Condition.java`
  - `.../sim/run/ExitCriteria.java`
  - `.../sim/run/Verdict.java`
  - `.../sim/scenario/EventSpec.java`
  - `.../sim/scenario/RemovalOrder.java`
  - `.../sim/scenario/Scenario.java`
  - `.../sim/scenario/ScenarioLoader.java`
  - `test .../sim/run/TestConditionAndExit.java`
- **What**: The scenario file, the condition grammar, exit criteria and verdicts, and removal orders.
- **Depends on**: Step 5
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestConditionAndExit' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 7: Events and the round runner
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-07-runner`
- **Files**:
  - `.../sim/run/RunOutput.java`
  - `.../sim/run/Runner.java`
  - `.../sim/scenario/Events.java`
  - `test .../sim/run/TestScenarioRun.java`
- **What**: Events and node selectors, and the runner that runs every variant round by round and writes the raw output. Scale-down searches are rejected until step 13.
- **Temporary cuts**: `.../sim/run/Runner.java`, `test .../sim/run/TestScenarioRun.java` land in a reduced form here and in full in a later step.
- **Depends on**: Step 6
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestScenarioRun' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 8: Markdown and HTML reports
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-08-reports`
- **Files**:
  - `.../sim/report/HtmlReport.java`
  - `.../sim/report/MarkdownReport.java`
  - `.../sim/report/ReportBuilder.java`
  - `.../sim/report/ReportContent.java`
  - `.../sim/report/Reports.java`
  - `.../sim/report/RunData.java`
  - `test .../sim/report/TestReports.java`
- **What**: Markdown and self-contained HTML reports from the raw output, re-renderable without re-running.
- **Depends on**: Step 7
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestReports' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 9: Folder, legacy snapshot and Pensieve sources
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-09-folder-pensieve`
- **Files**:
  - `.../sim/source/FolderSource.java`
  - `.../sim/source/LegacySnapshotConverter.java`
  - `.../sim/source/PensieveImporter.java`
  - `helix-sim/src/main/resources/scripts/pensieve-pull.sh`
  - `test .../sim/cluster/TestClusterFolder.java`
  - `test .../sim/source/TestPensieveImporter.java`
- **What**: Opening a cluster folder, a Pensieve dump or a legacy snapshot; importing Pensieve dumps with the WAGED assignments; the pod-side pull script.
- **Depends on**: Step 8
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestClusterFolder,TestPensieveImporter' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 10: helix-rest source
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-10-rest-source`
- **Files**:
  - `.../sim/source/RestSource.java`
  - `test .../sim/source/TestRestSource.java`
- **What**: Copying a cluster through the helix-rest read endpoints.
- **Depends on**: Step 9
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestRestSource' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 11: Local-cluster engine
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-11-local-cluster`
- **Files**:
  - `.../sim/engine/local/ControllerMain.java`
  - `.../sim/engine/local/LocalCluster.java`
  - `.../sim/engine/local/LocalClusterEngine.java`
  - `.../sim/engine/local/SimulatedStateModelFactory.java`
  - `test .../sim/engine/local/TestLocalClusterEngine.java`
- **What**: A real local cluster: embedded ZooKeeper, the production controller in a child JVM, simulated participants, settle detection and time compression.
- **Depends on**: Step 10
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestLocalClusterEngine' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 12: Command line, presets and packaging
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-12-cli`
- **Files**:
  - `helix-sim/pom.xml`
  - `helix-sim/src/main/config/log4j2.properties`
  - `.../sim/cli/Args.java`
  - `.../sim/cli/SimCli.java`
  - `helix-sim/src/main/resources/examples/scenario-small.yaml`
  - `helix-sim/src/main/resources/examples/spec-small.yaml`
  - `helix-sim/src/main/resources/presets/converge.yaml`
  - `helix-sim/src/main/resources/presets/levers.yaml`
  - `helix-sim/src/main/resources/presets/rca.yaml`
  - `helix-sim/src/main/resources/presets/rehome.yaml`
  - `helix-sim/src/main/resources/presets/replay.yaml`
  - `helix-sim/src/main/resources/presets/restart-all.yaml`
  - `helix-sim/src/main/resources/presets/scale-down-worst-case.yaml`
  - `helix-sim/src/main/resources/presets/scale-down.yaml`
  - `test .../sim/run/TestScenarioRun.java`
- **What**: The `helix-sim` command line, the presets and the packaged launcher. The first usable release.
- **Depends on**: Step 11
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestScenarioRun' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 13: Scale-down search
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-13-scale-down`
- **Files**:
  - `.../sim/run/Runner.java`
  - `.../sim/run/ScaleDownSearch.java`
  - `test .../sim/run/TestScaleDownSearch.java`
- **What**: The scale-down search: how many instances can be removed, with evacuation, removal orders and zone checks.
- **Depends on**: Step 12
- **Validation**: `mvn test -pl helix-sim -am -Dtest='TestScaleDownSearch' -Dsurefire.failIfNoSpecifiedTests=false`

### Step 14: README, architecture overview and Copilot skill
- **Module**: helix-sim
- **Branch**: `sacchoud/helix-sim-14-docs-skill`
- **Files**:
  - `CLAUDE.md`
  - `helix-sim/ARCHITECTURE.md`
  - `helix-sim/README.md`
  - `helix-sim/skill/SKILL.md`
  - `helix-sim/skill/install.sh`
  - `helix-sim/skill/scripts/helix-sim`
  - `helix-sim/skill/scripts/render_xlsx.py`
- **What**: README, architecture and capabilities overview, the Copilot skill and its xlsx renderer.
- **Depends on**: Step 13
- **Validation**: `mvn package -pl helix-sim -am -DskipTests`

## Testing Strategy

### Unit Tests
- One or more test classes per layer of the PR stack, as listed with each step.
- Key edge cases:
  - weight resolution order and non-capacity keys;
  - empty and disabled nodes in the measured set;
  - the condition grammar, including `not`, parentheses and unknown stats;
  - verdict precedence when `failIf` and `until` hold in the same round;
  - time shifting across the delay boundary;
  - variants run in parallel without interference.

### Integration Tests
- Local cluster engine on embedded ZooKeeper, and the dry run reaching the same layouts as the real controller (WAGED, DelayedAuto, SemiAuto and Customized resources).
- They run with the module's other tests: `mvn test -pl helix-sim -am`.
- Files: `TestLocalClusterEngine.java`, `TestDryRunEngine.java`.

### Golden parity (local only)
- Checked so far on 2 of the 22 snapshots (see Implementation status). The 22 captured snapshots through the `rca` preset must match:
  - the replay values;
  - the anchors-off, TopState x4 and CU-keys probes;
  - the yardstick and MaxCapacity effects (within 0.001);
  - the categories (13 A, 7 A+Y, 2 A+S).
- The data stays outside the repository.

### Determinism and scale
- **Determinism:** identical inputs give a byte-identical `rounds.jsonl` in dry-run mode.
- **Scale smoke tests:** dry-run round time at 356 nodes and 38,556 partitions. Local cluster settle time at that size waits for the single-process participant simulator (not built yet).

### Manual Validation
- Run the skill end to end on an EI cluster copied via helix-rest, and on a spec cluster in both modes.

## Rollout Plan

- **Distribution.** Developer tool; nothing is deployed to production.
  - Build: `mvn -pl helix-sim -am package -DskipTests`.
  - Run `helix-sim/target/helix-sim-pkg/bin/helix-sim.sh`, or install the skill with `helix-sim/skill/install.sh`.
- **Versioning.** `run.json` records the tool and Helix versions. The report warns when the source controller's `HELIX_VERSION` differs from the Helix version the tool was built with.
- **Safety.**
  - Source access is read-only.
  - The local cluster binds to 127.0.0.1.
  - Data is kept under `~/.helix-sim`.
  - Reports with real names stay in the workspace and are never committed.
- **Rollback.** Not applicable. The only helix-core change is an additive overload with unchanged default behavior.

## Risks and Mitigations

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| The tool's WAGED code differs from the source controller's version, giving wrong conclusions | Medium | High | Record the controller `HELIX_VERSION`, warn on mismatch, allow building against a pinned Helix version |
| A REST copy lacks the WAGED baseline and best possible, so replays start from the served layout | High | Medium | Same fallback as the controller; flagged in the report; recommend Pensieve when the history matters |
| The local cluster is slow or heavy at 356 nodes and about 116k replicas | Medium | Medium | Single-process participant simulator, time compression, flagged scale-down transform |
| Time compression changes timer and throttle behavior | Medium | Medium | Document the factor; cross-check against the dry run's virtual clock |
| The lightweight participant simulator does not relay P2P messages | Medium | Low | Real participants up to 100 instances; P2P turned off and flagged above that |
| Captured data with real names leaks into a repository or report | Medium | High | Workspace outside repositories, skill guardrails, and `--anonymize` once built |
| Pensieve pulls need privileged access to production backups | High | Medium | The CLI only generates the script and imports; the skill asks for the user's OK and never drives their login |
| Parallel variants interfere through static state | Low | Medium | Explicit-weights seam; no reflection; parallel-variant test |

## Open Questions

1. Module name and home: `helix-sim` in this repository (proposed), or an internal repository?
2. xlsx rendering: a Python script in the skill (proposed; no new Java dependency) or Apache POI in the tool?
3. Local cluster participants: is 100 instances the right cut-over from real participants to the single-process simulator?
4. Plugin constraints for fix experiments (custom sigmoid alpha, decoupled keys, output-step leader balancing) need custom `SoftConstraint`s, which are package-private. Open a seam, or keep these experiments in test code?
5. Should `up --rest` start an embedded helix-rest by default? That adds a dependency on helix-rest.
6. Default exit policy when `until` is absent: "stable for 2 rounds after the last event" (proposed)?
7. ~~Packaging: a CLI and a thin skill~~. Resolved: confirmed on 2026-10-08.
8. ~~Run modes~~. Resolved: both a dry run that runs the controller's stages and a real local cluster.
9. ~~Sources~~. Resolved: helix-rest, Pensieve, a local folder of copied data, and a direct spec.
10. ~~Rebalancers~~. Resolved on 2026-12-03: every rebalancer the controller runs, not only WAGED.
