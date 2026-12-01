# Controller Auto Pause on Dependency Failures

| Field       | Value                                      |
|-------------|--------------------------------------------|
| **Authors** | ngangwar                                   |
| **Status**  | Implementing                               |
| **Created** | 2026-01-01                                 |
| **Updated** | 2026-01-01                                 |
| **Modules** | helix-core                                 |
| **JIRA**    | DEPEND-115736                              |

---

## Table of Contents

- [Summary](#summary)
- [Problem Statement](#problem-statement)
- [Goals / Non-Goals](#goals--non-goals)
- [Background](#background)
- [Design](#design)
- [API Changes](#api-changes)
- [Data / State Changes](#data--state-changes)
- [Implementation Plan](#implementation-plan)
- [Testing Strategy](#testing-strategy)
- [Rollout Plan](#rollout-plan)
- [Risks and Mitigations](#risks-and-mitigations)
- [Open Questions](#open-questions)

---

## Summary

When a shared dependency (Kafka, DNS, ...) fails, participants lose sessions or hang in state
transitions. The controller then reacts to the symptom (mass node loss) and can make things worse,
for example promoting replicas that cannot serve. This design adds an opt-in, per-cluster detector
in the controller that pauses the controller (no further state transitions are dispatched) when
configured rules show such a failure. It is generic: customers choose signals, thresholds and
mode in `ClusterConfig`; default is OFF.

## Problem Statement

```
T0: Dependency outage begins
T1: Many participants lose their sessions / transitions hang
T2: Controller sees mass loss and dispatches failover transitions
T3: Transitions fail or hang, partitions go ERROR / lose top state
```

Operators need the controller to stop acting automatically while humans decide.

## Goals / Non-Goals

### Goals

- Detect dependency-failure patterns from controller-visible data and pause before dispatch.
- Restart-safe: a controller restart or leader change must not reset or fabricate detection windows.
- Configurable per cluster with OFF / LOG_ONLY / ENFORCE so thresholds can be tuned safely.
- Never overwrite an existing operator pause or freeze.

### Non-Goals

- Automatic resume. Release is an operator action.
- Freezing participants or custom actions (the `AutoPauseAction` SPI allows these later).
- REST validation of the new config (follow-up).

## Background

- Pause signal: `PauseSignal` at `CONTROLLER/PAUSE`; a non-freeze signal makes
  `ResourceValidationStage` switch to the management-mode pipeline, which dispatches no state
  transitions.
- Pipeline: `GenericHelixController.createDefaultRegistry`.
- Similar precedent: auto maintenance mode in `BestPossibleStateCalcStage`.

## Design

```mermaid
flowchart LR
  A[CurrentStateComputation] --> B[AutoPauseDetectionStage]
  B -->|no rule fires| C[BestPossibleStateCalc ...]
  B -->|ENFORCE rule fires| D[write PauseSignal + switch to management pipeline]
```

`AutoPauseDetectionStage` (package `org.apache.helix.controller.stages`) runs right after
`CurrentStateComputationStage`:

1. Skip if mode is OFF, a pause already exists (detector state is cleared), now is before
   `AUTO_PAUSE_SUPPRESS_UNTIL_MS`, or controller data is unhealthy (manager disconnected or no live
   instances), so a controller-side ZK problem never looks like a mass loss.
2. Build an `AutoPauseSnapshot` from the cache. Partition statistics are computed only if a
   referenced trigger needs them.
3. `AutoPauseDetector` (a pure function) evaluates triggers, then rules.
4. LOG_ONLY: log once per episode. ENFORCE: `PauseAction` creates the `PauseSignal` atomically
   (`createPause`, fails if one exists), clears detector state, and switches pipeline. If the
   write fails the run is aborted (fail closed) and retried on the next run.
5. If a condition is pending, `scheduleOnDemandPipeline` is called so evaluation happens when the
   window elapses even without cluster events.

### Triggers (built in)

| Trigger | Meaning | Window state |
|---|---|---|
| `DOWN_INSTANCES` | % of routable instances offline for at least `durationMs` | derived from ParticipantHistory |
| `FAST_LOSS` | % of instances that went offline within `windowMs` and are still offline | derived |
| `STUCK_TRANSITIONS` | % of live instances whose oldest pending ST message is older than `durationMs` | derived from message timestamps |
| `ERROR_PARTITIONS` | % of partitions with a replica in ERROR for `durationMs` | persisted |
| `MISSING_TOP_STATE` | % of partitions without a top-state replica for `durationMs` | persisted |

Custom triggers implement `AutoPauseTrigger` and register in `AutoPauseTriggerRegistry`.

### Rules

A rule combines triggers with `ALL` or `ANY`; the cluster pauses if any rule fires. Combining a
symptom (`DOWN_INSTANCES`) with a harm signal (`STUCK_TRANSITIONS`) avoids pausing on legitimate
node failures. Effective mode is the most conservative of cluster, rule and contributing trigger.
Unparseable settings turn the trigger/rule OFF.

### Restart safety

Derived triggers recompute from ZK-persisted data. Persisted-window triggers store the breach start
in `/{cluster}/CONTROLLER/AUTO_PAUSE_STATE`, written only on change plus a heartbeat while a
window is open. If the last evaluation is older than the max gap
(`AUTO_PAUSE_MAX_GAP_MS`, default `max(60s, 2 x longest duration)`), the breach start is discarded.

## API Changes

`ClusterConfig` fields: `AUTO_PAUSE_MODE`, `AUTO_PAUSE_SUPPRESS_UNTIL_MS`, `AUTO_PAUSE_MAX_GAP_MS`,
map fields `AUTO_PAUSE_TRIGGER.<name>` (`mode, percent, count, durationMs, windowMs`; percent and
count must both hold if both set) and `AUTO_PAUSE_RULE.<name>` (`mode, operator, triggers`).
Example: `dependency_outage = ALL(DOWN_INSTANCES >= 10% for 2m, STUCK_TRANSITIONS >= 5% for 3m)`.

`PauseSignal` gains `AUTO_TRIGGERED` and `AUTO_PAUSE_REASON`.

## Data / State Changes

New znode `/{cluster}/CONTROLLER/AUTO_PAUSE_STATE` (`AutoPauseState`): `BREACH_SINCE` map and
`LAST_EVALUATED_MS`. Absent when no window is open.

## Implementation Plan

1. Model/config: `ClusterConfig`, `PauseSignal`, `AutoPauseState`, `PropertyType`,
   `PropertyPathBuilder`, `PropertyKey` (helix-core). `mvn test -pl helix-core -Dtest=TestClusterConfig`
2. Framework: `org.apache.helix.controller.autopause.*`.
   `mvn test -pl helix-core -Dtest=TestAutoPauseDetector`
3. Stage wiring: `AutoPauseDetectionStage`, `GenericHelixController`.
   `mvn test -pl helix-core -Dtest=TestAutoPauseIntegration`
4. Follow-ups: metrics gauges in `ClusterStatusMonitor`, REST validation, more triggers
   (session churn, error growth).

## Testing Strategy

Unit tests for thresholds, ALL/ANY, mode precedence, persisted windows, gap rule and bad config.
ZK integration test: ENFORCE pauses on mass loss; LOG_ONLY does not.

## Rollout Plan

OFF (default) -> LOG_ONLY, tune thresholds using logs -> ENFORCE per rule. To release: set
`AUTO_PAUSE_SUPPRESS_UNTIL_MS`, verify dependencies, then `enableCluster(true)`.

## Risks and Mitigations

| Risk | Mitigation |
|---|---|
| False-positive pause blocks real failover | Rules combining symptom and harm, LOG_ONLY first |
| Controller ZK problem looks like mass loss | Data-health guard |
| Pause write fails | Fail closed, retry |
| Planned deploys | Instance-operation maintenance markers excluded; suppress-until |

## Open Questions

- Is a stale ExternalView acceptable while paused? In-flight state transitions continue.
- Who releases the pause and what checks run first?
- How does deploy tooling set markers or suppress-until?
