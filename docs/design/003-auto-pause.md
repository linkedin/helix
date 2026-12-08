# Controller Auto Pause on Dependency Failures

---

## Table of Contents

- [Summary](#summary)
- [Problem Statement](#problem-statement)
- [Goals / Non-Goals](#goals--non-goals)
- [Background](#background)
- [Design](#design)
- [API Changes](#api-changes)
- [Observability](#observability)
- [Data / State Changes](#data--state-changes)
- [Implementation Plan](#implementation-plan)
- [Testing Strategy](#testing-strategy)
- [Rollout Plan](#rollout-plan)

---

## Summary

Helix reacts to participant failures by rebalancing: it detects lost sessions or failed transitions
and dispatches further state transitions. This works for isolated failures, but when the cause is a
dependency shared by many participants, the controller's automatic reaction can amplify the
incident instead of containing it.

This design adds an opt-in, per-cluster auto pause mechanism. It evaluates configurable rules over
controller-visible signals (for example the fraction of instances offline, stuck transitions,
partitions in ERROR, partitions without a top state). When a rule fires, the controller pauses
before dispatching further state transitions, so operators can investigate first.

The mechanism is generic: signals, thresholds and mode (OFF / LOG_ONLY / ENFORCE) are defined in
`ClusterConfig`, and custom triggers can be plugged in. It is OFF by default and never overrides an
existing operator pause or freeze.

## Problem Statement

A shared external dependency becoming unavailable is one example:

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
- Restart-safe: a controller restart or leader change must not fabricate a detection window out of
  nothing. A window adopted from a previous leader may overcount by a bounded amount (see
  Restart safety).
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

### Why pause, not maintenance mode

Maintenance mode still sends recovery transitions, which are ZooKeeper writes during the outage.
Pause stops all of them, which is the point of this design. Trade-offs while paused:

- No failover happens until an operator resumes.
- ExternalView is not recomputed: the management-mode pipeline (`createManagementModeRegistry`) has
  no `ExternalViewComputeStage`, so spectators see an out-of-date view. It also means no
  ExternalView writes, which reduces ZooKeeper load.

## Design

```mermaid
flowchart LR
  A[CurrentStateComputation] --> B[AutoPauseDetectionStage]
  B -->|no rule fires| C[BestPossibleStateCalc ...]
  B -->|ENFORCE rule fires| D[write PauseSignal + switch to management pipeline]
```

`AutoPauseDetectionStage` (package `org.apache.helix.controller.stages`) runs after
`CurrentStateComputationStage`, as the last stage of the shared preprocessing pipeline and before
`BestPossibleStateCalcStage`. It must run after current states are computed (the signals depend on
them) and before any transition is computed. Switching to the management-mode pipeline at this
point skips `CustomizedStateComputationStage`, `TopStateHandoffReportStage` and the event's
ExternalView pipeline; this is intended, since a paused cluster dispatches nothing and must not
write ExternalView. The exact position is validated in the stage-wiring PR.

1. Skip if mode is OFF, a pause already exists (detector state is cleared), or controller data is
   unhealthy. Unhealthy means the manager is disconnected, there are no live instances, the
   controller's ZK session id changed within the last 60 seconds (session expiry or a new
   controller instance; the first run of a controller instance counts as a change because its
   cache was just loaded), or the ParticipantHistory read needed by `SESSION_CHURN` failed. The
   stage can observe the session id only; it cannot observe leadership changes or cache refresh
   age, so those are not used. The pipeline is event driven, so no refresh interval exists to
   compare against. A skip schedules an on-demand run for when the settle period ends. Skipping
   is bounded to 5 minutes of continuous skipping, after which detection resumes. Trade-off:
   during ZK flapping, detection can be delayed by up to that bound. While data is unhealthy,
   open breach windows are not advanced or discarded by this run. Each skip increments the
   `AutoPauseSkippedUnhealthy` counter; alert on it staying non-zero, since it means detection
   is blind.
2. Build an `AutoPauseSnapshot` from the cache. Partition statistics are computed only if a
   referenced trigger needs them.
3. `AutoPauseDetector` (a pure function) evaluates triggers, then rules.
4. LOG_ONLY: log once per episode. ENFORCE: `PauseAction` creates the `PauseSignal` atomically
   (`createPause`, fails if one exists), clears detector state, and switches pipeline. The
   ENFORCE path must not add ZooKeeper load:
   - Auto pause does **not** set `CANCEL_PENDING_ST`. Cancelling writes one cancellation message
     per pending transition, which is exactly the load this design avoids.
   - If the pause write fails, the run is aborted and **no** transitions are sent (fail closed).
     It is retried on the next run. The fallback is never "send transitions anyway".
5. If a condition is pending, `scheduleOnDemandPipeline` is called so evaluation happens when the
   window elapses even without cluster events.

### Triggers (built in)

| Trigger | Meaning | Window state |
|---|---|---|
| `DOWN_INSTANCES` | % of routable instances offline for at least `durationMs` | derived from ParticipantHistory |
| `FAST_LOSS` | % of instances that went offline within `windowMs` and are still offline | derived |
| `SESSION_CHURN` | % of instances with at least `minLosses` (default 5, 1..20) session starts within `windowMs`, whether or not they are online now | derived from ParticipantHistory |
| `STUCK_TRANSITIONS` | % of live instances whose oldest pending ST message is older than `durationMs` | derived from message timestamps |
| `ERROR_PARTITIONS` | % of partitions with a replica in ERROR for `durationMs` | persisted |
| `MISSING_TOP_STATE` | % of partitions without a top-state replica for `durationMs` | persisted |

Custom triggers implement `AutoPauseTrigger` and register in `AutoPauseTriggerRegistry`.

`STUCK_TRANSITIONS` counts a live instance only when its oldest pending state transition message
is **read** by the participant (delivered, not still NEW) and older than `durationMs`. It
excludes task-framework messages. Throttled messages are never written to ZooKeeper, so they are
not visible to this trigger at all. Because a long legitimate transition (a large bootstrap) is
indistinguishable from a hung one, `durationMs` has a floor of 5 minutes: smaller values are
raised to it. The message `TIMEOUT` is usually unset (default -1), so set `durationMs` above the
state transition timeout when one is configured. Counting old NEW messages with a separate
threshold is deferred to a follow-up. Rules should pair it with a symptom trigger such as
`DOWN_INSTANCES` rather than use it alone.

Interaction with other mechanisms:

- `MAX_OFFLINE_INSTANCES_ALLOWED` auto maintenance: maintenance is the early response and auto
  pause is the escalation. Auto maintenance enters on the first pipeline run where the count
  exceeds its limit, with no duration. A windowed pause rule (`durationMs` > 0) cannot fire on
  that run, so maintenance is entered first. Detection is not gated on maintenance (this stage
  checks only for a `PAUSE` signal), so it keeps running, and pause fires once its own threshold
  is held for its window. Example: maintenance at more than 10 instances unable to take ONLINE
  replicas, and an auto pause rule at 20 instances down for 5 minutes.
  - Pause thresholds should be stricter than the maintenance limit, so that pause is reached
    only after maintenance. This is a recommendation and is not validated.
  - `DOWN_INSTANCES` counts the same population as the maintenance budget
    (`getInstancesUnableToAcceptOnlineReplicas`), so the two thresholds are comparable.
  - If a rule with `durationMs` of 0 is stricter than the limit, both can fire on the same run;
    this stage runs before `BestPossibleStateCalcStage`, so pause wins.
  - While paused, the cluster runs the management-mode pipeline, which has no
    `MaintenanceRecoveryStage`. Auto exit from maintenance does not run until the pause is
    released. The maintenance signal is left in place.
- Operator-entered maintenance: detection also runs, because it does not look at the maintenance
  signal. An operator who wants no auto pause during maintenance sets `AUTO_PAUSE_MODE` to `OFF`.
- Frozen instances: they are excluded from the routable-instance denominator of `DOWN_INSTANCES`
  and `FAST_LOSS`, and do not count as stuck.

Flapping: ZooKeeper trouble often makes participants lose and regain sessions rather than go
cleanly offline. `DOWN_INSTANCES` and `FAST_LOSS` count only instances that are offline, so pure
flapping may never breach them. `SESSION_CHURN` targets this directly: it counts repeated session
session starts per instance within `windowMs`, regardless of the current online state. Its data
source is the participant-written session history (`ParticipantHistory` online timestamps, capped
at 20 entries per instance). This is best effort and can undercount, because a participant's
write on reconnect can itself fail during the outage. There is no controller-side source in v1.
It writes no state but needs one ZooKeeper read per instance: the reads are batched, cached for
30 seconds, and performed only when a rule references `SESSION_CHURN`. `minLosses` defaults to 5
and must be within 1..20 (otherwise the trigger is OFF); `windowMs` is required. It is subject to
the same unhealthy-data guard as the other triggers.

### Rules

A rule combines triggers with `ALL` or `ANY`; the cluster pauses if any rule fires. Combining a
symptom (`DOWN_INSTANCES`) with a harm signal (`STUCK_TRANSITIONS`) avoids pausing on legitimate
node failures. Effective mode is the most conservative of cluster, rule and contributing trigger.
Unparseable settings turn the trigger/rule OFF.

### Restart safety

Derived triggers recompute from ZK-persisted data. Persisted-window triggers
(`ERROR_PARTITIONS`, `MISSING_TOP_STATE`) store the breach start in
`/{cluster}/CONTROLLER/AUTO_PAUSE_STATE` and write **only on change**: once when a breach opens and
once when it clears. There is no heartbeat, so detection adds no ZooKeeper writes while a window
is merely open, which matters because mass loss already causes a burst of `ParticipantHistory`
writes (`BaseControllerDataProvider#updateOfflineInstanceHistory`) while ZooKeeper is struggling.
That is at most two small writes per breach episode.

- Write failures are best-effort: they are logged, never abort the pipeline and never block a
  pause. The window then lives in memory only, so a leader change restarts it. This can only delay
  a pause, never cause one.
- Detection runs that are skipped as unhealthy neither write nor clear a window.
- A new leader reads the stored breach start and re-checks the condition on its first healthy
  run. If the condition no longer holds, the start is discarded; if it holds, the start is adopted.
  Adopted starts older than `3 x durationMs` are ignored and the window restarts, so a stale entry
  (the old leader died before recording that the condition cleared, and it returned much later)
  cannot cause an immediate pause. Adoption is logged.
- Residual risk: if the condition cleared and returned while no leader was watching, an adopted
  window can overcount by up to the cap, so a pause may come earlier than `durationMs`. A rule
  that combines a persisted trigger with a derived one using `ALL` is not exposed to this,
  because the derived trigger needs its own full duration. This is the recommended pattern.
- Clock skew: the stored start is a wall-clock time written by one leader and read by another.
  Windows are minutes long and controller clocks are assumed NTP-synced to within seconds, so
  skew is negligible.

### Resume and re-arm

Derived triggers recompute from ZooKeeper history, so after `enableCluster(true)` an ongoing
outage would match the same rule again and undo the resume. To prevent this:

- When a rule fires, every enforced rule that is breached at that moment is latched: its name is
  recorded in `LATCHED_RULES` in `AUTO_PAUSE_STATE`. The pause is written first, then the latch
  (a few ZooKeeper writes during the outage, both best effort after the pause). The controller
  retries a failed latch write on its next run. If the latch is never written, the only effect is
  that a resume during the same outage pauses again, which is the safe direction. Auto pause
  never creates a latch without a pause.
- A latched rule cannot fire again until its condition has been false continuously for the clear
  period: the largest `durationMs` or `windowMs` among its triggers (at least 10 seconds).
  Clearing earlier would let derived triggers, which are computed from offline timestamps,
  re-fire immediately. A breach during the clear period resets it. A rule that is removed or
  switched OFF in config loses its latch. The latch survives restarts and leader changes because
  it is persisted, and is never cleared by pause or resume itself.
- Other rules that were not latched are unaffected, so a new, different failure can still pause
  the cluster.
- Consequence, stated explicitly: after resume, if the same rule's outage continues or worsens,
  the cluster is not re-paused automatically. Operators who want to hold the cluster can pause it
  manually. This also gives operators a deliberate way to allow failover during a partial outage:
  resume, and the latched rule stays quiet until the condition clears. Setting the mode to OFF is
  not required.

## API Changes

`ClusterConfig` fields: `AUTO_PAUSE_MODE`,
map fields `AUTO_PAUSE_TRIGGER.<name>` (`mode, percent, count, durationMs, windowMs, minLosses`; percent and
count must both hold if both set) and `AUTO_PAUSE_RULE.<name>` (`mode, operator, triggers`).
Example: `dependency_outage = ALL(DOWN_INSTANCES >= 10% for 2m, STUCK_TRANSITIONS >= 5% for 3m)`.

`PauseSignal` gains `AUTO_TRIGGERED` and `AUTO_PAUSE_REASON`.

REST cluster info (`ClusterInfo`) gains `autoTriggered` and `autoPauseReason` next to `paused`, so an
operator can tell an auto pause from an operator pause and see why it fired.

Metrics (`ClusterStatusMonitor`, next to the existing paused gauge): see Observability.

## Observability

Required before any cluster turns on ENFORCE (not a follow-up):

- **Auto vs operator pause:** an `AutoPaused` gauge (0/1) next to the existing paused gauge, plus
  `autoTriggered` and `autoPauseReason` in the REST cluster info.
- **Rule close to firing**, per rule and per trigger, so LOG_ONLY tuning has data:
  - value ratio: the highest observed value divided by its threshold (1.0 or above means the
    threshold is reached);
  - window progress: how long the condition has held divided by `durationMs`.
- **Counters:** would-have-fired (LOG_ONLY), auto pauses triggered (ENFORCE), and detection runs
  skipped because controller data was unhealthy.

## Data / State Changes

New znode `/{cluster}/CONTROLLER/AUTO_PAUSE_STATE` (`AutoPauseState`): `BREACH_SINCE` map and
`LATCHED_RULES` (rule name to the time its condition first became false, 0 while still true).
Absent when no window is open and no rule is latched.

## Implementation Plan

1. Model/config: `ClusterConfig`, `PauseSignal`, `AutoPauseState`, `PropertyType`,
   `PropertyPathBuilder`, `PropertyKey` (helix-core). `mvn test -pl helix-core -Dtest=TestClusterConfig`
2. Framework: `org.apache.helix.controller.autopause.*`.
   `mvn test -pl helix-core -Dtest=TestAutoPauseDetector`
3. Stage wiring: `AutoPauseDetectionStage`, `GenericHelixController`.
   `mvn test -pl helix-core -Dtest=TestAutoPauseIntegration`
4. Observability (required before ENFORCE): `AutoPaused` gauge, REST `autoTriggered` and
   `autoPauseReason`, per-rule value-ratio and window-progress gauges, and the three counters in
   `ClusterStatusMonitor`.
5. Follow-ups: REST validation of the new config, more triggers (error growth).

## Testing Strategy

Unit tests for thresholds, ALL/ANY, mode precedence, persisted windows (write on open and close,
adoption and age cap), `SESSION_CHURN` with flapping instances, metric values and bad config.
ZK integration test: ENFORCE pauses on mass loss; LOG_ONLY does not. Escalation test: the cluster
enters auto maintenance at the `MAX_OFFLINE_INSTANCES_ALLOWED` limit, then auto pause fires when
its stricter threshold is held for its window, while the maintenance signal stays in place.

## Rollout Plan

OFF (default) -> LOG_ONLY, tune thresholds using logs and the near-firing gauges -> ENFORCE per
rule. No cluster moves to ENFORCE until the observability items (implementation step 4) exist.

### Resume runbook

Auto pause never resumes by itself. Before `enableCluster(true)`:

1. Confirm the dependency (for example ZooKeeper) is healthy and stable, not just reachable.
2. Confirm participants have reconnected and are not flapping.
3. Review the pause reason (`AUTO_PAUSE_REASON`) and the instances and partitions that
   triggered it.
4. Expect a burst: on resume, all held-back failovers and recoveries are dispatched at once,
   which can hit a dependency that has only just recovered. Before resuming, make sure the
   existing throttling (for example `StateTransitionThrottleConfig` limits on recovery and load
   balance transitions) is set conservatively, so the burst is spread out. Where possible, resume
   in stages by raising the limits gradually.
5. After resume, the rule that fired stays latched until its condition clears (see Resume and
   re-arm), so it will not immediately pause the cluster again.
