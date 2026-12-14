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
`ClusterConfig`. The trigger interface is an extension point, not yet a customer plug-in mechanism.
It is OFF by default and never overrides an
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
`CurrentStateComputationStage`, in the shared preprocessing pipeline and before
`BestPossibleStateCalcStage`. It must run after current states are computed (the signals depend on
them) and before any transition is computed. Switching to the management-mode pipeline at this
point skips `CustomizedStateComputationStage`, `TopStateHandoffReportStage` and the event's
ExternalView pipeline; this is intended, since a paused cluster dispatches nothing and must not
write ExternalView. The exact position is validated in the stage-wiring PR.

1. Skip if mode is OFF (only the controller's session is tracked, so the default is a no-op and
   enabling auto pause later does not start a settle period). A pause
   already present never reaches this stage: `ResourceValidationStage` runs earlier and switches
   to the management pipeline. An open persisted window is not cleared by an operator pause. If
   the pause lasts longer than the 3 minute evaluation gap the window restarts after resume;
   after a shorter pause it is adopted and continues, so it can count time from before the pause.
   That is accepted: the condition was breached when the pause began and is checked again on
   resume.
   Never evaluate on a disconnected manager or an empty live set; these hard skips are not time-bounded. An empty live set is
   indistinguishable from the controller's own ZooKeeper problem, and with nothing live there is no
   failover to hold back, so a total loss never fires a rule and is intentionally left to
   operators and alerting on the skipped-unhealthy counter. On first evaluation or a session
   change, wait 60 seconds for the view to settle. Repeated session-change skips are bounded to
   five minutes per controller instance when connected and the live set is non-empty; a restart
   resets that bound. Evaluating after the bound risks using an incomplete view.
   If a `SESSION_CHURN` history read fails, that signal is unknown, not healthy. Other rules
   can still fire from known signals; unknown data cannot clear a latch. Retry the failed read.
   Count skipped or unavailable observations and alert on counter increases over a time window.
2. Build an `AutoPauseSnapshot` from the cache. Partition statistics are computed only if a
   referenced trigger needs them.
3. `AutoPauseDetector` (a pure function) evaluates triggers, then rules.
4. LOG_ONLY: log once per episode. ENFORCE: create `PauseSignal` and update `LATCHED_RULES` in
   a single ZooKeeper `multi` transaction, preserving prior latches. An existing pause is never
   overwritten. Switch to the management pipeline after the transaction succeeds or an existing
   pause is observed. If the transaction fails, or reports that a firing rule is already latched
   (a stale decision), the run is aborted without dispatching and re-evaluated. In-flight
   transitions are not cancelled and can complete while paused:
   - Auto pause does **not** set `CANCEL_PENDING_ST`. Cancelling writes one cancellation message
     per pending transition, which is exactly the load this design avoids.
   - If the pause write fails, the run is aborted and **no** transitions are sent (fail closed).
     A retry is scheduled. This only prevents dispatch in that run; a failed write does not create
     a durable pause and cannot guarantee protection across a controller restart. Alert on repeated
     write failures. If a transaction response is ambiguous, read back the pause before retrying.
   The controller checks leadership and session before evaluation and again before firing. The
   transaction also requires the controller LEADER znode to be unchanged since it was read just
   before the write, so a controller whose leader node was removed cannot write a pause. In normal
   operation the LEADER znode is ephemeral and disappears only when its owner's session ends, after
   which ZooKeeper rejects that controller's writes; the remaining race needs the node to be
   removed and re-created by hand while the old session is alive (a re-created node starts at
   version 0 again, so the version check does not catch it). This design accepts that a former
   leader may then pause the cluster unnecessarily; an operator must resume it.
5. If a condition is pending or a rule remains latched after resume, `scheduleOnDemandPipeline`
   requests another evaluation, at most 10 seconds later, even without cluster events.

### Timing constants

None of these is configurable except through each trigger's `durationMs` and `windowMs`.

| Value | Purpose |
|---|---|
| 60 s | Settle period: no evaluation after the controller's session changes, including its first run |
| 5 min | Longest continuous skipping after repeated session changes; after that it evaluates anyway |
| 10 s | Longest interval between re-evaluations while a window is pending or a rule is latched |
| 60 s | Heartbeat: `LAST_EVALUATED_MS` is refreshed this often while a persisted window is open |
| 3 min | Longest age of the last evaluation for which a new controller adopts a persisted window |
| 30 s | Cache of the session history reads used by `SESSION_CHURN` |
| 5 min | Floor for `STUCK_TRANSITIONS` `durationMs` |
| largest `durationMs` or `windowMs` of a rule's triggers, at least 10 s, at least 5 min with `STUCK_TRANSITIONS` | Clear period before a latched rule can fire again |

Worst cases:

- After a controller failover, a rule whose instances have already been offline longer than its
  `durationMs` can fire about when the new controller's settle period ends: roughly 60 seconds
  after it starts evaluating, plus the time ZooKeeper takes to notice the old leader is gone
  (about the session timeout, 30 seconds by default). A persisted window that is not adopted
  needs its full `durationMs` again, counted from the end of the settle period.
- After a resume, a latched rule can fire again only once its condition has been clear for the
  clear period.

### Triggers (built in)

| Trigger | Meaning | Window state |
|---|---|---|
| `DOWN_INSTANCES` | % of routable instances offline for at least `durationMs` | derived from ParticipantHistory |
| `FAST_LOSS` | % of instances that went offline within `windowMs` and are still offline | derived |
| `SESSION_CHURN` | % of instances with at least `minLosses` (default 5, 1..20) session starts within `windowMs`, whether or not they are online now | derived from ParticipantHistory |
| `STUCK_TRANSITIONS` | % of live instances whose oldest participant-read pending ST message has been READ for at least `durationMs` (minimum 5 minutes) | derived from message read timestamps |
| `ERROR_PARTITIONS` | % of partitions with a replica in ERROR for `durationMs` | persisted |
| `MISSING_TOP_STATE` | % of partitions without a top-state replica for `durationMs`; resources that are disabled or have no ideal state are not counted | persisted |

Instances without a known offline timestamp, for example instances that are live but disabled,
are in the `DOWN_INSTANCES` population but do not count toward `DOWN_INSTANCES` or `FAST_LOSS`
firing, because their outage age is unknown. They do not count for latch recovery either, so a
batch of disabled instances cannot keep a latch from releasing.

`AutoPauseTrigger` and its registry are internal extension points. Customer registration and
deployment of custom implementations are not supported by the standard controller in this version.

`STUCK_TRANSITIONS` counts a live instance only when its oldest participant-**read** pending state
transition message has been in READ for at least `durationMs`, measured from `READ_TIMESTAMP`.
NEW messages and READ messages without a usable read timestamp are excluded. It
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
  exceeds its limit, with no duration. Maintenance normally enters first when the controller
  observes the incident as it develops. If instances have already been offline for the whole
  pause duration on the first evaluation, pause can fire first. Detection is not gated on
  maintenance (this stage checks only for a `PAUSE` signal), so it keeps running, and pause fires once its own threshold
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
flapping may never breach them. `SESSION_CHURN` targets this directly: it counts repeated
session starts per instance within `windowMs`, regardless of the current online state. Its data
source is the participant-written session history (`ParticipantHistory` online timestamps, capped
at 20 entries per instance). This is best effort and can undercount, because a participant's
write on reconnect can itself fail during the outage. There is no controller-side source in v1.
An alternative is to count session id changes per live instance in the controller's memory, which
needs no ZooKeeper read and does not depend on the participant's write. It is not used because the
counts are lost on a leader change and flaps between two cache refreshes are missed; it could be
added later as the primary source, with `ParticipantHistory` as the cross-check after a failover.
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
`/{cluster}/CONTROLLER/AUTO_PAUSE_STATE`. While a window is open the controller writes a
heartbeat once the last write is 60 seconds old. A new controller adopts a stored window only if
the last evaluation is at most 3 minutes old; otherwise the window restarts. The limit is sized
for a leader failover, not for the window length: it covers the old leader's last heartbeat (up
to 60 seconds), the time to notice that it is gone (about the ZooKeeper session timeout) and the
new controller's 60 second settle period. A longer controller outage cannot make a condition look
continuous. These writes add ZooKeeper load during an outage and should be monitored.

- A failed state read, or a failed write that opens or closes a window or changes a latch, aborts
  this pipeline run and schedules a retry. There is no in-memory fallback for an unpersisted window.
  A failed heartbeat-only write is logged and counted and the run continues: nothing a later
  controller relies on changed, and enough consecutive failures only make a later controller
  discard the window.
- Detection runs that are skipped as unhealthy neither write nor clear a window.
- A new leader reads the stored breach start and re-checks the condition. If the last evaluation
  is within the 3 minute gap, it can adopt that start; otherwise it starts a new window. A
  condition that cleared and returned within that gap can still be counted as continuously
  breached, even for an `ALL` rule combining a derived trigger.
- Clock skew: the stored start is a wall-clock time written by one leader and read by another.
  Windows are minutes long and controller clocks are assumed NTP-synced to within seconds, so
  skew is negligible.

### Resume and re-arm

Derived triggers recompute from ZooKeeper history, so after `enableCluster(true)` an ongoing
outage would match the same rule again and undo the resume. To prevent this:

- When a rule fires, all enforced rules breached at that moment are written to `LATCHED_RULES`
  atomically with the pause. The state update is version-checked so it does not overwrite
  concurrent latch changes. If a firing rule is already latched when the transaction is prepared,
  the decision is stale and the controller retries evaluation rather than re-pausing after resume.
- A latched rule cannot fire again until its underlying condition has been clear across healthy
  observations for the clear
  period: the largest `durationMs` or `windowMs` among its triggers (at least 10 seconds, and at
  least five minutes when `STUCK_TRANSITIONS` is used).
  Clearing earlier would let derived triggers, which are computed from offline timestamps,
  re-fire immediately. A returning condition, unhealthy observation, long evaluation gap, session
  change, or observed leader change resets the clear period. For `FAST_LOSS`, recovery additionally
  requires the current down count to fall below the configured threshold; an expired loss window
  alone is not recovery. For `STUCK_TRANSITIONS`, pending READ messages count toward the recovery
  check even before their ages reach the firing threshold; this can delay re-arming during normal
  transition activity. A removed or switched-OFF rule loses its latch on evaluation.
  The latch survives restarts and leader changes because
  it is persisted, and is never cleared by pause or resume itself.
- Other rules that were not latched are unaffected, so a new, different failure can still pause
  the cluster.
- Consequence, stated explicitly: after resume, if the same rule's outage continues or worsens,
  the cluster is not re-paused automatically. Operators who want to hold the cluster can pause it
  manually. This also gives operators a deliberate way to allow failover during a partial outage:
  resume, and the latched rule stays quiet until the condition clears. Setting the mode to OFF is
  not required.

## API Changes

`ClusterConfig` fields: `AUTO_PAUSE_MODE` (default `OFF`), map fields `AUTO_PAUSE_TRIGGER.<name>` (`mode, percent, count, durationMs, windowMs, minLosses`; percent and
count must both hold if both set) and `AUTO_PAUSE_RULE.<name>` (`mode, operator, triggers`).
Example: `dependency_outage = ALL(DOWN_INSTANCES >= 10% for 2m, STUCK_TRANSITIONS >= 5% for 5m)`.

For 100 routable instances, `DOWN_INSTANCES` with `count=20,durationMs=300000` fires when 20
instances have **each** been down for five minutes. `FAST_LOSS` with
`count=20,windowMs=300000` fires when 20 instances went down within the last five minutes and
are still down. These are different policies.

For example, the following `ClusterConfig` ZNRecord enables the sustained-loss policy:

```json
{
  "simpleFields": {
    "AUTO_PAUSE_MODE": "ENFORCE"
  },
  "mapFields": {
    "AUTO_PAUSE_TRIGGER.DOWN_INSTANCES": {
      "mode": "ENFORCE",
      "count": "20",
      "durationMs": "300000"
    },
    "AUTO_PAUSE_RULE.sustained_loss": {
      "mode": "ENFORCE",
      "operator": "ANY",
      "triggers": "DOWN_INSTANCES"
    }
  }
}
```

For the recent-loss policy instead, use `AUTO_PAUSE_TRIGGER.FAST_LOSS` with `count=20` and
`windowMs=300000`, and reference `FAST_LOSS` from the rule. `DOWN_INSTANCES` and `FAST_LOSS`
use the number of routable configured instances as their percentage denominator;
`STUCK_TRANSITIONS` uses enabled live instances, and partition signals use the computed partition
count. A zero denominator does not breach. Percent must be finite and between 0 and 100; count
must be positive; durations and windows must be non-negative. `FAST_LOSS` and `SESSION_CHURN`
require a positive `windowMs`. Invalid settings turn the trigger OFF.
Unknown triggers and invalid enabled trigger or rule settings are logged by the controller.

`PauseSignal` gains `AUTO_TRIGGERED` and `AUTO_PAUSE_REASON`.

REST cluster info (`ClusterInfo`) gains `autoTriggered` (always) and `autoPauseReason` (only when
present) next to `paused`, so an
operator can tell an auto pause from an operator pause and see why it fired.

Metrics (`ClusterStatusMonitor`, next to the existing paused gauge): see Observability.

## Observability

Operators should have these in place before moving a cluster from LOG_ONLY to ENFORCE.
The controller does not check this; ENFORCE pauses as soon as it is configured.

- **Auto vs operator pause:** an `AutoPaused` gauge (0/1) next to the existing paused gauge, plus
  `autoTriggered` and `autoPauseReason` in the REST cluster info.
- **Rule close to firing**, per rule and per trigger, so LOG_ONLY tuning has data:
  - value ratio: observed count or percentage divided by its threshold. If both are configured,
    the lower ratio is reported because both must hold. 1.0 or above means the threshold is reached;
  - window progress: the fraction of the configured duration observed (capped at 1.0). A value
    of -1 means unavailable or not meaningful. These are exposed per rule and trigger.
- **Counters:** would-have-fired (LOG_ONLY), auto pauses triggered (ENFORCE), and detection runs
  skipped because controller data was unhealthy, plus state or pause write failures.

## Data / State Changes

New znode `/{cluster}/CONTROLLER/AUTO_PAUSE_STATE` (`AutoPauseState`): `BREACH_SINCE` map and
`LATCHED_RULES` (rule name to the time its underlying condition first appeared clear, 0 while
not clear), and `LAST_EVALUATED_MS` for the evaluation gap. The state node may remain after
all windows and latches clear.

## Implementation Plan

1. Model/config: `helix-core/src/main/java/org/apache/helix/model/ClusterConfig.java`,
   `PauseSignal.java` and `AutoPauseState.java` (helix-core).
   `mvn test -pl helix-core -am -Dtest=TestClusterConfig -DfailIfNoTests=false -Dsurefire.failIfNoSpecifiedTests=false`
2. Framework: `helix-core/src/main/java/org/apache/helix/controller/autopause/` (helix-core).
   `mvn test -pl helix-core -am -Dtest=TestAutoPauseDetector -DfailIfNoTests=false -Dsurefire.failIfNoSpecifiedTests=false`
3. Stage wiring: `helix-core/src/main/java/org/apache/helix/controller/stages/AutoPauseDetectionStage.java`
   and `controller/GenericHelixController.java` (helix-core).
   `mvn test -pl helix-core -am -Dtest=TestAutoPauseDetectionStage,TestAutoPauseIntegration -DfailIfNoTests=false -Dsurefire.failIfNoSpecifiedTests=false`
4. Observability (helix-core and helix-rest; recommended before ENFORCE): `AutoPaused` gauge, REST `autoTriggered` and
   `autoPauseReason`, per-rule value-ratio and window-progress gauges, and the counters in
   `helix-core/src/main/java/org/apache/helix/monitoring/mbeans/ClusterStatusMonitor.java`.
   `mvn test -pl helix-core -am -Dtest=TestClusterStatusMonitor -DfailIfNoTests=false -Dsurefire.failIfNoSpecifiedTests=false`
   `mvn test -pl helix-rest -am -Dtest=TestClusterInfo,TestClusterAccessor#testClusterInfoShowsAutoPauseReason -DfailIfNoTests=false -Dsurefire.failIfNoSpecifiedTests=false`
5. Follow-ups: REST validation of the new config, more triggers (error growth).

## Testing Strategy

Unit tests for thresholds, ALL/ANY, mode precedence, persisted windows (write on open and close,
a heartbeat every 60 seconds while a window is open, a heartbeat-only write failure being
non-fatal, adoption, and adoption refused when the last evaluation is more than 3 minutes old), `SESSION_CHURN` with flapping instances, metric values and bad config.
ZK integration test: ENFORCE pauses on mass loss; LOG_ONLY does not. Escalation test: the cluster
enters auto maintenance at the `MAX_OFFLINE_INSTANCES_ALLOWED` limit, then auto pause fires when
its stricter threshold is held for its window, while the maintenance signal stays in place.
Also cover an already-mature outage that pauses before maintenance, transaction failures and
ambiguous outcomes, operator-pause races, read failures, observation gaps, leader changes,
restart and resume, NEW versus READ messages, and scheduled retry.

## Rollout Plan

OFF (default) -> LOG_ONLY, tune thresholds using logs and the near-firing gauges -> ENFORCE per
rule. Before moving a cluster to ENFORCE, confirm the observability items (implementation step 4) are
deployed and alerting.

For each healthy evaluation in LOG_ONLY or ENFORCE, the stage reads the LEADER znode for its stat,
checks leadership (another LEADER read), and reads AUTO_PAUSE_STATE. A firing rule and state writes
can require additional reads. When a rule uses SESSION_CHURN, participant histories for routable
configured instances are read in a batch on cache expiry (30 seconds), only when an evaluation
needs them; this is not a periodic timer.

During rollout, compare ZooKeeper read rate and latency, controller pipeline latency, and event
volume against the OFF baseline, including large clusters and SESSION_CHURN if enabled. Analyze
the results before introducing state caching: leader or session changes, ambiguous writes, and
pause transactions all require cache invalidation or reconciliation to avoid stale latches.

### Resume runbook

Auto pause never resumes by itself. Before `enableCluster(true)`:

1. Confirm the dependency (for example ZooKeeper) is healthy and stable, not just reachable.
2. Confirm participants have reconnected and are not flapping.
3. Review the pause reason (`AUTO_PAUSE_REASON`) and the instances and partitions that
   triggered it.
4. Expect a potential burst: on resume, held-back failovers and recoveries can be dispatched,
   which can hit a dependency that has only just recovered. Before resuming, make sure the
   existing throttling (for example `StateTransitionThrottleConfig` limits on recovery and load
   balance transitions) is set conservatively, so the burst is spread out. Where possible, resume
   in stages by raising the limits gradually.
5. After resume, every rule that was breached when the pause fired stays latched until its
   condition clears (see Resume and re-arm), so it will not immediately pause the cluster again.
