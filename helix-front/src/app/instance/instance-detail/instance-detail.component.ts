import { Component, OnDestroy, OnInit } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { forkJoin, Subscription } from 'rxjs';
import { finalize } from 'rxjs/operators';

import { Instance, InstanceOperationState } from '../shared/instance.model';
import { HelperService } from '../../shared/helper.service';
import { InstanceService } from '../shared/instance.service';

@Component({
  selector: 'hi-instance-detail',
  templateUrl: './instance-detail.component.html',
  styleUrls: ['./instance-detail.component.scss'],
  providers: [InstanceService],
})
export class InstanceDetailComponent implements OnInit, OnDestroy {
  readonly tabLinks = [
    { label: 'Resources', link: 'resources' },
    { label: 'Diagnostics', link: 'diagnostics' },
    { label: 'Configuration', link: 'configs' },
    { label: 'History', link: 'history' },
  ];

  clusterName: string;
  instanceName: string;
  instance: Instance;
  isLoading = true;

  // an instance that is not in the cluster has no tabs worth opening
  get missing(): boolean {
    return !this.isLoading && !this.instance && !!this.error;
  }
  error = '';
  updated: number | null = null;
  can = false;
  private routeSub: Subscription;
  private requestSub: Subscription;

  constructor(
    protected route: ActivatedRoute,
    protected router: Router,
    protected service: InstanceService,
    protected helperService: HelperService
  ) {}

  ngOnInit() {
    this.service.can().subscribe((data) => (this.can = data));
    // diagnostic links reuse this route with a different instance, so follow the params
    this.routeSub = this.route.params.subscribe((params) => {
      this.clusterName = params.cluster_name;
      this.instanceName = params.instance_name;
      this.instance = null;
      this.updated = null;
      this.loadInstance();
    });
  }

  ngOnDestroy() {
    this.routeSub?.unsubscribe();
    this.requestSub?.unsubscribe();
  }

  refresh() {
    this.loadInstance();
  }

  removeInstance() {
    this.helperService
      .showConfirmation('Are you sure you want to remove this Instance?')
      .then((result) => {
        if (result) {
          this.service.remove(this.clusterName, this.instance.name).subscribe(
            /* happy path */ () => {
              this.helperService.showSnackBar(
                `Instance: ${this.instance.name} removed!`
              );
              this.router.navigate(['..'], { relativeTo: this.route });
            },
            /* error path */ (error) => this.helperService.showError(error),
            /* onComplete */ () => (this.isLoading = false)
          );
        }
      });
  }

  enableInstance() {
    this.setInstanceState('ENABLE');
  }

  disableInstance() {
    this.setInstanceState('DISABLE');
  }

  evacuateInstance() {
    this.setInstanceState('EVACUATE');
  }

  setInstanceState(targetState: InstanceOperationState) {
    const stateLabel =
      targetState === 'ENABLE'
        ? 'Enable'
        : targetState === 'DISABLE'
        ? 'Disable'
        : targetState === 'EVACUATE'
        ? 'Evacuate'
        : targetState;

    this.helperService
      .showInput(
        `${stateLabel} Instance`,
        `Please provide a reason for changing the state of ${this.instance.name} to ${targetState}:`,
        {
          reason: {
            label: 'Reason',
            type: 'input',
          },
        }
      )
      .then((result) => {
        if (result && result.reason && result.reason.value) {
          this.applyOperation(
            this.clusterName,
            this.instance.name,
            targetState,
            result.reason.value,
            'USER'
          );
        }
      });
  }

  // The page is reused for another instance when a diagnostics link is followed, so a write is
  // tied to the cluster and instance it was started for, and nothing is shown for another one.
  private isShowing(clusterName: string, instanceName: string): boolean {
    return (
      this.clusterName === clusterName && this.instanceName === instanceName
    );
  }

  // helix-rest answers 200 even when an operation of another source keeps holding the instance,
  // for example the ADMIN one a Force leaves behind, so read it back instead of trusting the 200
  private applyOperation(
    clusterName: string,
    instanceName: string,
    targetState: InstanceOperationState,
    reason: string,
    source: 'USER' | 'ADMIN'
  ) {
    this.isLoading = true;
    this.service
      .setInstanceOperation(
        clusterName,
        instanceName,
        targetState,
        reason,
        source
      )
      .subscribe(
        () =>
          this.readBack(clusterName, instanceName, targetState, reason, source),
        (error) => {
          if (this.isShowing(clusterName, instanceName)) {
            this.isLoading = false;
          }
          this.helperService.showError(error);
        }
      );
  }

  private readBack(
    clusterName: string,
    instanceName: string,
    targetState: InstanceOperationState,
    reason: string,
    source: 'USER' | 'ADMIN'
  ) {
    this.service
      .get(clusterName, instanceName)
      .pipe(
        finalize(() => {
          if (this.isShowing(clusterName, instanceName)) {
            this.isLoading = false;
          }
        })
      )
      .subscribe(
        (instance) => {
          if (!this.isShowing(clusterName, instanceName)) {
            return;
          }
          this.instance = instance;
          this.updated = Date.now();
          if (instance.operationState === targetState) {
            this.helperService.showSnackBar(
              `Instance ${instance.name} state changed to ${targetState}`
            );
            return;
          }
          const held = `Instance ${instance.name} accepted ${targetState} but is still ${instance.operationState}.`;
          // Only ENABLE can be held by another source: any other operation is placed last and so
          // takes over. ADMIN does not undo a legacy HELIX_ENABLED=false either.
          if (source === 'USER' && targetState === 'ENABLE') {
            this.offerAdminOverride(clusterName, instance, reason, held);
          } else {
            this.helperService.showError(
              source === 'ADMIN'
                ? `${held} It is still held after being applied as ADMIN.`
                : `${held} Something other than an operation, such as the legacy HELIX_ENABLED flag, keeps it there.`
            );
          }
        },
        () =>
          this.helperService.showError(
            `${targetState} was applied to ${instanceName}, but its new state could not be read. Refresh to check it.`
          )
      );
  }

  // Helix takes the logical ID from the DOMAIN value of the topology's end node, the last segment
  // of the cluster's TOPOLOGY, and from the instance name when the DOMAIN has none. A cluster that
  // is not topology aware has no shared logical IDs.
  private endNodeKey(clusterConfig: any): string {
    const fields = clusterConfig?.simpleFields || {};
    let key = 'INSTANCE';
    if (String(fields.TOPOLOGY_AWARE_ENABLED).toLowerCase() === 'true') {
      for (const segment of (fields.TOPOLOGY || '').trim().split('/')) {
        if (segment) {
          key = segment;
        }
      }
    }
    return key;
  }

  private logicalId(instance: Instance, key: string): string {
    for (const pair of (instance.summary?.domain || '').split(',')) {
      const at = pair.indexOf('=');
      if (at > 0 && pair.slice(0, at).trim() === key) {
        return pair.slice(at + 1).trim();
      }
    }
    return instance.name;
  }

  // ADMIN overrides every other operation, so it is never offered for an instance that shares a
  // logical ID, nor when that or the topology cannot be read. A swap is not resolved from here.
  private offerAdminOverride(
    clusterName: string,
    instance: Instance,
    reason: string,
    held: string
  ) {
    const name = instance.name;
    forkJoin([
      this.service.getSummaries(clusterName),
      this.service.getClusterConfig(clusterName),
    ]).subscribe(
      ([instances, clusterConfig]) => {
        if (!this.isShowing(clusterName, name)) {
          return;
        }
        const me = instances.find((i) => i.name === name);
        if (!me) {
          this.helperService.showError(
            `${held} It is not in the instance list, so it is not overridden.`
          );
          return;
        }
        const key = this.endNodeKey(clusterConfig);
        const mine = this.logicalId(me, key);
        if (
          instances.some(
            (i) => i.name !== name && this.logicalId(i, key) === mine
          )
        ) {
          this.helperService.showError(
            `${held} It shares its logical ID (${key}=${mine}) with another instance, so it cannot be overridden here. Finish or cancel the swap first.`
          );
          return;
        }
        this.confirmAdminOverride(clusterName, me, reason, held);
      },
      () =>
        this.helperService.showError(
          `${held} Whether it shares a logical ID with another instance could not be checked, so it is not overridden.`
        )
    );
  }

  private confirmAdminOverride(
    clusterName: string,
    instance: Instance,
    reason: string,
    held: string
  ) {
    const operations = (instance.summary?.instanceOperations || [])
      .map(
        (op) =>
          `${op.operation} set by ${op.source}` +
          (op.reason ? ` (${op.reason})` : '')
      )
      .join('; ');
    this.helperService
      .showConfirmation(
        `${held} ENABLE as ADMIN erases every operation on this instance` +
          (operations ? `: ${operations}.` : '.') +
          ' Apply it?',
        'ENABLE is being overridden',
        'ENABLE as ADMIN'
      )
      .then((confirmed) => {
        if (confirmed && this.isShowing(clusterName, instance.name)) {
          this.applyOperation(
            clusterName,
            instance.name,
            'ENABLE',
            reason,
            'ADMIN'
          );
        }
      });
  }

  protected loadInstance() {
    // drop an in-flight read so a slow old response cannot overwrite a newer one
    this.requestSub?.unsubscribe();
    this.isLoading = true;
    this.error = '';
    this.requestSub = this.service
      .get(this.clusterName, this.instanceName)
      .pipe(finalize(() => (this.isLoading = false)))
      .subscribe(
        /* happy path */ (instance) => {
          this.instance = instance;
          this.updated = Date.now();
        },
        /* error path */ (error) => {
          this.instance = undefined;
          this.error =
            typeof error === 'string' ? error : 'Cannot load this instance.';
        }
      );
  }
}
