import { Component, OnDestroy, OnInit } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { Subscription } from 'rxjs';
import { finalize, switchMap } from 'rxjs/operators';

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
          this.applyOperation(targetState, result.reason.value, 'USER');
        }
      });
  }

  // helix-rest answers 200 even when a higher priority operation keeps holding the instance, for
  // example the ADMIN one a Force leaves behind, so read it back instead of trusting the 200
  private applyOperation(
    targetState: InstanceOperationState,
    reason: string,
    source: 'USER' | 'ADMIN'
  ) {
    this.isLoading = true;
    this.service
      .setInstanceOperation(
        this.clusterName,
        this.instance.name,
        targetState,
        reason,
        source
      )
      .pipe(
        switchMap(() => this.service.get(this.clusterName, this.instanceName)),
        finalize(() => (this.isLoading = false))
      )
      .subscribe(
        (instance) => {
          this.instance = instance;
          this.updated = Date.now();
          if (instance.operationState === targetState) {
            this.helperService.showSnackBar(
              `Instance ${instance.name} state changed to ${targetState}`
            );
          } else if (source === 'USER') {
            this.offerAdminOverride(targetState, reason, instance);
          } else {
            this.helperService.showError(
              `Instance ${instance.name} is still ${instance.operationState} after ${targetState} was applied as ADMIN.`
            );
          }
        },
        (error) => this.helperService.showError(error)
      );
  }

  private offerAdminOverride(
    targetState: InstanceOperationState,
    reason: string,
    instance: Instance
  ) {
    this.helperService
      .showConfirmation(
        `Instance ${instance.name} accepted ${targetState} but is still ${instance.operationState}. ` +
          'An operation from a higher priority source, such as the ADMIN one a Force leaves behind, is holding it. ' +
          `Apply ${targetState} as ADMIN? ADMIN overrides every other operation on this instance.`,
        `${targetState} is being overridden`,
        `${targetState} as ADMIN`
      )
      .then((confirmed) => {
        if (confirmed) {
          this.applyOperation(targetState, reason, 'ADMIN');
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
