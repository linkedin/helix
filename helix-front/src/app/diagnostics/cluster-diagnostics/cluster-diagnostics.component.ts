import { Component, OnDestroy, OnInit } from '@angular/core';
import { ActivatedRoute } from '@angular/router';
import { forkJoin, Subscription } from 'rxjs';

import { CapacityService } from '../../capacity/shared/capacity.service';
import { InstanceService } from '../../instance/shared/instance.service';
import { ResourceService } from '../../resource/shared/resource.service';
import {
  CATEGORIES,
  Category,
  DiagnosticIssue,
  diagnosticIssues,
  SEVERITIES,
  Severity,
} from '../shared/diagnostic-rules';

@Component({
  selector: 'hi-cluster-diagnostics',
  templateUrl: './cluster-diagnostics.component.html',
  styleUrls: ['./cluster-diagnostics.component.scss'],
})
export class ClusterDiagnosticsComponent implements OnInit, OnDestroy {
  get readTimes(): string {
    const lists = this.listsReadAt
      ? ` Instances and resources were read at ${this.utc(this.listsReadAt)}, so an issue can describe a slightly different moment than its neighbours.`
      : '';
    return (
      `Capacity, live state and ERROR counts are from the sample taken at ${this.utc(this.updated)}, which may be served from cache.${lists} ` +
      'Built from published Helix state only, it does not check application health.'
    );
  }

  readonly severities = SEVERITIES;
  readonly categories = CATEGORIES;
  clusterName: string;
  // null until the first successful read
  issues: DiagnosticIssue[] | null = null;
  severity: Severity | null = null;
  category: Category | null = null;
  query = '';
  isLoading = true;
  error = '';
  updated: number | null = null;
  listsReadAt: number | null = null;

  private sub: Subscription;

  constructor(
    private route: ActivatedRoute,
    private capacityService: CapacityService,
    private instanceService: InstanceService,
    private resourceService: ResourceService,
  ) {}

  ngOnInit() {
    if (this.route.parent) {
      this.clusterName = this.route.parent.snapshot.params['name'];
      this.load();
    }
  }

  ngOnDestroy() {
    this.sub?.unsubscribe();
  }

  load() {
    this.isLoading = true;
    this.error = '';
    this.sub?.unsubscribe();
    this.sub = forkJoin([
      this.capacityService.getSnapshot(this.clusterName),
      this.instanceService.getSummaries(this.clusterName),
      this.resourceService.getSummaries(this.clusterName),
    ]).subscribe(
      ([snapshot, instances, resources]) => {
        this.issues = diagnosticIssues(snapshot, instances, resources);
        this.updated = Date.parse(snapshot.generatedAt) || Date.now();
        this.listsReadAt = Date.now();
        this.isLoading = false;
      },
      (error) => {
        this.error =
          typeof error === 'string' ? error : 'Cannot load diagnostics.';
        this.isLoading = false;
      },
    );
  }

  get visible(): DiagnosticIssue[] {
    return this.matching(this.severity, this.category);
  }

  count(severity: Severity | null, category: Category | null): number {
    return this.matching(severity, category).length;
  }

  // issues matching the severity, the category and the search text
  private matching(
    severity: Severity | null,
    category: Category | null,
  ): DiagnosticIssue[] {
    const q = this.query.trim().toLowerCase();
    return (this.issues || []).filter(
      (issue) =>
        (!severity || issue.severity === severity) &&
        (!category || issue.category === category) &&
        (!q ||
          issue.subject.toLowerCase().includes(q) ||
          issue.title.toLowerCase().includes(q) ||
          issue.detail.toLowerCase().includes(q)),
    );
  }

  utc(time: number | null): string {
    return time === null
      ? ''
      : new Date(time).toISOString().slice(0, 19).replace('T', ' ') + ' UTC';
  }

  categoryLabel(category: Category): string {
    return this.categories.find((c) => c.value === category)?.label || '';
  }

  link(issue: DiagnosticIssue): string[] {
    return ['../', ...issue.link];
  }
}
