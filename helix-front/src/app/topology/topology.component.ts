import { Component, OnDestroy, OnInit } from '@angular/core';
import { ActivatedRoute } from '@angular/router';
import { forkJoin, Subscription } from 'rxjs';

import { HelperService } from '../shared/helper.service';
import { CapacityService } from '../capacity/shared/capacity.service';
import { CapacitySnapshot } from '../capacity/shared/capacity-snapshot.model';
import { percent } from '../capacity/heatmap/heatmap.model';
import { InstanceService } from '../instance/shared/instance.service';
import {
  average,
  buildTopology,
  groupIds,
  KeyUsage,
  TopologyNode,
  TopologyRow,
  visibleRows,
} from './topology.model';

@Component({
  selector: 'hi-topology',
  templateUrl: './topology.component.html',
  styleUrls: [
    '../capacity/capacity-overview/capacity-overview.component.scss',
    './topology.component.scss',
  ],
})
export class TopologyComponent implements OnInit, OnDestroy {
  get hint(): string {
    return (
      `Domains were read at ${this.utc(this.domainsReadAt)}. Capacity, live state and ERROR counts are from the sample taken at ${this.utc(this.updated)}, ` +
      'so an instance moved to another domain after that sample shows its old numbers under the new group. ' +
      'Groups follow the key=value pairs of each instance DOMAIN, in order. Worst is the highest used / max of one instance and average is the group total used over total max; ' +
      'both count unknown usage as unknown, never zero.'
    );
  }

  clusterName: string;
  snapshot: CapacitySnapshot | null = null;
  tree: TopologyNode[] = [];
  rows: TopologyRow[] = [];
  expanded = new Set<string>();
  key = '';
  query = '';
  isLoading = true;
  error = '';
  updated: number | null = null;
  domainsReadAt: number | null = null;

  private sub: Subscription;

  constructor(
    private route: ActivatedRoute,
    private capacity: CapacityService,
    private instances: InstanceService,
    private helper: HelperService,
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
    // The snapshot has state, capacity and ERROR replicas as of one sample and
    // can come from the server cache. The summaries are read now, only for the
    // full domain, so the two times are kept apart and shown.
    this.sub = forkJoin([
      this.capacity.getSnapshot(this.clusterName),
      this.instances.getSummaries(this.clusterName),
    ]).subscribe(
      ([snapshot, summaries]) => {
        const first = !this.snapshot;
        this.snapshot = snapshot;
        if (!snapshot.capacityKeys.includes(this.key)) {
          this.key = snapshot.capacityKeys[0] || '';
        }
        this.tree = buildTopology(
          snapshot.instances,
          new Map(summaries.map((i) => [i.name, i.summary?.domain])),
          snapshot.capacityKeys,
        );
        if (first) {
          this.expanded = new Set(this.tree.map((n) => n.id));
        }
        this.updated = Date.parse(snapshot.generatedAt) || Date.now();
        this.domainsReadAt = Date.now();
        this.render();
        this.isLoading = false;
      },
      (error) => {
        this.error =
          typeof error === 'string' ? error : 'Cannot load the topology.';
        this.isLoading = false;
        this.helper.showError(error);
      },
    );
  }

  setQuery(query: string) {
    this.query = query;
    this.render();
  }

  toggle(node: TopologyNode) {
    if (!this.expanded.delete(node.id)) {
      this.expanded.add(node.id);
    }
    this.render();
  }

  expandAll(open: boolean) {
    this.expanded = new Set(open ? groupIds(this.tree) : []);
    this.render();
  }

  usage(node: TopologyNode): KeyUsage {
    return node.stats.usage[this.key];
  }

  averageText(node: TopologyNode): string {
    return this.pct(average(this.usage(node)));
  }

  utc(time: number | null): string {
    return time === null
      ? ''
      : new Date(time).toISOString().slice(0, 19).replace('T', ' ') + ' UTC';
  }

  pct(ratio: number | null): string {
    return percent(ratio);
  }

  min(a: number, b: number): number {
    return Math.min(a, b);
  }

  trackRow(_index: number, row: TopologyRow): string {
    return row.node.id;
  }

  combinedDomainMatch(node: TopologyNode): string {
    const term = this.query.trim().toLowerCase();
    if (!node.key || !term.includes('=')) return '';
    const domain = `${node.key}=${node.label}`;
    return domain.toLowerCase().includes(term) ? domain : '';
  }

  private render() {
    this.rows = visibleRows(this.tree, this.expanded, this.query);
  }
}
