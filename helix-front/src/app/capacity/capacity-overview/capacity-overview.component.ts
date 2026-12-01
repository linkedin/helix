import { Component, OnDestroy, OnInit } from '@angular/core';
import { ActivatedRoute } from '@angular/router';
import { Subscription } from 'rxjs';

import { HelperService } from '../../shared/helper.service';
import { CapacityService } from '../shared/capacity.service';
import { ColorMode, percent } from '../heatmap/heatmap.model';
import {
  capacityRatio,
  CapacitySnapshot,
  InstanceCapacity,
} from '../shared/capacity-snapshot.model';

export interface CapacityRow {
  instance: InstanceCapacity;
  // null when used or max is unknown for the selected key
  ratio: number | null;
}

@Component({
  selector: 'hi-capacity-overview',
  templateUrl: './capacity-overview.component.html',
  styleUrls: ['./capacity-overview.component.scss'],
})
export class CapacityOverviewComponent implements OnInit, OnDestroy {
  readonly hint =
    'Used is the sum of WAGED partition weights over the last published external view, not live CPU or disk. ' +
    'Unknown means a weight or capacity could not be read, never zero. Not WAGED resources count toward partition columns only.';
  clusterName: string;
  snapshot: CapacitySnapshot | null = null;
  rows: CapacityRow[] = [];
  key = '';
  topStateOnly = false;
  colorBy: ColorMode = 'load';
  byZone = false;
  view: 'table' | 'heatmap' = 'table';
  tableQuery = '';
  isLoading = true;
  error = '';
  updated: number | null = null;

  private sub: Subscription;

  constructor(
    private route: ActivatedRoute,
    private service: CapacityService,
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
    this.sub = this.service.getSnapshot(this.clusterName).subscribe(
      (snapshot) => {
        this.snapshot = snapshot;
        if (!snapshot.capacityKeys.includes(this.key)) {
          this.key = snapshot.capacityKeys[0] || '';
        }
        this.updated = Date.parse(snapshot.generatedAt) || Date.now();
        this.buildRows();
        this.isLoading = false;
      },
      (error) => {
        this.error =
          typeof error === 'string' ? error : 'Cannot load the capacity snapshot.';
        this.isLoading = false;
        this.helper.showError(error);
      },
    );
  }

  setKey(key: string) {
    this.key = key;
    this.buildRows();
  }

  setTopStateOnly(topStateOnly: boolean) {
    this.topStateOnly = topStateOnly;
    this.buildRows();
  }

  setTableQuery(query: string) {
    this.tableQuery = query;
    this.buildRows();
  }

  min(a: number, b: number): number {
    return Math.min(a, b);
  }

  ratioText(row: CapacityRow): string {
    return percent(row.ratio);
  }

  usedText(row: CapacityRow): string {
    const used = this.usedMap(row.instance)?.[this.key];
    const max = row.instance.max?.[this.key];
    return used == null || max == null ? '' : `${used} / ${max}`;
  }

  private usedMap(instance: InstanceCapacity) {
    return this.topStateOnly ? instance.topStateUsed : instance.used;
  }

  private zoneSearchLabel(zone: string): string {
    const type = this.snapshot?.faultZoneType;
    return type ? `${type} ${zone}` : zone;
  }

  matchingZoneLabel(zone: string | null | undefined): string {
    const value = zone || '';
    const term = this.tableQuery.trim().toLowerCase();
    const label = this.zoneSearchLabel(value);
    return term &&
      !value.toLowerCase().includes(term) &&
      label.toLowerCase().includes(term)
      ? label.trim()
      : value;
  }

  private buildRows() {
    const q = this.tableQuery.trim().toLowerCase();
    const rows = (this.snapshot?.instances || [])
      .filter((i) => {
        if (!q) return true;
        const zoneLabel = this.zoneSearchLabel(i.zone || '');
        return (
          i.name.toLowerCase().includes(q) ||
          zoneLabel.toLowerCase().includes(q)
        );
      })
      .map((instance) => ({
        instance,
        ratio: capacityRatio(instance, this.key, this.topStateOnly),
      }));
    // hottest first, unknown last
    this.rows = rows.sort(
      (a, b) =>
        (b.ratio ?? -1) - (a.ratio ?? -1) ||
        a.instance.name.localeCompare(b.instance.name),
    );
  }
}
