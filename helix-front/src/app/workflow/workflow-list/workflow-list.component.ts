import { Component, OnInit, ViewChild } from '@angular/core';
import { Router, ActivatedRoute } from '@angular/router';

import { Settings } from '../../core/settings';
import { WorkflowService } from '../shared/workflow.service';
import { DatatableComponent } from '@swimlane/ngx-datatable';

interface WorkflowRow {
  name: string;
}

@Component({
  selector: 'hi-workflow-list',
  templateUrl: './workflow-list.component.html',
  styleUrls: ['./workflow-list.component.scss'],
})
export class WorkflowListComponent implements OnInit {
  @ViewChild('workflowsTable', { static: false })
  table: DatatableComponent;

  isLoading = true;
  error = '';
  updated: number | null = null;
  clusterName: string;
  allWorkflowRows: WorkflowRow[] = [];
  workflowRows: WorkflowRow[] | null = null;
  query = '';
  // the table's sort and page live here because a query that matches nothing
  // removes the table; a new query or sort returns to page one
  sorts = [{ prop: 'name', dir: 'asc' }];
  offset = 0;

  headerHeight = Settings.tableHeaderHeight;
  rowHeight = Settings.tableRowHeight;

  constructor(
    private router: Router,
    private route: ActivatedRoute,
    private workflowService: WorkflowService
  ) {}

  ngOnInit() {
    if (this.route.parent) {
      this.clusterName = this.route.parent.snapshot.params['name'];
      this.load();
    }
  }

  get emptyText(): string {
    return this.allWorkflowRows.length
      ? 'No workflows match this filter.'
      : 'There are no workflows in this cluster.';
  }

  load() {
    this.isLoading = true;
    this.error = '';
    this.workflowService.getAll(this.clusterName).subscribe(
      (workflows) => {
        this.allWorkflowRows = workflows.map((workflowName) => {
          return {
            name: workflowName,
          };
        });
        this.applyFilter();
        this.updated = Date.now();
      },
      (error) => {
        // the REST API returns an empty list when there are no workflows, so
        // any failure, including a 404, is reported instead of shown as empty
        this.error =
          typeof error === 'string' ? error : 'Cannot load workflows.';
        this.isLoading = false;
      },
      () => (this.isLoading = false)
    );
  }

  setQuery(query: string) {
    this.query = query;
    this.offset = 0;
    this.applyFilter();
  }

  private applyFilter() {
    const q = this.query.trim().toLowerCase();
    this.workflowRows = this.allWorkflowRows.filter(
      (row) => !q || row.name.toLowerCase().includes(q),
    );
  }

  // Disable table row selection using the
  // selectCheck option of the
  // <ngx-datatable></ngx-datatable> element
  checkSelectable(_event) {
    return false;
  }
}
