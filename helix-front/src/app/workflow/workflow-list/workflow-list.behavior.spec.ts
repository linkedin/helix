/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { describe, expect, it, jest } from '@jest/globals';
import { of, throwError } from 'rxjs';

import { WorkflowListComponent } from './workflow-list.component';

// each read is returned by one getAll call, in order
function build(...reads: any[]) {
  const route: any = { parent: { snapshot: { params: { name: 'Demo' } } } };
  const router: any = { navigate: jest.fn() };
  const service: any = { getAll: jest.fn() };
  reads.forEach((read) => service.getAll.mockReturnValueOnce(read));
  const component = new WorkflowListComponent(router, route, service);
  component.ngOnInit();
  return component;
}

function names(component: WorkflowListComponent): string[] {
  return component.workflowRows.map((row) => row.name);
}

describe('WorkflowListComponent error and empty states', () => {
  it('maps workflow names to rows on success', () => {
    const component = build(of(['flow-a', 'flow-b']));
    expect(component.workflowRows.length).toBe(2);
    expect(component.workflowRows[0].name).toBe('flow-a');
    expect(component.error).toBe('');
    expect(component.isLoading).toBe(false);
  });

  it('reports a 404 as an error, not an empty list', () => {
    const component = build(throwError('Not Found'));
    expect(component.error).toBe('Not Found');
    expect(component.updated).toBeNull();
    expect(component.isLoading).toBe(false);
  });

  it('surfaces a real failure instead of only logging it', () => {
    const component = build(throwError('HTTP 503'));
    expect(component.error).toBe('HTTP 503');
    expect(component.isLoading).toBe(false);
  });
});

describe('WorkflowListComponent search', () => {
  const workflows = ['Ingest-Daily', 'ingest_hourly', 'Compaction'];

  it('filters by a trimmed, case-insensitive substring of the name', () => {
    const component = build(of(workflows));
    component.setQuery('  INGEST ');
    expect(names(component)).toEqual(['Ingest-Daily', 'ingest_hourly']);
    component.setQuery('pact');
    expect(names(component)).toEqual(['Compaction']);
    component.setQuery('');
    expect(names(component)).toEqual(workflows);
  });

  it('keeps the query across a refresh', () => {
    const component = build(of(workflows), of([...workflows, 'ingest-weekly']));
    component.setQuery('ingest');
    component.load();
    expect(component.query).toBe('ingest');
    expect(names(component)).toEqual([
      'Ingest-Daily',
      'ingest_hourly',
      'ingest-weekly',
    ]);
  });

  it('tells an empty cluster apart from a query that matches nothing', () => {
    const empty = build(of([]));
    expect(empty.workflowRows).toEqual([]);
    expect(empty.emptyText).toBe('There are no workflows in this cluster.');

    const component = build(of(workflows));
    component.setQuery('missing');
    expect(component.workflowRows).toEqual([]);
    expect(component.emptyText).toBe('No workflows match this filter.');
  });
});
