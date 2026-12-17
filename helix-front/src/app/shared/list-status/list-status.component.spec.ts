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

import 'zone.js';
import 'zone.js/dist/zone-testing';

import { Component, NO_ERRORS_SCHEMA } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { describe, expect, it } from '@jest/globals';

import { ListStatusComponent, singular } from './list-status.component';

@Component({
  template: `
    <hi-list-status
      [loading]="loading"
      [error]="error"
      [count]="count"
      [updated]="updated"
    >
      <button hiListStatusActions id="action">Action</button>
      <span id="unmarked">Unmarked</span>
    </hi-list-status>
  `,
})
class HostComponent {
  loading = false;
  error = '';
  count: number | null = null;
  updated: number | null = null;
}

describe('ListStatusComponent actions', () => {
  it.each([
    ['loading', { loading: true }],
    ['failed', { error: 'boom' }],
    ['empty', { count: 0, updated: 1 }],
    ['loaded', { count: 3, updated: 1 }],
  ])('renders only marked actions, before Refresh, when %s', (_, state) => {
    TestBed.configureTestingModule({
      declarations: [HostComponent, ListStatusComponent],
      schemas: [NO_ERRORS_SCHEMA],
    });
    const fixture = TestBed.createComponent(HostComponent);
    Object.assign(fixture.componentInstance, state);
    fixture.detectChanges();

    const root: HTMLElement = fixture.nativeElement;
    const actions = root.querySelector('.list-status .list-status-actions');
    expect(actions.firstElementChild.id).toBe('action');
    expect(actions.lastElementChild.classList.contains('refresh-button')).toBe(
      true,
    );
    expect(root.querySelector('#unmarked')).toBeNull();
  });
});

describe('ListStatusComponent', () => {
  function make(): ListStatusComponent {
    return new ListStatusComponent();
  }

  it('shows the empty state only after a completed load returned zero rows', () => {
    const c = make();
    c.loading = false;
    c.error = '';
    c.count = 0;
    expect(c.showEmpty).toBe(true);
  });

  it('does not show the empty state while loading', () => {
    const c = make();
    c.loading = true;
    c.count = 0;
    expect(c.showEmpty).toBe(false);
  });

  it('does not show the empty state when a load errored', () => {
    const c = make();
    c.loading = false;
    c.error = 'Cannot reach helix-rest.';
    c.count = 0;
    // an error is not an empty success; the two states are mutually exclusive
    expect(c.showEmpty).toBe(false);
  });

  it('does not show the empty state before the first load resolves', () => {
    const c = make();
    c.loading = false;
    c.count = null;
    expect(c.showEmpty).toBe(false);
  });

  it('formats a sampled timestamp in UTC only when there is one', () => {
    const c = make();
    expect(c.sampledAt).toBe('');
    c.updated = Date.UTC(2026, 8, 8, 20, 52, 20);
    expect(c.sampledAt).toBe('2026-09-08 20:52:20 UTC');
  });

  it('emits refresh when asked', () => {
    const c = make();
    let fired = 0;
    c.refresh.subscribe(() => (fired += 1));
    c.refresh.emit();
    expect(fired).toBe(1);
  });

  it('names one item in the singular', () => {
    const c = make();
    c.label = 'partitions';
    c.count = 1;
    expect(c.countLabel).toBe('partition');
    c.count = 2;
    expect(c.countLabel).toBe('partitions');
  });

  it.each([
    ['history entries', 'history entry'],
    ['issues', 'issue'],
    ['instances', 'instance'],
    ['address', 'address'],
  ])('singular(%p) is %p', (plural, one) => {
    expect(singular(plural)).toBe(one);
  });
});
