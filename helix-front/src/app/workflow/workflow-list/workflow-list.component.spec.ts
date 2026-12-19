import 'zone.js';
import 'zone.js/dist/zone-testing';

import { ComponentFixture, TestBed, getTestBed } from '@angular/core/testing';
import {
  BrowserDynamicTestingModule,
  platformBrowserDynamicTesting,
} from '@angular/platform-browser-dynamic/testing';
import { NO_ERRORS_SCHEMA } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { ActivatedRoute, Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';
import { NgxDatatableModule } from '@swimlane/ngx-datatable';
import { beforeEach, describe, expect, it } from '@jest/globals';
import { of } from 'rxjs';

import { WorkflowListComponent } from './workflow-list.component';
import { WorkflowService } from '../shared/workflow.service';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ListStatusComponent } from '../../shared/list-status/list-status.component';
import { SearchMatchComponent } from '../../shared/search-match.component';

describe('WorkflowListComponent', () => {
  let component: WorkflowListComponent;
  let fixture: ComponentFixture<WorkflowListComponent>;

  beforeEach(() => {
    TestBed.configureTestingModule({
      imports: [HttpClientTestingModule, RouterTestingModule],
      declarations: [WorkflowListComponent],
      providers: [WorkflowService],
      schemas: [
        /* avoid importing modules */
        NO_ERRORS_SCHEMA,
      ],
    }).compileComponents();
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(WorkflowListComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should be created', () => {
    expect(component).toBeTruthy();
  });
});

describe('WorkflowListComponent search box', () => {
  // 25 workflows match 'flow': two pages of 20
  const workflows = [
    ...Array.from({ length: 25 }, (_, i) => `flow-${i}`),
    'job-a',
    'job-b',
  ];
  let fixture: ComponentFixture<WorkflowListComponent>;

  function search(text: string) {
    const input = fixture.nativeElement.querySelector('input[type="search"]');
    input.value = text;
    input.dispatchEvent(new Event('input'));
    fixture.detectChanges();
  }

  function rowCount(): number {
    return fixture.nativeElement.querySelectorAll('datatable-body-row').length;
  }

  function firstRow(): string {
    return fixture.nativeElement
      .querySelector('datatable-body-row a')
      .textContent.trim();
  }

  function click(selector: string, text?: string) {
    const elements: HTMLElement[] = Array.from(
      fixture.nativeElement.querySelectorAll(selector),
    );
    elements
      .find((e) => text === undefined || e.textContent.trim() === text)
      .click();
    fixture.detectChanges();
  }

  beforeEach(() => {
    TestBed.configureTestingModule({
      imports: [FormsModule, NgxDatatableModule],
      declarations: [
        WorkflowListComponent,
        ListStatusComponent,
        SearchMatchComponent,
      ],
      providers: [
        {
          provide: ActivatedRoute,
          useValue: { parent: { snapshot: { params: { name: 'Demo' } } } },
        },
        { provide: Router, useValue: { navigate: () => {} } },
        { provide: WorkflowService, useValue: { getAll: () => of(workflows) } },
      ],
      schemas: [NO_ERRORS_SCHEMA],
    });
    fixture = TestBed.createComponent(WorkflowListComponent);
    fixture.detectChanges();
  });

  it('stays above the empty state when nothing matches', () => {
    search('missing');

    const root: HTMLElement = fixture.nativeElement;
    const input = root.querySelector('input[type="search"]');
    const empty = root.querySelector('[data-testid="list-status-empty"]');
    expect(input.compareDocumentPosition(empty)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );
  });

  it('returns to the first page on a new query', () => {
    click('datatable-pager li.pages a', '2');
    expect(rowCount()).toBe(7);

    search('flow');
    expect(rowCount()).toBe(20);
  });

  it('keeps the sort when a query that matches nothing is cleared', () => {
    click('.datatable-header-cell-label');
    expect(firstRow()).toBe('job-b');

    search('missing');
    search('');
    expect(firstRow()).toBe('job-b');
  });
});
