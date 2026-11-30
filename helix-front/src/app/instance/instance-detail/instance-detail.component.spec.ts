import 'zone.js';
import 'zone.js/dist/zone-testing';

import { ComponentFixture, TestBed } from '@angular/core/testing';
import { NO_ERRORS_SCHEMA } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';
import { MatMenuModule } from '@angular/material/menu';
import { afterEach, beforeEach, describe, expect, it } from '@jest/globals';
import { BehaviorSubject, of, Subject, throwError } from 'rxjs';

import { InstanceDetailComponent } from './instance-detail.component';
import { InstanceService } from '../shared/instance.service';
import { HelperService } from '../../shared/helper.service';
import { Instance } from '../shared/instance.model';

describe('InstanceDetailComponent', () => {
  let component: InstanceDetailComponent;
  let fixture: ComponentFixture<InstanceDetailComponent>;

  const mockRoute = {
    params: new BehaviorSubject({
      cluster_name: 'TestCluster',
      instance_name: 'host1_1234',
    }),
  };

  beforeEach(() =>
    mockRoute.params.next({
      cluster_name: 'TestCluster',
      instance_name: 'host1_1234',
    })
  );

  const mockRouter = { navigate: () => {} };

  const mockHelperService: any = {
    showError: () => {},
    showSnackBar: () => {},
    showConfirmation: () => Promise.resolve(false),
    showInput: () => Promise.resolve(null),
  };

  function setupWithInstance(instance: Instance, mockServiceOverrides?: any) {
    const mockInstanceService = {
      get: () => of(instance),
      can: () => of(true),
      enable: () => of(null),
      disable: () => of(null),
      setInstanceOperation: () => of(null),
      ...mockServiceOverrides,
    };

    TestBed.configureTestingModule({
      imports: [MatMenuModule],
      declarations: [InstanceDetailComponent],
      providers: [
        { provide: ActivatedRoute, useValue: mockRoute },
        { provide: Router, useValue: mockRouter },
        { provide: HelperService, useValue: mockHelperService },
      ],
      schemas: [NO_ERRORS_SCHEMA],
    });

    TestBed.overrideComponent(InstanceDetailComponent, {
      set: {
        providers: [
          { provide: InstanceService, useValue: mockInstanceService },
        ],
      },
    });

    TestBed.compileComponents();

    fixture = TestBed.createComponent(InstanceDetailComponent);
    component = fixture.componentInstance;
    component.ngOnInit();
  }

  afterEach(() => {
    TestBed.resetTestingModule();
    mockHelperService.showError = () => {};
    mockHelperService.showSnackBar = () => {};
    mockHelperService.showConfirmation = () => Promise.resolve(false);
    mockHelperService.showInput = () => Promise.resolve(null);
  });

  it('should create and load an ENABLE instance', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', true, true,
      'sess-1', '1.0.0', 'ENABLE'
    );
    setupWithInstance(instance);

    expect(component).toBeTruthy();
    expect(component.instance.operationState).toBe('ENABLE');
    expect(component.instance.healthy).toBe(true);
    expect(component.instance.online).toBe(true);
  });

  it('should load a DISABLE instance correctly', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', false, false,
      undefined, undefined, 'DISABLE'
    );
    setupWithInstance(instance);

    expect(component.instance.operationState).toBe('DISABLE');
    expect(component.instance.healthy).toBeFalsy();
  });

  it('should load an EVACUATE instance correctly', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', false, false,
      undefined, undefined, 'EVACUATE'
    );
    setupWithInstance(instance);

    expect(component.instance.operationState).toBe('EVACUATE');
    expect(component.instance.healthy).toBeFalsy();
  });

  it('should load an UNKNOWN instance correctly', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', false, false,
      undefined, undefined, 'UNKNOWN'
    );
    setupWithInstance(instance);

    expect(component.instance.operationState).toBe('UNKNOWN');
  });

  it('should load a SWAP_IN instance correctly', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', false, false,
      undefined, undefined, 'SWAP_IN'
    );
    setupWithInstance(instance);

    expect(component.instance.operationState).toBe('SWAP_IN');
  });

  it('should set can to true when service.can() returns true', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', true, true,
      undefined, undefined, 'ENABLE'
    );
    setupWithInstance(instance);

    expect(component.can).toBe(true);
  });

  it('should set isLoading to false after instance loads', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', true, true,
      undefined, undefined, 'ENABLE'
    );
    setupWithInstance(instance);

    expect(component.isLoading).toBe(false);
  });

  it('should have evacuateInstance method', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', true, true,
      undefined, undefined, 'ENABLE'
    );
    setupWithInstance(instance);

    expect(typeof component.evacuateInstance).toBe('function');
  });

  it('should have setInstanceState method', () => {
    const instance = new Instance(
      'host1_1234', 'TestCluster', true, true,
      undefined, undefined, 'ENABLE'
    );
    setupWithInstance(instance);

    expect(typeof component.setInstanceState).toBe('function');
  });


  it('drops the old read when the route switches to another instance', () => {
    const responses: Subject<Instance>[] = [];
    setupWithInstance(new Instance('host1_1234', 'TestCluster', true, true), {
      get: () => {
        const response = new Subject<Instance>();
        responses.push(response);
        return response;
      },
    });

    mockRoute.params.next({
      cluster_name: 'TestCluster',
      instance_name: 'host2_1234',
    });
    const next = new Instance('host2_1234', 'TestCluster', true, true);
    responses[1].next(next);
    responses[0].next(new Instance('host1_1234', 'TestCluster', false, false));

    expect(responses[0].observers).toHaveLength(0);
    expect(component.instance).toBe(next);
    expect(component.instanceName).toBe('host2_1234');
  });

  describe('setting an operation', () => {
    const disabled = () =>
      new Instance('host1_1234', 'TestCluster', false, true, undefined, undefined, 'DISABLE');
    const enabled = () =>
      new Instance('host1_1234', 'TestCluster', true, true, undefined, undefined, 'ENABLE');
    const flush = () => new Promise((resolve) => setTimeout(resolve));
    const withDomain = (name: string, domain: string) =>
      new Instance(name, 'TestCluster', true, true, undefined, undefined, 'ENABLE', {
        domain,
      } as any);
    const alone = () => [
      withDomain('host1_1234', 'zone=z1,instance=n1'),
      withDomain('host2_1234', 'zone=z1,instance=n2'),
    ];

    it('offers ADMIN when a higher priority operation keeps the instance disabled', async () => {
      const calls: string[] = [];
      const messages: string[] = [];
      let reads = 0;
      setupWithInstance(disabled(), {
        // the first read is the page load, the second follows the USER enable, the third the ADMIN one
        get: () => of(++reads < 3 ? disabled() : enabled()),
        getSummaries: () => of(alone()),
        setInstanceOperation: (_c, _i, operation, _r, source) => {
          calls.push(`${operation}:${source}`);
          return of(null);
        },
      });
      mockHelperService.showInput = () => Promise.resolve({ reason: { value: 'restore' } });
      mockHelperService.showConfirmation = (message) => {
        messages.push(message);
        return Promise.resolve(true);
      };
      mockHelperService.showSnackBar = (message) => messages.push(message);

      component.setInstanceState('ENABLE');
      await flush();
      await flush();

      expect(calls).toEqual(['ENABLE:USER', 'ENABLE:ADMIN']);
      expect(messages[0]).toContain('is still DISABLE');
      expect(messages[1]).toContain('state changed to ENABLE');
      expect(component.instance.operationState).toBe('ENABLE');
      expect(component.isLoading).toBe(false);
    });

    it('never offers ADMIN for an instance that shares a logical ID', async () => {
      const calls: string[] = [];
      const errors: string[] = [];
      let asked = 0;
      setupWithInstance(disabled(), {
        getSummaries: () =>
          of([
            withDomain('host1_1234', 'zone=z1,instance=n1'),
            withDomain('host2_1234', 'zone=z2,instance=n1'),
          ]),
        setInstanceOperation: (_c, _i, operation, _r, source) => {
          calls.push(`${operation}:${source}`);
          return of(null);
        },
      });
      mockHelperService.showInput = () => Promise.resolve({ reason: { value: 'restore' } });
      mockHelperService.showConfirmation = () => {
        asked++;
        return Promise.resolve(true);
      };
      mockHelperService.showError = (message) => errors.push(message);

      component.setInstanceState('ENABLE');
      await flush();
      await flush();

      expect(asked).toBe(0);
      expect(calls).toEqual(['ENABLE:USER']);
      expect(errors[0]).toContain('shares its logical ID (instance=n1)');
      expect(component.isLoading).toBe(false);
    });

    it('does not offer ADMIN when sharing a logical ID cannot be checked', async () => {
      const errors: string[] = [];
      let asked = 0;
      setupWithInstance(disabled(), { getSummaries: () => throwError('no summaries') });
      mockHelperService.showInput = () => Promise.resolve({ reason: { value: 'restore' } });
      mockHelperService.showConfirmation = () => {
        asked++;
        return Promise.resolve(true);
      };
      mockHelperService.showError = (message) => errors.push(message);

      component.setInstanceState('ENABLE');
      await flush();
      await flush();

      expect(asked).toBe(0);
      expect(errors[0]).toContain('could not be checked');
    });

    it('does not ask for ADMIN when the requested state took, or when the write fails', async () => {
      let asked = 0;
      let errors = 0;
      let reads = 0;
      setupWithInstance(disabled(), {
        get: () => of(++reads < 2 ? disabled() : enabled()),
      });
      mockHelperService.showInput = () => Promise.resolve({ reason: { value: 'restore' } });
      mockHelperService.showConfirmation = () => {
        asked++;
        return Promise.resolve(false);
      };
      mockHelperService.showError = () => errors++;

      component.setInstanceState('ENABLE');
      await flush();
      expect(asked).toBe(0);

      TestBed.resetTestingModule();
      setupWithInstance(disabled(), {
        setInstanceOperation: () => throwError('rejected'),
      });
      component.setInstanceState('ENABLE');
      await flush();
      expect(errors).toBe(1);
      expect(component.isLoading).toBe(false);
    });
  });

  it('finishes loading and exposes a failed instance read', () => {
    setupWithInstance(new Instance('host1_1234', 'TestCluster', true, true), {
      get: () => throwError('Instance read failed'),
    });

    expect(component.isLoading).toBe(false);
    expect(component.error).toBe('Instance read failed');
  });
});
