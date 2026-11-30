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
    const disabled = (name = 'host1_1234') =>
      new Instance(name, 'TestCluster', false, true, undefined, undefined, 'DISABLE');
    const enabled = (name = 'host1_1234') =>
      new Instance(name, 'TestCluster', true, true, undefined, undefined, 'ENABLE');
    const flush = () => new Promise((resolve) => setTimeout(resolve));
    const listed = (name: string, domain: string, instanceOperations: any[] = []) =>
      new Instance(name, 'TestCluster', true, true, undefined, undefined, 'ENABLE', {
        domain,
        instanceOperations,
      } as any);
    const topology = (simpleFields: any = { TOPOLOGY_AWARE_ENABLED: 'true', TOPOLOGY: '/zone/instance' }) =>
      of({ simpleFields });
    const alone = () => [
      listed('host1_1234', 'zone=z1,instance=n1'),
      listed('host2_1234', 'zone=z1,instance=n2'),
    ];

    // a failed or refused write, the messages shown and the ADMIN resends are all collected
    function track(overrides: any = {}) {
      const seen = { calls: [] as string[], errors: [] as string[], asked: [] as string[], snacks: [] as string[] };
      setupWithInstance(disabled(), {
        getSummaries: () => of(alone()),
        getClusterConfig: () => topology(),
        setInstanceOperation: (_c, instance, operation, _r, source) => {
          seen.calls.push(`${instance}:${operation}:${source}`);
          return of(null);
        },
        ...overrides,
      });
      mockHelperService.showInput = () => Promise.resolve({ reason: { value: 'restore' } });
      mockHelperService.showConfirmation = (message) => {
        seen.asked.push(message);
        return Promise.resolve(true);
      };
      mockHelperService.showError = (message) => seen.errors.push(message);
      mockHelperService.showSnackBar = (message) => seen.snacks.push(message);
      return seen;
    }

    it('offers ADMIN, listing what it erases, and applies it on confirm', async () => {
      let reads = 0;
      const seen = track({
        // the page load, the read back after the USER enable, then the one after the ADMIN enable
        get: () => of(++reads < 3 ? disabled() : enabled()),
        getSummaries: () => of([
          listed('host1_1234', 'zone=z1,instance=n1', [
            { operation: 'DISABLE', source: 'ADMIN', reason: 'forced' },
          ]),
          listed('host2_1234', 'zone=z1,instance=n2'),
        ]),
      });

      component.setInstanceState('ENABLE');
      await flush();
      await flush();

      expect(seen.calls).toEqual(['host1_1234:ENABLE:USER', 'host1_1234:ENABLE:ADMIN']);
      expect(seen.asked[0]).toContain('is still DISABLE');
      expect(seen.asked[0]).toContain('DISABLE set by ADMIN (forced)');
      expect(seen.snacks[0]).toContain('state changed to ENABLE');
      expect(component.instance.operationState).toBe('ENABLE');
      expect(component.isLoading).toBe(false);
    });

    it('takes the logical ID from the end node of the topology, in any DOMAIN order', async () => {
      // the last pair is foo=bar for both, and the end node key is instance
      let seen = track({
        getSummaries: () => of([
          listed('host1_1234', 'instance=n1,zone=z1,foo=bar'),
          listed('host2_1234', 'zone=z2,foo=baz,instance=n1'),
        ]),
      });
      component.setInstanceState('ENABLE');
      await flush();
      await flush();
      expect(seen.asked).toEqual([]);
      expect(seen.errors[0]).toContain('shares its logical ID (instance=n1)');
      expect(seen.calls).toEqual(['host1_1234:ENABLE:USER']);

      // a last pair that matches by chance is not a shared logical ID
      TestBed.resetTestingModule();
      seen = track({
        getSummaries: () => of([
          listed('host1_1234', 'zone=z1,instance=n1,foo=bar'),
          listed('host2_1234', 'zone=z1,instance=n2,foo=bar'),
        ]),
      });
      component.setInstanceState('ENABLE');
      await flush();
      await flush();
      expect(seen.asked).toHaveLength(1);
    });

    it('has no shared logical ID when the cluster is not topology aware', async () => {
      const seen = track({
        getSummaries: () => of([
          listed('host1_1234', 'zone=z1,instance=n1'),
          listed('host2_1234', 'zone=z1,instance=n1'),
        ]),
        getClusterConfig: () => topology({}),
      });
      component.setInstanceState('ENABLE');
      await flush();
      await flush();
      expect(seen.asked).toHaveLength(1);
    });

    it('does not offer ADMIN when the instances or the topology cannot be read', async () => {
      for (const failing of [
        { getSummaries: () => throwError('no summaries') },
        { getClusterConfig: () => throwError('no config') },
      ]) {
        TestBed.resetTestingModule();
        const seen = track(failing);
        component.setInstanceState('ENABLE');
        await flush();
        await flush();
        expect(seen.asked).toEqual([]);
        expect(seen.errors[0]).toContain('could not be checked');
        expect(seen.calls).toEqual(['host1_1234:ENABLE:USER']);
      }
    });

    it('does not offer ADMIN for anything but ENABLE', async () => {
      const seen = track({
        get: () => of(new Instance('host1_1234', 'TestCluster', false, true, undefined, undefined, 'EVACUATE')),
      });
      component.setInstanceState('DISABLE');
      await flush();
      await flush();
      expect(seen.asked).toEqual([]);
      expect(seen.errors[0]).toContain('accepted DISABLE but is still EVACUATE');
    });

    it('does not read or override another instance when the route changes during the write', async () => {
      const readBack = new Subject<Instance>();
      let reads = 0;
      const seen = track({
        get: (_cluster, name) => {
          reads++;
          return reads === 2 ? readBack : of(name === 'host2_1234' ? enabled('host2_1234') : disabled());
        },
      });

      component.setInstanceState('ENABLE');
      await flush();
      mockRoute.params.next({ cluster_name: 'TestCluster', instance_name: 'host2_1234' });
      readBack.next(disabled());
      readBack.complete();
      await flush();

      expect(seen.asked).toEqual([]);
      expect(seen.errors).toEqual([]);
      expect(seen.calls).toEqual(['host1_1234:ENABLE:USER']);
      expect(component.instance.name).toBe('host2_1234');
    });

    it('says the change was applied when only the read back fails', async () => {
      let reads = 0;
      const seen = track({ get: () => (++reads < 2 ? of(disabled()) : throwError('timeout')) });
      component.setInstanceState('ENABLE');
      await flush();
      expect(seen.errors[0]).toContain('ENABLE was applied to host1_1234, but its new state could not be read');
      expect(component.isLoading).toBe(false);
    });

    it('does not ask for ADMIN when the requested state took, or when the write fails', async () => {
      let reads = 0;
      let seen = track({ get: () => of(++reads < 2 ? disabled() : enabled()) });
      component.setInstanceState('ENABLE');
      await flush();
      expect(seen.asked).toEqual([]);
      expect(seen.snacks[0]).toContain('state changed to ENABLE');

      TestBed.resetTestingModule();
      seen = track({ setInstanceOperation: () => throwError('rejected') });
      component.setInstanceState('ENABLE');
      await flush();
      expect(seen.errors).toEqual(['rejected']);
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
