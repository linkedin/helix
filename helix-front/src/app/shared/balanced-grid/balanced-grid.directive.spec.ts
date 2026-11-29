import { afterEach, describe, expect, it, jest } from '@jest/globals';
import { ElementRef } from '@angular/core';

import {
  BalancedGridDirective,
  balancedColumns,
} from './balanced-grid.directive';

describe('balancedColumns', () => {
  it('keeps rows even instead of leaving one card on its own', () => {
    expect(balancedColumns(7, 6)).toBe(4);
    expect(balancedColumns(7, 5)).toBe(4);
    expect(balancedColumns(7, 3)).toBe(3);
    expect(balancedColumns(5, 4)).toBe(3);
  });

  it('uses one row when everything fits, and one column when nothing does', () => {
    expect(balancedColumns(7, 9)).toBe(7);
    expect(balancedColumns(3, 3)).toBe(3);
    expect(balancedColumns(4, 0)).toBe(1);
    expect(balancedColumns(0, 4)).toBe(1);
  });
});

describe('BalancedGridDirective', () => {
  afterEach(() => jest.restoreAllMocks());

  function grid(
    width: number,
    children: number,
    min: number | '' = 170,
    padding = 0,
  ) {
    const host = document.createElement('div');
    host.style.display = 'grid';
    host.style.columnGap = '12px';
    for (let i = 0; i < children; i++)
      host.appendChild(document.createElement('div'));
    Object.defineProperty(host, 'clientWidth', { value: width });
    // jsdom does not resolve padding or gap, so the computed style is stubbed
    jest.spyOn(window, 'getComputedStyle').mockReturnValue({
      paddingLeft: `${padding}px`,
      paddingRight: `${padding}px`,
      columnGap: '12px',
    } as unknown as CSSStyleDeclaration);
    const zone: any = { runOutsideAngular: (fn: () => void) => fn() };
    const directive = new BalancedGridDirective(new ElementRef(host), zone);
    directive.hiBalancedGrid = min;
    return host.style.gridTemplateColumns;
  }

  it('sets the column count from the width and the child count', () => {
    // 1050px fits 5 cards of 170px, so seven become 4 + 3
    expect(grid(1050, 7)).toBe('repeat(4, minmax(0, 1fr))');
    expect(grid(1400, 7)).toBe('repeat(7, minmax(0, 1fr))');
    expect(grid(360, 7)).toBe('repeat(2, minmax(0, 1fr))');
  });

  it('counts the content box only, not the padding', () => {
    // 5 cards fit one row of a 1050px box, but 100px of padding each side
    // leaves 850px, room for 4, so they become 3 and 2
    expect(grid(1050, 5, 170, 0)).toBe('repeat(5, minmax(0, 1fr))');
    expect(grid(1050, 5, 170, 100)).toBe('repeat(3, minmax(0, 1fr))');
  });

  it('re-lays out when the minimum width changes', () => {
    const host = document.createElement('div');
    for (let i = 0; i < 7; i++) host.appendChild(document.createElement('div'));
    Object.defineProperty(host, 'clientWidth', { value: 1050 });
    jest.spyOn(window, 'getComputedStyle').mockReturnValue({
      paddingLeft: '0px',
      paddingRight: '0px',
      columnGap: '12px',
    } as unknown as CSSStyleDeclaration);
    const zone: any = { runOutsideAngular: (fn: () => void) => fn() };
    const directive = new BalancedGridDirective(new ElementRef(host), zone);
    directive.hiBalancedGrid = 170;
    expect(host.style.gridTemplateColumns).toBe('repeat(4, minmax(0, 1fr))');
    directive.hiBalancedGrid = 480;
    expect(host.style.gridTemplateColumns).toBe('repeat(2, minmax(0, 1fr))');
  });

  it('leaves the stylesheet columns alone until it can measure', () => {
    expect(grid(0, 7)).toBe('');
  });
});
