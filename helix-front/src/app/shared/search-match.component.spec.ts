import { describe, expect, it } from '@jest/globals';

import { searchParts } from './search-match.component';

describe('searchParts', () => {
  it('marks every literal occurrence without changing its case', () => {
    expect(searchParts('a.[x] or A.[X]', '  A.[X]  ')).toEqual([
      { text: 'a.[x]', hit: true },
      { text: ' or ', hit: false },
      { text: 'A.[X]', hit: true },
    ]);
  });

  it('returns plain text for a cleared query or a case-sensitive miss', () => {
    for (const [query, matchCase] of [
      ['  ', false],
      ['node', true],
    ] as const) {
      expect(searchParts('Node', query, matchCase)).toEqual([
        { text: 'Node', hit: false },
      ]);
    }
  });

  it('marks both displayed slices when a match crosses a layout boundary', () => {
    expect(searchParts('host_123', 't_12', false, 0, 4)).toEqual([
      { text: 'hos', hit: false },
      { text: 't', hit: true },
    ]);
    expect(searchParts('host_123', 't_12', false, 4)).toEqual([
      { text: '_12', hit: true },
      { text: '3', hit: false },
    ]);
  });

  it('keeps the original character when its lowercase form is longer', () => {
    expect(searchParts('İzmir', 'i')).toEqual([
      { text: 'İ', hit: true },
      { text: 'zm', hit: false },
      { text: 'i', hit: true },
      { text: 'r', hit: false },
    ]);
  });
});
