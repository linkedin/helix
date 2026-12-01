import { Component, Input, OnChanges } from '@angular/core';

export interface SearchPart {
  text: string;
  hit: boolean;
}

export function searchParts(
  text: string,
  query: string,
  matchCase = false,
  start = 0,
  end = text.length,
): SearchPart[] {
  const term = (matchCase ? query : query.toLowerCase()).trim();
  const folded = matchCase ? text : text.toLowerCase();
  let at = term ? folded.indexOf(term) : -1;
  if (at === -1) {
    return [{ text: text.slice(start, end), hit: false }];
  }

  // Lowercasing can expand a character (for example İ). Map those offsets
  // back to the original text so highlights never split the source character.
  const starts: number[] = [];
  const ends: number[] = [];
  if (folded.length !== text.length) {
    let offset = 0;
    for (const char of text) {
      const width = char.toLowerCase().length;
      for (let i = 0; i < width; i++) {
        starts.push(offset);
        ends.push(offset + char.length);
      }
      offset += char.length;
    }
  }

  const parts: SearchPart[] = [];
  const push = (from: number, to: number, hit: boolean) => {
    const left = Math.max(start, from);
    const right = Math.min(end, to);
    if (left < right) {
      parts.push({ text: text.slice(left, right), hit });
    }
  };
  let cursor = 0;
  while (at !== -1) {
    const after = at + term.length;
    const left = Math.max(cursor, starts[at] ?? at);
    push(cursor, left, false);
    cursor = ends[after - 1] ?? after;
    push(left, cursor, true);
    at = folded.indexOf(term, after);
  }
  push(cursor, text.length, false);
  return parts;
}

@Component({
  selector: 'hi-search-match',
  template: `<ng-container *ngFor="let part of parts"
    ><mark *ngIf="part.hit; else plain">{{ part.text }}</mark
    ><ng-template #plain>{{ part.text }}</ng-template></ng-container
  >`,
  styles: [
    `
      mark {
        background: var(--hi-tonal-bg, #e0eff6);
        color: var(--hi-tonal-text, #005a9d);
        border-radius: 2px;
      }
    `,
  ],
})
export class SearchMatchComponent implements OnChanges {
  @Input() text: string | number | null | undefined;
  @Input() query = '';
  @Input() matchCase = false;
  @Input() start = 0;
  @Input() end?: number;

  parts: SearchPart[] = [];

  ngOnChanges() {
    this.parts = searchParts(
      String(this.text ?? ''),
      this.query,
      this.matchCase,
      this.start,
      this.end,
    );
  }
}
