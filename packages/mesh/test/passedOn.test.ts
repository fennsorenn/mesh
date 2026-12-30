/**
 * What a server passes on to another's home, and what its own tabs see of it,
 * while others write there too. Each case ends with every link drained; all
 * peers then hold what the home holds.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  again,
  batch,
  edit,
  flush,
  make,
  play,
  tick,
  under,
  type Step,
  type WorldOptions,
} from './twoServers.js';

beforeEach(() => void vi.spyOn(console, 'error').mockImplementation(() => {}));
afterEach(() => void vi.restoreAllMocks());

/** `had`: created at the home and settled first; `outcomes`: of the writes
 *  after those. */
type Case = [name: string, had: string[], steps: Step[], outcomes?: unknown[]];
const run = (cases: Case[], opts?: WorldOptions) =>
  it.each(cases)('%s', async (_name, had, steps, outcomes) => {
    const first = [...had.map((id) => make('A', id)), flush()];
    const got = await play([...first, ...steps], opts);
    expect(got.difference).toBeUndefined();
    if (outcomes) expect(got.outcomes.slice(had.length)).toEqual(outcomes);
  });
const rejected = expect.stringMatching(/^rejected/);

describe('a write the home refuses is taken back on the way', () => {
  run([
    [
      'a move into a node removed there',
      ['n2', 'n4'],
      [edit('B#u', 'move', 'n4', under('n2')), edit('A', 'remove', 'n2')],
      [rejected, 'acked'],
    ],
    [
      'the same by the server itself',
      ['n2', 'n4'],
      [edit('B', 'move', 'n4', under('n2')), edit('A', 'remove', 'n2')],
      [rejected, 'acked'],
    ],
    [
      'a create below a node removed there',
      ['n1'],
      [make('B#t', 'p5', under('n1')), edit('A', 'remove', 'n1')],
      [rejected, 'acked'],
    ],
    [
      'a set: a removal and a move, as the home adds below',
      ['n1', 'p3'],
      [
        edit('B#t', 'remove', 'p3'),
        make('A#a', 'n7', under('n1')),
        batch(edit('B#u', 'remove', 'n1'), edit('B#u', 'move', 'p3', under('R'))),
      ],
    ],
    [
      'a field write, while another tab’s to the same document waits',
      ['n0', 'n1'],
      [
        edit('B#t', 'move', 'n1', under('n0')),
        edit('A', 'move', 'n0', under('n1')),
        tick,
        edit('B#u', 'set', 'n1', 'o.x', 67),
      ],
      [rejected, 'acked', 'acked'],
    ],
    [
      'one of a tab’s two writes to a document the home has changed',
      ['n8', 'n1'],
      [
        edit('A', 'remove', 'n1'),
        edit('A', 'set', 'n8', 'w', 43),
        tick,
        batch(edit('A#a', 'set', 'n8', 'w', 96), edit('A#a', 'set', 'n1', 'w', 6)),
        edit('A#a', 'set', 'n8', 'z', 1),
      ],
      ['acked', 'acked', rejected, rejected, 'acked'],
    ],
    [
      'the server’s, over a tab’s create of the id',
      ['n2'],
      [
        edit('A#a', 'remove', 'n2'),
        again('B#t', 'n2'),
        tick,
        edit('B', 'set', 'n2', 'o.x', 52),
      ],
    ],
  ]);
});

describe('only the home decides', () => {
  run([
    [
      'moved into a node and out again while a tab removes that node',
      ['n0', 'n1'],
      [
        edit('B#u', 'remove', 'n0'),
        edit('A', 'move', 'n1', under('n0')),
        edit('A', 'move', 'n1', under('R')),
      ],
    ],
    [
      'moved out of a node a tab removes',
      ['n4'],
      [
        make('A', 'p6', under('n4')),
        flush(),
        edit('A#a', 'move', 'p6', under('R')),
        edit('B#u', 'remove', 'n4'),
      ],
    ],
    [
      'a tab undoes its removal, and redoes it at once',
      ['p5'],
      [
        edit('B#t', 'remove', 'p5'),
        flush(),
        { p: 'B#t', m: 'undo' },
        { p: 'B#t', m: 'redo' },
      ],
    ],
    [
      'a write to a document that hangs below a removed one here',
      ['n2', 'n1'],
      [
        edit('A', 'remove', 'n2'),
        edit('B#t', 'move', 'n1', under('n2')),
        tick,
        edit('B#u', 'set', 'n1', 'o.x', 67),
      ],
      ['acked', rejected, 'acked'],
    ],
    [
      'a write to a document whose create it hasn’t taken yet',
      ['n2'],
      [
        make('B#t', 'p7', under('n2')),
        edit('A', 'remove', 'n2'),
        edit('B#t', 'set', 'p7', 'w', 80),
        again('A#a', 'n2'),
      ],
    ],
    [
      'a set another tab of the server hears of: no verdict from there',
      ['n1', 'p4', 'n9'],
      [
        batch(edit('B#t', 'move', 'p4', under('n1')), edit('B#t', 'remove', 'n9')),
        edit('B#u', 'remove', 'n9'),
      ],
      ['acked', 'acked', 'acked'],
    ],
    [
      'a write that changes nothing here still gets there',
      ['n0', 'n1'],
      [
        edit('B#t', 'move', 'n0', under('n1')),
        tick,
        edit('A', 'move', 'n0', { after: 'n1' }),
      ],
    ],
    [
      'a write to what the other tab has just removed',
      ['n0'],
      [edit('B#u', 'remove', 'n0'), edit('B#t', 'set', 'n0', 'v', 5)],
      ['acked', rejected],
    ],
  ]);
});

describe('moves that cross', () => {
  run([
    [
      'a tab’s and its server’s',
      ['n4', 'n9'],
      [
        edit('A#a', 'set', 'n4', 'w', 14),
        edit('B#u', 'move', 'n9', under('n4')),
        edit('B', 'move', 'n4', under('n9')),
      ],
    ],
    [
      'the same, one of them removed at the home',
      ['n0', 'n1'],
      [
        edit('A#a', 'remove', 'n1'),
        edit('B#t', 'move', 'n1', under('n0')),
        edit('B', 'move', 'n0', under('n1')),
      ],
    ],
    [
      'into a node removed and made again',
      ['n4', 'n7'],
      [
        edit('B#u', 'set', 'n4', 'o.x', 33),
        edit('A', 'remove', 'n7'),
        edit('B', 'move', 'n4', under('n7')),
        again('A#a', 'n7'),
      ],
    ],
  ]);
});

describe('what leaves a subscription while a write to it waits', () => {
  const out = { parent: { rtype: 'node', id: 'X' } };
  run(
    [
      [
        'a tab’s field write',
        ['n0'],
        [edit('A#a', 'set', 'n0', 'v', 1), edit('A', 'move', 'n0', out)],
        ['acked', 'acked'],
      ],
      [
        'the other server’s tab’s',
        ['n0'],
        [edit('B#t', 'set', 'n0', 'v', 1), edit('A', 'move', 'n0', out)],
        [rejected, 'acked'],
      ],
      [
        'the other server’s create below it',
        ['n1'],
        [make('B', 'p7', under('n1')), edit('A', 'move', 'n1', out)],
        [rejected, 'acked'],
      ],
      [
        'its tab’s create below it',
        ['n1'],
        [make('B#t', 'p7', under('n1')), edit('A', 'move', 'n1', out)],
        [rejected, 'acked'],
      ],
      [
        'a create below it by a tab of the home',
        ['n1'],
        [make('A#a', 'n8', under('n1')), edit('A', 'move', 'n1', out)],
        ['acked', 'acked'],
      ],
    ],
    { outside: true }
  );
});

describe('writes nobody answers', () => {
  run([
    [
      'made below a node the home has removed',
      ['n3'],
      [edit('A', 'remove', 'n3'), make('B#u', 's5', under('n3'))],
    ],
    [
      'made below a node the server removes and a tab makes again',
      ['n3'],
      [
        edit('B', 'remove', 'n3'),
        make('B#u', 's6', under('n3')),
        again('B#u', 'n3'),
      ],
    ],
  ]);
});

describe('a link drops with a write unanswered', () => {
  const lost = (l: 'aa' | 'ab'): Step[] => [
    { m: 'drop', l },
    { m: 'connect', l },
  ];
  run(
    [
      [
        'the home removed the document meanwhile',
        ['n1'],
        [
          edit('A#a', 'set', 'n1', 'v', 5),
          { m: 'drop', l: 'aa' },
          edit('A', 'remove', 'n1'),
          { m: 'connect', l: 'aa' },
        ],
      ],
      [
        'the home took it, the answer was lost',
        ['n1', 'n2'],
        [edit('A#a', 'move', 'n1', under('n2')), ...lost('aa')],
      ],
      [
        'a server’s create never got there',
        [],
        [make('B', 'n6'), { m: 'drop', l: 'ab' }],
        ['reverted'],
      ],
      [
        'nor did its tab’s removal',
        ['n0'],
        [edit('B#u', 'remove', 'n0'), flush('bu'), { m: 'drop', l: 'ab' }],
        ['reverted'],
      ],
      [
        'the home moved documents into new ones meanwhile',
        ['n3'],
        [
          { m: 'drop', l: 'ab' },
          make('A', 'n4'),
          edit('A', 'move', 'n3', under('n4')),
        ],
      ],
      [
        'a write without an answer that never got there gives way',
        ['s7'],
        [
          { m: 'drop', l: 'ab' },
          edit('B', 'set', 's7', 'w', 96),
          tick,
          make('A', 'n5'),
          edit('A#a', 'move', 's7', under('n5')),
        ],
      ],
    ],
    { ackMs: 60 }
  );
});
