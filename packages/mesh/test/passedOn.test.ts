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
/** Out of what A#a and B see. */
const out = under('X');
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

describe('found by random edits', () => {
  run(
    [
      ['a removal taken after the home’s own: what arrived below it meanwhile goes', [], [
        make('A#a', 'n0'),
        make('A#a', 'p1'),
        flush(),
        make('A', 'n2', { before: 'n0' }),
        edit('B#t', 'move', 'p1', under('R')),
        flush('bt'),
        edit('A#a', 'remove', 'n2'),
        make('A', 's9', under('n2')),
        tick,
        edit('B#t', 'remove', 'n2'),
      ]],
      ['the same below a document the removal took along', [], [
        make('B#t', 'n0'),
        make('A', 'p1'),
        flush('aa'),
        flush('bu'),
        make('A', 'n5', under('n0')),
        flush(),
        make('B#t', 'n6', under('n5')),
        make('B#u', 'n7', under('n5')),
        flush('bt'),
        make('A', 'n8', under('n7')),
        edit('B#u', 'move', 'n6', { after: 'n5' }),
        make('B#u', 'p9'),
        edit('B#u', 'remove', 'n5'),
        { p: 'A', m: 'undo' },
      ]],
      ['what moved below a document that is gone, in a loop here, goes with it', [], [
        make('B', 'n1'),
        make('A', 'n2'),
        make('B#t', 'n3'),
        flush('bu'),
        edit('A#a', 'move', 'n3', under('n2')),
        edit('B#u', 'move', 'n2', under('n3')),
        edit('B#u', 'remove', 'n2'),
      ]],
      ['a move and a removal in one batch, undone', [], [
        make('A#a', 'n1'),
        make('A#a', 'p2'),
        make('B#u', 'n3'),
        make('B', 'n5'),
        flush('ab'),
        batch(edit('B#u', 'move', 'p2', under('n1')), edit('B#u', 'remove', 'p2')),
        flush(),
        { p: 'B#u', m: 'undo' },
      ]],
      ['a field write and a removal in one batch, undone', [], [
        make('B#t', 'n2'),
        make('A', 'n5'),
        batch(edit('B#t', 'set', 'n2', 'o.x', 51), edit('B#t', 'remove', 'n2')),
        make('A#a', 'n7'),
        flush('bt'),
        { p: 'B#t', m: 'undo' },
      ]],
      ['an undo shows only what the home still had', [], [
        make('B', 'n0'),
        make('A', 'n1'),
        make('B#u', 'n2'),
        flush('bt'),
        edit('B#t', 'move', 'n2', under('n1')),
        flush(),
        edit('A', 'remove', 'n2'),
        edit('B', 'remove', 'n1'),
        flush('aa'),
        { p: 'B', m: 'undo' },
      ]],
      ['a removal, another’s create over it and a removal again', [], [
        make('A#a', 'n0'),
        flush(),
        edit('B#t', 'remove', 'n0'),
        make('B', 'n4'),
        tick,
        again('A#a', 'n0', 7),
        flush('ab'),
        edit('B#t', 'remove', 'n0'),
      ]],
      ['a set refused on the way says what is gone', [], [
        make('B', 'n0'),
        flush('ab'),
        edit('B#u', 'remove', 'n0'),
        make('B#t', 'n4', under('n0')),
        batch(edit('B#t', 'move', 'n4', under('R')), again('B#t', 'n0', 4)),
      ]],
      ['a write on top of one that is refused, neither with an answer', [], [
        make('B#t', 'n0'),
        make('B', 's3'),
        flush('bu'),
        edit('B', 'remove', 'n0'),
        edit('B#t', 'move', 's3', under('n0')),
        edit('B#t', 'set', 's3', 'v', 45),
      ]],
      ['a write without an answer below a document removed and brought back', [], [
        make('A#a', 'n1'),
        make('B#u', 'n3'),
        flush('aa'),
        edit('A', 'remove', 'n3'),
        { p: 'A', m: 'undo' },
        make('B#t', 's17', under('n3')),
      ]],
      ['a create over a removal that came with a move of its parent', [], [
        make('B#t', 'n0'),
        make('A#a', 'n2'),
        flush(),
        make('A#a', 'p9', under('n2')),
        make('A#a', 'n10', under('n0')),
        flush('aa'),
        batch(edit('A#a', 'move', 'n2', under('n10')), edit('A#a', 'remove', 'p9')),
        tick,
        again('B', 'p9', 2),
      ]],
      ['a move and a removal in one refused batch', [], [
        make('B#t', 'n0'),
        make('B', 'n1'),
        make('B#t', 'n3'),
        flush(),
        make('A', 'n5', under('n3')),
        make('B#u', 'p6', under('n0')),
        flush('bu'),
        edit('B#t', 'move', 'p6', under('n1')),
        edit('A', 'set', 'n1', 'w', 0),
        make('A#a', 'n9', under('n0')),
        flush('bt'),
        batch(edit('B#u', 'move', 'n9', under('n5')), edit('B#u', 'remove', 'n9')),
        edit('A#a', 'remove', 'n5'),
      ]],
      ['a create below a document hidden by a write that is refused', [], [
        make('A#a', 'n0'),
        make('A', 'n4'),
        flush('ab'),
        make('B', 's6', { after: 'n0' }),
        flush('bu'),
        make('A', 'n9', { after: 's6' }),
        make('B', 'n10', under('n0')),
        make('B', 'n11', under('n4')),
        edit('B', 'move', 'n4', under('n0')),
        flush('ab'),
        batch(edit('B', 'move', 'n0', under('n9')), edit('B', 'remove', 'n4')),
        edit('B#u', 'move', 'n10', under('n11')),
        make('A', 'n14', under('n10')),
      ]],
      ['a removal without an answer, moved out before', [], [
        make('B#u', 'n0'),
        flush(),
        make('A#a', 'p7', under('n0')),
        make('B#u', 'n8', { before: 'n0' }),
        flush('aa'),
        make('B#t', 'n9', { after: 'p7' }),
        make('A', 'n10', under('n8')),
        flush('ab'),
        edit('B', 'move', 'n8', under('n9')),
        make('B#u', 's15', under('n8')),
        flush(),
        edit('A', 'move', 's15', under('R')),
        edit('B#t', 'remove', 's15'),
        tick,
        edit('B', 'remove', 'n0'),
      ]],
      ['a re-keyed sibling, while a refused removal hides it', [], [
        make('B', 'n0'),
        make('B#u', 'n1'),
        make('A#a', 'n2'),
        flush('bt'),
        edit('B#t', 'remove', 'n1'),
        make('B', 'p3', under('n2')),
        make('B#u', 'n4', under('n2')),
        batch(edit('B#u', 'set', 'n1', 'v', 30), edit('B#u', 'remove', 'n2')),
      ]],
      ['a refused field write does not come back with the document', [], [
        make('B', 'n0'),
        make('B#u', 'n1'),
        make('A', 'n2'),
        flush('bt'),
        edit('A', 'remove', 'n1'),
        edit('B', 'set', 'n1', 'o.x', 80),
        again('A#a', 'n1', 0),
      ]],
      ['a field write to a create refused and made by another', [], [
        make('B#t', 'n3'), flush('bu'),
        batch(edit('B#u', 'set', 'n3', 'w', 66), make('B#u', 'n10')),
        edit('A', 'remove', 'n3'), flush('aa'),
        again('B#t', 'n10', 8), edit('B#u', 'set', 'n10', 'v', 77),
      ]],
      ['a refused move of what another tab’s refused removal hides', [], [
        make('B#t', 'n1'), make('A#a', 'n2'), make('B#t', 's3', under('n1')), flush(),
        edit('A#a', 'remove', 'n1'),
        batch(make('B#u', 'n5', { before: 's3' }), edit('B#u', 'remove', 'n1')),
        edit('B', 'move', 'n2', { before: 's3' }),
      ]],
      ['a refused field write goes back to what replaced the document since', [], [
        make('B', 'p3'), flush(), again('B#t', 'p3', 4),
        edit('A#a', 'remove', 'p3'),
        edit('B', 'move', 'p3', under('R')), edit('B', 'set', 'p3', 'v', 54),
      ]],
      ['a removal that waits, and two refused creates over it', [], [
        make('B#t', 'n2'), flush(), edit('B#u', 'remove', 'n2'), edit('A#a', 'remove', 'n2'),
        batch(again('B', 'n2', 3), again('B', 'n2', 4)),
      ]],
      ['a write without an answer below a document that comes back', [], [
        make('B', 'n1'), make('B#u', 'n5'), flush('bt'), edit('B#u', 'remove', 'n5'), tick,
        again('A', 'n5', 4), make('B', 's9', under('n5')),
      ]],
    ]
  );
});

describe('found by random edits, with a part of the home out of view', () => {
  run(
    [
      ['moved out and removed in one batch', [], [
        make('A#a', 's2'),
        flush('aa'),
        batch(edit('A', 'move', 's2', out), edit('A', 'remove', 's2')),
      ]],
      ['moved in, with a create below it in the same batch', [], [
        make('A', 'n0', out),
        batch(edit('A', 'move', 'n0', under('R')), make('A', 's7', under('n0'))),
      ]],
      ['a move without an answer into what has left', [], [
        make('B#t', 'n0'),
        make('B#u', 's1'),
        flush('bu'),
        make('A', 'n2', out),
        edit('B#t', 'move', 's1', under('n0')),
        edit('A', 'move', 'n0', under('n2')),
      ]],
      ['a field write to a document not here reaches the home', [], [
        make('A#a', 's2'),
        flush(),
        edit('B#t', 'remove', 's2'),
        tick,
        edit('B#u', 'set', 's2', 'o.x', 47),
        again('A', 's2', 0),
      ]],
      ['created below what has left, without an answer', [], [
        make('A#a', 'n0'), flush(), edit('A', 'move', 'n0', out), make('A#a', 's8', under('n0')),
      ]],
      ['moved out in a batch that is refused', [], [
        make('A', 'n4', out), make('A', 's6'), make('A', 'n7', out),
        batch(edit('A', 'move', 'n4', under('n4')), edit('A', 'move', 's6', { after: 'n7' })),
      ]],
      ['replaced and moved out in one batch', [], [
        make('A', 's4'), batch(again('A', 's4', 0), edit('A', 'move', 's4', out)),
      ]],
      ['an undo that brings a document back out of view', [], [
        make('A', 'n0', out), make('B#t', 'n4'), flush(), edit('A#a', 'remove', 'n4'),
        edit('A', 'move', 'n4', under('n0')), flush('bt'), { p: 'A#a', m: 'undo' },
      ]],
    ],
    { outside: true }
  );
});

describe('found by random edits, with a link that drops', () => {
  run(
    [
      ['a create of what the server was told to forget', [], [
        make('A', 's0'),
        flush(),
        make('B#t', 'n1', { before: 's0' }),
        make('A#a', 'p3'),
        edit('A', 'set', 's0', 'o.x', 59),
        flush('bt'),
        { m: 'drop', l: 'ab' },
        { m: 'connect', l: 'ab' },
        { p: 'A#a', m: 'undo' },
        edit('B#u', 'move', 'p3', under('n1')),
        { p: 'B#t', m: 'undo' },
        flush('bu'),
        again('B#t', 'p3', 3),
      ]],
      ['what came below a document while a lost removal hid it', [], [
        make('B#u', 'n1'),
        make('B#u', 'n2'),
        flush(),
        { p: 'B#u', m: 'undo' },
        edit('B#t', 'set', 'n1', 'w', 19),
        { m: 'drop', l: 'bt' },
        { m: 'drop', l: 'ab' },
        make('A', 'n6', under('n2')),
      ]],
      ['a lost removal of several levels, taken back', [], [
        make('B', 'n1'),
        make('B', 'n3', under('n1')),
        make('B', 'n4', under('n3')),
        flush('ab'),
        edit('B', 'remove', 'n1'),
        { m: 'drop', l: 'ab' },
      ]],
    ],
    { ackMs: 60 }
  );
});

describe('undoing a save, while others write to the document', () => {
  const on = (channel: string) => ({ channel });
  const unsaved = (p: 'A' | 'B#u', id: string, channel: string) =>
    make(p, id, { ...under('R'), ...on(channel) });
  const undo = (p: 'A#a' | 'B' | 'B#u'): Step => ({ p, m: 'undo' });
  run(
    [
      ['a tab saves it, undoes that and goes on previewing', [], [
        unsaved('A', 'n6', 'preview'),
        flush(),
        again('B#u', 'n6', 6),
        flush(),
        undo('B#u'),
        edit('B#u', 'set', 'n6', 'o.x', 34, on('preview')),
      ]],
      ['a refused field write beside it, and a preview after both', ['n0'], [
        unsaved('A', 's3', 'preview'),
        flush(),
        edit('B', 'save', 's3'),
        flush(),
        edit('B#u', 'set', 's3', 'w', 6),
        undo('B'),
        edit('B#t', 'set', 's3', 'v', 13, on('preview')),
      ]],
      ['another tab moves it meanwhile', ['n2'], [
        unsaved('A', 'n5', 'preview'),
        flush(),
        again('B#u', 'n5', 2),
        flush(),
        undo('B#u'),
        edit('B#t', 'move', 'n5', under('n2')),
      ]],
      ['a preview from before it is kept or dropped by all', [], [
        unsaved('B#u', 'n1', 'runtime'),
        flush(),
        edit('A#a', 'save', 'n1'),
        flush(),
        edit('B#t', 'set', 'n1', 'w', 89, on('preview')),
        tick,
        undo('A#a'),
        flush('aa'),
      ]],
    ],
    { layers: true }
  );
  run(
    [
      ['what a refused set wrote to an unsaved document goes with it', [], [
        unsaved('B#u', 'p4', 'runtime'),
        batch(
          make('B#u', 'n5'),
          edit('B#u', 'set', 'p4', 'v', 4, on('runtime'))
        ),
        { m: 'drop', l: 'ab' },
      ]],
    ],
    { layers: true, ackMs: 60 }
  );
});
