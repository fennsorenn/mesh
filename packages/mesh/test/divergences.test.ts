/**
 * Known divergences: scripts that leave two peers with different documents,
 * since a value crossed a refusal or a removal, cut down from random runs
 * (twoServersFuzz.test.ts; the number is the seed). The peers find and repair
 * them by comparing (repair.ts); each has to be on record with what differed,
 * so that it isn't mistaken for a script that no longer diverges.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import {
  batch,
  edit,
  flush,
  make,
  play,
  twoServers,
  under,
  type Step,
  type WorldOptions,
} from './twoServers.js';

beforeAll(() => void vi.spyOn(console, 'error').mockImplementation(() => {}));
afterAll(() => void vi.restoreAllMocks());

const KNOWN: [seed: number, name: string, opts: WorldOptions, steps: Step[]][] = [
  [
    10146,
    'a runtime value set in a batch whose move is refused',
    {"layers": true, "outside": true},
    [
      {"p":"B#u","m":"create","t":"part","a":[{"id":"p0","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"p":"A","m":"batch","edits":[{"p":"A","m":"create","t":"node","a":[{"id":"n1","v":0},{"parent":{"rtype":"node","id":"R"}}]},{"p":"A","m":"create","t":"node","a":[{"id":"n2","v":0},{"parent":{"rtype":"node","id":"X"},"channel":"runtime"}]}]},
      {"m":"flush","l":"ab"},
      {"p":"A","m":"move","t":"node","a":["n1",{"after":"n2"}]},
      {"m":"tick"},
      {"p":"A#a","m":"batch","edits":[{"p":"A#a","m":"move","t":"node","a":["n1",{"after":"p0"}]},{"p":"A#a","m":"set","t":"node","a":["n1","o.x",25,{"channel":"runtime"}]}]},
    ],
  ],
  [
    10338,
    'a move without an ack below a document that is being removed, moved back out by the home’s side',
    {"layers": true, "outside": true},
    [
      {"p":"B#u","m":"create","t":"node","a":[{"id":"n0","v":0},{"parent":{"rtype":"node","id":"R"},"channel":"preview"}]},
      {"p":"B#t","m":"create","t":"node","a":[{"id":"n1","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"m":"flush","l":"bt"},
      {"p":"B","m":"remove","t":"node","a":["n1"]},
      {"p":"B#u","m":"move","t":"node","a":["n0",{"parent":{"rtype":"node","id":"n1"}}]},
      {"p":"B","m":"batch","edits":[{"p":"B","m":"move","t":"node","a":["n0",{"parent":{"rtype":"node","id":"R"}}]}]},
    ],
  ],
  [
    10527,
    'a preview on a document that leaves the grant and comes back',
    {"layers": true, "outside": true},
    [
      {"p":"B#u","m":"create","t":"node","a":[{"id":"n0","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"p":"A","m":"batch","edits":[{"p":"A","m":"create","t":"node","a":[{"id":"n1","v":0},{"parent":{"rtype":"node","id":"X"}}]}]},
      {"m":"flush","l":"all"},
      {"p":"A#a","m":"set","t":"node","a":["n0","v",91,{"channel":"preview"}]},
      {"p":"A","m":"move","t":"node","a":["n0",{"parent":{"rtype":"node","id":"n1"}}]},
      {"p":"A","m":"undo"},
    ],
  ],
  [
    20008,
    'a preview by the home crosses a refused batch that moved its document',
    {"layers": true},
    [
      {"p":"B","m":"batch","edits":[{"p":"B","m":"create","t":"node","a":[{"id":"n1","v":0},{"parent":{"rtype":"node","id":"R"},"at":"start"}]},{"p":"B","m":"create","t":"node","a":[{"id":"n2","v":0},{"parent":{"rtype":"node","id":"R"}}]}]},
      {"p":"B#t","m":"create","t":"node","a":[{"id":"n3","v":0},{"parent":{"rtype":"node","id":"R"},"channel":"preview"}]},
      {"m":"flush","l":"ab"},
      {"p":"B","m":"set","t":"node","a":["n3","v",65,{"channel":"runtime"}]},
      {"m":"tick"},
      {"p":"A","m":"set","t":"node","a":["n3","o.x",50,{"channel":"preview"}]},
      {"p":"A","m":"remove","t":"node","a":["n2"]},
      {"p":"B","m":"batch","edits":[{"p":"B","m":"move","t":"node","a":["n3",{"parent":{"rtype":"node","id":"n1"}}]},{"p":"B","m":"move","t":"node","a":["n1",{"parent":{"rtype":"node","id":"n2"},"at":"start"}]}]},
    ],
  ],
  [
    20039,
    'a value set between two creates of a document, the first of them refused',
    {"layers": true},
    [
      {"p":"B#u","m":"create","t":"part","a":[{"id":"p0","v":0},{"parent":{"rtype":"node","id":"R"},"at":"start"}]},
      {"p":"A#a","m":"create","t":"node","a":[{"id":"n1","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"m":"flush","l":"aa"},
      {"p":"B#t","m":"batch","edits":[{"p":"B#t","m":"create","t":"node","a":[{"id":"n3","v":0},{"after":"n1"}]},{"p":"B#t","m":"save","t":"node","a":["n1"]}]},
      {"m":"tick"},
      {"p":"A#a","m":"batch","edits":[{"p":"A#a","m":"remove","t":"node","a":["n1"]}]},
      {"p":"B#t","m":"set","t":"node","a":["n3","v",63,{"channel":"runtime"}]},
      {"p":"B#t","m":"create","t":"node","a":[{"id":"n3","v":2}]},
    ],
  ],
  [
    20145,
    'a document created without an ack below one that a refused removal hides',
    {"layers": true, "outside": true, "hidden": true},
    [
      {"p":"B","m":"create","t":"node","a":[{"id":"n3","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"m":"flush","l":"all"},
      {"p":"A","m":"create","t":"node","a":[{"id":"n4","v":0},{"after":"n3"}]},
      {"p":"B#t","m":"batch","edits":[{"p":"B#t","m":"set","t":"node","a":["n3","o.x",67]}]},
      {"m":"flush","l":"bt"},
      {"p":"B#u","m":"create","t":"part","a":[{"id":"p6","v":0},{"parent":{"rtype":"node","id":"n4"},"channel":"preview"}]},
      {"m":"tick"},
      {"p":"B#t","m":"remove","t":"node","a":["n4"]},
      {"p":"B#u","m":"save","t":"node","a":["n4"]},
    ],
  ],
  [
    20309,
    'a value on an unsaved document crosses a refused batch that wrote it too',
    {"layers": true, "hidden": true},
    [
      {"p":"B#t","m":"batch","edits":[{"p":"B#t","m":"create","t":"status","a":[{"id":"s0","v":0},{"parent":{"rtype":"node","id":"R"},"channel":"runtime"}]}]},
      {"p":"A#a","m":"batch","edits":[{"p":"A#a","m":"create","t":"node","a":[{"id":"n2","v":0},{"parent":{"rtype":"node","id":"R"}}]}]},
      {"m":"flush","l":"all"},
      {"p":"B","m":"batch","edits":[{"p":"B","m":"set","t":"node","a":["n2","v",12]},{"p":"B","m":"set","t":"status","a":["s0","o.x",23]},{"p":"B","m":"create","t":"part","a":[{"id":"p11","v":0},{"parent":{"rtype":"node","id":"n2"},"channel":"runtime"}]}]},
      {"m":"flush","l":"bu"},
      {"p":"B#t","m":"set","t":"status","a":["s0","o.x",54]},
    ],
  ],
  [
    20449,
    'a preview set in a refused batch, on an unsaved document it also wrote',
    {"layers": true, "hidden": true},
    [
      {"p":"A#a","m":"create","t":"node","a":[{"id":"n0","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"p":"B#u","m":"create","t":"node","a":[{"id":"n1","v":0},{"parent":{"rtype":"node","id":"R"},"channel":"runtime"}]},
      {"m":"flush","l":"all"},
      {"p":"A","m":"batch","edits":[{"p":"A","m":"remove","t":"node","a":["n0"]}]},
      {"p":"A#a","m":"batch","edits":[{"p":"A#a","m":"set","t":"node","a":["n1","o.x",33,{"channel":"preview"}]},{"p":"A#a","m":"create","t":"node","a":[{"id":"n2","v":0},{"parent":{"rtype":"node","id":"n0"},"at":"start"}]},{"p":"A#a","m":"set","t":"node","a":["n1","v",28]}]},
    ],
  ],
  [
    30117,
    'a preview and a runtime value cross the save of their document',
    {"layers": true, "outside": true, "hidden": true},
    [
      {"p":"A#a","m":"batch","edits":[{"p":"A#a","m":"create","t":"node","a":[{"id":"n1","v":0},{"parent":{"rtype":"node","id":"R"},"channel":"runtime"}]}]},
      {"p":"A#a","m":"create","t":"node","a":[{"id":"n14","v":0},{"after":"n1","channel":"runtime"}]},
      {"m":"flush","l":"all"},
      {"p":"B#t","m":"create","t":"node","a":[{"id":"n14","v":0}]},
      {"m":"tick"},
      {"p":"B","m":"set","t":"node","a":["n14","w",48,{"channel":"preview"}]},
      {"p":"B","m":"batch","edits":[{"p":"B","m":"set","t":"node","a":["n14","w",35,{"channel":"runtime"}]}]},
    ],
  ],
  [
    30277,
    'an unsaved document moved without an ack into a subtree being removed, and written there',
    {"layers": true, "hidden": true},
    [
      {"p":"B#u","m":"create","t":"node","a":[{"id":"n1","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"m":"flush","l":"all"},
      {"p":"B","m":"batch","edits":[{"p":"B","m":"create","t":"status","a":[{"id":"s2","v":0},{"after":"n1"}]}]},
      {"m":"flush","l":"all"},
      {"p":"B#u","m":"batch","edits":[{"p":"B#u","m":"create","t":"node","a":[{"id":"n7","v":0},{"before":"s2","channel":"runtime"}]}]},
      {"p":"B#u","m":"save","t":"node","a":["n7"]},
      {"p":"A#a","m":"create","t":"node","a":[{"id":"n11","v":0},{"parent":{"rtype":"node","id":"R"},"channel":"preview"}]},
      {"m":"flush","l":"all"},
      {"p":"A","m":"set","t":"node","a":["n11","o.x",33,{"channel":"runtime"}]},
      {"p":"B#u","m":"create","t":"part","a":[{"id":"p14","v":0},{"parent":{"rtype":"node","id":"R"},"channel":"preview"}]},
      {"p":"A#a","m":"create","t":"node","a":[{"id":"n15","v":0},{"parent":{"rtype":"node","id":"n7"}}]},
      {"m":"flush","l":"bu"},
      {"p":"A#a","m":"remove","t":"node","a":["n7"]},
      {"p":"B#t","m":"batch","edits":[{"p":"B#t","m":"move","t":"node","a":["n11",{"parent":{"rtype":"node","id":"n15"}}]}]},
      {"p":"A#a","m":"set","t":"node","a":["n11","w",8,{"channel":"preview"}]},
    ],
  ],
  [
    30327,
    'a preview below a document that a refused move and a removal take apart',
    {"layers": true, "outside": true},
    [
      {"p":"B#t","m":"create","t":"node","a":[{"id":"n0","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"p":"B","m":"create","t":"node","a":[{"id":"n3","v":0},{"parent":{"rtype":"node","id":"R"}}]},
      {"m":"flush","l":"all"},
      {"p":"B#u","m":"batch","edits":[{"p":"B#u","m":"create","t":"node","a":[{"id":"n4","v":0},{"after":"n3"}]}]},
      {"m":"flush","l":"all"},
      {"p":"B","m":"batch","edits":[{"p":"B","m":"create","t":"node","a":[{"id":"n5","v":0},{"after":"n0","channel":"runtime"}]}]},
      {"p":"B#t","m":"batch","edits":[{"p":"B#t","m":"move","t":"node","a":["n4",{"parent":{"rtype":"node","id":"n0"}}]}]},
      {"p":"B#u","m":"create","t":"part","a":[{"id":"p14","v":0},{"parent":{"rtype":"node","id":"n4"}}]},
      {"m":"flush","l":"ab"},
      {"p":"B#u","m":"batch","edits":[{"p":"B#u","m":"remove","t":"node","a":["n0"]}]},
      {"m":"tick"},
      {"p":"B","m":"create","t":"part","a":[{"id":"p24","v":0},{"after":"p14","channel":"preview"}]},
      {"p":"A#a","m":"batch","edits":[{"p":"A#a","m":"move","t":"node","a":["n4",{"after":"n5"}]}]},
    ],
  ],
];

describe('known divergences', () => {
  it.each(KNOWN)('%i: %s', async (_seed, _name, opts, steps) => {
    const { difference, repaired } = await play(steps, opts);
    expect(difference).toBeUndefined();
    // Not there by itself: it was found, and says what it was.
    expect(repaired).not.toEqual([]);
  });

  it('an unsaved document removed in a batch that is refused takes what is below it along (seed 3230)', async () => {
    const w = await twoServers({ layers: true });
    try {
      const at = (id: string, channel: string) => ({ ...under(id), channel });
      await w.step(make('A', 'n1', at('R', 'runtime')));
      await w.step(make('A', 'n2', at('n1', 'preview')));
      await w.step(make('A', 'n3'));
      await w.step(flush());
      // A saved document can't go below an unsaved one.
      await w.step(
        batch(edit('A', 'move', 'n3', under('n1')), edit('A', 'remove', 'n1'))
      );
      expect(w.writes.at(-2)!.edit.m).toBe('move');
      expect(w.holds(w.peers.A, 'n1')).toBe(false);
      expect(w.holds(w.peers.A, 'n2')).toBe(false);
      expect(await w.difference()).toBeUndefined();
      expect(w.repaired()).toEqual([]);
    } finally {
      w.close();
    }
  });

  it.todo(
    'with dropped links, layers: 3019 3025 3032 3064 3067 3093, 13% of 3000–3399'
  );
  it.todo('with dropped links, no layers: 3030 3040 3049 3053 3055 3060 3083');
  it.todo(
    'batchFuzz: 88 228 230 263 281 286 1077 1219 3028 3101 3110, with taps 2 1036 2011 3158, about 1 of 100: ' +
      'a write that crosses the refusal of what it is below'
  );
  it.todo(
    'the id of a removed document used for another type in another home, the removal refused: acks hang'
  );
  it.todo('an undo that times out keeps its redo step');
  it.todo(
    'a write from a home on its way as the last mount of its share goes: it stays in memory here ' +
      '(mesh-storage fuzz.test.ts, seed 115)'
  );
  it.todo('seed 94016, 15 steps, drops ab: a document below a node that is gone');
});
