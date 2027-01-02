/** `toEqual` compares symbol keys, so a document read from the mesh would
 *  never equal its fields written out. Here it does: everything else is
 *  compared as always, and the parent too once the expectation names one
 *  (`withParent`, or another document read from the mesh). */
import { expect } from 'vitest';

const PARENT = Symbol.for('mesh.parent');
const has = (x: unknown): x is object =>
  typeof x === 'object' && x !== null && Object.hasOwn(x, PARENT);

expect.addEqualityTesters([
  function (this: { equals: (...a: any[]) => boolean }, a, b, testers) {
    if (has(a) === has(b) || typeof a !== 'object' || typeof b !== 'object')
      return undefined;
    const bare = (x: unknown): unknown => {
      if (!has(x)) return x;
      const out = Object.assign(Object.create(Object.getPrototypeOf(x)), x);
      delete out[PARENT];
      return out;
    };
    return this.equals(bare(a), bare(b), testers);
  },
]);
