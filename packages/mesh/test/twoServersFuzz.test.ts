/**
 * Seeded random edits on two servers and their tabs (twoServers.ts), all in
 * the tree the one shares with the other. A failure prints its script. Env:
 * TWO_FUZZ_FROM, TWO_FUZZ_SEEDS, TWO_FUZZ_STEPS; TWO_FUZZ_DROPS (link names,
 * comma-separated: these are cut and restored); TWO_FUZZ_LAYERS: 1 for only
 * documents with layers and any base channel, 0 for none of them.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { playRandom, type LinkName } from './twoServers.js';

const env = (name: string, fallback: number) =>
  Number(process.env[`TWO_FUZZ_${name}`] ?? fallback);
const FROM = env('FROM', 1);
const SEEDS = env('SEEDS', 25);
const STEPS = env('STEPS', 15);
const DROPS = (process.env.TWO_FUZZ_DROPS ?? '')
  .split(',')
  .filter(Boolean) as LinkName[];
const LAYERS = process.env.TWO_FUZZ_LAYERS;

beforeAll(() => void vi.spyOn(console, 'error').mockImplementation(() => {}));
afterAll(() => void vi.restoreAllMocks());

describe.each(LAYERS ? [LAYERS === '1'] : [false, true])(
  'random edits of two servers agree (layers: %s)',
  (layers) => {
    for (let seed = FROM; seed < FROM + SEEDS; seed++)
      it(`seed ${seed}`, async () => {
        const { steps, difference, repaired } = await playRandom(seed, STEPS, {
          drops: DROPS,
          ackMs: DROPS.length ? 100 : undefined,
          outside: seed % 3 === 0,
          hidden: seed % 4 === 1,
          layers,
        });
        if (difference)
          expect.fail(
            `${difference}\nrepaired: ${repaired.join('; ')}\n${steps.map((s) => JSON.stringify(s)).join('\n')}`
          );
      });
  }
);
