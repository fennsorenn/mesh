/**
 * Random edits on two servers and their tabs while the links between them are
 * cut and restored (twoServers.ts): in the end all hold the same. What is lost
 * with a link, or crosses a refusal, they find by comparing (repair.ts). Before
 * they did, about 1 in 10 of these seeds ended with a difference. Other seeds:
 * twoServersFuzz.test.ts with TWO_FUZZ_DROPS.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { playRandom, type LinkName } from './twoServers.js';

beforeAll(() => {
  vi.spyOn(console, 'error').mockImplementation(() => {});
  vi.spyOn(console, 'debug').mockImplementation(() => {});
});
afterAll(() => void vi.restoreAllMocks());

const agree = async (
  seed: number,
  steps: number,
  drops: LinkName[],
  layers: boolean
) => {
  const run = await playRandom(seed, steps, {
    drops,
    ackMs: 100,
    outside: seed % 3 === 0,
    hidden: seed % 4 === 1,
    layers,
  });
  if (run.difference)
    expect.fail(
      `${run.difference}\nrepaired: ${run.repaired.join('; ')}\n${run.steps.map((s) => JSON.stringify(s)).join('\n')}`
    );
};

describe.concurrent.each([false, true])('with dropped links, layers: %s', (layers) => {
  it.each(Array.from({ length: 100 }, (_, i) => 3000 + i))(
    'seed %i',
    (seed) => agree(seed, 60, ['ab', 'bt', 'aa'], layers),
    20_000
  );
  it('seed 94016, a document below one that is gone', () =>
    agree(94016, 15, ['ab'], layers), 20_000);
});
