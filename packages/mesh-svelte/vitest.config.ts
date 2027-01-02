import { svelte } from '@sveltejs/vite-plugin-svelte';
import { defineConfig } from 'vitest/config';

// Resolve workspace packages to their TS sources (the `source` export
// condition) so tests never need a prior build. `browser` makes svelte resolve
// its client runtime (mount, effects) rather than the SSR one.
const conditions = ['source', 'browser', 'svelte', 'import', 'module', 'default'];

export default defineConfig({
  plugins: [svelte()],
  resolve: { conditions },
  ssr: { resolve: { conditions, externalConditions: conditions } },
  test: {
    include: ['test/**/*.test.ts'],
    setupFiles: ['../mesh/test/setup.ts'],
    environment: 'jsdom',
  },
});
