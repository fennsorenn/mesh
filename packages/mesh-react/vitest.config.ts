import { defineConfig } from 'vitest/config';

// Resolve workspace packages to their TS sources (the `source` export
// condition) so tests never need a prior build.
const conditions = ['source', 'browser', 'import', 'module', 'default'];

export default defineConfig({
  resolve: { conditions },
  ssr: { resolve: { conditions, externalConditions: conditions } },
  test: {
    include: ['test/**/*.test.tsx'],
    setupFiles: ['../mesh/test/setup.ts'],
    environment: 'jsdom',
  },
});
