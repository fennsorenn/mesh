# Decision log (autonomous session, 2026-10-16)

Every non-trivial call made while the user was away, with the commit that carries
it, so each can be reviewed and reverted.

## feature/extract-from-vspark

- **Committed without per-commit confirmation** — the user explicitly authorized autonomous, cleanly revertible commits for this session, overriding CLAUDE.md's "confirm commits" rule. (all commits)
- **Did not spawn the `doc-updater` agent; wrote dev-notes directly** — a background agent editing the same working tree while I commit autonomously risks mixing its edits into unrelated commits. (9f699e4)
- **Also moved `containment.ts` (`ContainmentIndex`) out of `@vspark/shared`** — `peer.ts` depends on it via `sync.ts`'s re-export; not named in the task but required. (a42e3a6)
- **Shared sources go into `packages/mesh/src` (`sync.ts`, `containment.ts`, `fracIndex.ts`), not a separate core package** — nothing else would consume a split-out package; one fewer thing to publish. File name `sync.ts` kept for traceability. (a42e3a6)
- **Dropped from `sync.ts`: `SyncEnvelope`, `ResourceClass`, `SyncOp`, `SYNC_MESSAGE_KIND`, `makeHlcClock`, `keyMatches`, `SubscriptionHub` (+ their tests)** — vspark's legacy envelope bus, unused by any mesh code or test; vspark still uses them, so it keeps its own copy when repointed. (6137232)
- **Kept though unused by mesh: clock-offset helpers (`estimateClockOffset`, `makeOffsetTracker`, `localizeAnchor`, `TemporalAnchor`), `evaluateAccess`, `grantCoversSubscription`** — generic (not vspark-specific), small, and vspark's mesh endpoints use the offset tracker. (6137232)
- **The package index exports the whole core model** (HLC, participant helpers, addressing, grant/subscription matchers, `ContainmentIndex`, fracIndex helpers) and `mesh-transports` imports participant helpers from `@fennsorenn/mesh` — so consumers depend on one package. (6137232)
- **Build = plain `tsc -p tsconfig.build.json` per package, no bundler** — sources already use `.js` import suffixes, so emitted ESM runs in Node as is (smoke-tested). (78d4c52)
- **`exports` carry a `source` condition first (→ `src/*.ts`), then `types`/`import` → `dist`; tsconfig `customConditions: ["source"]` and vitest `resolve.conditions`** — the "dev-friendly path": workspace typecheck/tests run against sources with no build; consumers without the condition get dist. A consumer may opt into sources (e.g. Vite `resolve.conditions`). (78d4c52)
- **`files: ["dist", "src"]`** — ships sources so declaration maps and the `source` condition resolve. (78d4c52)
- **`license: "UNLICENSED"`** — no license was specified; placeholder until the user picks one. (78d4c52)
- **Inter-package deps are `workspace:^`** — pnpm rewrites to `^0.1.0` on publish. (78d4c52)
- **mesh-transports keeps its three subpath exports (`./wsServer`, `./wsClient`, `./webrtc`), no root export** — keeps `ws` (Node-only) out of browser bundles. (78d4c52)
- **mesh.md imported verbatim, then trimmed in a separate commit** — so the trim is reviewable as a diff. (8c8adc0, 21674bf)
- **README quick start is also a test (`test/readme.test.ts`)** — keeps the example honest. (9f699e4)
