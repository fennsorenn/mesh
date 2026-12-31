/**
 * Per-type lazy loading (lazy.ts; plan: dev-notes/plans/lazy-types.md).
 *
 * Server S stores a tree: projects (always in memory) ⊃ scenes (lazy) ⊃
 * notes (below a lazy type: they load with their scene). Its loader reads an
 * in-memory "database"; a tap writes committed changes back. Tab S#t
 * subscribes and writes like any participant.
 */
import { describe, expect, it } from "vitest";
import { createLoopbackPair } from "../src/loopback.js";
import { createMeshPeer, type MeshPeer } from "../src/peer.js";
import type { LoadRequest, ModelDecl } from "../src/collection.js";
import type { MeshLoader } from "../src/lazy.js";
import type { MeshMessage } from "../src/wire.js";
import type { MeshTransport } from "../src/transport.js";
import { atHome, home, RUCD } from "./grantShapes.js";
import { declare } from './declare.js';

interface Row {
  rtype: string;
  doc: Record<string, unknown> & { id: string };
  parent: string | null;
}

const V = { t: 1, c: 0, n: "S" };
const LAZY = new Set(["scene"]);

/** The stored tree: p1 ⊃ s1 ⊃ n1, n2; p1 ⊃ s2 ⊃ n3. */
function database(): Map<string, Row> {
  const db = new Map<string, Row>();
  const row = (rtype: string, doc: Row["doc"], parent: string | null) =>
    db.set(doc.id, { rtype, doc, parent });
  row("project", { id: "p1", name: "P" }, null);
  row("scene", { id: "s1", name: "One" }, "p1");
  row("note", { id: "n1", text: "a" }, "s1");
  row("note", { id: "n2", text: "b" }, "s1");
  row("scene", { id: "s2", name: "Two" }, "p1");
  row("note", { id: "n3", text: "c" }, "s2");
  return db;
}

/** A loader over `db` that puts into `peer`. */
function dbLoader(db: Map<string, Row>, peerRef: { peer?: MeshPeer }) {
  const calls: LoadRequest[] = [];
  const children = (id: string) =>
    [...db.values()].filter((r) => r.parent === id);
  const put = (r: Row) =>
    peerRef.peer!.collection(r.rtype).put(r.doc as never, {
      v: V,
      place: placeOf(r),
    });
  const path = (id: string): Row[] => {
    const out: Row[] = [];
    for (let r = db.get(id); r; r = r.parent ? db.get(r.parent) : undefined)
      out.unshift(r);
    return out;
  };
  const loader: MeshLoader & { fail?: boolean } = {
    async load(req) {
      calls.push(req);
      await Promise.resolve();
      if (loader.fail) throw new Error("database down");
      const r = db.get(req.id);
      if (!r) return null;
      if (req.scope === "subtree") {
        const walk = (x: Row) => {
          put(x);
          for (const c of children(x.doc.id)) walk(c);
        };
        for (const a of path(req.id).slice(0, -1)) put(a);
        walk(r);
        return;
      }
      // The unit: the nearest lazy ancestor-or-self, down to the next lazy.
      let root = r;
      for (const a of path(req.id).reverse())
        if (LAZY.has(a.rtype)) {
          root = a;
          break;
        }
      for (const a of path(root.doc.id)) put(a);
      const walk = (x: Row) => {
        for (const c of children(x.doc.id))
          if (!LAZY.has(c.rtype)) {
            put(c);
            walk(c);
          }
      };
      walk(root);
    },
  };
  return { loader, calls };
}

const MODELS: Record<string, ModelDecl<any>> = {
  project: {},
  scene: { lazy: true, parents: ["project"] },
  note: { parents: ["scene"] },
};

/** Where a stored row sits. */
const placeOf = (r: Row) => ({
  parent: r.parent
    ? { rtype: r.rtype === "note" ? "scene" : "project", id: r.parent }
    : home("S"),
  order: "",
});

/** Records what a transport delivers. */
function recorded(t: MeshTransport, seen: MeshMessage[]): MeshTransport {
  return {
    start: (h) =>
      t.start({
        ...h,
        message: (peer, msg) => {
          seen.push(msg);
          h.message(peer, msg);
        },
      }),
    stop: () => t.stop(),
  };
}

function rig(
  opts: {
    models?: Record<string, ModelDecl<any>>;
    unloadIdleMs?: number;
  } = {},
) {
  const db = database();
  const ref: { peer?: MeshPeer } = {};
  const { loader, calls } = dbLoader(db, ref);
  const types = opts.models ?? MODELS;
  const models = declare(types);
  const lb = createLoopbackPair("S", "S#t");
  const atTab: MeshMessage[] = [];
  const s = createMeshPeer({
    identity: { peerId: "S" },
    transports: [lb.a],
    models,
    loader,
    unloadIdleMs: opts.unloadIdleMs,
    ackTimeoutMs: 500,
  });
  ref.peer = s;
  const t = createMeshPeer({
    identity: { peerId: "S#t" },
    transports: [recorded(lb.b, atTab)],
    models,
  });
  for (const rtype of Object.keys(types)) {
    const col = s.collection(rtype);
    // Committed changes go back to the database (a loader's own puts don't).
    col.onCommitted((c) => {
      if (c.hydrate || c.dropped || c.channel !== "committed") return;
      if (c.op === "remove") db.delete(c.id);
      else if (c.doc) {
        const doc = c.doc as Row["doc"];
        const p = c.place?.parent;
        db.set(c.id, {
          rtype,
          doc: { ...doc },
          parent: p && p.rtype !== "home" ? p.id : null,
        });
      }
    });
    t.collection(rtype);
  }
  s.grants.grant(atHome("S", "S#t", Object.keys(types), RUCD));
  // Startup: the always-loaded type is hydrated by the app.
  s.collection("project").put(db.get("p1")!.doc as never, { v: V });
  const flush = async () => {
    for (let i = 0; i < 6; i++) await lb.flush();
  };
  const settle = async () => {
    for (let i = 0; i < 4; i++) {
      await flush();
      await new Promise((r) => setTimeout(r, 0));
    }
  };
  return { s, t, db, loader, calls, flush, settle, atTab };
}

describe("loading on demand", () => {
  it("a lazy type is not in memory until something asks for it", async () => {
    const { s, calls, settle } = rig();
    const scenes = s.collection("scene");
    const notes = s.collection("note");
    expect(scenes.get("s1")).toBeUndefined(); // the miss starts a load
    expect(scenes.isLoading("s1")).toBe(true);
    const arrived: string[] = [];
    notes.observe("n1", (c) => arrived.push(c.id));
    await settle();
    expect(scenes.get("s1")).toMatchObject({ name: "One" });
    // The unit: the scene and the notes below it, not the other scene.
    expect(notes.get("n1")).toMatchObject({ text: "a" });
    expect(scenes.get("s2")).toBeUndefined();
    expect(arrived).toEqual(["n1"]);
    expect(calls[0]).toEqual({ rtype: "scene", id: "s1", scope: "node" });
  });

  it("load(id) waits; an id that does not exist is remembered as absent", async () => {
    const { s, calls } = rig();
    expect(await s.collection("note").load("n3")).toMatchObject({ text: "c" });
    expect(s.collection("scene").get("s2")).toMatchObject({ name: "Two" }); // its unit
    const before = calls.length;
    expect(await s.collection("note").load("nope")).toBeUndefined();
    expect(await s.collection("note").load("nope")).toBeUndefined();
    expect(calls.length).toBe(before + 1);
  });

  it("a model's own load answers first; undefined hands over, null means absent", async () => {
    const own: LoadRequest[] = [];
    const models = {
      ...MODELS,
      scene: {
        ...MODELS.scene,
        load: async (req: LoadRequest) => {
          own.push(req);
          return req.id === "gone" ? null : undefined;
        },
      },
    };
    const { s, calls } = rig({ models });
    await s.collection("scene").load("s1");
    expect(own.map((r) => r.id)).toEqual(["s1"]);
    expect(calls.map((r) => r.id)).toEqual(["s1"]); // handed over
    await s.collection("scene").load("gone");
    expect(calls.map((r) => r.id)).toEqual(["s1"]); // null: not handed over
  });
});

describe("writes wait for what they need", () => {
  it("a local write to an unloaded document loads it, then is decided", async () => {
    const { s, db } = rig();
    const h = s.collection("note").update("n1", { text: "A" });
    expect((await h.ack).status).toBe("acked");
    expect(db.get("n1")!.doc.text).toBe("A");
    expect(s.collection("note").get("n2")).toMatchObject({ text: "b" });
  });

  it("a participant's write to what the server has not loaded waits for it", async () => {
    // The tab holds a cached copy (as after a server restart); the server
    // has only the project in memory.
    const { s, t, db, calls, settle } = rig();
    for (const id of ["p1", "s1"])
      t.collection(db.get(id)!.rtype).put(db.get(id)!.doc as never, {
        v: V,
        place: placeOf(db.get(id)!),
      });
    await settle(); // linked
    const h = t
      .collection("note")
      .create({ id: "n9", text: "new" }, { parent: { rtype: "scene", id: "s1" } });
    expect(await h.ack).toMatchObject({ status: "acked" });
    await settle();
    expect(calls.map((c) => c.id)).toContain("s1");
    expect(db.get("n9")?.parent).toBe("s1");
    expect(s.collection("note").get("n1")).toMatchObject({ text: "a" }); // its unit
  });

  it("a failed load refuses the write waiting on it", async () => {
    const { s, loader } = rig();
    loader.fail = true;
    const outcome = await s.collection("note").update("n1", { text: "A" }).ack;
    expect(outcome).toMatchObject({
      status: "rejected",
      reason: "load-failed",
    });
  });
});

describe("checks never decide on partial data", () => {
  const counted = (declared: boolean): Record<string, ModelDecl<any>> => ({
    ...MODELS,
    project: {
      ...MODELS.project,
      // A project may hold at most 3 notes in all its scenes.
      validate: (doc: any, ctx) => {
        const n = ctx.store.descendants(doc.id, "note").length;
        if (n > 3) throw new Error("too many notes");
        return doc;
      },
      ...(declared
        ? {
            reads: (doc: { id: string }) => [
              { rtype: "project", id: doc.id, scope: "subtree" as const },
            ],
          }
        : {}),
    },
  });

  it("an undeclared read under an incomplete node refuses the write", async () => {
    const { s } = rig({ models: counted(false) });
    const outcome = await s.collection("project").update("p1", { name: "Q" })
      .ack;
    expect(outcome).toMatchObject({ status: "rejected", reason: "incomplete" });
  });

  it("a declared read is loaded first, then the check runs on all of it", async () => {
    const { s, db } = rig({ models: counted(true) });
    const outcome = await s.collection("project").update("p1", { name: "Q" })
      .ack;
    expect(outcome.status).toBe("acked");
    expect(db.get("p1")!.doc.name).toBe("Q");
    expect(s.lazy.isComplete("p1")).toBe(true);
  });

  it("once its subtree is loaded, an undeclared listing is fine", async () => {
    const { s } = rig({ models: counted(false) });
    await s.lazy.ensure({ rtype: "project", id: "p1" }, "subtree");
    expect(
      (await s.collection("project").update("p1", { name: "Q" }).ack).status,
    ).toBe("acked");
  });

  it("markComplete makes a node complete without loading", async () => {
    const { s, calls } = rig({ models: counted(false) });
    s.lazy.markComplete(["p1"]);
    expect(
      (await s.collection("project").update("p1", { name: "Q" }).ack).status,
    ).toBe("acked");
    expect(calls).toEqual([]);
  });
});

describe("subscriptions", () => {
  it("a rooted subscription loads its subtree and is served complete", async () => {
    const { t, atTab, calls } = rig();
    await t.subscribe({
      types: ["scene", "note"],
      root: { rtype: "scene", id: "s1" },
    });
    expect(t.collection("note").get("n2")).toMatchObject({ text: "b" });
    expect(calls).toContainEqual({
      rtype: "scene",
      id: "s1",
      scope: "subtree",
    });
    const ok = atTab.find((m) => m.t === "sub_ok") as Extract<
      MeshMessage,
      { t: "sub_ok" }
    >;
    // Complete at the subscription's root; never for the whole home, which
    // is not all in memory. (S#t's own home S caches as before.)
    expect(ok.complete).toContainEqual({
      home: "S",
      root: { rtype: "scene", id: "s1" },
    });
    expect(ok.complete).not.toContainEqual({ home: "S", root: null });
  });

  it("a subscription without a root is served from memory, never complete", async () => {
    const { s, t, atTab, calls } = rig();
    await s.collection("scene").load("s1");
    const before = calls.length;
    await t.subscribe({ types: ["scene", "note"] });
    expect(t.collection("scene").get("s1")).toBeDefined();
    expect(t.collection("scene").get("s2")).toBeUndefined();
    expect(calls.length).toBe(before);
    const ok = atTab.find((m) => m.t === "sub_ok") as Extract<
      MeshMessage,
      { t: "sub_ok" }
    >;
    expect(ok.complete.some((c) => c.home === "S")).toBe(false);
  });

  it("a failed load refuses the subscription", async () => {
    const { t, loader, atTab, settle } = rig();
    loader.fail = true;
    void t.subscribe({ types: ["note"], root: { rtype: "scene", id: "s1" } });
    await settle();
    expect(atTab.some((m) => m.t === "sub_err")).toBe(true);
  });
});

describe("unloading", () => {
  it("only what nothing holds; its ancestors become incomplete", async () => {
    const { s, t, settle } = rig();
    const sub = await t.subscribe({
      types: ["scene", "note"],
      root: { rtype: "scene", id: "s1" },
    });
    await s.lazy.ensure({ rtype: "project", id: "p1" }, "subtree");
    expect(s.lazy.isComplete("p1")).toBe(true);
    expect(s.lazy.unload({ rtype: "scene", id: "s1" })).toMatchObject({
      unloaded: false,
      reason: "held",
    });
    sub.unsubscribe();
    await settle();
    const r = s.lazy.unload({ rtype: "note", id: "n1" }); // its unit: s1
    expect(r).toMatchObject({ unloaded: true });
    expect(new Set(r.ids)).toEqual(new Set(["s1", "n1", "n2"]));
    expect(s.collection("scene").replica.has("s1")).toBe(false);
    expect(s.collection("scene").replica.has("s2")).toBe(true);
    expect(s.lazy.isComplete("p1")).toBe(false);
    expect(s.lazy.unload({ rtype: "project", id: "p1" })).toMatchObject({
      reason: "not-lazy",
    });
  });

  it("unloading stores nothing and loses nothing: a reload brings back the last write", async () => {
    const { s, db } = rig();
    expect(
      (await s.collection("note").update("n1", { text: "A" }).ack).status,
    ).toBe("acked");
    const rows = db.size;
    expect(s.lazy.unload({ rtype: "scene", id: "s1" }).unloaded).toBe(true);
    expect(db.size).toBe(rows); // nothing deleted in storage
    expect(await s.collection("note").load("n1")).toMatchObject({ text: "A" });
  });

  it("retains and local observers hold", async () => {
    const { s } = rig();
    const release = await s.lazy.retain({ rtype: "scene", id: "s1" });
    expect(s.lazy.unload({ rtype: "scene", id: "s1" }).reason).toBe("held");
    release();
    const stop = s.collection("note").observe({ subtree: "s1" }, () => {});
    expect(s.lazy.unload({ rtype: "scene", id: "s1" }).reason).toBe("held");
    stop();
    s.collection("note").observe("**", () => {}); // watches all, holds nothing
    expect(s.lazy.unload({ rtype: "scene", id: "s1" }).unloaded).toBe(true);
  });

  it("an idle unit goes after unloadIdleMs", async () => {
    const { s } = rig({ unloadIdleMs: 20 });
    const unloaded: string[] = [];
    s.lazy.onUnload((ref) => unloaded.push(ref.id));
    await s.collection("scene").load("s1");
    await new Promise((r) => setTimeout(r, 80));
    expect(unloaded).toEqual(["s1"]);
    expect(s.collection("scene").replica.has("s1")).toBe(false);
    s.close();
  });
});

describe("a peer without a loader", () => {
  it("loads nothing; what it reads it asks others for (units.test.ts)", async () => {
    const p = createMeshPeer({ identity: { peerId: "X" }, models: declare(MODELS) });
    expect(p.lazy.active).toBe(false);
    expect(p.collection("scene").get("s1")).toBeUndefined();
    // Nobody to ask yet, so whether there is one isn't known.
    expect(p.collection("scene").isLoading("s1")).toBe(true);
    expect(p.collection("scene").isComplete("s1")).toBe(false);
    p.close();
  });
});
