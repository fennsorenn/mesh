/**
 * Class-based models: a document type declared once, as a class with standard
 * (TC39) decorators. The decorators only attach metadata; nothing registers
 * globally. A peer gets its models as an explicit list
 * (`createMeshPeer({ models: [Scene, Note] })`), and `modelOf` compiles a class
 * to the `ModelDecl` the rest of the mesh reads.
 *
 * ```ts
 * @model('scene', { lazy: true, parents: ['project'] })
 * class Scene {
 *   @field('uuid') id!: string;
 *   @field('string') name!: string;
 *   @clockField() @field('timestamp') startEpoch!: number;
 *   static validate(doc: Scene, ctx: ValidateContext<Scene>): Scene { return doc; }
 * }
 * ```
 *
 * A class extending a model comes in two kinds:
 *
 * - with its own `@model('name')` it is another document type. The base
 *   class's collection shows its documents too (see collection.ts).
 * - without one it is a local refinement of the same type: what one peer adds
 *   to a model all of them share (its own checks, its loader), listed in that
 *   peer's `models` in place of the shared class. Other peers need not know,
 *   so it can't declare anything they would have to.
 *
 * Plan: dev-notes/plans/class-models.md.
 */
import { sha256 } from '@noble/hashes/sha2.js';
import { bytesToHex, utf8ToBytes } from '@noble/hashes/utils.js';
import {
  channelName,
  DEFAULT_CHANNELS,
  MESSAGE_CHANNELS,
  type ChannelProps,
  type ChannelRef,
} from './channels.js';
import { HOME_RTYPE } from './home.js';
import type { WireOptions } from './shapes.js';
import type {
  LoadRequest,
  ModelDecl,
  ReadDecl,
  ReadsContext,
  ValidateContext,
} from './collection.js';

// Decorator metadata (`context.metadata`) needs `Symbol.metadata`, which
// runtimes don't all ship yet. The compiled class reads it when the class is
// defined, and this module is imported (and so evaluated) before any class
// using its decorators.
const SymbolWithMetadata = Symbol as { metadata?: symbol };
SymbolWithMetadata.metadata ??= Symbol.for('Symbol.metadata');
const METADATA: symbol = SymbolWithMetadata.metadata;

type Metadata = Record<PropertyKey, unknown>;

/** The decorator's metadata object; missing only when the class was compiled
 *  without decorator metadata support. */
function need(md: Metadata | undefined): Metadata {
  if (!md)
    throw new Error(
      'mesh models need decorator metadata (TypeScript 5.2+ or esbuild 0.21+, standard decorators)'
    );
  return md;
}

/** What a stored field holds: the hint a storage adapter creates its column
 *  from (TypeScript types are gone at run time). */
export type FieldKind =
  | 'string'
  | 'number'
  | 'boolean'
  | 'uuid'
  | 'json'
  | 'timestamp';

/** One declared field of a class model. */
export interface FieldDecl {
  name: string;
  kind: FieldKind;
  /** The field holds a wall-clock time on the writer's clock (see
   *  `ModelDecl.clockFields`). */
  clock?: boolean;
  /** How it is sent (`@wire`). */
  wire?: WireOptions;
}

export interface ModelOptions {
  /** A load boundary (see dev-notes/plans/lazy-types.md). */
  lazy?: boolean;
  /** The channels documents of this type can have values on, bottom to top
   *  (`ModelDecl.channels`). A model that extends another and lists its own
   *  names all of the other's, in the same order, with more wherever it
   *  likes. */
  channels?: ChannelRef[];
  /** `'document'`: a preview of the whole document replaces it as one value,
   *  rather than field by field (`ModelDecl.unit`). */
  unit?: 'field' | 'document';
  /** The types a document of this one may sit under (`ModelDecl.parents`);
   *  default: a home only. */
  parents?: string[];
  /** Keep a sibling order (`ModelDecl.ordered`). */
  ordered?: boolean;
  /** Only a base for other models: no document is created as this type
   *  itself (`ModelDecl.abstract`). Not inherited. */
  abstract?: boolean;
  /** A type of messages, not of documents (`ModelDecl.message`): sent to a
   *  mailbox (`peer.mailboxes`), whose place `parents` is about. */
  message?: boolean;
}

/** A document's data: the class's fields without its methods. What is
 *  stored and replicated, what checks see, and what reads return unless the
 *  class asks for instances. */
export type ModelFields<T> = {
  [K in keyof T as T[K] extends (...args: any[]) => any ? never : K]: T[K];
};

/** What `peer.collection(Class)` reads: instances when the class sets
 *  `static instances = true`, else its fields. (A peer's `instances`
 *  setting can still hand out instances at run time; they have the fields
 *  too.) */
export type ModelRead<C extends ModelClass> = C extends { instances: true }
  ? InstanceType<C>
  : ModelFields<InstanceType<C>>;

/** A class decorated with `@model`, and the static members it may carry.
 *  The statics see the document's fields: checks run on stored data, never
 *  on instances. */
export type ModelClass<T extends object = any> = (abstract new (
  ...args: any[]
) => T) &
  ModelStatics<T>;

/** The static members a model class may carry. */
export interface ModelStatics<T extends object = any> {
  /** Reads return instances of the class (overrides the peer's
   *  `instances` setting; `true` also types reads as instances). */
  instances?: boolean;
  validate?(
    doc: ModelFields<T>,
    ctx: ValidateContext<ModelFields<T>>
  ): ModelFields<T>;
  reads?(
    doc: ModelFields<T>,
    ctx: ReadsContext<ModelFields<T>>
  ): ReadDecl[];
  mountOf?(
    doc: ModelFields<T>
  ): { home: string; root: { rtype: string; id: string } } | null;
  load?(req: LoadRequest): Promise<null | undefined | void> | null | undefined | void;
}

interface Meta {
  rtype?: string;
  /** The class has its own `@model` (else: a local refinement). */
  named: boolean;
  /** The type of the model it extends. */
  base?: string;
  options: ModelOptions;
  fields: FieldDecl[];
}

const META = Symbol('mesh.model');

/** This class's own metadata entry, copied from the inherited one on first
 *  write so a subclass never changes its base class. */
function own(metadata: Metadata): Meta {
  if (!Object.prototype.hasOwnProperty.call(metadata, META)) {
    const inherited = metadata[META] as Meta | undefined;
    metadata[META] = {
      rtype: inherited?.rtype,
      named: false,
      base: inherited?.rtype,
      options: { ...inherited?.options, abstract: undefined },
      fields: (inherited?.fields ?? []).map((f) => ({ ...f })),
    } satisfies Meta;
  }
  return metadata[META] as Meta;
}

function metaOf(cls: Function): Meta | undefined {
  return metadataOf(cls)?.[META] as Meta | undefined;
}

/** The decorator metadata of a class (`context.metadata` as its decorators
 *  left it): where an app reads the annotations its own decorators put there,
 *  under a key of its own. They sit beside the mesh's, are inherited like
 *  them, and mean nothing to the mesh. */
export function metadataOf(
  cls: Function
): Readonly<Record<PropertyKey, unknown>> | undefined {
  return (cls as unknown as Record<symbol, Metadata | undefined>)[METADATA];
}

/** The field entry for `name`, created on first use. Field decorators of one
 *  field run in any order, so each fills in its part. */
function fieldEntry(
  metadata: Metadata,
  name: string | symbol
): FieldDecl {
  if (typeof name !== 'string')
    throw new Error('mesh model fields must have string names');
  const meta = own(metadata);
  let f = meta.fields.find((x) => x.name === name);
  if (!f) {
    // `kind` is set by @field; one left at '' is reported by modelOf.
    f = { name, kind: '' as FieldKind };
    meta.fields.push(f);
  }
  return f;
}

/** Declares the class a model of document type `rtype`. */
export function model(rtype: string, options: ModelOptions = {}) {
  return (_cls: Function, ctx: ClassDecoratorContext): void => {
    const meta = own(need(ctx.metadata));
    if (rtype === meta.base)
      throw new Error(
        `${ctx.name ?? 'class'}: '${rtype}' is the type of the model it extends; leave out @model to add to that type on one peer, or name a new type`
      );
    const theirs = (meta.options.channels ?? DEFAULT_CHANNELS).map(channelName);
    if (meta.base !== undefined && options.channels) {
      const mine = options.channels.map(channelName);
      const kept = mine.filter((c) => theirs.includes(c));
      if (kept.join('\0') !== theirs.join('\0'))
        throw new Error(
          `${ctx.name ?? 'class'}: the channels of '${meta.base}', which it extends, are ${theirs.join(', ')}: list them all, in that order (got ${mine.join(', ')})`
        );
    }
    meta.rtype = rtype;
    meta.named = true;
    meta.options = { ...meta.options, ...options };
  };
}

/** A stored field, with the kind a storage adapter stores it as. */
export function field(kind: FieldKind) {
  return (_v: undefined, ctx: ClassFieldDecoratorContext): void => {
    fieldEntry(need(ctx.metadata), ctx.name).kind = kind;
  };
}

/** The field holds a wall-clock time (ms) on the writer's clock. Combine with
 *  `@field` for the kind (default `'timestamp'`). */
export function clockField() {
  return (_v: undefined, ctx: ClassFieldDecoratorContext): void => {
    fieldEntry(need(ctx.metadata), ctx.name).clock = true;
  };
}

/** How a field's values are sent: rounded to `float32` on channels that aren't
 *  saved, always or never as a binary frame, with the order of its keys kept.
 *  Only what differs from the default needs saying; which keys a value has
 *  never does. */
export function wire(options: WireOptions) {
  return (_v: undefined, ctx: ClassFieldDecoratorContext): void => {
    fieldEntry(need(ctx.metadata), ctx.name).wire = { ...options };
  };
}

/** Is `x` a class decorated with `@model` (directly or through a base)? */
export function isModelClass(x: unknown): x is ModelClass {
  return typeof x === 'function' && metaOf(x)?.rtype !== undefined;
}

/** The type of the model `value` is an instance of, if of one. */
export function modelTypeOf(value: unknown): string | undefined {
  if (typeof value !== 'object' || value === null) return undefined;
  const cls = Object.getPrototypeOf(value)?.constructor;
  return typeof cls === 'function' ? metaOf(cls)?.rtype : undefined;
}

const compiled = new WeakMap<Function, { rtype: string; decl: ModelDecl<any> }>();

/** The document type and `ModelDecl` a model class declares. A subclass
 *  without its own `@model` (say a backend one adding checks or `load`)
 *  compiles to its base's type and declaration, with its own statics. */
export function modelOf<T extends object>(
  cls: ModelClass<T>
): { rtype: string; decl: ModelDecl<any> } {
  const hit = compiled.get(cls);
  if (hit) return hit;
  const meta = metaOf(cls);
  if (!meta?.rtype)
    throw new Error(`${cls.name || 'class'} is not decorated with @model`);
  checkRefinement(cls);
  const fields = meta.fields.map((f) => ({
    ...f,
    kind: f.kind || (f.clock ? 'timestamp' : 'string'),
  }));
  type F = ModelFields<T>;
  const decl: ModelDecl<any> = {
    fields,
    ctor: cls as unknown as ModelDecl<any>['ctor'],
  };
  if (meta.base !== undefined) decl.base = meta.base;
  if (meta.options.abstract) decl.abstract = true;
  if (meta.options.message) {
    decl.message = true;
    decl.channels = [...MESSAGE_CHANNELS];
    for (const o of ['lazy', 'unit', 'ordered'] as const)
      if (meta.options[o] !== undefined)
        throw new Error(`${meta.rtype}: '${o}' means nothing for messages`);
    for (const c of meta.options.channels ?? [])
      if (typeof c === 'string' ? c === 'local' : c.props.local)
        throw new Error(
          `${meta.rtype}: messages can't go on '${channelName(c)}', which is never sent`
        );
  }
  if (cls.validate)
    decl.validate = (doc: unknown, ctx: ValidateContext<F>) =>
      cls.validate!(doc as F, ctx);
  if (cls.mountOf) decl.mountOf = (doc: F) => cls.mountOf!(doc);
  if (cls.reads)
    decl.reads = (doc: F, ctx: ReadsContext<F>) => cls.reads!(doc, ctx);
  if (cls.load) decl.load = (req) => cls.load!(req);
  for (const f of fields)
    if (f.clock && f.wire?.precision)
      throw new Error(`${meta.rtype}: a time ('${f.name}') doesn't fit ${f.wire.precision}`);
  const clock = fields.filter((f) => f.clock).map((f) => f.name);
  if (clock.length) decl.clockFields = clock;
  if (meta.options.channels) decl.channels = [...meta.options.channels];
  if (meta.options.unit) decl.unit = meta.options.unit;
  if (meta.options.lazy) decl.lazy = true;
  if (meta.options.parents) decl.parents = [...meta.options.parents];
  if (meta.options.ordered !== undefined) decl.ordered = meta.options.ordered;
  if (cls.instances !== undefined) decl.instances = cls.instances;
  const out = { rtype: meta.rtype, decl };
  compiled.set(cls, out);
  return out;
}

/** A class without its own `@model` adds to a type on one peer only: what
 *  every peer has to know can't change there. */
function checkRefinement(cls: Function): void {
  for (
    let c: Function | null = cls;
    typeof c === 'function' && metaOf(c);
    c = Object.getPrototypeOf(c)
  ) {
    const md = metadataOf(c)!;
    const mine = Object.prototype.hasOwnProperty.call(md, META)
      ? (md[META] as Meta)
      : undefined;
    // Its metadata object is its base's when it has no decorators.
    const inherited = metadataOf(Object.getPrototypeOf(c)) === md;
    if (mine?.named && !inherited) return;
    const what =
      mine && !inherited
        ? 'fields'
        : Object.prototype.hasOwnProperty.call(c, 'mountOf')
          ? 'mountOf'
          : undefined;
    if (what)
      throw new Error(
        `${c.name || 'class'} adds ${what} to the type '${metaOf(c)!.rtype}' it extends, which other peers wouldn't know: declare them on the shared class, or give it its own @model`
      );
  }
}

/** The nearest class `cls` extends that is a model of another type. */
function baseOf(cls: Function): ModelClass | undefined {
  const rtype = metaOf(cls)?.rtype;
  let c = Object.getPrototypeOf(cls);
  while (typeof c === 'function' && metaOf(c)?.rtype === rtype)
    c = Object.getPrototypeOf(c);
  return isModelClass(c) ? c : undefined;
}

/** Is one of two classes the other, or do both extend one model of this
 *  type (a peer's refinement and the shared class)? */
export function sameModel(a: Function, b: Function): boolean {
  const root = (c: Function): Function => {
    const rtype = metaOf(c)?.rtype;
    let out = c;
    for (
      let up = Object.getPrototypeOf(c);
      typeof up === 'function' && metaOf(up)?.rtype === rtype;
      up = Object.getPrototypeOf(up)
    )
      out = up;
    return out;
  };
  return root(a) === root(b);
}

/** Every type `models` declares, by name: the listed classes and the models
 *  they extend, whether listed or not. */
export function compileModels(
  models: readonly ModelClass[] = []
): Map<string, ModelDecl<any>> {
  if (!Array.isArray(models))
    throw new Error('models: a list of classes decorated with @model');
  const out = new Map<string, ModelDecl<any>>();
  for (const cls of models) {
    if (!isModelClass(cls))
      throw new Error('models: every entry must be a class decorated with @model');
    const { rtype, decl } = modelOf(cls);
    if (out.has(rtype))
      throw new Error(`models: type '${rtype}' is declared twice`);
    out.set(rtype, decl);
  }
  for (const cls of models)
    for (let base = baseOf(cls); base; base = baseOf(base)) {
      const { rtype, decl } = modelOf(base);
      const had = out.get(rtype);
      if (!had) out.set(rtype, decl);
      else if (!sameModel(had.ctor!, base))
        throw new Error(
          `models: '${metaOf(cls)!.rtype}' extends another '${rtype}' than the one listed`
        );
      if (!!decl.message !== !!modelOf(cls).decl.message)
        throw new Error(
          `models: '${metaOf(cls)!.rtype}' extends '${rtype}', and only one of them is a type of messages`
        );
    }
  return out;
}

/** What two peers must agree on before they talk: a hash over all their
 *  declarations that are data (types, what they extend, their fields,
 *  allowed parents, channels and options; the channels' settings), and the
 *  app's own version for what a hash can't see (what a value means, what a
 *  check does). The order things are declared in doesn't count, except that of
 *  a type's channels: they are its layers. */
export function declarationHash(
  models: ReadonlyMap<string, ModelDecl<any>>,
  channels: Iterable<readonly [string, Readonly<ChannelProps>]>,
  version: string
): string {
  const byName = <T extends readonly [string, ...unknown[]]>(l: T[]): T[] =>
    l.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  const types = [...models].map(
    ([rtype, d]) =>
      [
        rtype,
        d.base ?? null,
        !!d.abstract,
        !!d.message,
        [...new Set(d.parents ?? [HOME_RTYPE])].sort(),
        [...new Set((d.channels ?? DEFAULT_CHANNELS).map(channelName))],
        d.unit ?? 'field',
        d.ordered ?? true,
        !!d.lazy,
        byName(
          (d.fields ?? []).map((f) => [f.name, f.kind, !!f.clock, f.wire?.precision ?? null] as const)
        ),
      ] as const
  );
  const chans = [...channels].map(
    ([name, c]) =>
      [name, ...Object.entries(c).sort(([a], [b]) => (a < b ? -1 : 1))] as const
  );
  return bytesToHex(
    sha256(
      utf8ToBytes(JSON.stringify([byName(types), byName(chans), version]))
    )
  );
}
