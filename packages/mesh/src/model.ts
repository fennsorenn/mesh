/**
 * Class-based models: a document type declared once, as a class with standard
 * (TC39) decorators. The decorators only attach metadata; nothing registers
 * globally. A peer gets its models as an explicit list
 * (`createMeshPeer({ models: [Scene, Note] })`), and `modelOf` compiles a class
 * to the `ModelDecl` the rest of the mesh reads, so the record form keeps
 * working next to it.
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
 * Plan: dev-notes/plans/class-models.md.
 */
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
}

export interface ModelOptions {
  /** A load boundary (see dev-notes/plans/lazy-types.md). */
  lazy?: boolean;
  /** Allowed channels (`ModelDecl.channels`). */
  channels?: string[];
  /** The types a document of this one may sit under (`ModelDecl.parents`);
   *  default: a home only. */
  parents?: string[];
  /** Keep a sibling order (`ModelDecl.ordered`). */
  ordered?: boolean;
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
export interface ModelClass<T extends object = any> {
  new (...args: any[]): T;
  prototype: T;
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
      options: { ...inherited?.options },
      fields: (inherited?.fields ?? []).map((f) => ({ ...f })),
    } satisfies Meta;
  }
  return metadata[META] as Meta;
}

function metaOf(cls: Function): Meta | undefined {
  const md = (cls as unknown as Record<symbol, Metadata | undefined>)[METADATA];
  return md?.[META] as Meta | undefined;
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
    meta.rtype = rtype;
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

/** Is `x` a class decorated with `@model` (directly or through a base)? */
export function isModelClass(x: unknown): x is ModelClass {
  return typeof x === 'function' && metaOf(x)?.rtype !== undefined;
}

const compiled = new WeakMap<Function, { rtype: string; decl: ModelDecl<any> }>();

/** The document type and `ModelDecl` a model class declares. A subclass (say
 *  a backend one adding `load`) compiles with its base's declaration plus its
 *  own statics. */
export function modelOf<T extends object>(
  cls: ModelClass<T>
): { rtype: string; decl: ModelDecl<any> } {
  const hit = compiled.get(cls);
  if (hit) return hit;
  const meta = metaOf(cls);
  if (!meta?.rtype)
    throw new Error(`${cls.name || 'class'} is not decorated with @model`);
  const fields = meta.fields.map((f) => ({
    ...f,
    kind: f.kind || (f.clock ? 'timestamp' : 'string'),
  }));
  type F = ModelFields<T>;
  const decl: ModelDecl<any> = { fields, ctor: cls };
  if (cls.validate)
    decl.validate = (doc: unknown, ctx: ValidateContext<F>) =>
      cls.validate!(doc as F, ctx);
  if (cls.mountOf) decl.mountOf = (doc: F) => cls.mountOf!(doc);
  if (cls.reads)
    decl.reads = (doc: F, ctx: ReadsContext<F>) => cls.reads!(doc, ctx);
  if (cls.load) decl.load = (req) => cls.load!(req);
  const clock = fields.filter((f) => f.clock).map((f) => f.name);
  if (clock.length) decl.clockFields = clock;
  if (meta.options.channels) decl.channels = [...meta.options.channels];
  if (meta.options.lazy) decl.lazy = true;
  if (meta.options.parents) decl.parents = [...meta.options.parents];
  if (meta.options.ordered !== undefined) decl.ordered = meta.options.ordered;
  if (cls.instances !== undefined) decl.instances = cls.instances;
  const out = { rtype: meta.rtype, decl };
  compiled.set(cls, out);
  return out;
}
