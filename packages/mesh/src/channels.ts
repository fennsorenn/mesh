/**
 * Channels: the layers of a document.
 *
 * A document is created on a channel, which is its base: that channel's
 * settings say whether the document is persisted and how long it lives. On
 * every other channel its type lists, a document can carry a patch on top of
 * the base, one per channel: a layer. What reads show is the layers put on top
 * of each other, in the order the model lists its channels (bottom to top; a
 * channel's `priority` overrides that).
 *
 * A channel is declared once, as a constant every model that uses it lists:
 *
 * ```ts
 * const clip = defineChannel('clip', { type: 'local' });
 * @model('node', { channels: ['committed', 'runtime', clip, 'preview'] })
 * ```
 *
 * `type` is the built-in channel whose settings it starts from. The built-in
 * ones are listed by name.
 */

export interface ChannelProps {
  /** `lossy`: values may get lost on the way; only the latest counts. */
  transport: 'reliable' | 'lossy';
  /** Never sent: its values exist on this peer only. */
  local: boolean;
  /** Documents based on it are stored by durable peers; writes to them are
   *  decided (acked) by the home and can be undone. */
  persisted: boolean;
  /** A layer of it is cleared by a newer write to the same path of the base
   *  document (a preview by the commit that ends it). */
  clearedByBase: boolean;
  /** Its values go when the link to the peer that wrote them drops, and a
   *  document based on it goes, with everything below it, when the link to its
   *  creator does. The writer keeps them and sends them again once it is
   *  back. */
  endsWithWriter: boolean;
  /** Backstop: a value its writer hasn't renewed for this long goes. The
   *  writer renews what it still holds. Null: no limit. */
  timeoutMs: number | null;
  /** Its values are checked by the model's `validate`: a document based on it,
   *  and a layer of it as the document it makes. Turn it off for a stream that
   *  can't afford it. */
  validated: boolean;
  /** Its writes are signed by who made them, and the home of the document takes
   *  no others. Turn it off for a stream that can't afford it (a check takes a
   *  browser about 0.3 ms): its values are then only as trustworthy as the
   *  servers they come through. */
  signed: boolean;
  /** Where the layer lies, before the order in the model's list: a higher one
   *  lies on top. Default 0. */
  priority: number;
}

const COMMITTED: ChannelProps = {
  transport: 'reliable',
  local: false,
  persisted: true,
  clearedByBase: false,
  endsWithWriter: false,
  timeoutMs: null,
  validated: true,
  signed: true,
  priority: 0,
};

/** The channels every peer has:
 *  - committed — what is saved: persisted, decided by the home, undoable;
 *  - runtime   — state that lives while its writer runs (a value a graph
 *                sets, a status, a spawned document);
 *  - preview   — high-frequency, latest-wins (a drag, a pose stream);
 *  - local     — values this peer works out for itself, never sent. */
export const BUILTIN_CHANNELS = {
  committed: COMMITTED,
  runtime: { ...COMMITTED, persisted: false, endsWithWriter: true },
  preview: {
    ...COMMITTED,
    transport: 'lossy',
    persisted: false,
    clearedByBase: true,
    endsWithWriter: true,
    timeoutMs: 60_000,
  },
  local: { ...COMMITTED, persisted: false, local: true },
} as const satisfies Readonly<Record<string, ChannelProps>>;

export type ChannelType = keyof typeof BUILTIN_CHANNELS;

/** A channel an app declares (see {@link defineChannel}). */
export interface ChannelDef {
  readonly name: string;
  readonly props: Readonly<ChannelProps>;
}

/** A channel in a model's list: a built-in one by name, or an app's own. */
export type ChannelRef = string | ChannelDef;

/** The channels of a type that lists none. */
export const DEFAULT_CHANNELS: readonly string[] = ['committed', 'preview'];

/** The channels of a type of messages that lists none (mailbox.ts). */
export const MESSAGE_CHANNELS: readonly string[] = ['runtime'];

/** Declare a channel: the settings of a built-in one (`type`), with some of
 *  them changed. */
export function defineChannel(
  name: string,
  {
    type,
    ...over
  }: { type: ChannelType } & Partial<ChannelProps>
): ChannelDef {
  if (name in BUILTIN_CHANNELS)
    throw new Error(`channel '${name}' is built in: give yours another name`);
  const props: ChannelProps = { ...BUILTIN_CHANNELS[type], ...over };
  const bad = (why: string): never => {
    throw new Error(`channel '${name}': ${why}`);
  };
  if (
    props.persisted &&
    (props.transport !== 'reliable' ||
      props.local ||
      props.clearedByBase ||
      props.endsWithWriter ||
      !props.validated ||
      !props.signed ||
      props.timeoutMs !== null)
  )
    bad(
      'what is persisted is sent reliably, checked, signed, and stays until it is removed'
    );
  if (props.timeoutMs !== null && !(props.timeoutMs > 0))
    bad('timeoutMs is a number of milliseconds, or null');
  return Object.freeze({ name, props: Object.freeze(props) });
}

export const channelName = (c: ChannelRef): string =>
  typeof c === 'string' ? c : c.name;

/** The channels a peer knows: the built-in ones, and those its models list. */
export class ChannelRegistry {
  private readonly map = new Map<string, Readonly<ChannelProps>>(
    Object.entries(BUILTIN_CHANNELS)
  );

  constructor(refs: Iterable<ChannelRef> = []) {
    for (const c of refs) {
      if (typeof c === 'string') {
        if (!(c in BUILTIN_CHANNELS))
          throw new Error(
            `unknown channel '${c}': list the constant defineChannel returns`
          );
        continue;
      }
      const had = this.map.get(c.name);
      if (had && JSON.stringify(had) !== JSON.stringify(c.props))
        throw new Error(`channel '${c.name}' is declared twice, differently`);
      this.map.set(c.name, c.props);
    }
  }

  get(name: string): Readonly<ChannelProps> | undefined {
    return this.map.get(name);
  }

  /** Every channel, with its settings. */
  all(): IterableIterator<[string, Readonly<ChannelProps>]> {
    return this.map.entries();
  }
}

/** The channels one type's documents can have values on. */
export class LayerOrder {
  /** Bottom to top. */
  readonly names: readonly string[];
  /** What a document is created on unless its writer says otherwise: the
   *  lowest one. */
  readonly main: string;
  private readonly rank: ReadonlyMap<string, number>;

  constructor(
    rtype: string,
    channels: readonly ChannelRef[],
    private readonly registry: Pick<ChannelRegistry, 'get'>
  ) {
    const own = [...new Set(channels.map(channelName))];
    for (const n of own)
      if (!registry.get(n)) throw new Error(`unknown channel '${n}'`);
    if (!own.length) throw new Error(`${rtype}: lists no channel`);
    const priority = (n: string): number => registry.get(n)!.priority;
    // Array.sort is stable: equal priorities stay in listed order.
    this.names = own.sort((a, b) => priority(a) - priority(b));
    this.rank = new Map(this.names.map((n, i) => [n, i]));
    this.main = this.names[0];
    if (this.names.slice(1).some((n) => this.persisted(n)))
      throw new Error(
        `${rtype}: a type has at most one persisted channel, and it is the lowest one (got ${this.names.join(', ')})`
      );
  }

  has(name: string): boolean {
    return this.rank.has(name);
  }

  /** Does `a` lie above `b`? */
  above(a: string, b: string): boolean {
    return (this.rank.get(a) ?? -1) > (this.rank.get(b) ?? -1);
  }

  props(name: string): Readonly<ChannelProps> | undefined {
    return this.registry.get(name);
  }

  persisted(name: string | undefined): boolean {
    return name !== undefined && !!this.registry.get(name)?.persisted;
  }
}
