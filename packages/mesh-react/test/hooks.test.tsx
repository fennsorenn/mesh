/**
 * The hooks show what the peer holds, whenever it changed. Between a
 * component's render and React's subscription a change reaches no observer: a
 * layout effect makes one there, where an app gets a message from its socket.
 */
import { act, StrictMode, useLayoutEffect } from 'react';
import { describe, expect, it } from 'vitest';
import type { Collection, MeshPeer } from '@fennsorenn/mesh';
import { createMeshPeer } from '@fennsorenn/mesh';
import { createLoopbackPair } from '@fennsorenn/mesh/integration';
import {
  useMeshAll,
  useMeshDoc,
  useMeshField,
  useMeshStatus,
} from '../src/index.js';
import { mount, Note, solo } from './helpers.js';

type Notes = Collection<Note>;
let renders = 0;

/** Every title; `between` runs after the first render, before subscribing. */
function Titles(props: { notes: Notes; between?: () => void }) {
  const all = useMeshAll(props.notes);
  useLayoutEffect(() => props.between?.(), []);
  renders++;
  return <p>{all.map((n) => n.title).join()}</p>;
}

function Title(props: { notes: Notes; id: string; between?: () => void }) {
  const note = useMeshDoc(props.notes, props.id);
  useLayoutEffect(() => props.between?.(), [props.id]);
  return <p>{note?.title}</p>;
}

describe('useMeshSelector', () => {
  it('shows a change made after the subscription', async () => {
    const { notes } = solo();
    const ui = await mount(<Titles notes={notes} />);
    await act(async () => void notes.create({ id: 'a', title: 'One' }));
    expect(ui.text()).toBe('One');
  });

  it('shows a document created between the render and the subscription', async () => {
    const { notes } = solo();
    const ui = await mount(
      <Titles
        notes={notes}
        between={() => void notes.create({ id: 'a', title: 'One' })}
      />
    );
    expect(ui.text()).toBe('One');
  });

  it('shows an edit made between the render and the subscription', async () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'One' });
    const ui = await mount(
      <Title
        notes={notes}
        id="a"
        between={() => void notes.set('a', 'title', 'Two')}
      />
    );
    expect(ui.text()).toBe('Two');
  });

  it('does so when it subscribes again for another document', async () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'A' });
    notes.create({ id: 'b', title: 'B' });
    const ui = await mount(<Title notes={notes} id="a" />);
    await ui.show(
      <Title
        notes={notes}
        id="b"
        between={() => void notes.set('b', 'title', 'B2')}
      />
    );
    expect(ui.text()).toBe('B2');
  });

  it("shows another peer's documents when given its collection", async () => {
    const a = solo('A');
    const b = solo('B');
    a.notes.create({ id: 'a', title: 'of A' });
    b.notes.create({ id: 'b', title: 'of B' });
    const ui = await mount(<Titles notes={a.notes} />);
    await ui.show(<Titles notes={b.notes} />);
    expect(ui.text()).toBe('of B');
  });

  it('renders once when nothing changed in between', async () => {
    const { notes } = solo();
    notes.create({ id: 'a', title: 'One' });
    renders = 0;
    await mount(<Titles notes={notes} />);
    expect(renders).toBe(1);
  });

  it('keeps following the collection in StrictMode', async () => {
    const { notes } = solo();
    const ui = await mount(
      <StrictMode>
        <Titles notes={notes} />
      </StrictMode>
    );
    await act(async () => void notes.create({ id: 'a', title: 'One' }));
    expect(ui.text()).toBe('One');
  });
});

describe('useMeshStatus', () => {
  const Peers = (props: { peer: MeshPeer; between?: () => void }) => {
    const { peers } = useMeshStatus(props.peer);
    useLayoutEffect(() => props.between?.(), []);
    renders++;
    return <p>{peers.map((p) => p.id).join()}</p>;
  };
  async function linked() {
    const link = createLoopbackPair('srv', 'srv#t');
    createMeshPeer({
      identity: { peerId: 'srv' },
      models: [Note],
      transports: [link.a],
    });
    const tab = createMeshPeer({
      identity: { peerId: 'srv#t' },
      models: [Note],
      transports: [link.b],
    });
    await link.flush();
    return { link, tab };
  }

  it('shows a link that dropped between the render and the subscription', async () => {
    const { link, tab } = await linked();
    expect(tab.status().peers).toEqual([{ id: 'srv' }]);
    const ui = await mount(
      <Peers peer={tab} between={() => link.disconnect()} />
    );
    expect(tab.status().peers).toEqual([]);
    expect(ui.text()).toBe('');
  });

  it('follows the link, and renders once until it changes', async () => {
    const { link, tab } = await linked();
    renders = 0;
    const ui = await mount(<Peers peer={tab} />);
    expect(renders).toBe(1);
    expect(ui.text()).toBe('srv');
    await act(async () => link.disconnect());
    expect(ui.text()).toBe('');
  });
});

describe('useMeshField', () => {
  it('with `upTo` shows what is being edited, not what runs on top of it', async () => {
    const { notes } = solo();
    notes.create({ id: 'n', title: 'saved' });
    const Title = ({ upTo }: { upTo?: string }) => (
      <>{useMeshField(notes, 'n', 'title', '', { upTo }).value}</>
    );
    const edited = await mount(<Title upTo="preview" />);
    const shown = await mount(<Title />);
    await act(async () => {
      notes.set('n', 'title', 'live', { channel: 'local' });
    });
    expect([edited.text(), shown.text()]).toEqual(['saved', 'live']);
    await act(async () => {
      notes.set('n', 'title', 'typing', { channel: 'preview' });
    });
    expect([edited.text(), shown.text()]).toEqual(['typing', 'live']);
  });
});
