<script lang="ts">
  import { getCanWrite, getCollection, meshDoc, meshField } from '../src/index.js';
  import type { Note } from './helpers.js';

  let { id }: { id: string } = $props();
  const notes = getCollection<Note>('note');
  const doc = $derived(meshDoc(notes, id));
  const title = $derived(meshField(notes, id, 'title', '', { previewIntervalMs: 0 }));
  const can = getCanWrite(notes);
</script>

<h1>{doc.current?.title ?? 'missing'}</h1>
<input {...title.attrs()} disabled={!can.current} />
