<script lang="ts">
  import type { MeshPeer } from '@fennsorenn/mesh';
  import { setMeshContext } from '../src/index.js';
  import Editor from './Editor.svelte';

  let { peer, id }: { peer: MeshPeer; id: string } = $props();
  setMeshContext(peer);
</script>

<Editor {id} />
