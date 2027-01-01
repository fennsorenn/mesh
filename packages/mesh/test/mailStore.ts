/** What a storage adapter does with the queues of mailboxes, in memory, and
 *  outliving its peer. */
import type { MailStore, StoredMail, StoredPosition } from '../src/mailbox.js';

export class MemoryMailStore implements MailStore {
  readonly boxes = new Map<
    string,
    { messages: StoredMail[]; positions: StoredPosition[] }
  >();
  failing = false;
  private of(box: string) {
    let b = this.boxes.get(box);
    if (!b) this.boxes.set(box, (b = { messages: [], positions: [] }));
    return b;
  }
  load(box: string) {
    return structuredClone(this.of(box));
  }
  add(box: string, mail: StoredMail) {
    if (this.failing) throw new Error('disk full');
    this.of(box).messages.push(structuredClone(mail));
  }
  drop(box: string, seqs: number[]) {
    const b = this.of(box);
    b.messages = b.messages.filter((m) => !seqs.includes(m.seq));
  }
  setPosition(box: string, p: StoredPosition) {
    this.dropPosition(box, p.peer, p.name);
    this.of(box).positions.push({ ...p });
  }
  dropPosition(box: string, peer: string, name: string) {
    const b = this.of(box);
    b.positions = b.positions.filter((p) => p.peer !== peer || p.name !== name);
  }
  remove(box: string) {
    this.boxes.delete(box);
  }
}
