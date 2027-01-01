/** Ed25519 by node:crypto, as a Node host would pass it (`signatures`). */
import {
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  sign,
  verify,
} from 'node:crypto';
import type { SignatureScheme } from '../src/signing.js';

// The DER headers of a raw 32 byte key.
const PKCS8 = Buffer.from('302e020100300506032b657004220420', 'hex');
const SPKI = Buffer.from('302a300506032b6570032100', 'hex');

export const nodeEd25519: SignatureScheme = {
  alg: 'ed25519',
  generate: () => {
    const { publicKey, privateKey } = generateKeyPairSync('ed25519');
    return {
      public: publicKey.export({ type: 'spki', format: 'der' }).subarray(-32),
      secret: privateKey.export({ type: 'pkcs8', format: 'der' }).subarray(-32),
    };
  },
  sign: (message, secret) =>
    sign(
      null,
      message,
      createPrivateKey({
        key: Buffer.concat([PKCS8, secret]),
        format: 'der',
        type: 'pkcs8',
      })
    ),
  verify: (signature, message, key) =>
    verify(
      null,
      message,
      createPublicKey({
        key: Buffer.concat([SPKI, key]),
        format: 'der',
        type: 'spki',
      }),
      signature
    ),
};
