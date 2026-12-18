/**
 * SCRAM credentials, derived in the browser (ADR 0089): the password never
 * leaves the user's machine, the console passes on only what the broker
 * stores. SCRAM-SHA-512's for every client, and SCRAM-SHA-256's beside it,
 * with a salt of its own, for Kafka clients (ADR 0157). The same steps as
 * `lotse_auth::scram::ScramCredential::new`; the password is used as its
 * UTF-8 bytes, as there.
 */

/** The iterations the broker requires at least; the client uses the same. */
export const SCRAM_ITERATIONS = 4096;

/** One mechanism's credential: what the broker keeps. */
export interface ScramKeys {
  salt: string;
  iterations: number;
  stored_key: string;
  server_key: string;
}

/** SHA-512's, and SHA-256's beside it; the cluster keeps the second from cluster version 0.5. */
export interface Credential extends ScramKeys {
  scram_sha_256: ScramKeys;
}

type Hash = 'SHA-512' | 'SHA-256';

const text = new TextEncoder();

const toBase64 = (bytes: Uint8Array): string => {
  let s = '';
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s);
};

/** WebCrypto exists only in secure contexts: https, or localhost. */
export const canDerive = (): boolean => typeof crypto !== 'undefined' && crypto.subtle != null;

async function hmac(hash: Hash, key: Uint8Array, data: string): Promise<Uint8Array> {
  const k = await crypto.subtle.importKey('raw', key, { name: 'HMAC', hash }, false, ['sign']);
  return new Uint8Array(await crypto.subtle.sign('HMAC', k, text.encode(data)));
}

async function keys(hash: Hash, password: string, salt: Uint8Array, iterations: number): Promise<ScramKeys> {
  const bits = hash === 'SHA-512' ? 512 : 256;
  const base = await crypto.subtle.importKey('raw', text.encode(password), 'PBKDF2', false, ['deriveBits']);
  const salted = new Uint8Array(await crypto.subtle.deriveBits({ name: 'PBKDF2', hash, salt, iterations }, base, bits));
  const clientKey = await hmac(hash, salted, 'Client Key');
  const stored = new Uint8Array(await crypto.subtle.digest(hash, clientKey));
  const server = await hmac(hash, salted, 'Server Key');
  return { salt: toBase64(salt), iterations, stored_key: toBase64(stored), server_key: toBase64(server) };
}

/**
 * The credentials for `password`, each with its own salt; the salts are random unless a test passes them.
 */
export async function deriveCredential(
  password: string,
  salt: Uint8Array = crypto.getRandomValues(new Uint8Array(16)),
  iterations: number = SCRAM_ITERATIONS,
  salt256: Uint8Array = crypto.getRandomValues(new Uint8Array(16)),
): Promise<Credential> {
  if (!canDerive()) throw new Error('This page cannot derive a password here: open the console over https or on localhost.');
  const [sha512, sha256] = await Promise.all([
    keys('SHA-512', password, salt, iterations),
    keys('SHA-256', password, salt256, iterations),
  ]);
  return { ...sha512, scram_sha_256: sha256 };
}
