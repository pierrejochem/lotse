import { describe, expect, it } from 'vitest';
import { deriveCredential, SCRAM_ITERATIONS } from './scramCredential';

// The same literals as `the_credential_matches_the_browsers_vector` and
// `the_sha256_credential_matches_the_browsers_vector` in
// crates/lotse-auth/src/tests.rs, computed outside both code bases.
describe('deriveCredential', () => {
  it('matches the broker side for the shared vectors', async () => {
    const salt = Uint8Array.from({ length: 16 }, (_, i) => i);
    const salt256 = Uint8Array.from({ length: 16 }, (_, i) => 16 + i);
    const c = await deriveCredential('correct horse battery staple', salt, SCRAM_ITERATIONS, salt256);
    expect(c).toEqual({
      salt: 'AAECAwQFBgcICQoLDA0ODw==',
      iterations: SCRAM_ITERATIONS,
      stored_key: '133LyyyTZ9u5IxaWPaWk5l5TKP2fEQFyDZSCuv3A0BNEgOl12WJueHXEA4U0zvd8TvaaXp8dVHFJTV2VvQOaAg==',
      server_key: 'g8+8PdM5XuazUPbNGNF2tHolTXi0sKq726W8O6Rxo6ojgek5eSxEeRvKezIBKIr9zgQiZ0TMBHNhodkJr8OyFw==',
      scram_sha_256: {
        salt: 'EBESExQVFhcYGRobHB0eHw==',
        iterations: SCRAM_ITERATIONS,
        stored_key: 'yYs5GPWUIglFSTJlEhq0hNhDegYaxT9zCXjy/XRI5VY=',
        server_key: 'UU3d1fhIyk7txzvPer5TJmCB/2r3+pSYbhx1/DrEa/I=',
      },
    });
  });

  it('uses fresh salts each time, one per mechanism', async () => {
    const [a, b] = await Promise.all([deriveCredential('pw'), deriveCredential('pw')]);
    expect(a.salt).not.toEqual(b.salt);
    expect(atob(a.salt)).toHaveLength(16);
    expect(atob(a.scram_sha_256.salt)).toHaveLength(16);
    expect(a.scram_sha_256.salt).not.toEqual(a.salt);
  });
});
