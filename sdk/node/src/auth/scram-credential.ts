import { randomBytes } from "node:crypto";
import type { ScramCredentialData } from "../proto/messages.js";
import type { AlterUserRequest } from "../proto/request.js";
import { MAX_ITERATIONS, MIN_ITERATIONS } from "./scram-client.js";
import {
  CLIENT_KEY,
  hmac,
  hmac256,
  saltedPassword256Sync,
  saltedPasswordSync,
  SERVER_KEY,
  sha256,
  sha512,
} from "./scram.js";

/** The salt length `forPassword` uses. */
export const SALT_BYTES = 16;

/** The key length of a SCRAM-SHA-256 credential, `forPasswordSha256`'s. */
export const SHA256_KEY_BYTES = 32;

/**
 * What a node keeps for one SCRAM user: salt, iteration count, `StoredKey` and `ServerKey`. Neither the password nor
 * anything that lets one log in without it is stored or sent: a stolen credential lets an attacker impersonate the
 * server, not the user. SCRAM-SHA-512's by default (64-byte keys); `ofSha256` and `forPasswordSha256` make the
 * SCRAM-SHA-256 credential a node keeps beside it for Kafka clients (32-byte keys, ADR 0157).
 */
export class ScramCredential {
  readonly salt: Uint8Array;
  readonly iterations: number;
  /** `H(ClientKey)`, 64 bytes (32 for SCRAM-SHA-256). */
  readonly storedKey: Uint8Array;
  /** `HMAC(SaltedPassword, "Server Key")`, 64 bytes (32 for SCRAM-SHA-256). */
  readonly serverKey: Uint8Array;

  constructor(salt: Uint8Array, iterations: number, storedKey: Uint8Array, serverKey: Uint8Array) {
    this.salt = Uint8Array.from(salt);
    this.iterations = iterations;
    this.storedKey = Uint8Array.from(storedKey);
    this.serverKey = Uint8Array.from(serverKey);
  }

  /**
   * The credential for `password` with `salt` and `iterations`. The password is used as its UTF-8 bytes; there is no
   * SASLprep. Blocks for the iterations (4096 take a few milliseconds).
   *
   * @throws RangeError if `iterations` is outside the bounds a node accepts
   */
  static of(password: string, salt: Uint8Array, iterations: number): ScramCredential {
    checkIterations(iterations);
    const salted = saltedPasswordSync(Buffer.from(password, "utf8"), salt, iterations);
    const clientKey = hmac(salted, CLIENT_KEY);
    return new ScramCredential(salt, iterations, sha512(clientKey), hmac(salted, SERVER_KEY));
  }

  /** A credential for `password` with a fresh 16-byte salt and `MIN_ITERATIONS` iterations, as `lotse-client` makes it. */
  static forPassword(password: string, random: (n: number) => Uint8Array = randomBytes): ScramCredential {
    return ScramCredential.of(password, random(SALT_BYTES), MIN_ITERATIONS);
  }

  /**
   * The SCRAM-SHA-256 credential for `password` with `salt` and `iterations`, as `of` makes SCRAM-SHA-512's: what
   * Kafka clients sign in against with SCRAM-SHA-256 (ADR 0157). Native listeners do not take it.
   *
   * @throws RangeError if `iterations` is outside the bounds a node accepts
   */
  static ofSha256(password: string, salt: Uint8Array, iterations: number): ScramCredential {
    checkIterations(iterations);
    const salted = saltedPassword256Sync(Buffer.from(password, "utf8"), salt, iterations);
    const clientKey = hmac256(salted, CLIENT_KEY);
    return new ScramCredential(salt, iterations, sha256(clientKey), hmac256(salted, SERVER_KEY));
  }

  /** A SCRAM-SHA-256 credential for `password` with a salt of its own, as `forPassword` makes SCRAM-SHA-512's. */
  static forPasswordSha256(password: string, random: (n: number) => Uint8Array = randomBytes): ScramCredential {
    return ScramCredential.ofSha256(password, random(SALT_BYTES), MIN_ITERATIONS);
  }

  /**
   * The `AlterUser` request that sets this SCRAM-SHA-512 credential for `user` (admin), and `sha256`, a SCRAM-SHA-256
   * credential of the same password made with `ofSha256` or `forPasswordSha256`, beside it (tag 0, ADR 0157). A node
   * keeps that from cluster version 0.5 and drops it before. Without it, a SCRAM-SHA-256 credential the user had goes:
   * it belonged to the old password.
   *
   * @throws RangeError if `sha256`'s keys are not 32 bytes long, so not SCRAM-SHA-256's
   */
  alterUser(user: string, sha256?: ScramCredential): AlterUserRequest {
    if (
      sha256 !== undefined &&
      (sha256.storedKey.length !== SHA256_KEY_BYTES || sha256.serverKey.length !== SHA256_KEY_BYTES)
    ) {
      throw new RangeError(`a SCRAM-SHA-256 credential has ${SHA256_KEY_BYTES}-byte keys, not ${sha256.storedKey.length}`);
    }
    return {
      type: "AlterUser",
      user,
      credential: this.data(),
      ...(sha256 !== undefined ? { credential256: sha256.data() } : {}),
    };
  }

  private data(): ScramCredentialData {
    return { iterations: this.iterations, salt: this.salt, storedKey: this.storedKey, serverKey: this.serverKey };
  }

  /** The `AlterUser` request that removes `user`'s credential (admin). */
  static removal(user: string): AlterUserRequest {
    return { type: "AlterUser", user, credential: null };
  }

  toString(): string {
    return `ScramCredential[iterations=${this.iterations}]`;
  }
}

function checkIterations(iterations: number): void {
  if (!Number.isInteger(iterations) || iterations < MIN_ITERATIONS || iterations > MAX_ITERATIONS) {
    throw new RangeError(`iterations must be from ${MIN_ITERATIONS} to ${MAX_ITERATIONS}, not ${iterations}`);
  }
}
