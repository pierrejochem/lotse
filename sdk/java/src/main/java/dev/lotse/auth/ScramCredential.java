package dev.lotse.auth;

import dev.lotse.proto.Messages;
import dev.lotse.proto.Request;
import dev.lotse.record.ByteString;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Objects;

/**
 * What a node keeps for one SCRAM user: salt, iteration count, {@code StoredKey} and {@code ServerKey}. Neither
 * the password nor anything that lets one log in without it is stored or sent: a stolen credential lets an
 * attacker impersonate the server, not the user. SCRAM-SHA-512's by default (64-byte keys); {@link #ofSha256} and
 * {@link #forPasswordSha256} make the SCRAM-SHA-256 credential a node keeps beside it for Kafka clients (32-byte
 * keys, ADR 0157).
 *
 * @param salt the salt
 * @param iterations PBKDF2 iterations, from {@link ScramClient#MIN_ITERATIONS} to {@link ScramClient#MAX_ITERATIONS}
 * @param storedKey {@code H(ClientKey)}, 64 bytes (32 for SCRAM-SHA-256)
 * @param serverKey {@code HMAC(SaltedPassword, "Server Key")}, 64 bytes (32 for SCRAM-SHA-256)
 */
public record ScramCredential(byte[] salt, int iterations, byte[] storedKey, byte[] serverKey) {
    /** The salt length {@link #forPassword} uses. */
    public static final int SALT_BYTES = 16;

    /** The key length of a SCRAM-SHA-256 credential, {@link #forPasswordSha256}'s. */
    public static final int SHA256_KEY_BYTES = 32;

    /** Checks the parts. */
    public ScramCredential {
        Objects.requireNonNull(salt);
        Objects.requireNonNull(storedKey);
        Objects.requireNonNull(serverKey);
        salt = salt.clone();
        storedKey = storedKey.clone();
        serverKey = serverKey.clone();
    }

    /**
     * The credential for {@code password} with {@code salt} and {@code iterations}. The password is used as its
     * UTF-8 bytes; there is no SASLprep.
     *
     * @throws IllegalArgumentException if {@code iterations} is outside the bounds a node accepts
     */
    public static ScramCredential of(String password, byte[] salt, int iterations) {
        checkIterations(iterations);
        byte[] salted = Scram.saltedPassword(password.getBytes(java.nio.charset.StandardCharsets.UTF_8), salt, iterations);
        byte[] clientKey = Scram.hmac(salted, Scram.CLIENT_KEY);
        return new ScramCredential(salt, iterations, Scram.sha512(clientKey), Scram.hmac(salted, Scram.SERVER_KEY));
    }

    /**
     * A credential for {@code password} with a fresh 16-byte salt and {@link ScramClient#MIN_ITERATIONS}
     * iterations, as {@code lotse-client}'s {@code set_user_password} makes it.
     */
    public static ScramCredential forPassword(String password, SecureRandom random) {
        byte[] salt = new byte[SALT_BYTES];
        random.nextBytes(salt);
        return of(password, salt, ScramClient.MIN_ITERATIONS);
    }

    /**
     * The SCRAM-SHA-256 credential for {@code password} with {@code salt} and {@code iterations}, as {@link #of}
     * makes SCRAM-SHA-512's: what Kafka clients sign in against with SCRAM-SHA-256 (ADR 0157). Native listeners do
     * not take it.
     *
     * @throws IllegalArgumentException if {@code iterations} is outside the bounds a node accepts
     */
    public static ScramCredential ofSha256(String password, byte[] salt, int iterations) {
        checkIterations(iterations);
        byte[] salted =
                Scram.saltedPassword256(password.getBytes(java.nio.charset.StandardCharsets.UTF_8), salt, iterations);
        byte[] clientKey = Scram.hmac256(salted, Scram.CLIENT_KEY);
        return new ScramCredential(salt, iterations, Scram.sha256(clientKey), Scram.hmac256(salted, Scram.SERVER_KEY));
    }

    /** A SCRAM-SHA-256 credential for {@code password} with a salt of its own, as {@link #forPassword} makes. */
    public static ScramCredential forPasswordSha256(String password, SecureRandom random) {
        byte[] salt = new byte[SALT_BYTES];
        random.nextBytes(salt);
        return ofSha256(password, salt, ScramClient.MIN_ITERATIONS);
    }

    /** The {@code AlterUser} request that sets this credential for {@code user} (admin), without SCRAM-SHA-256's. */
    public Request.AlterUser alterUser(String user) {
        return new Request.AlterUser(user, data(), null);
    }

    /**
     * The {@code AlterUser} request that sets this SCRAM-SHA-512 credential for {@code user} (admin), and {@code
     * sha256}, a SCRAM-SHA-256 credential of the same password made with {@link #ofSha256} or {@link
     * #forPasswordSha256}, beside it (tag 0, ADR 0157). A node keeps that from cluster version 0.5 and drops it
     * before. Without it ({@code null}), a SCRAM-SHA-256 credential the user had goes: it belonged to the old
     * password.
     *
     * @throws IllegalArgumentException if {@code sha256}'s keys are not 32 bytes long, so not SCRAM-SHA-256's
     */
    public Request.AlterUser alterUser(String user, ScramCredential sha256) {
        if (sha256 != null
                && (sha256.storedKey.length != SHA256_KEY_BYTES || sha256.serverKey.length != SHA256_KEY_BYTES)) {
            throw new IllegalArgumentException("a SCRAM-SHA-256 credential has " + SHA256_KEY_BYTES
                    + "-byte keys, not " + sha256.storedKey.length);
        }
        return new Request.AlterUser(user, data(), sha256 == null ? null : sha256.data());
    }

    private Messages.ScramCredentialData data() {
        return new Messages.ScramCredentialData(
                iterations, ByteString.copyOf(salt), ByteString.copyOf(storedKey), ByteString.copyOf(serverKey));
    }

    private static void checkIterations(int iterations) {
        if (iterations < ScramClient.MIN_ITERATIONS || iterations > ScramClient.MAX_ITERATIONS) {
            throw new IllegalArgumentException("iterations must be from " + ScramClient.MIN_ITERATIONS + " to "
                    + ScramClient.MAX_ITERATIONS + ", not " + iterations);
        }
    }

    /** The {@code AlterUser} request that removes {@code user}'s credential (admin). */
    public static Request.AlterUser removal(String user) {
        return new Request.AlterUser(user, null);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof ScramCredential c
                && iterations == c.iterations
                && Arrays.equals(salt, c.salt)
                && Arrays.equals(storedKey, c.storedKey)
                && Arrays.equals(serverKey, c.serverKey);
    }

    @Override
    public int hashCode() {
        return 31 * (31 * Arrays.hashCode(salt) + iterations) + Arrays.hashCode(storedKey);
    }

    @Override
    public String toString() {
        return "ScramCredential[iterations=" + iterations + "]";
    }
}
