using System;
using System.Security.Cryptography;
using System.Text;
using Lotse.Proto;
using Lotse.Record;

namespace Lotse.Auth;

/// <summary>
/// What a node keeps for one SCRAM user: salt, iteration count, <c>StoredKey</c> and <c>ServerKey</c>. Neither the
/// password nor anything that lets one log in without it is stored or sent: a stolen credential lets an attacker
/// impersonate the server, not the user. SCRAM-SHA-512's by default (64-byte keys); <see cref="OfSha256"/> and
/// <see cref="ForPasswordSha256(string)"/> make the SCRAM-SHA-256 credential a node keeps beside it for Kafka clients
/// (32-byte keys, ADR 0157).
/// </summary>
public sealed class ScramCredential : IEquatable<ScramCredential>
{
    /// <summary>The salt length <see cref="ForPassword(string)"/> uses.</summary>
    public const int SaltBytes = 16;

    /// <summary>The key length of a SCRAM-SHA-256 credential, <see cref="ForPasswordSha256(string)"/>'s.</summary>
    public const int Sha256KeyBytes = 32;

    private readonly byte[] _salt;
    private readonly byte[] _storedKey;
    private readonly byte[] _serverKey;

    /// <summary>Creates a credential from its parts, copying them.</summary>
    /// <param name="salt">The salt.</param>
    /// <param name="iterations">PBKDF2 iterations, from <see cref="ScramClient.MinIterations"/> to <see cref="ScramClient.MaxIterations"/>.</param>
    /// <param name="storedKey"><c>H(ClientKey)</c>, 64 bytes (32 for SCRAM-SHA-256).</param>
    /// <param name="serverKey"><c>HMAC(SaltedPassword, "Server Key")</c>, 64 bytes (32 for SCRAM-SHA-256).</param>
    public ScramCredential(byte[] salt, int iterations, byte[] storedKey, byte[] serverKey)
    {
        ArgumentNullException.ThrowIfNull(salt);
        ArgumentNullException.ThrowIfNull(storedKey);
        ArgumentNullException.ThrowIfNull(serverKey);
        _salt = (byte[])salt.Clone();
        Iterations = iterations;
        _storedKey = (byte[])storedKey.Clone();
        _serverKey = (byte[])serverKey.Clone();
    }

    /// <summary>PBKDF2 iterations.</summary>
    public int Iterations { get; }

    /// <summary>A copy of the salt.</summary>
    public byte[] Salt => (byte[])_salt.Clone();

    /// <summary>A copy of <c>StoredKey</c>.</summary>
    public byte[] StoredKey => (byte[])_storedKey.Clone();

    /// <summary>A copy of <c>ServerKey</c>.</summary>
    public byte[] ServerKey => (byte[])_serverKey.Clone();

    /// <summary>
    /// The credential for <paramref name="password"/> with <paramref name="salt"/> and <paramref name="iterations"/>.
    /// The password is used as its UTF-8 bytes; there is no SASLprep.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="iterations"/> is outside the bounds a node accepts.</exception>
    public static ScramCredential Of(string password, byte[] salt, int iterations)
    {
        CheckIterations(iterations);
        byte[] salted = Scram.SaltedPassword(Encoding.UTF8.GetBytes(password), salt, iterations);
        byte[] clientKey = Scram.Hmac(salted, Scram.ClientKeyLabel);
        return new ScramCredential(salt, iterations, Scram.Sha512(clientKey), Scram.Hmac(salted, Scram.ServerKeyLabel));
    }

    /// <summary>
    /// A credential for <paramref name="password"/> with a fresh 16-byte salt and <see cref="ScramClient.MinIterations"/>
    /// iterations, as <c>lotse-client</c>'s <c>set_user_password</c> makes it.
    /// </summary>
    public static ScramCredential ForPassword(string password) => ForPassword(password, b => RandomNumberGenerator.Fill(b));

    /// <summary>Like <see cref="ForPassword(string)"/> with another source of the salt; for tests.</summary>
    public static ScramCredential ForPassword(string password, Action<byte[]> random)
    {
        byte[] salt = new byte[SaltBytes];
        random(salt);
        return Of(password, salt, ScramClient.MinIterations);
    }

    /// <summary>
    /// The SCRAM-SHA-256 credential for <paramref name="password"/> with <paramref name="salt"/> and
    /// <paramref name="iterations"/>, as <see cref="Of"/> makes SCRAM-SHA-512's: what Kafka clients sign in against
    /// with SCRAM-SHA-256 (ADR 0157). Native listeners do not take it.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="iterations"/> is outside the bounds a node accepts.</exception>
    public static ScramCredential OfSha256(string password, byte[] salt, int iterations)
    {
        CheckIterations(iterations);
        byte[] salted = Scram.SaltedPassword256(Encoding.UTF8.GetBytes(password), salt, iterations);
        byte[] clientKey = Scram.Hmac256(salted, Scram.ClientKeyLabel);
        return new ScramCredential(salt, iterations, Scram.Sha256(clientKey), Scram.Hmac256(salted, Scram.ServerKeyLabel));
    }

    /// <summary>A SCRAM-SHA-256 credential for <paramref name="password"/> with a salt of its own, as <see cref="ForPassword(string)"/> makes.</summary>
    public static ScramCredential ForPasswordSha256(string password) =>
        ForPasswordSha256(password, b => RandomNumberGenerator.Fill(b));

    /// <summary>Like <see cref="ForPasswordSha256(string)"/> with another source of the salt; for tests.</summary>
    public static ScramCredential ForPasswordSha256(string password, Action<byte[]> random)
    {
        byte[] salt = new byte[SaltBytes];
        random(salt);
        return OfSha256(password, salt, ScramClient.MinIterations);
    }

    /// <summary>
    /// The <c>AlterUser</c> request that sets this SCRAM-SHA-512 credential for <paramref name="user"/> (admin), and
    /// <paramref name="sha256"/>, a SCRAM-SHA-256 credential of the same password made with <see cref="OfSha256"/> or
    /// <see cref="ForPasswordSha256(string)"/>, beside it (tag 0, ADR 0157). A node keeps that from cluster version
    /// 0.5 and drops it before. Without it (<c>null</c>), a SCRAM-SHA-256 credential the user had goes: it belonged to
    /// the old password.
    /// </summary>
    /// <exception cref="ArgumentException"><paramref name="sha256"/>'s keys are not 32 bytes long, so not SCRAM-SHA-256's.</exception>
    public Request.AlterUser AlterUser(string user, ScramCredential? sha256 = null)
    {
        if (sha256 is not null && (sha256._storedKey.Length != Sha256KeyBytes || sha256._serverKey.Length != Sha256KeyBytes))
        {
            throw new ArgumentException(
                $"a SCRAM-SHA-256 credential has {Sha256KeyBytes}-byte keys, not {sha256._storedKey.Length}", nameof(sha256));
        }
        return new(user, Data(), sha256?.Data());
    }

    private Messages.ScramCredentialData Data() =>
        new((uint)Iterations, ByteString.CopyOf(_salt), ByteString.CopyOf(_storedKey), ByteString.CopyOf(_serverKey));

    private static void CheckIterations(int iterations)
    {
        if (iterations < ScramClient.MinIterations || iterations > ScramClient.MaxIterations)
        {
            throw new ArgumentOutOfRangeException(
                nameof(iterations),
                $"iterations must be from {ScramClient.MinIterations} to {ScramClient.MaxIterations}, not {iterations}");
        }
    }

    /// <summary>The <c>AlterUser</c> request that removes <paramref name="user"/>'s credential (admin).</summary>
    public static Request.AlterUser Removal(string user) => new(user, null);

    /// <inheritdoc/>
    public bool Equals(ScramCredential? other) =>
        other is not null
        && Iterations == other.Iterations
        && _salt.AsSpan().SequenceEqual(other._salt)
        && _storedKey.AsSpan().SequenceEqual(other._storedKey)
        && _serverKey.AsSpan().SequenceEqual(other._serverKey);

    /// <inheritdoc/>
    public override bool Equals(object? obj) => Equals(obj as ScramCredential);

    /// <inheritdoc/>
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Iterations);
        hash.AddBytes(_salt);
        hash.AddBytes(_storedKey);
        return hash.ToHashCode();
    }

    /// <inheritdoc/>
    public override string ToString() => $"ScramCredential[iterations={Iterations}]";
}
