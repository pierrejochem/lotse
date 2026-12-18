//! SCRAM-SHA-512 and SCRAM-SHA-256 (RFC 5802, RFC 7677) for both ends,
//! without I/O.
//!
//! The broker stores a [`ScramCredential`] per user and hash: salt,
//! iteration count, `StoredKey` and `ServerKey`. SHA-512 is Lotse's own;
//! SHA-256 is there for Kafka clients, which sign in with either (ADR 0157). Neither the password nor anything that lets
//! one log in without it is stored or sent: a stolen credential lets an
//! attacker impersonate the server, not the user.
//!
//! Channel binding is not used (`n,,`): TLS already ties the session to the
//! server's certificate.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256, Sha512};

/// The SHA-512 mechanism's name in `SaslHandshake`.
pub const MECHANISM: &str = "SCRAM-SHA-512";

/// The SHA-256 mechanism's name in `SaslHandshake` (ADR 0157).
pub const MECHANISM_256: &str = "SCRAM-SHA-256";

/// The hash a SCRAM mechanism is built on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ScramHash {
    /// SCRAM-SHA-256: keys of 32 bytes.
    Sha256,
    /// SCRAM-SHA-512: keys of 64 bytes.
    Sha512,
}

impl ScramHash {
    /// The mechanism's name in `SaslHandshake`.
    pub fn mechanism(self) -> &'static str {
        match self {
            ScramHash::Sha256 => MECHANISM_256,
            ScramHash::Sha512 => MECHANISM,
        }
    }

    /// The hash of the mechanism named `name`.
    pub fn from_mechanism(name: &str) -> Option<ScramHash> {
        match name {
            MECHANISM_256 => Some(ScramHash::Sha256),
            MECHANISM => Some(ScramHash::Sha512),
            _ => None,
        }
    }

    /// The length of the hash's output, and so of the salted password and
    /// both keys.
    pub fn key_len(self) -> usize {
        match self {
            ScramHash::Sha256 => 32,
            ScramHash::Sha512 => 64,
        }
    }

    fn digest(self, data: &[u8]) -> Vec<u8> {
        match self {
            ScramHash::Sha256 => Sha256::digest(data).to_vec(),
            ScramHash::Sha512 => Sha512::digest(data).to_vec(),
        }
    }

    fn hmac(self, key: &[u8], data: &[u8]) -> Vec<u8> {
        match self {
            ScramHash::Sha256 => {
                let mut m = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC takes any key length");
                m.update(data);
                m.finalize().into_bytes().to_vec()
            }
            ScramHash::Sha512 => {
                let mut m = <Hmac<Sha512> as KeyInit>::new_from_slice(key).expect("HMAC takes any key length");
                m.update(data);
                m.finalize().into_bytes().to_vec()
            }
        }
    }

    /// `Hi(password, salt, iterations)`: PBKDF2 with HMAC of this hash, the
    /// salted password a Kafka admin client derives and sends in
    /// `AlterUserScramCredentials`.
    pub fn salted_password(self, password: &str, salt: &[u8], iterations: u32) -> Vec<u8> {
        let mut out = vec![0u8; self.key_len()];
        match self {
            ScramHash::Sha256 => pbkdf2::pbkdf2_hmac::<Sha256>(password.as_bytes(), salt, iterations, &mut out),
            ScramHash::Sha512 => pbkdf2::pbkdf2_hmac::<Sha512>(password.as_bytes(), salt, iterations, &mut out),
        }
        out
    }
}

/// Fewest iterations a credential may have (RFC 7677 asks for 4096 at least).
pub const MIN_ITERATIONS: u32 = 4096;

/// Most iterations a credential may have: a bound on the work one login
/// costs the broker.
pub const MAX_ITERATIONS: u32 = 1 << 20;

/// The SCRAM extension by which a Kafka client signs in with a delegation
/// token: `tokenauth=true` in its first message.
pub const TOKEN_AUTH: &str = "tokenauth";

/// What the broker keeps for one user and hash. Which hash it is for is not
/// part of it: the holder knows, and [`ScramCredential::is_valid`] checks the
/// keys' length against it.
#[derive(Clone, PartialEq, Eq)]
pub struct ScramCredential {
    /// The salt.
    pub salt: Vec<u8>,
    /// PBKDF2 iterations.
    pub iterations: u32,
    /// `H(ClientKey)`, as long as the hash's output.
    pub stored_key: Vec<u8>,
    /// `HMAC(SaltedPassword, "Server Key")`, as long as the hash's output.
    pub server_key: Vec<u8>,
}

impl std::fmt::Debug for ScramCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScramCredential").field("iterations", &self.iterations).finish_non_exhaustive()
    }
}

impl ScramCredential {
    /// The credential of `hash` for `password` with `salt` and `iterations`.
    pub fn new(hash: ScramHash, password: &str, salt: &[u8], iterations: u32) -> ScramCredential {
        ScramCredential::from_salted(hash, &hash.salted_password(password, salt, iterations), salt, iterations)
    }

    /// The credential of `hash` from a salted password (`Hi(password, salt,
    /// iterations)`), as Kafka's `AlterUserScramCredentials` sends it.
    pub fn from_salted(hash: ScramHash, salted_password: &[u8], salt: &[u8], iterations: u32) -> ScramCredential {
        let client_key = hash.hmac(salted_password, b"Client Key");
        ScramCredential {
            salt: salt.to_vec(),
            iterations,
            stored_key: hash.digest(&client_key),
            server_key: hash.hmac(salted_password, b"Server Key"),
        }
    }

    /// Whether `password` is the one this credential of `hash` was derived
    /// from, for SASL PLAIN (ADR 0157): the salted password derived with the
    /// credential's salt and iterations, its stored key compared in constant
    /// time. A credential that is not valid for `hash` never matches, and one
    /// with more than [`MAX_ITERATIONS`] costs no derivation of that length.
    pub fn matches_password(&self, hash: ScramHash, password: &str) -> bool {
        if !self.is_valid(hash) {
            return false;
        }
        let derived = ScramCredential::new(hash, password, &self.salt, self.iterations);
        ct_eq(&derived.stored_key, &self.stored_key)
    }

    /// Whether the credential is well-formed for `hash`: keys of the hash's
    /// length, a salt, and an iteration count within bounds.
    pub fn is_valid(&self, hash: ScramHash) -> bool {
        self.stored_key.len() == hash.key_len()
            && self.server_key.len() == hash.key_len()
            && !self.salt.is_empty()
            && (MIN_ITERATIONS..=MAX_ITERATIONS).contains(&self.iterations)
    }
}

/// Why a SCRAM exchange failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScramError {
    /// A message does not follow the mechanism's grammar.
    #[error("malformed SCRAM message: {0}")]
    Malformed(&'static str),
    /// Wrong user name or password (the server does not say which).
    #[error("authentication failed")]
    Failed,
    /// The server's signature is wrong: it does not know the credential.
    #[error("the server could not prove it knows the credential")]
    ServerNotVerified,
    /// The step does not fit the exchange's state.
    #[error("unexpected SCRAM step")]
    OutOfOrder,
}

/// Equality that takes as long for every input of one length.
pub(crate) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// `saslname`: `,` and `=` escaped as `=2C` and `=3D`.
fn escape(name: &str) -> String {
    name.replace('=', "=3D").replace(',', "=2C")
}

fn unescape(name: &str) -> Result<String, ScramError> {
    let mut out = String::new();
    let mut rest = name;
    while let Some(i) = rest.find('=') {
        out.push_str(&rest[..i]);
        match rest.get(i..i + 3) {
            Some("=2C") => out.push(','),
            Some("=3D") => out.push('='),
            _ => return Err(ScramError::Malformed("bad escape in user name")),
        }
        rest = &rest[i + 3..];
    }
    out.push_str(rest);
    Ok(out)
}

/// The value of attribute `key` (`k=value`) in `part`.
fn attr(part: Option<&str>, key: char) -> Result<&str, ScramError> {
    let part = part.ok_or(ScramError::Malformed("missing attribute"))?;
    let mut chars = part.chars();
    if chars.next() != Some(key) || chars.next() != Some('=') {
        return Err(ScramError::Malformed("unexpected attribute"));
    }
    Ok(&part[2..])
}

fn valid_nonce(n: &str) -> bool {
    !n.is_empty() && n.bytes().all(|b| (0x21..=0x7e).contains(&b) && b != b',')
}

enum ServerState {
    Start,
    SentFirst { user: String, credential: Option<ScramCredential>, nonce: String, auth_prefix: String },
    Done,
}

/// The length of a made-up salt: that of the salts the clients draw.
pub const MADE_UP_SALT_LEN: usize = 16;

/// The cluster-wide secret a made-up salt is keyed under (ADR 0163): 32
/// random bytes the metadata leader draws once, which every node holds.
/// Its `Debug` does not show it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SaltKey([u8; 32]);

impl SaltKey {
    /// The key of these 32 bytes.
    pub fn from_bytes(bytes: [u8; 32]) -> SaltKey {
        SaltKey(bytes)
    }

    /// Its 32 bytes, for whoever stores it.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl std::fmt::Debug for SaltKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SaltKey(..)")
    }
}

/// The salt the first answer shows for `user` when the user has no
/// credential of `hash`: it depends only on the name, the mechanism and
/// `key`, so two attempts look alike and the two mechanisms' salts differ,
/// as a real user's do.
///
/// With a key (ADR 0163) it is `HMAC-SHA-512(key, label, mechanism, user)`
/// cut to [`MADE_UP_SALT_LEN`] bytes: whoever does not hold the key cannot
/// tell it from a real salt. Without one it is the unkeyed SHA-512 of a
/// public string, which anyone can compute from the name (ADR 0038, ADR
/// 0157): a cluster uses it only until its version allows the key's record
/// and the key has been drawn, so that nodes of two releases answer alike.
pub fn made_up_salt(hash: ScramHash, user: &str, key: Option<&SaltKey>) -> Vec<u8> {
    let full = match key {
        Some(SaltKey(key)) => {
            let mut m = <Hmac<Sha512> as KeyInit>::new_from_slice(key).expect("HMAC takes any key length");
            // The label keeps this use of the key apart from any other; the
            // NUL bytes keep the mechanism and the name apart from each
            // other, as neither holds one.
            m.update(b"lotse scram made-up salt\0");
            m.update(hash.mechanism().as_bytes());
            m.update(b"\0");
            m.update(user.as_bytes());
            m.finalize().into_bytes().to_vec()
        }
        None => {
            let seed = match hash {
                ScramHash::Sha512 => format!("lotse unknown user {user}"),
                ScramHash::Sha256 => format!("lotse unknown user {MECHANISM_256} {user}"),
            };
            Sha512::digest(seed).to_vec()
        }
    };
    full[..MADE_UP_SALT_LEN].to_vec()
}

/// The broker's end of one exchange.
pub struct ScramServer {
    hash: ScramHash,
    salt_key: Option<SaltKey>,
    state: ServerState,
}

impl std::fmt::Debug for ScramServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScramServer").field("hash", &self.hash).finish_non_exhaustive()
    }
}

impl ScramServer {
    /// A new exchange of the mechanism built on `hash`.
    pub fn new(hash: ScramHash) -> ScramServer {
        ScramServer { hash, salt_key: None, state: ServerState::Start }
    }

    /// Makes up the salt of a user without a credential under `key`
    /// ([`made_up_salt`], ADR 0163); `None` keeps the unkeyed salt.
    pub fn with_salt_key(mut self, key: Option<SaltKey>) -> ScramServer {
        self.salt_key = key;
        self
    }

    /// Takes the client's first message and answers with the server's.
    /// `lookup` finds the user's credential for this exchange's hash;
    /// `server_nonce` must be fresh and unpredictable (printable ASCII
    /// without `,`). An unknown user, or one without a credential of this
    /// hash, gets a first answer of the same form and fails at the end as a
    /// wrong password does. Its salt is made up from the name and the
    /// mechanism ([`made_up_salt`]), keyed under the server's salt key when
    /// it has one ([`ScramServer::with_salt_key`]), so that only then can
    /// nobody without the key tell from the salt that the user has no
    /// credential of this hash. A client that asks for
    /// token authentication (`tokenauth=true`) is never looked up here: it
    /// is answered as an unknown user; [`ScramServer::first_with_token`]
    /// looks it up.
    pub fn first(
        &mut self,
        msg: &[u8],
        lookup: impl FnOnce(&str) -> Option<ScramCredential>,
        server_nonce: &str,
    ) -> Result<Vec<u8>, ScramError> {
        self.first_with_token(msg, |user, token| if token { None } else { lookup(user) }, server_nonce)
    }

    /// [`ScramServer::first`], with `lookup` told whether the client asked
    /// for token authentication with the extension `tokenauth=true`, as
    /// Kafka's clients sign in with a delegation token: the name is then the
    /// token's id and the credential the token's. Such a client and a user
    /// of the same name are different logins: `lookup` keeps them apart.
    /// The extension is part of the client's first message and so of the
    /// signed exchange: it cannot be added or dropped on the way.
    pub fn first_with_token(
        &mut self,
        msg: &[u8],
        lookup: impl FnOnce(&str, bool) -> Option<ScramCredential>,
        server_nonce: &str,
    ) -> Result<Vec<u8>, ScramError> {
        if !matches!(self.state, ServerState::Start) {
            return Err(ScramError::OutOfOrder);
        }
        self.state = ServerState::Done;
        let msg = std::str::from_utf8(msg).map_err(|_| ScramError::Malformed("not UTF-8"))?;
        // gs2 header: no channel binding, no authorization identity.
        let bare = msg.strip_prefix("n,,").ok_or(ScramError::Malformed("only \"n,,\" is supported"))?;
        let mut parts = bare.split(',');
        let user = unescape(attr(parts.next(), 'n')?)?;
        let client_nonce = attr(parts.next(), 'r')?;
        if user.is_empty() || !valid_nonce(client_nonce) || !valid_nonce(server_nonce) {
            return Err(ScramError::Malformed("empty user name or bad nonce"));
        }
        // Extensions follow the nonce (RFC 5802 section 5.1, Kafka's
        // `ScramExtensions`): the last `tokenauth` decides, as Kafka reads
        // them into a map. Anything else is ignored, as before.
        let token = parts
            .filter_map(|p| p.split_once('='))
            .rfind(|(key, _)| *key == TOKEN_AUTH)
            .is_some_and(|(_, value)| value.eq_ignore_ascii_case("true"));
        // A credential of another hash has keys of another length: it is no
        // credential here, never one to check a proof against.
        let hash = self.hash;
        let credential = lookup(&user, token).filter(|c| c.is_valid(hash));
        // An unknown user gets a made-up salt (ADR 0163). A token id that
        // is unknown, expired or revoked gets the same made-up salt as a
        // user of that name.
        let (salt, iterations) = match &credential {
            Some(c) => (c.salt.clone(), c.iterations),
            None => (made_up_salt(hash, &user, self.salt_key.as_ref()), MIN_ITERATIONS),
        };
        let nonce = format!("{client_nonce}{server_nonce}");
        let server_first = format!("r={nonce},s={},i={iterations}", B64.encode(&salt));
        let auth_prefix = format!("{bare},{server_first}");
        self.state = ServerState::SentFirst { user, credential, nonce, auth_prefix };
        Ok(server_first.into_bytes())
    }

    /// Takes the client's final message; on success, the authenticated user
    /// and the server's final message, which proves the server knew the
    /// credential.
    pub fn last(&mut self, msg: &[u8]) -> Result<(String, Vec<u8>), ScramError> {
        let ServerState::SentFirst { user, credential, nonce, auth_prefix } =
            std::mem::replace(&mut self.state, ServerState::Done)
        else {
            return Err(ScramError::OutOfOrder);
        };
        let msg = std::str::from_utf8(msg).map_err(|_| ScramError::Malformed("not UTF-8"))?;
        let (without_proof, proof) = msg.rsplit_once(",p=").ok_or(ScramError::Malformed("no proof"))?;
        let mut parts = without_proof.split(',');
        // base64("n,,"): the same gs2 header as in the first message.
        if attr(parts.next(), 'c')? != "biws" {
            return Err(ScramError::Malformed("channel binding does not match"));
        }
        if attr(parts.next(), 'r')? != nonce || parts.next().is_some() {
            return Err(ScramError::Failed);
        }
        let proof = B64.decode(proof).map_err(|_| ScramError::Malformed("proof is not base64"))?;
        let Some(credential) = credential else { return Err(ScramError::Failed) };
        let auth_message = format!("{auth_prefix},{without_proof}");
        let hash = self.hash;
        let client_signature = hash.hmac(&credential.stored_key, auth_message.as_bytes());
        if proof.len() != client_signature.len() {
            return Err(ScramError::Failed);
        }
        let client_key: Vec<u8> = proof.iter().zip(&client_signature).map(|(p, s)| p ^ s).collect();
        if !ct_eq(&hash.digest(&client_key), &credential.stored_key) {
            return Err(ScramError::Failed);
        }
        let server_signature = hash.hmac(&credential.server_key, auth_message.as_bytes());
        Ok((user, format!("v={}", B64.encode(server_signature)).into_bytes()))
    }
}

enum ClientState {
    Start,
    SentFirst { bare: String },
    SentFinal { server_signature: Vec<u8> },
    Done,
}

/// A client's end of one exchange.
pub struct ScramClient {
    hash: ScramHash,
    user: String,
    password: String,
    nonce: String,
    /// Asks for token authentication (`tokenauth=true`).
    token: bool,
    state: ClientState,
}

impl std::fmt::Debug for ScramClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScramClient").field("user", &self.user).finish_non_exhaustive()
    }
}

impl ScramClient {
    /// An exchange of the mechanism built on `hash` for `user` with
    /// `password`; `nonce` must be fresh and unpredictable (printable ASCII
    /// without `,`).
    pub fn new(hash: ScramHash, user: &str, password: &str, nonce: &str) -> ScramClient {
        ScramClient {
            hash,
            user: user.into(),
            password: password.into(),
            nonce: nonce.into(),
            token: false,
            state: ClientState::Start,
        }
    }

    /// Asks for token authentication, as a Kafka client signing in with a
    /// delegation token does: the extension `tokenauth=true` follows the
    /// nonce in the first message, `user` is the token's id and the password
    /// the token's HMAC in base64.
    pub fn with_token_auth(mut self) -> ScramClient {
        self.token = true;
        self
    }

    /// The client's first message.
    pub fn first(&mut self) -> Vec<u8> {
        let mut bare = format!("n={},r={}", escape(&self.user), self.nonce);
        if self.token {
            bare.push_str(&format!(",{TOKEN_AUTH}=true"));
        }
        let msg = format!("n,,{bare}");
        self.state = ClientState::SentFirst { bare };
        msg.into_bytes()
    }

    /// Answers the server's first message with the client's final one.
    pub fn respond(&mut self, server_first: &[u8]) -> Result<Vec<u8>, ScramError> {
        let ClientState::SentFirst { bare } = std::mem::replace(&mut self.state, ClientState::Done) else {
            return Err(ScramError::OutOfOrder);
        };
        let server_first = std::str::from_utf8(server_first).map_err(|_| ScramError::Malformed("not UTF-8"))?;
        let mut parts = server_first.split(',');
        let nonce = attr(parts.next(), 'r')?;
        let salt = B64.decode(attr(parts.next(), 's')?).map_err(|_| ScramError::Malformed("salt is not base64"))?;
        let iterations: u32 = attr(parts.next(), 'i')?.parse().map_err(|_| ScramError::Malformed("bad iterations"))?;
        // The server's nonce extends ours; a bound on the iterations keeps a
        // hostile server from making the client spin.
        if !nonce.starts_with(&self.nonce)
            || nonce.len() == self.nonce.len()
            || !valid_nonce(nonce)
            || !(MIN_ITERATIONS..=MAX_ITERATIONS).contains(&iterations)
        {
            return Err(ScramError::Malformed("server nonce or iteration count not acceptable"));
        }
        let hash = self.hash;
        let salted = hash.salted_password(&self.password, &salt, iterations);
        let client_key = hash.hmac(&salted, b"Client Key");
        let stored_key = hash.digest(&client_key);
        let without_proof = format!("c=biws,r={nonce}");
        let auth_message = format!("{bare},{server_first},{without_proof}");
        let client_signature = hash.hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key.iter().zip(&client_signature).map(|(k, s)| k ^ s).collect();
        let server_key = hash.hmac(&salted, b"Server Key");
        self.state = ClientState::SentFinal { server_signature: hash.hmac(&server_key, auth_message.as_bytes()) };
        Ok(format!("{without_proof},p={}", B64.encode(proof)).into_bytes())
    }

    /// Checks the server's final message: the server proves it knew the
    /// credential.
    pub fn verify(&mut self, server_final: &[u8]) -> Result<(), ScramError> {
        let ClientState::SentFinal { server_signature } = std::mem::replace(&mut self.state, ClientState::Done) else {
            return Err(ScramError::OutOfOrder);
        };
        let msg = std::str::from_utf8(server_final).map_err(|_| ScramError::Malformed("not UTF-8"))?;
        let sig = msg.strip_prefix("v=").ok_or(ScramError::ServerNotVerified)?;
        let sig = B64.decode(sig).map_err(|_| ScramError::ServerNotVerified)?;
        if ct_eq(&sig, &server_signature) { Ok(()) } else { Err(ScramError::ServerNotVerified) }
    }
}
