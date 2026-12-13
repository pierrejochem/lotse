//! SASL PLAIN (RFC 4616) for the broker, without I/O.
//!
//! PLAIN sends the password itself, so the broker offers it only on Kafka
//! listeners and only over TLS (ADR 0157). It stores no PLAIN credential:
//! the password is checked against the user's SCRAM-SHA-512 credential,
//! which every user has, by deriving that credential's stored key from it.

use crate::scram::{MIN_ITERATIONS, ScramCredential, ScramHash};

/// The mechanism's name in `SaslHandshake`.
pub const MECHANISM: &str = "PLAIN";

/// PLAIN's one message: `authzid NUL authcid NUL passwd`.
#[derive(Clone, PartialEq, Eq)]
pub struct Message {
    /// The authorization identity; empty when the client asks for none.
    pub authzid: String,
    /// The user signing in (the authentication identity).
    pub user: String,
    /// The password.
    pub password: String,
}

impl std::fmt::Debug for Message {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Message").field("authzid", &self.authzid).field("user", &self.user).finish_non_exhaustive()
    }
}

impl Message {
    /// Reads a message as Kafka's `PlainSaslServer` does: exactly three
    /// UTF-8 parts split by NUL, the user and the password not empty.
    pub fn parse(bytes: &[u8]) -> Option<Message> {
        let text = std::str::from_utf8(bytes).ok()?;
        let mut parts = text.split('\0');
        let (authzid, user, password) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || user.is_empty() || password.is_empty() {
            return None;
        }
        Some(Message { authzid: authzid.into(), user: user.into(), password: password.into() })
    }

    /// The user the session acts as: the user, when the authorization
    /// identity is empty or names the user; `None` for any other, as Kafka's
    /// `PlainSaslServer` refuses to act for someone else.
    pub fn authorized(&self) -> Option<&str> {
        (self.authzid.is_empty() || self.authzid == self.user).then_some(self.user.as_str())
    }
}

/// Most iterations PLAIN trusts a stored credential with: four times the
/// 4,096 the client and the console use. PLAIN, unlike SCRAM, derives on
/// the broker, so this bounds what one attempt costs it; a user whose
/// credential has more signs in with SCRAM (ADR 0157).
pub const MAX_ITERATIONS: u32 = 16_384;

/// The salt of the stand-in credential an unknown user's password is
/// checked against. It is never shown to anyone: PLAIN has no salt
/// exchange, so it does not add to the computable SCRAM salt of
/// `docs/status.md`.
const STAND_IN_SALT: &[u8; 16] = b"lotse plain none";

/// Whether `password` is the one `credential`, the user's SCRAM-SHA-512
/// credential, was derived from. A user without one (`None`), with one not
/// valid for SHA-512, or with more than [`MAX_ITERATIONS`], is checked
/// against a stand-in at the fewest iterations and never matches: the work
/// is that of a credential at the usual count, so it does not tell such a
/// user from one with a usual credential, though a credential with more
/// iterations (up to the cap) takes longer whatever password is sent.
pub fn verify(credential: Option<ScramCredential>, password: &str) -> bool {
    let trusted = |c: &ScramCredential| c.is_valid(ScramHash::Sha512) && c.iterations <= MAX_ITERATIONS;
    match credential.filter(trusted) {
        Some(c) => c.matches_password(ScramHash::Sha512, password),
        None => {
            let len = ScramHash::Sha512.key_len();
            let stand_in = ScramCredential {
                salt: STAND_IN_SALT.to_vec(),
                iterations: MIN_ITERATIONS,
                stored_key: vec![0; len],
                server_key: vec![0; len],
            };
            std::hint::black_box(stand_in.matches_password(ScramHash::Sha512, password));
            false
        }
    }
}
