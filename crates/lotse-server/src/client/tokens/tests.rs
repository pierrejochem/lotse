//! The leader's checks of a Kafka delegation token's tag (ADR 0159). Only a node's translated request carries it,
//! so they are driven here rather than by a client.

use lotse_auth::scram::{ScramCredential, ScramHash};
use lotse_proto::{ErrorCode, KafkaTokenData, ScramCredentialData};

use super::kafka_token;
use crate::metadata::{KAFKA_TOKEN_IDS, MetadataState, StoredToken};

fn data(hash: ScramHash) -> ScramCredentialData {
    let c = ScramCredential::new(hash, "text-in-base64", b"sixteen-byte-slt", 4096);
    ScramCredentialData {
        iterations: c.iterations,
        salt: c.salt.into(),
        stored_key: c.stored_key.into(),
        server_key: c.server_key.into(),
    }
}

fn part(id: u64) -> KafkaTokenData {
    KafkaTokenData { id, sha256: data(ScramHash::Sha256), sha512: data(ScramHash::Sha512) }
}

fn at(version: u32) -> MetadataState {
    MetadataState { cluster_version: Some(version), ..MetadataState::default() }
}

fn code(r: Result<(u64, crate::metadata::TokenScram), (ErrorCode, String)>) -> ErrorCode {
    r.map(|_| ErrorCode::NONE).unwrap_or_else(|(c, _)| c)
}

#[test]
fn a_kafka_token_needs_cluster_version_0_5() {
    let id = KAFKA_TOKEN_IDS | 1;
    assert_eq!(code(kafka_token(&at(crate::version::AUDIT_SINCE), part(id))), ErrorCode::UNSUPPORTED_VERSION);
    let (got, scram) = kafka_token(&at(crate::version::KAFKA_SINCE), part(id)).unwrap();
    assert_eq!(got, id);
    assert!(scram.sha256.is_valid(ScramHash::Sha256) && scram.sha512.is_valid(ScramHash::Sha512));
}

#[test]
fn a_kafka_token_takes_a_free_id_of_its_own_range() {
    let s = at(crate::version::KAFKA_SINCE);
    assert_eq!(code(kafka_token(&s, part(42))), ErrorCode::INVALID_REQUEST);
    assert_eq!(code(kafka_token(&s, part(KAFKA_TOKEN_IDS - 1))), ErrorCode::INVALID_REQUEST);
    assert_eq!(code(kafka_token(&s, part(KAFKA_TOKEN_IDS))), ErrorCode::NONE);
    let mut taken = s.clone();
    let token = StoredToken {
        name: "kafka".into(),
        owner: "alice".into(),
        hash: [1; 32],
        created_at_ms: 0,
        expires_at_ms: u64::MAX,
        created_by: "alice".into(),
        scram: None,
    };
    taken.tokens.insert(KAFKA_TOKEN_IDS | 7, token);
    assert_eq!(code(kafka_token(&taken, part(KAFKA_TOKEN_IDS | 7))), ErrorCode::INVALID_REQUEST);
}

#[test]
fn a_kafka_token_s_credentials_must_be_well_formed() {
    let s = at(crate::version::KAFKA_SINCE);
    let id = KAFKA_TOKEN_IDS | 3;
    let mut empty_salt = part(id);
    empty_salt.sha256.salt = Default::default();
    assert_eq!(code(kafka_token(&s, empty_salt)), ErrorCode::INVALID_REQUEST);
    let mut short_key = part(id);
    short_key.sha512.stored_key = bytes::Bytes::from_static(b"short");
    assert_eq!(code(kafka_token(&s, short_key)), ErrorCode::INVALID_REQUEST);
    // Each mechanism's own keys: SHA-512's keys in place of SHA-256's are not well-formed.
    let mut swapped = part(id);
    swapped.sha256 = data(ScramHash::Sha512);
    assert_eq!(code(kafka_token(&s, swapped)), ErrorCode::INVALID_REQUEST);
    let mut few = part(id);
    few.sha512.iterations = 1;
    assert_eq!(code(kafka_token(&s, few)), ErrorCode::INVALID_REQUEST);
}
