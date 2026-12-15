use crate::oauth::{self, Jwks, OidcSettings, TokenError};
use crate::scram::{MIN_ITERATIONS, SaltKey, ScramClient, ScramCredential, ScramError, ScramHash, ScramServer};
use crate::testing::TestIssuer;
use base64::Engine as _;

fn cred(password: &str) -> ScramCredential {
    ScramCredential::new(ScramHash::Sha512, password, b"0123456789abcdef", MIN_ITERATIONS)
}

/// One whole exchange: the user the server accepted, or where it failed.
fn exchange(user: &str, password: &str, stored: Option<ScramCredential>) -> Result<String, ScramError> {
    let mut c = ScramClient::new(ScramHash::Sha512, user, password, "clientnonce");
    let mut s = ScramServer::new(ScramHash::Sha512);
    let first = s.first(&c.first(), |u| stored.filter(|_| u == "alice"), "servernonce")?;
    let last = c.respond(&first)?;
    let (who, server_final) = s.last(&last)?;
    c.verify(&server_final)?;
    Ok(who)
}

#[test]
fn scram_accepts_the_right_password_only() {
    assert_eq!(exchange("alice", "s3cret", Some(cred("s3cret"))), Ok("alice".into()));
    assert_eq!(exchange("alice", "wrong", Some(cred("s3cret"))), Err(ScramError::Failed));
    assert_eq!(exchange("bob", "s3cret", Some(cred("s3cret"))), Err(ScramError::Failed), "unknown user");
    assert_eq!(exchange("alice", "s3cret", None), Err(ScramError::Failed));
}

#[test]
fn an_unknown_user_looks_like_a_known_one_until_the_end() {
    let first = |user: &str| {
        let mut c = ScramClient::new(ScramHash::Sha512, user, "x", "n1");
        let mut s = ScramServer::new(ScramHash::Sha512);
        String::from_utf8(s.first(&c.first(), |_| None, "n2").unwrap()).unwrap()
    };
    let (a, b) = (first("mallory"), first("mallory"));
    assert_eq!(a, b, "the same made-up salt every time");
    assert!(a.contains(",i=4096"), "{a}");
}

#[test]
fn names_with_commas_and_equals_signs_survive() {
    let user = "a,b=c";
    let mut c = ScramClient::new(ScramHash::Sha512, user, "pw", "cn");
    let mut s = ScramServer::new(ScramHash::Sha512);
    let mut seen = String::new();
    let first = s
        .first(
            &c.first(),
            |u| {
                seen = u.to_owned();
                Some(cred("pw"))
            },
            "sn",
        )
        .unwrap();
    let (who, fin) = s.last(&c.respond(&first).unwrap()).unwrap();
    c.verify(&fin).unwrap();
    assert_eq!((seen.as_str(), who.as_str()), (user, user));
}

#[test]
fn a_tampered_exchange_fails() {
    let run = |tamper: &dyn Fn(String) -> String| {
        let mut c = ScramClient::new(ScramHash::Sha512, "alice", "pw", "cn");
        let mut s = ScramServer::new(ScramHash::Sha512);
        let first = s.first(&c.first(), |_| Some(cred("pw")), "sn").unwrap();
        let last = String::from_utf8(c.respond(&first).unwrap()).unwrap();
        s.last(tamper(last).as_bytes())
    };
    assert!(run(&|m| m).is_ok());
    assert!(run(&|m| m.replace("r=cnsn", "r=cnXX")).is_err(), "another nonce");
    assert!(matches!(run(&|m| m.replace("c=biws", "c=eSws")), Err(ScramError::Malformed(_))), "another gs2 header");
    assert!(
        run(&|m| {
            let (a, _) = m.rsplit_once(",p=").unwrap();
            format!("{a},p=AAAA")
        })
        .is_err(),
        "a short proof"
    );
    // Flipping one bit of the proof.
    assert_eq!(
        run(&|m| {
            use base64::Engine as _;
            let (a, p) = m.rsplit_once(",p=").unwrap();
            let mut p = base64::engine::general_purpose::STANDARD.decode(p).unwrap();
            p[0] ^= 1;
            format!("{a},p={}", base64::engine::general_purpose::STANDARD.encode(p))
        }),
        Err(ScramError::Failed)
    );
}

#[test]
fn the_client_checks_the_server() {
    let mut c = ScramClient::new(ScramHash::Sha512, "alice", "pw", "cn");
    let mut s = ScramServer::new(ScramHash::Sha512);
    let first = s.first(&c.first(), |_| Some(cred("pw")), "sn").unwrap();
    let last = c.respond(&first).unwrap();
    s.last(&last).unwrap();
    assert_eq!(c.verify(b"v=AAAA"), Err(ScramError::ServerNotVerified), "a server that does not know the key");
    // A server that does not extend the client's nonce, or asks for too few
    // iterations.
    for first in ["r=other,s=c2FsdA==,i=4096", "r=cn,s=c2FsdA==,i=4096", "r=cnsn,s=c2FsdA==,i=1"] {
        let mut c = ScramClient::new(ScramHash::Sha512, "alice", "pw", "cn");
        c.first();
        assert!(c.respond(first.as_bytes()).is_err(), "{first}");
    }
}

#[test]
fn steps_must_come_in_order() {
    let mut s = ScramServer::new(ScramHash::Sha512);
    assert_eq!(s.last(b"c=biws,r=x,p=AAAA"), Err(ScramError::OutOfOrder));
    let mut s = ScramServer::new(ScramHash::Sha512);
    assert!(s.first(b"y,,n=a,r=b", |_| None, "c").is_err(), "channel binding asked for");
    assert!(s.first(b"n,,n=a,r=b", |_| None, "c").is_err(), "a second first message");
}

#[test]
fn credentials_have_sane_shapes() {
    assert!(cred("pw").is_valid(ScramHash::Sha512));
    assert!(
        !ScramCredential::new(ScramHash::Sha512, "pw", b"salt", 1).is_valid(ScramHash::Sha512),
        "too few iterations"
    );
    assert!(!ScramCredential { stored_key: vec![0; 3], ..cred("pw") }.is_valid(ScramHash::Sha512));
    assert!(!ScramCredential { salt: Vec::new(), ..cred("pw") }.is_valid(ScramHash::Sha512));
}

/// One whole SCRAM-SHA-256 exchange against `stored`: the user the server
/// accepted, or where it failed.
fn exchange_256(user: &str, password: &str, stored: Option<ScramCredential>) -> Result<String, ScramError> {
    let mut c = ScramClient::new(ScramHash::Sha256, user, password, "clientnonce");
    let mut s = ScramServer::new(ScramHash::Sha256);
    let first = s.first(&c.first(), |u| stored.filter(|_| u == "alice"), "servernonce")?;
    let last = c.respond(&first)?;
    let (who, server_final) = s.last(&last)?;
    c.verify(&server_final)?;
    Ok(who)
}

#[test]
fn sha256_scram_round_trips_between_client_and_server() {
    let stored = || Some(ScramCredential::new(ScramHash::Sha256, "s3cret", b"0123456789abcdef", MIN_ITERATIONS));
    assert_eq!(exchange_256("alice", "s3cret", stored()), Ok("alice".into()));
    assert_eq!(exchange_256("alice", "wrong", stored()), Err(ScramError::Failed));
    assert_eq!(exchange_256("bob", "s3cret", stored()), Err(ScramError::Failed), "unknown user");
    // A SHA-512 credential is not one of SHA-256: the exchange fails as a
    // wrong password does, never by checking the proof against it.
    assert_eq!(exchange_256("alice", "s3cret", Some(cred("s3cret"))), Err(ScramError::Failed));
    // And its first answer is the one a user without any credential gets:
    // the SHA-512 credential's real salt is not shown. (Without a salt key
    // the made-up salt is computable from the name, so it shows that alice
    // lacks SHA-256's; a node keys it once the cluster has a key, ADR 0163.)
    let first_256 = |stored: Option<ScramCredential>| {
        let mut c = ScramClient::new(ScramHash::Sha256, "alice", "s3cret", "n1");
        let mut s = ScramServer::new(ScramHash::Sha256);
        s.first(&c.first(), |_| stored, "n2").unwrap()
    };
    assert_eq!(first_256(Some(cred("s3cret"))), first_256(None));
    // Nor does a SHA-512 client get in with a SHA-256 credential.
    assert_eq!(
        exchange("alice", "s3cret", stored()),
        Err(ScramError::Failed),
        "a SHA-512 exchange with a SHA-256 credential"
    );
}

/// RFC 7677, section 3: the example exchange for user `user` and password
/// `pencil`, byte for byte from both ends.
#[test]
fn sha256_matches_the_rfc_7677_test_vector() {
    use base64::Engine as _;
    let salt = base64::engine::general_purpose::STANDARD.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
    let stored = ScramCredential::new(ScramHash::Sha256, "pencil", &salt, 4096);
    let mut c = ScramClient::new(ScramHash::Sha256, "user", "pencil", "rOprNGfwEbeRWgbNEkqO");
    let mut s = ScramServer::new(ScramHash::Sha256);
    let client_first = c.first();
    assert_eq!(client_first, b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
    let server_first = s.first(&client_first, |_| Some(stored), "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0").unwrap();
    assert_eq!(
        String::from_utf8(server_first.clone()).unwrap(),
        "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
    );
    let client_final = c.respond(&server_first).unwrap();
    assert_eq!(
        String::from_utf8(client_final.clone()).unwrap(),
        "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
    );
    let (who, server_final) = s.last(&client_final).unwrap();
    assert_eq!(who, "user");
    assert_eq!(String::from_utf8(server_final.clone()).unwrap(), "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
    c.verify(&server_final).unwrap();
}

#[test]
fn a_sha256_credential_has_32_byte_keys_and_is_invalid_with_64() {
    let c = ScramCredential::new(ScramHash::Sha256, "pw", b"0123456789abcdef", MIN_ITERATIONS);
    assert_eq!((c.stored_key.len(), c.server_key.len()), (32, 32));
    assert!(c.is_valid(ScramHash::Sha256));
    assert!(!c.is_valid(ScramHash::Sha512), "32-byte keys are not SHA-512's");
    assert!(!cred("pw").is_valid(ScramHash::Sha256), "64-byte keys are not SHA-256's");
    assert!(!ScramCredential { stored_key: vec![0; 64], ..c.clone() }.is_valid(ScramHash::Sha256));
    assert!(!ScramCredential { server_key: vec![0; 64], ..c.clone() }.is_valid(ScramHash::Sha256));
    // A salted password of the hash's length gives the same credential.
    let salted = {
        let mut out = [0u8; 32];
        pbkdf2::pbkdf2_hmac::<sha2::Sha256>(b"pw", b"0123456789abcdef", MIN_ITERATIONS, &mut out);
        out
    };
    assert_eq!(ScramCredential::from_salted(ScramHash::Sha256, &salted, b"0123456789abcdef", MIN_ITERATIONS), c);
    assert_eq!(ScramHash::Sha256.mechanism(), "SCRAM-SHA-256");
    assert_eq!(ScramHash::from_mechanism("SCRAM-SHA-256"), Some(ScramHash::Sha256));
    assert_eq!(ScramHash::from_mechanism("SCRAM-SHA-1"), None);
}

#[test]
fn the_sha512_flow_is_unchanged() {
    // The existing vectors and exchanges still hold (the browser's vector
    // below too); the mechanism keeps its name and 64-byte keys.
    assert_eq!(ScramHash::Sha512.mechanism(), crate::scram::MECHANISM);
    assert_eq!(ScramHash::from_mechanism("SCRAM-SHA-512"), Some(ScramHash::Sha512));
    let c = cred("s3cret");
    assert_eq!((c.stored_key.len(), c.server_key.len()), (64, 64));
    assert_eq!(exchange("alice", "s3cret", Some(c)), Ok("alice".into()));
    // Without a salt key, an unknown user's made-up salt for SHA-512 is
    // what it was, which nodes of the release before answer too, and
    // differs from SHA-256's, as real users' salts do, so the two answers
    // do not show one salt twice. Both are computable from the name; with a
    // key they are not (ADR 0163, below).
    let first = |hash| {
        let mut c = ScramClient::new(hash, "mallory", "x", "n1");
        let mut s = ScramServer::new(hash);
        String::from_utf8(s.first(&c.first(), |_| None, "n2").unwrap()).unwrap()
    };
    let (a, b) = (first(ScramHash::Sha512), first(ScramHash::Sha256));
    assert_eq!(a, "r=n1n2,s=UnUQ00KrMIplAckW3vUQ3w==,i=4096", "the made-up SHA-512 salt is unchanged");
    assert_ne!(a, b);
}

const NOW: u64 = 1_800_000_000;

fn settings() -> OidcSettings {
    OidcSettings {
        issuer: "https://idp.example".into(),
        audience: "lotse".into(),
        principal_claim: "sub".into(),
        groups_claim: "groups".into(),
    }
}

fn idp() -> (TestIssuer, Jwks) {
    let i = TestIssuer::new("https://idp.example", "k1", 7);
    let jwks = Jwks::parse(&i.jwks()).unwrap();
    (i, jwks)
}

#[test]
fn a_good_token_names_its_principal_and_groups() {
    let (i, jwks) = idp();
    let t = i.token("alice", &["ops", "dev"], "lotse", NOW + 300);
    let v = oauth::validate(&t, &jwks, &settings(), NOW).unwrap();
    assert_eq!(
        (v.principal.as_str(), v.groups.clone(), v.expires_at),
        ("alice", vec!["ops".into(), "dev".into()], NOW + 300)
    );
    assert_eq!(oauth::key_id(&t).unwrap(), "k1");
    let p = OidcSettings { principal_claim: "email".into(), ..settings() };
    let t = i.sign(&serde_json::json!({"iss": i.issuer, "aud": ["x", "lotse"], "email": "a@x", "exp": NOW + 9}));
    assert_eq!(oauth::validate(&t, &jwks, &p, NOW).unwrap().principal, "a@x", "another claim, a list of audiences");
}

#[test]
fn tokens_are_refused_for_every_reason() {
    let (i, jwks) = idp();
    let check = |t: &str| oauth::validate(t, &jwks, &settings(), NOW);
    assert_eq!(check(&i.token("alice", &[], "lotse", NOW - 61)), Err(TokenError::Expired));
    assert!(check(&i.token("alice", &[], "lotse", NOW - 59)).is_ok(), "within the leeway");
    assert!(matches!(check(&i.token("alice", &[], "other", NOW + 60)), Err(TokenError::Invalid(_))), "audience");
    let other = TestIssuer::new("https://evil.example", "k1", 7);
    assert!(matches!(check(&other.token("alice", &[], "lotse", NOW + 60)), Err(TokenError::Invalid(_))), "issuer");
    let forger = TestIssuer::new("https://idp.example", "k1", 8);
    assert!(matches!(check(&forger.token("alice", &[], "lotse", NOW + 60)), Err(TokenError::Invalid(_))), "key");
    let rotated = TestIssuer::new("https://idp.example", "k2", 7);
    assert_eq!(check(&rotated.token("alice", &[], "lotse", NOW + 60)), Err(TokenError::UnknownKey("k2".into())));
    let early =
        i.sign(&serde_json::json!({"iss": i.issuer, "aud": "lotse", "sub": "a", "exp": NOW + 600, "nbf": NOW + 120}));
    assert_eq!(check(&early), Err(TokenError::NotYetValid));
    let nobody = i.sign(&serde_json::json!({"iss": i.issuer, "aud": "lotse", "exp": NOW + 60}));
    assert_eq!(check(&nobody), Err(TokenError::NoPrincipal("sub".into())));
    let empty = i.sign(&serde_json::json!({"iss": i.issuer, "aud": "lotse", "sub": "", "exp": NOW + 60}));
    assert_eq!(check(&empty), Err(TokenError::NoPrincipal("sub".into())), "an empty name is no name");
    let no_exp = i.sign(&serde_json::json!({"iss": i.issuer, "aud": "lotse", "sub": "a"}));
    assert!(matches!(check(&no_exp), Err(TokenError::Invalid(_))), "exp is required");
    // A symmetric token, signed with a secret anyone could guess.
    let mut h = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256);
    h.kid = Some("k1".into());
    let hs = jsonwebtoken::encode(
        &h,
        &serde_json::json!({"iss": i.issuer, "aud": "lotse", "sub": "a", "exp": NOW + 60}),
        &jsonwebtoken::EncodingKey::from_secret(b"k1"),
    )
    .unwrap();
    assert!(matches!(check(&hs), Err(TokenError::Algorithm(_))));
    // Also when the key set holds a shared secret that names no algorithm:
    // only the rule on the token's algorithm stands in the way.
    let secret = b"a secret the broker holds too";
    let set = serde_json::json!({"keys": [{"kty": "oct", "kid": "s1", "k": base64_url(secret)}]});
    let shared = Jwks::parse(set.to_string().as_bytes()).unwrap();
    assert!(shared.has("s1"));
    h.kid = Some("s1".into());
    let hs = jsonwebtoken::encode(
        &h,
        &serde_json::json!({"iss": i.issuer, "aud": "lotse", "sub": "a", "exp": NOW + 60}),
        &jsonwebtoken::EncodingKey::from_secret(secret),
    )
    .unwrap();
    assert!(matches!(oauth::validate(&hs, &shared, &settings(), NOW), Err(TokenError::Algorithm(_))));
    assert!(matches!(check("not.a.token"), Err(TokenError::Invalid(_))));
}

#[test]
fn oauthbearer_messages() {
    assert_eq!(oauth::token_of(&oauth::initial_response("abc.def")).unwrap(), "abc.def");
    assert_eq!(oauth::token_of(b"n,a=bob,\x01host=x\x01auth=Bearer t\x01\x01").unwrap(), "t");
    for bad in
        [&b"n,,auth=Bearer t"[..], b"n,,\x01auth=Basic t\x01\x01", b"p=x,,\x01auth=Bearer t\x01\x01", b"n,,\x01\x01"]
    {
        assert!(oauth::token_of(bad).is_err(), "{bad:?}");
    }
    let i = TestIssuer::new("https://idp.example/", "k", 1);
    let d = i.discovery("https://idp.example/keys");
    assert_eq!(oauth::jwks_uri(&d, "https://idp.example/").unwrap(), "https://idp.example/keys");
    assert!(oauth::jwks_uri(&d, "https://other.example").is_err());
    assert_eq!(oauth::discovery_url("https://idp.example/"), "https://idp.example/.well-known/openid-configuration");
}

mod roles {
    use crate::roles::{Grants, Operation, Role, RoleBinding, Subject, Who};

    fn bind(subject: Subject, role: Role, tenant: &str, prefix: &str) -> RoleBinding {
        RoleBinding { subject, role, tenant: tenant.into(), prefix: prefix.into() }
    }

    fn user(n: &str) -> Subject {
        Subject::User(n.into())
    }

    fn grants() -> Grants {
        Grants {
            bindings: [
                bind(user("root"), Role::ClusterAdmin, "", ""),
                bind(user("ta"), Role::TenantAdmin, "shop", ""),
                bind(user("p"), Role::Producer, "shop", "orders-"),
                bind(user("c"), Role::Consumer, "shop", ""),
                bind(user("v"), Role::Viewer, "shop", ""),
                bind(user("mon"), Role::ClusterViewer, "", ""),
                bind(user("aud"), Role::ClusterAuditor, "", ""),
                bind(user("ta-orders"), Role::TenantAdmin, "shop", "orders."),
                bind(Subject::Group("ops".into()), Role::Consumer, "logs", ""),
            ]
            .into_iter()
            .collect(),
        }
    }

    fn may(name: &str, groups: &[&str], op: Operation, tenant: &str, res: &str) -> bool {
        let groups: Vec<String> = groups.iter().map(|g| g.to_string()).collect();
        grants().allows(&Who { name, groups: &groups }, op, tenant, res)
    }

    #[test]
    fn each_role_does_what_it_says() {
        use Operation::*;
        for op in [Describe, Read, Write, Admin, ClusterAdmin] {
            assert!(may("root", &[], op, "anything", "x"), "{op:?}");
        }
        for op in [Describe, Read, Write, Admin] {
            assert!(may("ta", &[], op, "shop", "x"), "{op:?}");
        }
        assert!(!may("ta", &[], ClusterAdmin, "shop", "x"));
        assert!(!may("ta", &[], Read, "logs", "x"), "only its tenant");
        assert!(may("p", &[], Write, "shop", "orders-eu") && may("p", &[], Describe, "shop", "orders-eu"));
        assert!(!may("p", &[], Read, "shop", "orders-eu") && !may("p", &[], Admin, "shop", "orders-eu"));
        assert!(!may("p", &[], Write, "shop", "payments"), "only names with the prefix");
        assert!(!may("p", &[], Write, "shop", "orders"), "the prefix is orders-, not orders");
        assert!(may("c", &[], Read, "shop", "x") && !may("c", &[], Write, "shop", "x"));
        assert!(may("v", &[], Describe, "shop", "x") && !may("v", &[], Read, "shop", "x"));
        assert!(may("anyone", &["ops"], Read, "logs", "x"), "through a group");
        assert!(!may("anyone", &["dev"], Read, "logs", "x"));
        assert!(!may("ops", &[], Read, "logs", "x"), "a user named like a group is not the group");
        assert!(!may("eve", &["c"], Read, "shop", "x"), "nor is a group named like a user that user");
        assert!(!may("nobody", &[], Describe, "shop", "x"));
        for t in ["shop", "logs", "anything"] {
            assert!(may("mon", &[], Describe, t, "x"), "a cluster viewer sees every tenant");
            for op in [Read, Write, Admin, ClusterAdmin] {
                assert!(!may("mon", &[], op, t, "x"), "and does nothing else: {op:?}");
            }
        }
    }

    #[test]
    fn an_auditor_describes_and_audits_but_changes_nothing() {
        use Operation::*;
        for t in ["shop", "logs"] {
            assert!(may("aud", &[], Describe, t, "x"), "an auditor sees every tenant");
            assert!(may("aud", &[], Audit, t, ""), "and reads its audit events");
            for op in [Read, Write, Admin, ClusterAdmin] {
                assert!(!may("aud", &[], op, t, "x"), "and does nothing else: {op:?}");
            }
        }
        let g = grants();
        let w = |n| Who { name: n, groups: &[] };
        assert!(g.sees_cluster(&w("aud")) && g.audits_cluster(&w("aud")));
        assert!(g.audits_cluster(&w("root")), "a cluster admin reads the audit log too");
        assert!(!g.audits_cluster(&w("mon")), "a cluster viewer does not");
        assert!(may("ta", &[], Audit, "shop", ""), "an admin of the whole tenant reads its events");
        assert!(!may("ta-orders", &[], Audit, "shop", ""), "an admin of some names does not");
        assert!(!may("ta", &[], Audit, "logs", ""), "nor of another tenant");
        assert!(!may("v", &[], Audit, "shop", ""), "nor a viewer");
    }

    #[test]
    fn role_6_round_trips() {
        assert_eq!(Role::from_code(6), Some(Role::ClusterAuditor));
        assert_eq!(Role::ClusterAuditor.code(), 6);
        assert_eq!(Role::ClusterAuditor.name(), "cluster-auditor");
        assert!(Role::ClusterAuditor.cluster_wide());
        assert_eq!(Role::from_code(7), None);
    }

    #[test]
    fn tenants_are_known_through_any_role() {
        let g = grants();
        let w = |n: &'static str| Who { name: n, groups: &[] };
        assert!(g.knows_tenant(&w("v"), "shop") && !g.knows_tenant(&w("v"), "logs"));
        assert!(g.knows_tenant(&w("root"), "logs"));
        assert!(g.is_cluster_admin(&w("root")) && !g.is_cluster_admin(&w("ta")));
        assert!(g.knows_tenant(&w("mon"), "logs") && !g.is_cluster_admin(&w("mon")));
        assert!(g.sees_cluster(&w("mon")) && g.sees_cluster(&w("root")) && !g.sees_cluster(&w("ta")));
        assert_eq!(g.of(&w("p")).count(), 1);
        for r in Role::ALL {
            assert_eq!(Role::from_code(r.code()), Some(r));
        }
        assert_eq!(Role::from_code(7), None);
    }
}

/// The console's browser derives credentials with WebCrypto
/// (`console/web/src/scramCredential.ts`, ADR 0089). Both sides check the
/// same literals, computed outside this code base with PBKDF2-HMAC-SHA-512
/// and HMAC-SHA-512, so a drift in either one fails a test.
#[test]
fn the_credential_matches_the_browsers_vector() {
    use base64::Engine as _;
    let salt: Vec<u8> = (0..16).collect();
    let c = ScramCredential::new(ScramHash::Sha512, "correct horse battery staple", &salt, MIN_ITERATIONS);
    let b64 = base64::engine::general_purpose::STANDARD;
    assert_eq!(
        b64.encode(&c.stored_key),
        "133LyyyTZ9u5IxaWPaWk5l5TKP2fEQFyDZSCuv3A0BNEgOl12WJueHXEA4U0zvd8TvaaXp8dVHFJTV2VvQOaAg=="
    );
    assert_eq!(
        b64.encode(&c.server_key),
        "g8+8PdM5XuazUPbNGNF2tHolTXi0sKq726W8O6Rxo6ojgek5eSxEeRvKezIBKIr9zgQiZ0TMBHNhodkJr8OyFw=="
    );
}

/// The browser's SHA-256 credential (ADR 0157), with its own salt, checked
/// against literals computed outside this code base (Python's `hashlib`).
#[test]
fn the_sha256_credential_matches_the_browsers_vector() {
    use base64::Engine as _;
    let salt: Vec<u8> = (16..32).collect();
    let c = ScramCredential::new(ScramHash::Sha256, "correct horse battery staple", &salt, MIN_ITERATIONS);
    let b64 = base64::engine::general_purpose::STANDARD;
    assert_eq!(b64.encode(&c.stored_key), "yYs5GPWUIglFSTJlEhq0hNhDegYaxT9zCXjy/XRI5VY=");
    assert_eq!(b64.encode(&c.server_key), "UU3d1fhIyk7txzvPer5TJmCB/2r3+pSYbhx1/DrEa/I=");
}

fn base64_url(bytes: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

mod acl_tests {
    use crate::acl::{Acl, AclFilter, AclOperation as Op, Acls, Decision, PatternType, Permission, ResourceType as Rt};
    use crate::roles::Who;
    use std::collections::BTreeSet;

    fn acl(rt: Rt, name: &str, pattern: PatternType, principal: &str, host: &str, op: Op, p: Permission) -> Acl {
        Acl {
            resource_type: rt,
            resource_name: name.into(),
            pattern,
            principal: principal.into(),
            host: host.into(),
            operation: op,
            permission: p,
        }
    }

    fn topic(name: &str, pattern: PatternType, principal: &str, op: Op, p: Permission) -> Acl {
        acl(Rt::Topic, name, pattern, principal, "*", op, p)
    }

    fn acls(list: Vec<Acl>) -> Acls {
        Acls { acls: list.into_iter().collect::<BTreeSet<_>>() }
    }

    fn alice() -> Who<'static> {
        Who { name: "alice", groups: &[] }
    }

    fn decide(a: &Acls, op: Op, name: &str) -> Decision {
        a.decide(&alice(), "10.0.0.1", op, Rt::Topic, name)
    }

    use Decision::{Allowed, Denied, NoMatch};
    use PatternType::{Literal, Prefixed};
    use Permission::{Allow, Deny};

    #[test]
    fn literal_allow_matches_only_that_name() {
        let a = acls(vec![topic("orders", Literal, "User:alice", Op::Read, Allow)]);
        assert_eq!(decide(&a, Op::Read, "orders"), Allowed);
        assert_eq!(decide(&a, Op::Read, "orders2"), NoMatch);
        assert_eq!(decide(&a, Op::Read, "order"), NoMatch);
    }

    #[test]
    fn a_literal_name_with_a_star_in_it_matches_only_itself() {
        // Kafka 4.4.0 takes such a name; only `*` alone is every name.
        let a = acls(vec![topic("ord*", Literal, "User:alice", Op::Read, Allow)]);
        assert_eq!(decide(&a, Op::Read, "ord*"), Allowed);
        assert_eq!(decide(&a, Op::Read, "orders"), NoMatch);
        assert_eq!(decide(&a, Op::Read, "ord"), NoMatch);
        let a = acls(vec![topic("**", Literal, "User:alice", Op::Read, Allow)]);
        assert_eq!(decide(&a, Op::Read, "anything"), NoMatch);
    }

    #[test]
    fn star_literal_matches_every_name() {
        let a = acls(vec![topic("*", Literal, "User:alice", Op::Read, Allow)]);
        assert_eq!(decide(&a, Op::Read, "anything"), Allowed);
    }

    #[test]
    fn prefixed_allow_matches_names_with_the_prefix() {
        let a = acls(vec![topic("pay.", Prefixed, "User:alice", Op::Write, Allow)]);
        assert_eq!(decide(&a, Op::Write, "pay.in"), Allowed);
        assert_eq!(decide(&a, Op::Write, "pay."), Allowed);
        assert_eq!(decide(&a, Op::Write, "pay"), NoMatch);
        assert_eq!(decide(&a, Op::Write, "xpay.in"), NoMatch);
    }

    #[test]
    fn deny_beats_allow_at_any_pattern() {
        let a = acls(vec![
            topic("orders", Literal, "User:alice", Op::Read, Allow),
            topic("ord", Prefixed, "User:alice", Op::Read, Deny),
        ]);
        assert_eq!(decide(&a, Op::Read, "orders"), Denied, "a prefixed deny beats a literal allow");
        let b = acls(vec![
            topic("*", Literal, "User:alice", Op::Read, Allow),
            topic("orders", Literal, "User:*", Op::Read, Deny),
        ]);
        assert_eq!(decide(&b, Op::Read, "orders"), Denied);
        assert_eq!(decide(&b, Op::Read, "other"), Allowed);
    }

    #[test]
    fn allow_all_allows_every_operation() {
        let a = acls(vec![topic("t", Literal, "User:alice", Op::All, Allow)]);
        for op in [Op::Read, Op::Write, Op::Create, Op::Delete, Op::Alter, Op::Describe, Op::AlterConfigs] {
            assert_eq!(decide(&a, op, "t"), Allowed, "{op:?}");
        }
    }

    #[test]
    fn allow_read_implies_describe_but_not_write() {
        for implying in [Op::Read, Op::Write, Op::Delete, Op::Alter] {
            let a = acls(vec![topic("t", Literal, "User:alice", implying, Allow)]);
            assert_eq!(decide(&a, Op::Describe, "t"), Allowed, "{implying:?}");
        }
        let a = acls(vec![topic("t", Literal, "User:alice", Op::Read, Allow)]);
        assert_eq!(decide(&a, Op::Write, "t"), NoMatch);
        assert_eq!(decide(&a, Op::Create, "t"), NoMatch);
        let c = acls(vec![topic("t", Literal, "User:alice", Op::Create, Allow)]);
        assert_eq!(decide(&c, Op::Describe, "t"), NoMatch, "create does not imply describe");
    }

    #[test]
    fn allow_alter_configs_implies_describe_configs() {
        let a = acls(vec![topic("t", Literal, "User:alice", Op::AlterConfigs, Allow)]);
        assert_eq!(decide(&a, Op::DescribeConfigs, "t"), Allowed);
        assert_eq!(decide(&a, Op::Alter, "t"), NoMatch);
        let b = acls(vec![topic("t", Literal, "User:alice", Op::DescribeConfigs, Allow)]);
        assert_eq!(decide(&b, Op::AlterConfigs, "t"), NoMatch);
    }

    #[test]
    fn a_deny_on_describe_leaves_an_allowed_read_allowed() {
        let a = acls(vec![
            topic("t", Literal, "User:alice", Op::Read, Allow),
            topic("t", Literal, "User:alice", Op::Describe, Deny),
        ]);
        assert_eq!(decide(&a, Op::Read, "t"), Allowed);
        assert_eq!(decide(&a, Op::Describe, "t"), Denied);
    }

    #[test]
    fn deny_all_denies_everything() {
        let a =
            acls(vec![topic("t", Literal, "User:*", Op::All, Deny), topic("t", Literal, "User:alice", Op::All, Allow)]);
        for op in [Op::Read, Op::Write, Op::Describe, Op::AlterConfigs, Op::DescribeConfigs] {
            assert_eq!(decide(&a, op, "t"), Denied, "{op:?}");
        }
    }

    #[test]
    fn a_deny_on_read_leaves_describe_allowed() {
        // Kafka: a deny on Read does not deny Describe; only a deny on Describe does.
        let a = acls(vec![
            topic("t", Literal, "User:alice", Op::All, Allow),
            topic("t", Literal, "User:alice", Op::Read, Deny),
        ]);
        assert_eq!(decide(&a, Op::Read, "t"), Denied);
        assert_eq!(decide(&a, Op::Describe, "t"), Allowed);
    }

    #[test]
    fn group_principals_match_the_whos_groups() {
        let a = acls(vec![topic("t", Literal, "Group:ops", Op::Read, Allow)]);
        let member = Who { name: "bob", groups: &["ops".to_string()] };
        let other = Who { name: "bob", groups: &["dev".to_string()] };
        assert_eq!(a.decide(&member, "h", Op::Read, Rt::Topic, "t"), Allowed);
        assert_eq!(a.decide(&other, "h", Op::Read, Rt::Topic, "t"), NoMatch);
        assert_eq!(a.decide(&alice(), "h", Op::Read, Rt::Topic, "t"), NoMatch);
        let b = acls(vec![topic("t", Literal, "User:alice", Op::Read, Allow)]);
        assert_eq!(b.decide(&member, "h", Op::Read, Rt::Topic, "t"), NoMatch);
        let c = acls(vec![topic("t", Literal, "User:*", Op::Read, Allow)]);
        assert_eq!(c.decide(&other, "h", Op::Read, Rt::Topic, "t"), Allowed);
        let d = acls(vec![topic("t", Literal, "Group:*", Op::Read, Allow)]);
        assert_eq!(d.decide(&member, "h", Op::Read, Rt::Topic, "t"), NoMatch, "Group:* is not a wildcard");
    }

    #[test]
    fn a_host_other_than_the_request_does_not_match() {
        let a = acls(vec![acl(Rt::Topic, "t", Literal, "User:alice", "10.0.0.2", Op::Read, Allow)]);
        assert_eq!(a.decide(&alice(), "10.0.0.1", Op::Read, Rt::Topic, "t"), NoMatch);
        assert_eq!(a.decide(&alice(), "10.0.0.2", Op::Read, Rt::Topic, "t"), Allowed);
        let d = acls(vec![acl(Rt::Topic, "t", Literal, "User:alice", "10.0.0.2", Op::Read, Deny)]);
        assert_eq!(d.decide(&alice(), "10.0.0.1", Op::Read, Rt::Topic, "t"), NoMatch);
        assert_eq!(d.decide(&alice(), "10.0.0.2", Op::Read, Rt::Topic, "t"), Denied);
    }

    #[test]
    fn an_acl_for_another_resource_type_never_matches() {
        let a = acls(vec![acl(Rt::Group, "t", Literal, "User:alice", "*", Op::All, Allow)]);
        assert_eq!(decide(&a, Op::Read, "t"), NoMatch);
        assert_eq!(a.decide(&alice(), "h", Op::Read, Rt::Group, "t"), Allowed);
        assert_eq!(a.decide(&alice(), "h", Op::Read, Rt::TransactionalId, "t"), NoMatch);
    }

    #[test]
    fn invalid_acls_are_rejected() {
        let ok = acl(Rt::Cluster, "kafka-cluster", Literal, "User:alice", "*", Op::All, Allow);
        assert!(ok.is_valid());
        assert!(!Acl { resource_name: "other".into(), ..ok.clone() }.is_valid());
        assert!(!Acl { principal: String::new(), ..ok.clone() }.is_valid());
        assert!(!Acl { principal: "alice".into(), ..ok.clone() }.is_valid());
        assert!(!Acl { principal: "User:".into(), ..ok.clone() }.is_valid(), "no name after the prefix");
        assert!(Acl { principal: "Group:ops".into(), ..ok.clone() }.is_valid());
        assert!(Acl { principal: "User:*".into(), ..ok.clone() }.is_valid());
        // Group:* is no wildcard and would never match: a deny stored with it would be silently dead.
        assert!(!Acl { principal: "Group:*".into(), ..ok.clone() }.is_valid());
        let t = topic("t", Literal, "User:alice", Op::Read, Allow);
        assert!(t.is_valid());
        assert!(!Acl { resource_name: String::new(), ..t.clone() }.is_valid());
        assert!(!Acl { resource_name: "a".repeat(4097), ..t.clone() }.is_valid());
        assert!(Acl { resource_name: "a".repeat(4096), ..t.clone() }.is_valid());
        assert!(!Acl { principal: format!("User:{}", "a".repeat(4096)), ..t.clone() }.is_valid());
    }

    #[test]
    fn filters_match_by_every_field_and_none_matches_all() {
        let a = acl(Rt::Topic, "orders", Literal, "User:alice", "10.0.0.1", Op::Read, Allow);
        let all = AclFilter::default();
        assert!(all.matches(&a));
        let f = |g: &dyn Fn(&mut AclFilter)| {
            let mut f = AclFilter::default();
            g(&mut f);
            f.matches(&a)
        };
        assert!(f(&|f| f.resource_type = Some(Rt::Topic)));
        assert!(!f(&|f| f.resource_type = Some(Rt::Group)));
        assert!(f(&|f| f.resource_name = Some("orders".into())));
        assert!(!f(&|f| f.resource_name = Some("order".into())));
        assert!(f(&|f| f.pattern = Some(Literal)));
        assert!(!f(&|f| f.pattern = Some(Prefixed)));
        assert!(f(&|f| f.principal = Some("User:alice".into())));
        assert!(!f(&|f| f.principal = Some("User:bob".into())));
        assert!(f(&|f| f.host = Some("10.0.0.1".into())));
        assert!(!f(&|f| f.host = Some("*".into())));
        assert!(f(&|f| f.operation = Some(Op::Read)));
        assert!(!f(&|f| f.operation = Some(Op::Write)));
        assert!(f(&|f| f.permission = Some(Allow)));
        assert!(!f(&|f| f.permission = Some(Deny)));
    }

    #[test]
    fn a_match_filter_covers_literal_star_and_prefix_acls() {
        let lit = topic("orders", Literal, "User:a", Op::Read, Allow);
        let star = topic("*", Literal, "User:a", Op::Read, Allow);
        let pre = topic("ord", Prefixed, "User:a", Op::Read, Allow);
        let longer = topic("orders2", Prefixed, "User:a", Op::Read, Allow);
        let other = topic("payments", Literal, "User:a", Op::Read, Allow);
        let m = AclFilter { resource_name: Some("orders".into()), matching: true, ..AclFilter::default() };
        assert!(m.matches(&lit));
        assert!(m.matches(&star));
        assert!(m.matches(&pre));
        assert!(!m.matches(&longer));
        assert!(!m.matches(&other));
        // without `matching` only the exact name is taken, whatever the pattern
        let exact = AclFilter { resource_name: Some("orders".into()), ..AclFilter::default() };
        assert!(exact.matches(&lit));
        assert!(!exact.matches(&star));
        assert!(!exact.matches(&pre));
        // `matching` with no name matches any name
        let any = AclFilter { matching: true, ..AclFilter::default() };
        assert!(any.matches(&other));
    }

    #[test]
    fn kafka_codes_round_trip() {
        for (op, c) in
            [(Op::All, 2), (Op::Read, 3), (Op::DescribeTokens, 14), (Op::CreateTokens, 13), (Op::IdempotentWrite, 12)]
        {
            assert_eq!(op.code(), c);
            assert_eq!(Op::from_code(c), Some(op));
        }
        assert_eq!(Op::from_code(1), None);
        assert_eq!(Op::from_code(15), None);
        assert_eq!(Permission::Deny.code(), 2);
        assert_eq!(Permission::from_code(3), Some(Allow));
        assert_eq!(PatternType::Literal.code(), 3);
        assert_eq!(PatternType::from_code(4), Some(Prefixed));
        assert_eq!(PatternType::from_code(2), None, "match is a filter, not a pattern");
        assert_eq!(Rt::Topic.code(), 2);
        assert_eq!(Rt::from_code(6), Some(Rt::DelegationToken));
        assert_eq!(Rt::from_code(7), None);
    }

    #[test]
    fn denying_names_the_deny_that_refuses() {
        let deny = topic("ord", Prefixed, "User:*", Op::Read, Deny);
        let a = acls(vec![topic("orders", Literal, "User:alice", Op::All, Allow), deny.clone()]);
        assert_eq!(a.denying(&alice(), "h", Op::Read, Rt::Topic, "orders"), Some(&deny));
        assert_eq!(a.denying(&alice(), "h", Op::Write, Rt::Topic, "orders"), None, "a deny covers only its op");
        assert_eq!(a.denying(&alice(), "h", Op::Read, Rt::Topic, "payments"), None);
        assert_eq!(a.denying(&alice(), "h", Op::Read, Rt::Group, "orders"), None);
    }

    /// Kafka's `authorizeByResourceType`: some allow for the operation on the type that no deny wholly covers.
    #[test]
    fn allows_any_follows_authorize_by_resource_type() {
        let any = |a: &Acls| a.allows_any(&alice(), "h", Op::Write, Rt::Topic);
        assert!(!any(&acls(vec![])), "nothing allows");
        assert!(any(&acls(vec![topic("t", Literal, "User:alice", Op::Write, Allow)])));
        assert!(any(&acls(vec![topic("t", Literal, "User:alice", Op::All, Allow)])), "All counts");
        assert!(any(&acls(vec![topic("t", Prefixed, "User:*", Op::Write, Allow)])), "a prefix and User:* count");
        assert!(!any(&acls(vec![topic("t", Literal, "User:alice", Op::Read, Allow)])), "another op does not");
        assert!(!any(&acls(vec![topic("t", Literal, "User:bob", Op::Write, Allow)])), "another principal does not");
        assert!(
            !any(&acls(vec![acl(Rt::Group, "t", Literal, "User:alice", "*", Op::Write, Allow)])),
            "another type does not"
        );
        assert!(
            !any(&acls(vec![acl(Rt::Topic, "t", Literal, "User:alice", "other", Op::Write, Allow)])),
            "another host does not"
        );
        // A deny that covers the allow takes it away: the same literal, a prefix of it, or `*`.
        let allow = topic("orders", Literal, "User:alice", Op::Write, Allow);
        for deny in [
            topic("orders", Literal, "User:alice", Op::Write, Deny),
            topic("ord", Prefixed, "User:alice", Op::Write, Deny),
            topic("*", Literal, "User:*", Op::All, Deny),
        ] {
            assert!(!any(&acls(vec![allow.clone(), deny.clone()])), "{deny:?}");
        }
        // A deny that covers only part of it leaves the rest.
        let prefix_allow = topic("ord", Prefixed, "User:alice", Op::Write, Allow);
        assert!(any(&acls(vec![prefix_allow.clone(), topic("orders", Literal, "User:alice", Op::Write, Deny)])));
        assert!(!any(&acls(vec![prefix_allow.clone(), topic("o", Prefixed, "User:alice", Op::Write, Deny)])));
        assert!(any(&acls(vec![prefix_allow, topic("orders", Prefixed, "User:alice", Op::Write, Deny)])));
        assert!(any(&acls(vec![allow.clone(), topic("other", Literal, "User:alice", Op::Write, Deny)])));
        assert!(any(&acls(vec![allow, topic("orders", Literal, "User:alice", Op::Read, Deny)])), "another op's deny");
    }
}

mod plain_tests {
    use crate::plain;
    use crate::scram::{MAX_ITERATIONS, MIN_ITERATIONS, ScramCredential, ScramHash};

    #[test]
    fn a_plain_message_names_the_authorization_id_the_user_and_the_password() {
        let m = plain::Message::parse(b"\0alice\0s3cret").unwrap();
        assert_eq!((m.authzid.as_str(), m.user.as_str(), m.password.as_str()), ("", "alice", "s3cret"));
        assert_eq!(m.authorized(), Some("alice"));
        let m = plain::Message::parse(b"alice\0alice\0s3cret").unwrap();
        assert_eq!(m.authorized(), Some("alice"), "an authorization id naming the user is the user");
        let m = plain::Message::parse(b"bob\0alice\0s3cret").unwrap();
        assert_eq!(m.authorized(), None, "another authorization id is refused, as in Kafka's PlainSaslServer");
        for bad in [&b"alice\0s3cret"[..], b"\0\0s3cret", b"\0alice\0", b"\0alice\0pw\0extra", b"\0al\xffice\0pw", b""]
        {
            assert!(plain::Message::parse(bad).is_none(), "{bad:?} is refused");
        }
    }

    #[test]
    fn plain_checks_the_password_against_the_scram_credential() {
        let c = ScramCredential::new(ScramHash::Sha512, "s3cret", b"0123456789abcdef", MIN_ITERATIONS);
        assert!(c.matches_password(ScramHash::Sha512, "s3cret"));
        assert!(!c.matches_password(ScramHash::Sha512, "s3creT"));
        assert!(!c.matches_password(ScramHash::Sha256, "s3cret"), "a SHA-512 credential is no SHA-256 one");
        assert!(plain::verify(Some(c.clone()), "s3cret"));
        assert!(!plain::verify(Some(c), "wrong"));
        assert!(!plain::verify(None, "s3cret"), "an unknown user never signs in");
    }

    /// A stored credential is trusted only within the iteration bounds: one
    /// above `MAX_ITERATIONS` is refused even with the right password, and
    /// costs no derivation of that length.
    #[test]
    fn iterations_above_the_maximum_are_still_refused() {
        let over = ScramCredential::new(ScramHash::Sha512, "s3cret", b"0123456789abcdef", MAX_ITERATIONS + 1);
        assert!(!over.matches_password(ScramHash::Sha512, "s3cret"));
        assert!(!plain::verify(Some(over), "s3cret"));
        let under = ScramCredential::new(ScramHash::Sha512, "s3cret", b"0123456789abcdef", MIN_ITERATIONS - 1);
        assert!(!under.matches_password(ScramHash::Sha512, "s3cret"));
        let at = ScramCredential::new(ScramHash::Sha512, "s3cret", b"0123456789abcdef", MAX_ITERATIONS);
        assert!(at.matches_password(ScramHash::Sha512, "s3cret"), "the maximum itself is trusted");
    }
}

/// PLAIN trusts a stored credential only up to 16,384 iterations, four times
/// the 4,096 the client and console use, as the node pays for the
/// derivation (ADR 0157): above it the right password fails like any
/// other PLAIN failure, and the user signs in with SCRAM instead.
#[test]
fn iterations_above_the_plain_cap_are_refused() {
    use crate::plain;
    let salt = b"0123456789abcdef";
    let at = ScramCredential::new(ScramHash::Sha512, "s3cret", salt, 16_384);
    assert!(plain::verify(Some(at), "s3cret"), "the cap itself is trusted");
    let over = ScramCredential::new(ScramHash::Sha512, "s3cret", salt, 16_385);
    assert!(over.matches_password(ScramHash::Sha512, "s3cret"), "a valid SCRAM credential");
    assert!(!plain::verify(Some(over), "s3cret"), "but above PLAIN's cap");
}

#[test]
fn tokenauth_is_seen_by_the_lookup_and_signs_in_only_with_the_token_s_credential() {
    for hash in [ScramHash::Sha256, ScramHash::Sha512] {
        let token = ScramCredential::new(hash, "token-hmac", b"token-salt", MIN_ITERATIONS);
        let user = ScramCredential::new(hash, "user-pw", b"user-salt", MIN_ITERATIONS);
        let run = |as_token: bool, password: &str| {
            let mut c = ScramClient::new(hash, "42", password, "cn");
            if as_token {
                c = c.with_token_auth();
            }
            let first_msg = c.first();
            assert_eq!(String::from_utf8_lossy(&first_msg).ends_with(",tokenauth=true"), as_token);
            let mut s = ScramServer::new(hash);
            let mut asked = None;
            let first = s
                .first_with_token(
                    &first_msg,
                    |u, t| {
                        asked = Some((u.to_string(), t));
                        Some(if t { token.clone() } else { user.clone() })
                    },
                    "sn",
                )
                .unwrap();
            assert_eq!(asked, Some(("42".to_string(), as_token)));
            s.last(&c.respond(&first).unwrap()).map(|(who, _)| who)
        };
        assert_eq!(run(true, "token-hmac"), Ok("42".into()));
        assert_eq!(run(true, "user-pw"), Err(ScramError::Failed), "a token login never takes the user's password");
        assert_eq!(run(false, "user-pw"), Ok("42".into()));
        assert_eq!(run(false, "token-hmac"), Err(ScramError::Failed), "a user login never takes the token's");
    }
}

#[test]
fn first_never_looks_a_token_login_up() {
    let mut c = ScramClient::new(ScramHash::Sha512, "alice", "s3cret", "cn").with_token_auth();
    let mut s = ScramServer::new(ScramHash::Sha512);
    let mut looked = false;
    let first = s
        .first(
            &c.first(),
            |_| {
                looked = true;
                Some(cred("s3cret"))
            },
            "sn",
        )
        .unwrap();
    assert!(!looked);
    assert_eq!(s.last(&c.respond(&first).unwrap()), Err(ScramError::Failed));
}

#[test]
fn only_tokenauth_true_asks_for_a_token_and_the_last_one_decides() {
    let asks = |extensions: &str| {
        let msg = format!("n,,n=7,r=cn{extensions}");
        let mut s = ScramServer::new(ScramHash::Sha512);
        let mut token = None;
        s.first_with_token(
            msg.as_bytes(),
            |_, t| {
                token = Some(t);
                None
            },
            "sn",
        )
        .unwrap();
        token.unwrap()
    };
    assert!(!asks(""));
    assert!(asks(",tokenauth=true"));
    assert!(asks(",tokenauth=TRUE"), "case-insensitive, as Kafka's");
    assert!(!asks(",tokenauth=false"));
    assert!(!asks(",tokenauth=yes"));
    assert!(!asks(",tokenauth"));
    assert!(!asks(",tokenauth=true,tokenauth=false"));
    assert!(asks(",other=1,tokenauth=true"));
}

/// The first answer to `user` for `hash` from a server keyed with `key`,
/// when the lookup finds `stored`.
fn first_keyed(hash: ScramHash, user: &str, key: Option<SaltKey>, stored: Option<ScramCredential>) -> String {
    let mut c = ScramClient::new(hash, user, "x", "n1");
    let mut s = ScramServer::new(hash).with_salt_key(key);
    String::from_utf8(s.first(&c.first(), |_| stored, "n2").unwrap()).unwrap()
}

/// The salt of a first answer, decoded.
fn salt_of(first: &str) -> Vec<u8> {
    let s = first.split(',').find_map(|p| p.strip_prefix("s=")).expect("a salt");
    base64::engine::general_purpose::STANDARD.decode(s).unwrap()
}

/// The unkeyed made-up salt, written out here rather than taken from the
/// code under test: the formula of ADR 0038 and ADR 0157.
fn unkeyed(hash: ScramHash, user: &str) -> Vec<u8> {
    use sha2::Digest as _;
    let seed = match hash {
        ScramHash::Sha512 => format!("lotse unknown user {user}"),
        ScramHash::Sha256 => format!("lotse unknown user SCRAM-SHA-256 {user}"),
    };
    sha2::Sha512::digest(seed)[..16].to_vec()
}

#[test]
fn a_keyed_made_up_salt_is_not_the_computable_one() {
    // ADR 0163: with a salt key, the made-up salt of an unknown user, and
    // of a user without a credential of the mechanism, is not what anyone
    // computes from the name, is the same every time and on every node with
    // the key, differs between keys and mechanisms, and the answer keeps
    // its form.
    let (k1, k2) = (SaltKey::from_bytes([7; 32]), SaltKey::from_bytes([8; 32]));
    for hash in [ScramHash::Sha512, ScramHash::Sha256] {
        let a = first_keyed(hash, "mallory", Some(k1), None);
        let salt = salt_of(&a);
        assert_eq!(salt.len(), 16, "as long as a drawn salt");
        assert_ne!(salt, unkeyed(hash, "mallory"), "{hash:?}: not computable from the name");
        assert_eq!(a, first_keyed(hash, "mallory", Some(k1), None), "{hash:?}: stable");
        assert_eq!(
            a,
            first_keyed(hash, "mallory", Some(SaltKey::from_bytes([7; 32])), None),
            "{hash:?}: the same key alike"
        );
        assert_ne!(salt, salt_of(&first_keyed(hash, "mallory", Some(k2), None)), "{hash:?}: another key");
        assert_ne!(salt, salt_of(&first_keyed(hash, "trudy", Some(k1), None)), "{hash:?}: another name");
        assert!(a.starts_with("r=n1n2,s=") && a.ends_with(",i=4096"), "{a}");
        // Unkeyed, the old salt, byte for byte.
        assert_eq!(salt_of(&first_keyed(hash, "mallory", None, None)), unkeyed(hash, "mallory"), "{hash:?}");
    }
    assert_ne!(
        salt_of(&first_keyed(ScramHash::Sha512, "mallory", Some(k1), None)),
        salt_of(&first_keyed(ScramHash::Sha256, "mallory", Some(k1), None)),
        "the mechanisms' salts differ"
    );
    // A user with only a SHA-512 credential asked for SHA-256 gets the
    // keyed made-up salt, the answer an unknown user gets.
    assert_eq!(
        first_keyed(ScramHash::Sha256, "alice", Some(k1), Some(cred("s3cret"))),
        first_keyed(ScramHash::Sha256, "alice", Some(k1), None)
    );
    assert_ne!(
        salt_of(&first_keyed(ScramHash::Sha256, "alice", Some(k1), Some(cred("s3cret")))),
        unkeyed(ScramHash::Sha256, "alice")
    );
}

#[test]
fn a_salt_key_leaves_known_users_alone() {
    // A known user's salt is their own, keyed or not, and they sign in.
    let stored = cred("s3cret");
    let keyed = first_keyed(ScramHash::Sha512, "alice", Some(SaltKey::from_bytes([7; 32])), Some(stored.clone()));
    assert_eq!(salt_of(&keyed), stored.salt);
    let mut c = ScramClient::new(ScramHash::Sha512, "alice", "s3cret", "n1");
    let mut s = ScramServer::new(ScramHash::Sha512).with_salt_key(Some(SaltKey::from_bytes([7; 32])));
    let first = s.first(&c.first(), |_| Some(stored), "n2").unwrap();
    let (who, fin) = s.last(&c.respond(&first).unwrap()).unwrap();
    c.verify(&fin).unwrap();
    assert_eq!(who, "alice");
    assert_eq!(format!("{:?}", SaltKey::from_bytes([7; 32])), "SaltKey(..)", "the key is not shown");
}
