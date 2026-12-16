use a2a_shim::ctrl::{Ctrl, SigningReference};
use a2a_shim::signer::{sign_pop_with_reference, sign_with_reference};
use base64::{engine::general_purpose::STANDARD, Engine};
use ed25519_dalek::{Signature, SigningKey, Verifier};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

fn provision(path: &Path, seed: &[u8; 32]) -> SigningReference {
    fs::write(path, seed).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    SigningReference {
        path: path.to_string_lossy().into_owned(),
        public_key: STANDARD.encode(SigningKey::from_bytes(seed).verifying_key().to_bytes()),
    }
}

fn verifies(seed: &[u8; 32], message: &[u8], signature: &str) -> bool {
    let signature = Signature::from_slice(&STANDARD.decode(signature).unwrap()).unwrap();
    SigningKey::from_bytes(seed)
        .verifying_key()
        .verify(message, &signature)
        .is_ok()
}

#[test]
fn live_reference_rotates_and_rolls_back_without_restarting_or_changing_env() {
    let dir = std::env::temp_dir().join(format!(
        "live-signing-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&dir).unwrap();
    let bootstrap_path = dir.join("initial.seed");
    let old_seed = [7; 32];
    let new_seed = [9; 32];
    let initial = provision(&bootstrap_path, &old_seed);
    std::env::set_var("A2A_SIGNING_KEY", &bootstrap_path);
    let message = b"accepted-work";
    let old_signature = sign_with_reference(message, &initial).unwrap();
    assert!(verifies(&old_seed, message, &old_signature));

    // Until the outer peer enrolls the replacement, accepted work keeps its cached key.
    let replacement = provision(&bootstrap_path, &new_seed);
    assert_eq!(
        sign_with_reference(message, &initial).unwrap(),
        old_signature
    );
    let new_signature = sign_with_reference(message, &replacement).unwrap();
    assert!(verifies(&new_seed, message, &new_signature));
    assert!(!verifies(&old_seed, message, &new_signature));

    let rollback = provision(&dir.join("rollback.seed"), &old_seed);
    assert_eq!(
        sign_with_reference(message, &rollback).unwrap(),
        old_signature
    );
    let nonce = [11; 32];
    let proof = sign_pop_with_reference(&STANDARD.encode(nonce), &rollback).unwrap();
    assert!(verifies(&old_seed, &nonce, &proof));
    let conflicting = SigningReference {
        public_key: replacement.public_key.clone(),
        ..rollback.clone()
    };
    assert!(sign_with_reference(message, &conflicting).is_err());
    assert_eq!(
        sign_with_reference(message, &rollback).unwrap(),
        old_signature
    );
    fs::set_permissions(dir.join("rollback.seed"), fs::Permissions::from_mode(0o644)).unwrap();
    let uncached = SigningReference {
        path: dir.join("rollback.seed").to_string_lossy().into_owned(),
        public_key: replacement.public_key.clone(),
    };
    assert!(sign_with_reference(message, &uncached).is_err());
    let outside = SigningReference {
        path: dir
            .parent()
            .unwrap()
            .join("outside.seed")
            .to_string_lossy()
            .into_owned(),
        ..initial.clone()
    };
    assert!(sign_with_reference(message, &outside).is_err());
    assert_eq!(
        std::env::var("A2A_SIGNING_KEY").unwrap(),
        bootstrap_path.to_string_lossy()
    );
    std::env::remove_var("A2A_SIGNING_KEY");
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ctrl_reference_is_additive_and_round_trips_on_challenge_and_sign() {
    for frame in [
        r#"{"t":"challenge","nonce":"probe"}"#,
        r#"{"t":"sign","reqId":1,"canon":"probe"}"#,
    ] {
        let decoded = Ctrl::from_json(frame.as_bytes()).unwrap();
        let encoded = decoded.to_json().unwrap();
        assert!(!String::from_utf8(encoded)
            .unwrap()
            .contains("signingReference"));
    }
    let raw = br#"{"t":"sign","reqId":1,"canon":"probe","signingReference":{"path":"/vault/signing/revised.seed","publicKey":"fixture-public-key"}}"#;
    let decoded = Ctrl::from_json(raw).unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&decoded.to_json().unwrap()).unwrap(),
        serde_json::from_slice::<serde_json::Value>(raw).unwrap()
    );
}
