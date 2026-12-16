use base64::{engine::general_purpose::STANDARD, Engine};
use ed25519_dalek::{Signer, SigningKey};
use std::convert::TryInto;
use std::error::Error;
use std::fs;
use std::io::{self, ErrorKind};
use std::sync::{Mutex, OnceLock};

const SIGNING_KEY_ENV: &str = "A2A_SIGNING_KEY";

struct CachedSigningKey {
    path: String,
    key: SigningKey,
}

static SIGNING_KEY_CACHE: OnceLock<Mutex<Option<CachedSigningKey>>> = OnceLock::new();

pub fn load_seed(path: &str) -> Result<[u8; 32], Box<dyn Error>> {
    let bytes = fs::read(path)?;

    parse_seed(bytes)
}

fn parse_seed(bytes: Vec<u8>) -> Result<[u8; 32], Box<dyn Error>> {
    if bytes.len() == 32 {
        return bytes_to_32(bytes, "raw signing seed");
    }

    let trimmed = trim_ascii_whitespace(&bytes);
    let text = std::str::from_utf8(trimmed).map_err(|err| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("signing seed file is neither 32 raw bytes nor valid UTF-8 base64 text: {err}"),
        )
    })?;

    let decoded = STANDARD.decode(text).map_err(|err| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("invalid base64 signing seed: {err}"),
        )
    })?;

    bytes_to_32(decoded, "decoded signing seed")
}

pub fn sign_pop(nonce_b64: &str) -> Result<String, Box<dyn Error>> {
    let nonce = decode_pop_nonce(nonce_b64)?;
    with_cached_signing_key(|key| Ok(sign_bytes(key, &nonce)))
}

pub fn sign_canon(canon: &str) -> Result<String, Box<dyn Error>> {
    with_cached_signing_key(|key| Ok(sign_bytes(key, canon.as_bytes())))
}

/// Sign with the live-configured Vault file; reread bytes so rotation needs no restart.
pub fn sign_pop_at(path: &str, nonce_b64: &str) -> Result<String, Box<dyn Error>> {
    let nonce = decode_pop_nonce(nonce_b64)?;
    let key = SigningKey::from_bytes(&load_private_seed(path)?);
    Ok(sign_bytes(&key, &nonce))
}

/// The tunnel relay receives a secret-file reference, never a seed in argv or env.
pub fn sign_canon_at(path: &str, canon: &str) -> Result<String, Box<dyn Error>> {
    let key = SigningKey::from_bytes(&load_private_seed(path)?);
    Ok(sign_bytes(&key, canon.as_bytes()))
}

/// Sign with the reference atomically enrolled by the trusted local core.
/// A cached matching key keeps accepted work valid during pending Vault replacement.
pub fn sign_with_reference(
    bytes: &[u8],
    reference: &crate::ctrl::SigningReference,
) -> Result<String, Box<dyn Error>> {
    use std::os::unix::fs::MetadataExt;
    use std::path::{Component, Path};
    let path = Path::new(&reference.path);
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
    {
        return Err(io::Error::other("public signing reference path is invalid").into());
    }
    // A trusted core may select another Vault file within the bootstrap signing
    // directory, never an unrelated private file elsewhere in the shim's mounts.
    let bootstrap = std::env::var(SIGNING_KEY_ENV)?;
    let boundary = Path::new(&bootstrap)
        .parent()
        .ok_or_else(|| io::Error::other("bootstrap signing directory is invalid"))?;
    if !path.starts_with(boundary) {
        return Err(
            io::Error::other("public signing reference escapes bootstrap directory").into(),
        );
    }
    let cache = SIGNING_KEY_CACHE.get_or_init(|| Mutex::new(None));
    let mut guard = cache
        .lock()
        .map_err(|_| io::Error::other("signing key cache mutex is poisoned"))?;
    let matches = guard
        .as_ref()
        .map(|cached| {
            cached.path == reference.path
                && STANDARD.encode(cached.key.verifying_key().to_bytes()) == reference.public_key
        })
        .unwrap_or(false);
    if !matches {
        if fs::canonicalize(path)? != path {
            return Err(io::Error::other("public signing reference file is not physical").into());
        }
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.is_file() || metadata.mode() & 0o077 != 0 {
            return Err(io::Error::other("public signing reference file is not private").into());
        }
        let key = SigningKey::from_bytes(&load_seed(&reference.path)?);
        if STANDARD.encode(key.verifying_key().to_bytes()) != reference.public_key {
            return Err(
                io::Error::other("public signing reference key does not match enrollment").into(),
            );
        }
        *guard = Some(CachedSigningKey {
            path: reference.path.clone(),
            key,
        });
    }
    Ok(sign_bytes(
        &guard.as_ref().expect("signing key cache populated").key,
        bytes,
    ))
}

/// Sign a raw proof-of-possession nonce with the committed live identity.
pub fn sign_pop_with_reference(
    nonce_b64: &str,
    reference: &crate::ctrl::SigningReference,
) -> Result<String, Box<dyn Error>> {
    sign_with_reference(&decode_pop_nonce(nonce_b64)?, reference)
}

fn with_cached_signing_key<T>(
    f: impl FnOnce(&SigningKey) -> Result<T, Box<dyn Error>>,
) -> Result<T, Box<dyn Error>> {
    let path = std::env::var(SIGNING_KEY_ENV).map_err(|err| {
        io::Error::new(
            ErrorKind::NotFound,
            format!("{SIGNING_KEY_ENV} is not set or is not valid Unicode: {err}"),
        )
    })?;

    let cache = SIGNING_KEY_CACHE.get_or_init(|| Mutex::new(None));
    let mut guard = cache
        .lock()
        .map_err(|_| io::Error::other("signing key cache mutex is poisoned"))?;

    let needs_load = guard
        .as_ref()
        .map(|cached| cached.path.as_str() != path.as_str())
        .unwrap_or(true);

    if needs_load {
        let seed = load_seed(&path)?;
        *guard = Some(CachedSigningKey {
            path: path.clone(),
            key: SigningKey::from_bytes(&seed),
        });
    }

    let key = &guard.as_ref().expect("signing key cache populated").key;

    f(key)
}

fn decode_pop_nonce(nonce_b64: &str) -> Result<Vec<u8>, Box<dyn Error>> {
    let nonce = STANDARD.decode(nonce_b64).map_err(|err| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("invalid base64 PoP nonce: {err}"),
        )
    })?;

    if nonce.len() != 32 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "PoP nonce must decode to exactly 32 bytes, got {}",
                nonce.len()
            ),
        )
        .into());
    }

    Ok(nonce)
}

fn sign_bytes(key: &SigningKey, msg: &[u8]) -> String {
    let sig = key.sign(msg);
    STANDARD.encode(sig.to_bytes())
}

fn bytes_to_32(bytes: Vec<u8>, label: &str) -> Result<[u8; 32], Box<dyn Error>> {
    let len = bytes.len();
    let out = bytes.as_slice().try_into().map_err(|_| {
        io::Error::new(
            ErrorKind::InvalidData,
            format!("{label} must be exactly 32 bytes, got {len}"),
        )
    })?;

    Ok(out)
}

fn trim_ascii_whitespace(bytes: &[u8]) -> &[u8] {
    let mut start = 0;
    let mut end = bytes.len();

    while start < end && bytes[start].is_ascii_whitespace() {
        start += 1;
    }

    while end > start && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }

    &bytes[start..end]
}

/// Private Vault projection: never follow a symlink or accept a shared file.
fn load_private_seed(path: &str) -> Result<[u8; 32], Box<dyn Error>> {
    use std::{fs::OpenOptions, io::Read, os::unix::fs::{MetadataExt, OpenOptionsExt}};
    // O_NOFOLLOW is the Linux ABI; Ed25519 wire seeds have 32 bytes.
    let file = OpenOptions::new().read(true).custom_flags(0o400000).open(path)?;
    let stat = file.metadata()?;
    if !stat.is_file() || stat.mode() & 0o077 != 0 || stat.len() > 45 { return Err(io::Error::new(ErrorKind::PermissionDenied, "tunnel_key_invalid").into()); }
    // Text-encoded seed length is a wire representation invariant, not a tunable.
    let mut bytes = Vec::new(); file.take(45).read_to_end(&mut bytes)?;
    parse_seed(bytes)
}
