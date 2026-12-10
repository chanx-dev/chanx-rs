//! Fernet as specified at github.com/fernet/spec: version 0x80, timestamp, IV,
//! AES-128-CBC ciphertext, HMAC-SHA256, urlsafe base64.

use aes::Aes128;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE;
use cbc::cipher::block_padding::Pkcs7;
use cbc::cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use crate::{LayerError, Result};

/// The reason carried by [`LayerError::Backend`] when no key decrypts a
/// message, or it has expired.
pub const INVALID_TOKEN: &str = "serializer: invalid Fernet token";

const MAX_CLOCK_SKEW: u64 = 60;
const BLOCK: usize = 16;
const MAC: usize = 32;
const HEADER: usize = 1 + 8 + BLOCK;

pub(super) struct Key {
    sign: [u8; 16],
    enc: [u8; 16],
}

impl Key {
    /// Keys as channels_redis derives them: `Fernet(urlsafe_b64(sha256(key)))`.
    pub(super) fn derive(key: &str) -> Self {
        let sum = Sha256::digest(key.as_bytes());
        let (mut sign, mut enc) = ([0; 16], [0; 16]);
        sign.copy_from_slice(&sum[..16]);
        enc.copy_from_slice(&sum[16..]);
        Self { sign, enc }
    }

    fn mac(&self, body: &[u8]) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.sign).expect("HMAC takes any key size");
        mac.update(body);
        mac
    }
}

fn invalid() -> LayerError {
    LayerError::Backend(INVALID_TOKEN.to_string())
}

pub(super) fn encrypt(key: &Key, message: &[u8], now: u64) -> Vec<u8> {
    encrypt_iv(key, message, now, rand::random())
}

fn encrypt_iv(key: &Key, message: &[u8], now: u64, iv: [u8; BLOCK]) -> Vec<u8> {
    let ciphertext = cbc::Encryptor::<Aes128>::new(&key.enc.into(), &iv.into())
        .encrypt_padded_vec_mut::<Pkcs7>(message);
    let mut token = Vec::with_capacity(HEADER + ciphertext.len() + MAC);
    token.push(0x80);
    token.extend_from_slice(&now.to_be_bytes());
    token.extend_from_slice(&iv);
    token.extend_from_slice(&ciphertext);
    let signature = key.mac(&token).finalize().into_bytes();
    token.extend_from_slice(&signature);
    URL_SAFE.encode(token).into_bytes()
}

/// Tries each key in order. A zero `ttl` means no age limit.
pub(super) fn decrypt(keys: &[Key], token: &[u8], ttl: u64, now: u64) -> Result<Vec<u8>> {
    let token = URL_SAFE.decode(token).map_err(|_| invalid())?;
    if token.len() < HEADER + MAC || token[0] != 0x80 {
        return Err(invalid());
    }
    let mut timestamp = [0; 8];
    timestamp.copy_from_slice(&token[1..9]);
    let timestamp = u64::from_be_bytes(timestamp);
    if ttl > 0 && timestamp.saturating_add(ttl) < now {
        return Err(invalid());
    }
    if timestamp > now.saturating_add(MAX_CLOCK_SKEW) {
        return Err(invalid());
    }
    let (body, signature) = token.split_at(token.len() - MAC);
    let (iv, ciphertext) = body[9..].split_at(BLOCK);
    if ciphertext.is_empty() || ciphertext.len() % BLOCK != 0 {
        return Err(invalid());
    }
    let key = keys
        .iter()
        .find(|key| key.mac(body).verify_slice(signature).is_ok())
        .ok_or_else(invalid)?;
    cbc::Decryptor::<Aes128>::new(&key.enc.into(), iv.into())
        .decrypt_padded_vec_mut::<Pkcs7>(ciphertext)
        .map_err(|_| invalid())
}

#[cfg(test)]
mod tests {
    use base64::engine::general_purpose::STANDARD;

    use super::*;
    use crate::vectors;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn key_derivation() {
        for case in vectors::load("fernet_keys.json").as_array().unwrap() {
            let key = Key::derive(case["key"].as_str().unwrap());
            assert_eq!(
                hex(&key.sign) + &hex(&key.enc),
                case["fernet"].as_str().unwrap()
            );
        }
    }

    #[test]
    fn fixed_vectors() {
        for case in vectors::load("fernet.json")["fixed"].as_array().unwrap() {
            let key = Key::derive(case["key"].as_str().unwrap());
            let plain = STANDARD
                .decode(case["plaintext"].as_str().unwrap())
                .unwrap();
            let iv: [u8; BLOCK] = STANDARD
                .decode(case["iv"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
            let time = case["time"].as_u64().unwrap();
            let token = case["token"].as_str().unwrap();
            let got = encrypt_iv(&key, &plain, time, iv);
            assert_eq!(
                String::from_utf8(got).unwrap(),
                token,
                "token differs from Python's"
            );
            assert_eq!(decrypt(&[key], token.as_bytes(), 0, time).unwrap(), plain);
        }
    }

    #[test]
    fn ttl_and_clock_skew() {
        let now = 1_700_000_000;
        let keys = [Key::derive("a")];
        // TTL: expiry + 10s, as the queue layer.
        let old = encrypt(&keys[0], b"{}", now - 60);
        assert!(decrypt(&keys, &old, 30, now).is_err());
        assert_eq!(decrypt(&keys, &old, 0, now).unwrap(), b"{}");
        assert_eq!(decrypt(&keys, &old, 60, now).unwrap(), b"{}");
        let ahead = encrypt(&keys[0], b"{}", now + 60);
        assert_eq!(decrypt(&keys, &ahead, 0, now).unwrap(), b"{}");
        let future = encrypt(&keys[0], b"{}", now + 61);
        assert!(decrypt(&keys, &future, 0, now).is_err());
    }

    #[test]
    fn rejects_malformed_tokens() {
        let keys = [Key::derive("a"), Key::derive("b")];
        let token = encrypt(&keys[1], b"hello", 5);
        assert_eq!(decrypt(&keys, &token, 0, 5).unwrap(), b"hello");
        assert!(decrypt(&keys[..1], &token, 0, 5).is_err());
        for bad in [
            &b""[..],
            b"not base64!",
            b"gAAAAA==",
            &token[..token.len() - 4],
        ] {
            assert!(decrypt(&keys, bad, 0, 5).is_err());
        }
        let mut raw = URL_SAFE.decode(&token).unwrap();
        raw[0] = 0x81;
        assert!(decrypt(&keys, URL_SAFE.encode(raw).as_bytes(), 0, 5).is_err());
    }
}
