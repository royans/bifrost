use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rand::rngs::OsRng;
use rand::RngCore;
use std::net::IpAddr;
use subtle::ConstantTimeEq;

/// Generate a 128-bit CSPRNG queue ID (`q_<22 urlsafe base64 chars>`).
pub fn generate_queue_id() -> String {
    let mut bytes = [0u8; 16];
    OsRng.fill_bytes(&mut bytes);
    format!("q_{}", URL_SAFE_NO_PAD.encode(bytes))
}

/// Generate a 256-bit CSPRNG publisher token (`pub_<43 urlsafe base64 chars>`).
pub fn generate_pub_token() -> String {
    let mut bytes = [0u8; 32];
    OsRng.fill_bytes(&mut bytes);
    format!("pub_{}", URL_SAFE_NO_PAD.encode(bytes))
}

/// Generate a 256-bit CSPRNG subscriber token (`sub_<43 urlsafe base64 chars>`).
pub fn generate_sub_token() -> String {
    let mut bytes = [0u8; 32];
    OsRng.fill_bytes(&mut bytes);
    format!("sub_{}", URL_SAFE_NO_PAD.encode(bytes))
}

/// Generate a 128-bit CSPRNG correlation ID (`evt_<22 urlsafe base64 chars>`).
pub fn generate_correlation_id() -> String {
    let mut bytes = [0u8; 16];
    OsRng.fill_bytes(&mut bytes);
    format!("evt_{}", URL_SAFE_NO_PAD.encode(bytes))
}

/// Generate a 256-bit random salt for server-side IP bucket hashing.
pub fn generate_salt() -> [u8; 32] {
    let mut bytes = [0u8; 32];
    OsRng.fill_bytes(&mut bytes);
    bytes
}

/// Hash a token using BLAKE3 (hex-encoded).
pub fn hash_token(token: &str) -> String {
    blake3::hash(token.as_bytes()).to_hex().to_string()
}

/// Constant-time verification of a plaintext token against a stored BLAKE3 hex hash.
pub fn verify_token(token: &str, expected_hash: &str) -> bool {
    let actual_hash = hash_token(token);
    let a = actual_hash.as_bytes();
    let b = expected_hash.as_bytes();
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

/// Normalize an IP address to its rate-limit bucket:
/// - IPv4: exact /32
/// - IPv6: /64 prefix (prevents trivial /64 address rotation)
pub fn normalize_ip_bucket(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => {
            let mut octets = v6.octets();
            octets[8..16].fill(0);
            IpAddr::V6(octets.into())
        }
    }
}

/// Hash a normalized IP bucket with a server-side salt using BLAKE3.
pub fn hash_ip_bucket(ip: IpAddr, salt: &[u8]) -> String {
    let normalized = normalize_ip_bucket(ip);
    let mut hasher = blake3::Hasher::new();
    hasher.update(salt);
    match normalized {
        IpAddr::V4(v4) => {
            hasher.update(&[4]);
            hasher.update(&v4.octets());
        }
        IpAddr::V6(v6) => {
            hasher.update(&[6]);
            hasher.update(&v6.octets());
        }
    }
    hasher.finalize().to_hex().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    #[test]
    fn token_generation_and_verification() {
        let qid = generate_queue_id();
        let pub_tok = generate_pub_token();
        let sub_tok = generate_sub_token();
        assert!(qid.starts_with("q_"));
        assert!(pub_tok.starts_with("pub_"));
        assert!(sub_tok.starts_with("sub_"));

        let hash = hash_token(&pub_tok);
        assert!(verify_token(&pub_tok, &hash));
        assert!(!verify_token(&sub_tok, &hash));
        assert!(!verify_token("wrong", &hash));
    }

    #[test]
    fn ipv6_normalizes_to_64() {
        let a = IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0x1234, 0x5678, 0, 0, 0, 1));
        let b = IpAddr::V6(Ipv6Addr::new(
            0x2001, 0x0db8, 0x1234, 0x5678, 0xffff, 0xffff, 0xffff, 0xffff,
        ));
        let salt = [7u8; 32];
        assert_eq!(hash_ip_bucket(a, &salt), hash_ip_bucket(b, &salt));

        let v4 = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
        assert_ne!(hash_ip_bucket(a, &salt), hash_ip_bucket(v4, &salt));
    }
}
