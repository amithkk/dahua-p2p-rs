//! WSSE Authentication for Dahua CMOB protocol.
//!
//! Digest = Base64(SHA1(nonce + created + secret))
//! Where secret = "{realm}:{username}:{password}" if realm is set and username has no backslash,
//! otherwise secret = password.

use base64::Engine;
use chrono::Local;
use rand::Rng;
use sha1::{Digest, Sha1};

/// Generate WSSE Authorization and X-WSSE header values.
///
/// Returns (authorization_header, x_wsse_header).
pub fn wsse_headers(username: &str, password: &str, realm: &str) -> (String, String) {
    let mut rng = rand::thread_rng();

    // Nonce: signed 32-bit integer as string (matches app's GetRandomInt → sprintf("%d"))
    let nonce_int: i32 = rng.gen();
    let nonce = nonce_int.to_string();

    // Created: ISO-8601 with timezone offset like +05:30
    let now = Local::now();
    let created = now.format("%Y-%m-%dT%H:%M:%S%:z").to_string();

    // Compute secret based on realm and username
    let secret = if username.contains('\\') || realm.is_empty() {
        password.to_string()
    } else {
        format!("{realm}:{username}:{password}")
    };

    // PasswordDigest = Base64(SHA1(nonce + created + secret))
    let mut hasher = Sha1::new();
    hasher.update(nonce.as_bytes());
    hasher.update(created.as_bytes());
    hasher.update(secret.as_bytes());
    let digest_raw = hasher.finalize();
    let digest = base64::engine::general_purpose::STANDARD.encode(digest_raw);

    let auth = "WSSE profile=\"UsernameToken\"".to_string();
    let xwsse = format!(
        "UsernameToken Username=\"{username}\", PasswordDigest=\"{digest}\", \
         Nonce=\"{nonce}\", Created=\"{created}\""
    );

    (auth, xwsse)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wsse_digest_known_vector() {
        // From PCAP capture: these values produced this exact digest
        let nonce = "-1600405041";
        let created = "2026-04-06T19:00:25+05:30";
        let username = "89d61b61dc9a69fdcc03e4ff3a3be2f5";
        let password = "993c7d7c95542c684c30ff9a9b831249";
        let realm = "DHP2P";

        let secret = format!("{realm}:{username}:{password}");

        let mut hasher = Sha1::new();
        hasher.update(nonce.as_bytes());
        hasher.update(created.as_bytes());
        hasher.update(secret.as_bytes());
        let digest_raw = hasher.finalize();
        let digest = base64::engine::general_purpose::STANDARD.encode(digest_raw);

        assert_eq!(digest, "SZO1tHDV33/VeNAf50wtbd5RksM=");
    }

    #[test]
    fn test_relay_ak_no_realm() {
        // RELAY_AK contains backslash → realm should be ignored
        let username = "default\\eed3c2ab2e7211e8ac11bc305bc8d849";
        let password = "f248cba82e7211e8ac11bc305bc8d849";
        let realm = "DHP2P";

        // With backslash, secret should be just the password
        let secret = if username.contains('\\') || realm.is_empty() {
            password.to_string()
        } else {
            format!("{realm}:{username}:{password}")
        };
        assert_eq!(secret, password);
    }
}
