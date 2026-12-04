use crate::binary::Encoder;

/// The name the client gives the server, which shows it as `client_name` in
/// `system.query_log`.
pub static CLIENT_NAME: &str = env!("CARGO_PKG_NAME");

pub const CLICK_HOUSE_REVISION: u64 = 54429; // DBMS_MIN_REVISION_WITH_SETTINGS_SERIALIZED_AS_STRINGS

/// The version of this release, which the server shows as `client_version_*`.
pub const CLIENT_VERSION_MAJOR: u64 = parse_version(env!("CARGO_PKG_VERSION_MAJOR"));
pub const CLIENT_VERSION_MINOR: u64 = parse_version(env!("CARGO_PKG_VERSION_MINOR"));
pub const CLIENT_VERSION_PATCH: u64 = parse_version(env!("CARGO_PKG_VERSION_PATCH"));

/// A part of the package version, which Cargo gives as decimal digits.
const fn parse_version(part: &str) -> u64 {
    let digits = part.as_bytes();
    let mut value = 0;
    let mut i = 0;
    while i < digits.len() {
        assert!(digits[i].is_ascii_digit(), "a version part is not a number");
        value = value * 10 + (digits[i] - b'0') as u64;
        i += 1;
    }
    value
}

pub fn write(encoder: &mut Encoder) {
    encoder.string(CLIENT_NAME);
    encoder.uvarint(CLIENT_VERSION_MAJOR);
    encoder.uvarint(CLIENT_VERSION_MINOR);
    encoder.uvarint(CLICK_HOUSE_REVISION);
}

pub fn description() -> String {
    format!(
        "{CLIENT_NAME} {CLIENT_VERSION_MAJOR}.{CLIENT_VERSION_MINOR}.{CLIENT_VERSION_PATCH}, revision {CLICK_HOUSE_REVISION}",
    )
}

#[test]
fn test_description() {
    assert_eq!(
        description(),
        format!(
            "clickhouse-rs {}.{}.{}, revision {CLICK_HOUSE_REVISION}",
            env!("CARGO_PKG_VERSION_MAJOR"),
            env!("CARGO_PKG_VERSION_MINOR"),
            env!("CARGO_PKG_VERSION_PATCH")
        )
    )
}

#[test]
fn test_parse_version() {
    assert_eq!(parse_version("0"), 0);
    assert_eq!(parse_version("24"), 24);
    assert_eq!(parse_version("1203"), 1203);
}
