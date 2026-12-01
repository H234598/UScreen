//! Strict candidates for reconnecting configured mirrors, not device discovery.
//! This module deliberately needs only std so its policy can be tested offline.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Offer {
    pub hardware: String,
    pub service: String,
    pub endpoint: SocketAddr,
}

impl Offer {
    pub fn matches_serial(&self, serial: &str) -> bool {
        serial.parse::<SocketAddr>().ok() == Some(self.endpoint)
            || serial.trim_end_matches('.') == self.service
            || serial.trim_end_matches('.')
                .strip_suffix("._adb-tls-connect._tcp") == Some(self.service.as_str())
    }
}

/// Accept only ADB's connect records. The instance column can contain spaces.
/// A service name only selects a profile candidate. Confirm it via ro.serialno.
pub fn offers(text: &str, mirrors: &HashMap<String, String>) -> Vec<Offer> {
    let mut offers = Vec::new();
    for line in text.lines() {
        let Some((record, address)) = line.trim_end().rsplit_once(char::is_whitespace) else { continue };
        let Some((service, kind)) = record.trim_end().rsplit_once(char::is_whitespace) else { continue };
        let service = service.trim();
        if kind.trim_end_matches('.') != "_adb-tls-connect._tcp" {
            continue;
        }
        let service = service.trim_end_matches('.')
            .strip_suffix("._adb-tls-connect._tcp")
            .unwrap_or(service.trim_end_matches('.'));
        let Some(instance) = service.strip_prefix("adb-") else { continue };
        let identity = instance.strip_suffix(')').and_then(|value| value.rsplit_once(" ("))
            .filter(|(_, suffix)| !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()))
            .map_or(instance, |(name, _)| name);
        let mut matching = mirrors.keys().filter(|hardware| {
            !hardware.is_empty() && identity.strip_prefix(hardware.as_str())
                .and_then(|rest| rest.strip_prefix('-'))
                .is_some_and(|nonce| !nonce.is_empty() && nonce.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)))
        });
        let Some(hardware) = matching.next() else { continue };
        if matching.next().is_some() {
            continue; // Prefix-overlapping hardware IDs must not be guessed.
        }
        let Ok(endpoint) = address.parse::<SocketAddr>() else { continue };
        if endpoint.port() == 0 || endpoint.ip().is_unspecified()
            || endpoint.ip().is_loopback() || endpoint.ip().is_multicast()
            || endpoint.ip() == std::net::Ipv4Addr::BROADCAST
        {
            continue;
        }
        let offer = Offer { hardware: hardware.clone(), service: service.to_owned(), endpoint };
        if !offers.contains(&offer) {
            offers.push(offer);
        }
    }
    // An endpoint advertised for more than one identity is not usable.
    let ambiguous: HashSet<_> = offers.iter().filter(|offer| offers.iter().any(|other| {
        other.endpoint == offer.endpoint && other.hardware != offer.hardware
    })).map(|offer| offer.endpoint).collect();
    offers.retain(|offer| !ambiguous.contains(&offer.endpoint));
    offers.sort_by(offer_order);
    offers.dedup_by(|a, b| a.hardware == b.hardware && a.endpoint == b.endpoint);
    offers
}

fn offer_order(a: &Offer, b: &Offer) -> std::cmp::Ordering {
    (&a.hardware, a.endpoint, &a.service).cmp(&(&b.hardware, b.endpoint, &b.service))
}

/// One attempt per scan, rotating through offers. A live, verified
/// network route (including PAN) wins over every discovery offer.
pub fn next_offer<'a>(
    offers: &'a [Offer],
    attached: &[String],
    live_network_hardware: &HashSet<String>,
    quarantined: &[Offer],
    last_offer: Option<&Offer>,
) -> Option<&'a Offer> {
    let eligible = |offer: &&Offer| {
        !live_network_hardware.contains(&offer.hardware)
            && !attached.iter().any(|serial| offer.matches_serial(serial))
            && !quarantined.iter().any(|pending| pending.hardware == offer.hardware
                || pending.endpoint == offer.endpoint)
    };
    offers.iter().filter(eligible)
        .find(|offer| last_offer.map_or(true, |last| offer_order(offer, last).is_gt()))
        .or_else(|| offers.iter().find(eligible))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mirrors() -> HashMap<String, String> {
        [("PAD", "source"), ("OTHER", "source")].map(|(k, v)| (k.into(), v.into())).into()
    }

    #[test]
    fn parses_connect_records_with_numeric_ipv4_and_ipv6() {
        let found = offers("List of discovered mdns services\n\
            adb-PAD-token\t_adb-tls-connect._tcp.\t192.0.2.1:1234\n\
            adb-OTHER-token._adb-tls-connect._tcp. _adb-tls-connect._tcp [2001:db8::1]:4321",
            &mirrors());
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].hardware, "OTHER");
        assert_eq!(found[1].endpoint.to_string(), "192.0.2.1:1234");
        assert!(found[1].matches_serial("adb-PAD-token._adb-tls-connect._tcp"));
        assert!(found[1].matches_serial("192.0.2.1:1234"));
        assert!(!found[1].matches_serial("adb-PAD-token2._adb-tls-connect._tcp"));
    }

    #[test]
    fn keeps_the_collision_suffix_in_the_adb_transport_name() {
        let found = offers("adb-PAD-token (2)\t_adb-tls-connect._tcp\t192.0.2.1:1234", &mirrors());
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].hardware, "PAD");
        assert_eq!(found[0].service, "adb-PAD-token (2)");
        assert!(found[0].matches_serial("adb-PAD-token (2)._adb-tls-connect._tcp"));
        assert!(!found[0].matches_serial("adb-PAD-token._adb-tls-connect._tcp"));
        assert!(offers("adb-PAD-token (foo) _adb-tls-connect._tcp 192.0.2.1:1234", &mirrors()).is_empty());
    }

    #[test]
    fn excludes_pairing_unknown_and_inexact_identities() {
        for service in ["adb-UNKNOWN-token", "adb-PADPLUS-token", "adb-PAD", "adb-PAD-", "PAD-token"] {
            assert!(offers(&format!("{service} _adb-tls-connect._tcp 192.0.2.1:1234"), &mirrors()).is_empty());
        }
        for kind in ["_adb-tls-pairing._tcp", "_adb._tcp", "_uscreen._tcp"] {
            assert!(offers(&format!("adb-PAD-token {kind} 192.0.2.1:1234"), &mirrors()).is_empty());
        }
        let ambiguous = [("PAD".into(), "source".into()), ("PAD-ONE".into(), "source".into())].into();
        assert!(offers("adb-PAD-ONE-token _adb-tls-connect._tcp 192.0.2.1:1234", &ambiguous).is_empty());
    }

    #[test]
    fn rejects_names_invalid_sockets_and_malformed_records() {
        for address in ["tablet.local:1234", "192.0.2.1", "192.0.2.1:0", "192.0.2.1:65536",
            "0.0.0.0:1234", "127.0.0.1:1234", "[::]:1234", "[::1]:1234",
            "224.0.0.1:1234", "255.255.255.255:1234", "[ff02::1]:1234", "--help"] {
            assert!(offers(&format!("adb-PAD-token _adb-tls-connect._tcp {address}"), &mirrors()).is_empty(), "{address}");
        }
        for line in ["adb-PAD-token _adb-tls-connect._tcp", "adb-PAD-token _adb-tls-connect._tcp 192.0.2.1:1234 extra"] {
            assert!(offers(line, &mirrors()).is_empty());
        }
    }

    #[test]
    fn deduplicates_and_rejects_conflicting_endpoint_identities() {
        let row = "adb-PAD-token _adb-tls-connect._tcp 192.0.2.1:1234";
        assert_eq!(offers(&format!("{row}\n{row}"), &mirrors()).len(), 1);
        assert_eq!(offers(&format!("{row}\nadb-PAD-other _adb-tls-connect._tcp 192.0.2.1:1234"), &mirrors()).len(), 1);
        assert!(offers(&format!("{row}\nadb-OTHER-token _adb-tls-connect._tcp 192.0.2.1:1234"), &mirrors()).is_empty());
    }

    #[test]
    fn preserves_live_routes_and_existing_or_quarantined_endpoints() {
        let found = offers("adb-PAD-token _adb-tls-connect._tcp 192.0.2.1:1234", &mirrors());
        let live = HashSet::from(["PAD".into()]);
        assert!(next_offer(&found, &[], &live, &[], None).is_none());
        for serial in ["192.0.2.1:1234", "adb-PAD-token._adb-tls-connect._tcp", "adb-PAD-token"] {
            assert!(next_offer(&found, &[serial.into()], &HashSet::new(), &[], None).is_none());
        }
        assert!(next_offer(&found, &[], &HashSet::new(), &found, None).is_none());
        // A USB mirror alone must not prevent its missing network route.
        assert!(next_offer(&found, &["PAD".into()], &HashSet::new(), &[], None).is_some());
    }

    #[test]
    fn rotates_failed_attempts_so_one_mirror_cannot_starve_the_others() {
        let found = offers("adb-PAD-token _adb-tls-connect._tcp 192.0.2.1:1234\n\
            adb-OTHER-token _adb-tls-connect._tcp 192.0.2.2:4321", &mirrors());
        let empty = HashSet::new();
        assert_eq!(next_offer(&found, &[], &empty, &[], None).unwrap().hardware, "OTHER");
        assert_eq!(next_offer(&found, &[], &empty, &[], Some(&found[0])).unwrap().hardware, "PAD");
        assert_eq!(next_offer(&found, &[], &empty, &[], Some(&found[1])).unwrap().hardware, "OTHER");
    }

    #[test]
    fn tries_alternate_numeric_targets_instead_of_repeating_one_stale_port() {
        let found = offers("adb-PAD-token _adb-tls-connect._tcp 192.0.2.1:1234\n\
            adb-PAD-new _adb-tls-connect._tcp 192.0.2.1:4321", &mirrors());
        let empty = HashSet::new();
        assert_eq!(next_offer(&found, &[], &empty, &[], Some(&found[0])).unwrap().endpoint.port(), 4321);
        assert_eq!(next_offer(&found, &[], &empty, &[], Some(&found[1])).unwrap().endpoint.port(), 1234);
    }

    #[test]
    fn a_quarantined_mirror_does_not_block_another_profile() {
        let found = offers("adb-PAD-token _adb-tls-connect._tcp 192.0.2.1:1234\n\
            adb-OTHER-token _adb-tls-connect._tcp 192.0.2.2:4321", &mirrors());
        assert_eq!(next_offer(&found, &[], &HashSet::new(), &found[..1], None).unwrap().hardware, "PAD");
    }
}
