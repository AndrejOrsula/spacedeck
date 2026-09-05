//! Wake-on-LAN: the magic packet, and the two ways to deliver it.
//!
//! Four of the reference fleet's twenty hosts are off at any time, and `ping`
//! can only say so. A host with a `mac` in the inventory can be woken: the
//! packet is six `0xff` bytes and the address sixteen times, sent as UDP to
//! the broadcast address on port 9. Where the driver is on the target's LAN
//! that is the whole story. Where it is not — a tailnet carries no broadcast
//! — the packet goes through a peer that is, as a payload over the ordinary
//! `run` path; the payload needs an unprivileged UDP sender, and `python3` is
//! the one the first-contact probe records, so a peer without it is
//! refused by name rather than failing quietly.
//!
//! Enabling wake-on-LAN on a NIC (`ethtool -s <if> wol g`) and putting a host
//! to sleep both need `sudo` on the target and are therefore the operator's,
//! as documented `run` lines and not verbs.

/// The port the magic packet is sent to, by convention.
pub const PORT: u16 = 9;

/// Parses a MAC address written as six hex pairs separated by `:` or `-`,
/// or as three groups of four separated by `.`.
///
/// # Errors
///
/// A string that is not one of those, with what was expected.
pub fn parse_mac(text: &str) -> Result<[u8; 6], String> {
    let hex: String = text
        .chars()
        .filter(|c| !matches!(c, ':' | '-' | '.'))
        .collect();
    if hex.len() != 12 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(format!(
            "{text:?} is not a MAC address; expected six hex pairs such as 02:aa:bb:12:34:56"
        ));
    }
    let mut mac = [0u8; 6];
    for (i, byte) in mac.iter_mut().enumerate() {
        *byte =
            u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).map_err(|e| format!("{text:?}: {e}"))?;
    }
    Ok(mac)
}

/// The magic packet for `mac`: 102 bytes, six `0xff` and the address sixteen
/// times.
#[must_use]
pub fn magic_packet(mac: [u8; 6]) -> Vec<u8> {
    let mut packet = Vec::with_capacity(102);
    packet.extend_from_slice(&[0xff; 6]);
    for _ in 0..16 {
        packet.extend_from_slice(&mac);
    }
    packet
}

/// The packet as lowercase hex, for a relay that takes it as an argument.
#[must_use]
pub fn packet_hex(packet: &[u8]) -> String {
    use std::fmt::Write as _;
    packet
        .iter()
        .fold(String::with_capacity(packet.len() * 2), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        })
}

/// The payload a peer runs to send the packet on its own LAN.
///
/// `python3` because it is the unprivileged UDP sender the probe records; the
/// packet travels as hex in one argv element, which the wire quotes.
#[must_use]
pub fn relay_script(packet: &[u8]) -> crate::render::Script {
    crate::render::Script::new([
        "python3",
        "-c",
        "import socket, sys\n\
         s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)\n\
         s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)\n\
         s.sendto(bytes.fromhex(sys.argv[1]), ('255.255.255.255', int(sys.argv[2])))",
        &packet_hex(packet),
        &PORT.to_string(),
    ])
}

/// Sends the packet to the broadcast address from this machine.
///
/// # Errors
///
/// The socket could not be opened, set to broadcast, or written.
#[cfg(feature = "system")]
pub fn send_broadcast(packet: &[u8]) -> std::io::Result<()> {
    let socket = std::net::UdpSocket::bind(("0.0.0.0", 0))?;
    socket.set_broadcast(true)?;
    socket.send_to(packet, (std::net::Ipv4Addr::BROADCAST, PORT))?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn the_packet_is_six_ff_then_the_address_sixteen_times() {
        let mac = parse_mac("02:aa:bb:12:34:56").unwrap();
        let packet = magic_packet(mac);
        assert_eq!(packet.len(), 102);
        assert_eq!(&packet[..6], &[0xff; 6]);
        for n in 0..16 {
            assert_eq!(&packet[6 + n * 6..12 + n * 6], &mac);
        }
        assert!(packet_hex(&packet).starts_with("ffffffffffff02aabb123456"));
    }

    #[test]
    fn every_common_spelling_of_a_mac_parses_and_nothing_else_does() {
        let want = [0x02, 0xaa, 0xbb, 0x12, 0x34, 0x56];
        assert_eq!(parse_mac("02:aa:bb:12:34:56").unwrap(), want);
        assert_eq!(parse_mac("02-AA-BB-12-34-56").unwrap(), want);
        assert_eq!(parse_mac("02aa.bb12.3456").unwrap(), want);
        assert!(parse_mac("02:aa:bb:12:34").is_err());
        assert!(parse_mac("zz:ec:ef:12:34:56").is_err());
        assert!(parse_mac("").is_err());
    }

    #[test]
    fn the_relay_carries_the_packet_as_one_hex_argument() {
        let script = relay_script(&magic_packet([1, 2, 3, 4, 5, 6]));
        assert_eq!(script.argv[0], "python3");
        assert_eq!(script.argv[3].len(), 204);
        assert_eq!(script.argv[4], "9");
    }
}
