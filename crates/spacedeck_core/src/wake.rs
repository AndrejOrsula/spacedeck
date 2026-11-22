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

#[cfg(feature = "system")]
use crate::capability;
#[cfg(feature = "system")]
use crate::contract::HostResult;
use crate::contract::Summary;
#[cfg(feature = "system")]
use crate::exec;
#[cfg(feature = "system")]
use crate::exec::RunOptions;
use crate::render::Script;
#[cfg(feature = "system")]
use crate::render::WireCommand;
#[cfg(feature = "system")]
use crate::schedule;
#[cfg(feature = "system")]
use crate::transport::Transport;
#[cfg(feature = "system")]
use std::io;
#[cfg(feature = "system")]
use std::net::Ipv4Addr;
#[cfg(feature = "system")]
use std::net::UdpSocket;
#[cfg(feature = "system")]
use tokio::time;

/// The port the magic packet is sent to, by convention.
pub const PORT: u16 = 9;

/// Parses a MAC address written as six hex pairs separated by `:` or `-`,
/// or as three groups of four separated by `.`.
///
/// # Errors
///
/// A string that is not one of those, with what was expected.
pub fn parse_mac(text: &str) -> Result<[u8; 6], String> {
    let separators = [':', '-', '.']
        .into_iter()
        .filter(|separator| text.contains(*separator))
        .count();
    let hex: String = text
        .chars()
        .filter(|c| !matches!(c, ':' | '-' | '.'))
        .collect();
    if separators > 1 || hex.len() != 12 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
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
    let mut hex = String::with_capacity(packet.len() * 2);
    for byte in packet {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// The payload a peer runs to send the packet on its own LAN.
///
/// `python3` because it is the unprivileged UDP sender the probe records; the
/// packet travels as hex in one argv element, which the wire quotes.
#[must_use]
pub fn relay_script(packet: &[u8]) -> Script {
    Script::new([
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
pub fn send_broadcast(packet: &[u8]) -> io::Result<()> {
    let socket = UdpSocket::bind(("0.0.0.0", 0))?;
    socket.set_broadcast(true)?;
    socket.send_to(packet, (Ipv4Addr::BROADCAST, PORT))?;
    Ok(())
}

/// What a wake refused to do, before anything was sent.
#[derive(Debug, thiserror::Error)]
pub enum WakeError {
    /// A local inventory host was selected as a wake target.
    #[error(
        "cannot wake local host(s) as targets: {hosts}; local hosts have no separate LAN target"
    )]
    LocalTarget {
        /// The local hosts that made delivery unsafe or meaningless.
        hosts: String,
    },
    /// A host in the set has no `mac` in the inventory.
    #[error("no mac for {hosts}: `wake` needs `mac = \"..\"` on the host in the inventory")]
    NoMac {
        /// The hosts without one, comma-separated.
        hosts: String,
    },
    /// A host has a `mac` that is not one.
    #[error("{host}: {detail}")]
    BadMac {
        /// The host it was read from.
        host: String,
        /// What `parse_mac` said.
        detail: String,
    },
    /// A relay could not be reached to ask what it can run.
    #[error("{host}: {detail}")]
    Unreachable {
        /// The relay.
        host: String,
        /// What the probe said.
        detail: String,
    },
    /// A relay has no sender for the packet.
    #[error(
        "{host} has no python3, which is the sender a relay needs; wake through another peer or \
         install it there"
    )]
    NoSender {
        /// The relay.
        host: String,
    },
    /// The relayed run itself failed.
    #[error("{0}")]
    Relay(String),
    /// A target or relay is outside its inventory `window`; every
    /// such host is named, and nothing was sent.
    #[error("{0}")]
    WindowClosed(String),
}

/// One host's magic packet.
pub type Packet = (String, Vec<u8>);

/// The packet for every host in `hosts`.
///
/// Every host is checked before any packet is built: half a fleet woken is a
/// surprise rather than a result, so a set containing one host without a `mac`
/// is refused whole and names the ones it could not do.
/// Local inventory hosts are refused before MAC validation, regardless of
/// whether the caller plans to send locally or through a relay. A local relay
/// remains valid because it belongs to the peer set and is not included in
/// `hosts`.
///
/// A target outside its inventory `window` refuses the whole wake.
///
/// # Errors
///
/// A local target, a target outside its window, a host without a `mac`, or a
/// host with an invalid MAC.
pub fn packets_for(hosts: &[crate::Host]) -> Result<Vec<Packet>, WakeError> {
    #[cfg(feature = "system")]
    if let Some(refusal) = schedule::window_refusal_now(hosts) {
        return Err(WakeError::WindowClosed(refusal));
    }
    let local: Vec<&str> = hosts
        .iter()
        .filter(|host| host.local)
        .map(|host| host.name.as_str())
        .collect();
    if !local.is_empty() {
        return Err(WakeError::LocalTarget {
            hosts: local.join(", "),
        });
    }
    let missing: Vec<&str> = hosts
        .iter()
        .filter(|h| h.mac.is_none())
        .map(|h| h.name.as_str())
        .collect();
    if !missing.is_empty() {
        return Err(WakeError::NoMac {
            hosts: missing.join(", "),
        });
    }
    let mut packets = Vec::with_capacity(hosts.len());
    for host in hosts {
        let mac = parse_mac(host.mac.as_deref().unwrap_or_default()).map_err(|detail| {
            WakeError::BadMac {
                host: host.name.clone(),
                detail,
            }
        })?;
        packets.push((host.name.clone(), magic_packet(mac)));
    }
    Ok(packets)
}

/// Sends every packet from this machine, and says what each attempt did.
///
/// Never an error: the packet is harmless where it cannot reach, and a driver
/// off the target's LAN is the ordinary case a relay exists for. What went
/// wrong is carried per host instead, so a report can show both halves.
#[cfg(feature = "system")]
#[must_use]
pub fn send_locally(packets: &[Packet]) -> Vec<(String, Option<String>)> {
    packets
        .iter()
        .map(|(name, packet)| {
            (
                name.clone(),
                send_broadcast(packet).err().map(|e| e.to_string()),
            )
        })
        .collect()
}

/// Counts what [`send_locally`] reported, one host per packet.
///
/// Without a relay the local broadcast is the only route, so its counts are
/// the wake's outcome: a face scores them as it would any fan-out rather than
/// reporting success for packets that never left this machine.
#[must_use]
pub fn local_summary(sent: &[(String, Option<String>)]) -> Summary {
    let failed = sent.iter().filter(|(_, error)| error.is_some()).count();
    Summary {
        total: sent.len(),
        ok: sent.len() - failed,
        failed,
        ..Summary::default()
    }
}

/// Relays that answered a capability probe with a sender for the packet.
///
/// Only [`check_relays`] makes one, so a relay is never asked to send before
/// every relay named has been asked what it can run.
#[cfg(feature = "system")]
#[derive(Debug)]
pub struct CheckedRelays<'a> {
    peers: &'a [crate::Host],
}

/// Asks every relay in `peers` what it can run, before anything is sent.
///
/// A peer without `python3` cannot deliver the packet, and saying so by name
/// is worth more than a run that reports a failure per host. Callers
/// check before their own broadcast as well, so an unusable relay means
/// nothing was sent at all rather than half a wake. Each probe is bounded by
/// `options.timeout` (zero leaves it unbounded, as [`crate::exec::run`]
/// does): a relay that accepts the connection and then hangs in the probe is
/// unreachable for this purpose.
///
/// A relay outside its inventory `window` refuses the wake before
/// any relay is probed.
///
/// # Errors
///
/// A peer outside its window, or the first peer that could not be probed or
/// has no sender.
#[cfg(feature = "system")]
pub async fn check_relays<'a>(
    transport: &dyn Transport,
    peers: &'a [crate::Host],
    options: &RunOptions,
) -> Result<CheckedRelays<'a>, WakeError> {
    if let Some(refusal) = schedule::window_refusal_now(peers) {
        return Err(WakeError::WindowClosed(refusal));
    }
    for peer in peers {
        let probe = capability::probe(transport, peer);
        let probed = if options.timeout.is_zero() {
            probe.await.map_err(|e| e.to_string())
        } else {
            match time::timeout(options.timeout, probe).await {
                Ok(probed) => probed.map_err(|e| e.to_string()),
                Err(_) => Err(format!(
                    "the capability probe did not finish within the {} ms run timeout",
                    options.timeout.as_millis()
                )),
            }
        };
        let capabilities = probed.map_err(|detail| WakeError::Unreachable {
            host: peer.name.clone(),
            detail,
        })?;
        if capabilities.lacks("python3") {
            return Err(WakeError::NoSender {
                host: peer.name.clone(),
            });
        }
    }
    Ok(CheckedRelays { peers })
}

#[cfg(feature = "system")]
impl CheckedRelays<'_> {
    /// Sends every packet through every checked relay.
    ///
    /// # Errors
    ///
    /// A failure of the run itself; per-relay failures are in the results.
    pub async fn send(
        &self,
        transport: &dyn Transport,
        packets: &[Packet],
        options: &RunOptions,
    ) -> Result<Vec<HostResult>, WakeError> {
        let mut relayed = Vec::new();
        for (_, packet) in packets {
            let script = relay_script(packet);
            let results = exec::run(
                transport,
                self.peers,
                &script,
                &WireCommand::default(),
                options,
            )
            .await
            .map_err(|e| WakeError::Relay(e.to_string()))?;
            relayed.extend(results);
        }
        Ok(relayed)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    #[cfg(feature = "system")]
    use crate::exec::RunOptions;
    #[cfg(feature = "system")]
    use crate::manifest::Window;
    #[cfg(feature = "system")]
    use crate::transport::BoxFuture;
    #[cfg(feature = "system")]
    use crate::transport::ExecOutcome;
    #[cfg(feature = "system")]
    use crate::transport::Transport;
    #[cfg(feature = "system")]
    use crate::transport::TransportError;
    #[cfg(feature = "system")]
    use std::future;
    #[cfg(feature = "system")]
    use std::slice;
    #[cfg(feature = "system")]
    use std::sync::Mutex;
    #[cfg(feature = "system")]
    use std::time::Duration;
    #[cfg(feature = "system")]
    use tokio::time;

    fn host(name: &str, local: bool, mac: Option<&str>) -> crate::Host {
        crate::Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            local,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            strict_runner: false,
            path: None,
            state_root: None,
            mac: mac.map(str::to_owned),
            reserve: None,
            window: None,
            identity: None,
        }
    }

    #[test]
    fn a_local_broadcast_that_failed_counts_as_a_failure() {
        use crate::contract::ExitCode;

        let sent = |errors: &[Option<&str>]| -> Vec<(String, Option<String>)> {
            errors
                .iter()
                .enumerate()
                .map(|(i, error)| (format!("h{i}"), error.map(str::to_owned)))
                .collect()
        };
        assert_eq!(
            local_summary(&sent(&[None, None])).exit_code(),
            ExitCode::Success
        );
        let partial = local_summary(&sent(&[None, Some("Network is unreachable")]));
        assert_eq!((partial.total, partial.ok, partial.failed), (2, 1, 1));
        assert_eq!(partial.exit_code(), ExitCode::PartialFailure);
        assert_eq!(
            local_summary(&sent(&[Some("Network is unreachable")])).exit_code(),
            ExitCode::TotalFailure
        );
    }

    /// A relay that accepted the connection and never answers its probe.
    #[cfg(feature = "system")]
    struct HangingRelay;

    #[cfg(feature = "system")]
    impl Transport for HangingRelay {
        fn exec<'a>(
            &'a self,
            _host: &'a crate::Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(future::pending())
        }
    }

    /// The relay check is bounded by the run timeout: a relay hung in its
    /// capability probe is unreachable rather than a wake that never returns,
    /// and nothing is sent because the check fails before any send.
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_relay_hung_in_its_probe_is_unreachable_within_the_run_timeout() {
        let relays = [host("relay", false, None)];
        let options = RunOptions {
            timeout: Duration::from_millis(50),
            ..RunOptions::default()
        };
        let checked = time::timeout(
            Duration::from_secs(10),
            check_relays(&HangingRelay, &relays, &options),
        )
        .await
        .expect("the relay check must end on its own");
        match checked {
            Err(WakeError::Unreachable { host, detail }) => {
                assert_eq!(host, "relay");
                assert!(detail.contains("within the 50 ms run timeout"), "{detail}");
            }
            other => panic!("expected an unreachable relay, got {other:?}"),
        }
    }

    /// A relay that answers every command at once and counts what it ran.
    #[cfg(feature = "system")]
    #[derive(Default)]
    struct CountingRelay {
        runs: Mutex<Vec<String>>,
    }

    #[cfg(feature = "system")]
    impl Transport for CountingRelay {
        fn exec<'a>(
            &'a self,
            host: &'a crate::Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            self.runs.lock().unwrap().push(host.name.clone());
            Box::pin(future::ready(Ok(ExecOutcome {
                exit: Some(0),
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            })))
        }
    }

    /// Every packet goes through every checked relay, packet by packet, and a
    /// run that cannot start at all is a relay error rather than no results.
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn checked_relays_send_each_packet_through_every_relay() {
        let relays = [host("r1", false, None), host("r2", false, None)];
        let packets = packets_for(&[
            host("a", false, Some("02:aa:bb:12:34:56")),
            host("b", false, Some("02:aa:bb:12:34:57")),
        ])
        .unwrap();
        let transport = CountingRelay::default();
        let checked = CheckedRelays { peers: &relays };
        let results = checked
            .send(&transport, &packets, &RunOptions::default())
            .await
            .unwrap();
        let names: Vec<&str> = results.iter().map(|r| r.host.as_str()).collect();
        assert_eq!(names, ["r1", "r2", "r1", "r2"]);
        assert_eq!(transport.runs.lock().unwrap().len(), 4);

        let none = CheckedRelays { peers: &[] };
        let error = none
            .send(&transport, &packets, &RunOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(error, WakeError::Relay(_)), "{error}");
    }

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
    fn mixed_mac_separators_are_refused() {
        assert!(parse_mac("02:aa.bb:12:34:56").is_err());
    }

    #[test]
    fn the_relay_carries_the_packet_as_one_hex_argument() {
        let script = relay_script(&magic_packet([1, 2, 3, 4, 5, 6]));
        assert_eq!(script.argv[0], "python3");
        assert_eq!(script.argv[3].len(), 204);
        assert_eq!(script.argv[4], "9");
    }

    /// A target or a relay outside its host window refuses the whole wake
    /// before a packet is built or a relay probed, naming the closed host;
    /// an open host still wakes.
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_host_outside_its_window_is_neither_woken_nor_a_relay() {
        let mut closed = host("closed", false, Some("02:aa:bb:12:34:56"));
        closed.window = Some(Window::closed_now());
        let open = host("open", false, Some("02:aa:bb:12:34:57"));
        let error = packets_for(&[open.clone(), closed.clone()]).unwrap_err();
        assert!(
            matches!(&error, WakeError::WindowClosed(text) if text.contains("closed: host window closed — UTC")),
            "{error}"
        );
        assert_eq!(packets_for(slice::from_ref(&open)).unwrap().len(), 1);
        // The hanging relay would never answer a probe; the refusal comes first.
        let checked = time::timeout(
            Duration::from_secs(10),
            check_relays(
                &HangingRelay,
                slice::from_ref(&closed),
                &RunOptions::default(),
            ),
        )
        .await
        .expect("a closed relay is refused without a probe");
        assert!(
            matches!(&checked, Err(WakeError::WindowClosed(text)) if text.contains("closed: host window closed")),
            "a closed relay was probed"
        );
    }

    #[test]
    fn packet_construction_rejects_local_targets_before_mac_work() {
        let hosts = [
            host("workstation", true, None),
            host("remote", false, Some("not-a-mac")),
        ];
        // This is the core seam used by both direct and relay faces. The local
        // target cannot get as far as the unrelated malformed MAC.
        let error = packets_for(&hosts).unwrap_err();
        assert!(matches!(error, WakeError::LocalTarget { ref hosts } if hosts == "workstation"));
    }

    #[test]
    fn a_local_relay_is_not_a_packet_target() {
        // Relay faces keep the local relay in their peer list. Packet
        // construction receives only the nonlocal target list.
        let _local_relay = host("workstation", true, None);
        let packets = packets_for(&[host("remote", false, Some("02:aa:bb:12:34:56"))]).unwrap();
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].0, "remote");
    }
}
