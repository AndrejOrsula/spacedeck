use std::net::SocketAddr;
use std::sync::Arc;

use super::{
    CancelBody, CopyBody, FetchBody, MAX_CLIENT_FRAME_BYTES, MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS,
    MAX_UNAUTHENTICATED_SOCKETS, PeerKey, PeerSlots, ResumeBody, RunBody, SendResult, ServeError,
    ServeLimits, ServeOptions, SubmitBody, SyncBody, WakeBody, WatchControlBody,
};
use crate::state::Spacedeck;
use crate::watch;
use crate::watch::WatchError;
use axum::extract::ws::Message;
use axum::http::{HeaderMap, Method, StatusCode, header};
use futures::Sink;
#[cfg(unix)]
use rustix::process as rustix_process;
#[cfg(unix)]
use rustix::process::Resource;
use serde::de::DeserializeOwned;
use spacedeck::contract::ErrorCode;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::SshTransport;
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr};
use std::pin::Pin;
use std::sync::atomic;
use std::sync::atomic::AtomicUsize;
use std::task::Poll;
use std::{process, task, thread};

#[tokio::test]
async fn unavailable_watch_registry_keeps_the_http_internal_error_envelope() {
    use axum::response::IntoResponse as _;
    use http_body_util::BodyExt as _;

    let response = watch::registry_error(WatchError::Unavailable).into_response();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let envelope: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(envelope["ok"], false, "{envelope}");
    assert_eq!(envelope["code"], "internal", "{envelope}");
    assert_eq!(
        envelope["error"], "watch state is unavailable",
        "{envelope}"
    );
}

#[test]
fn a_token_comparison_does_not_leak_its_prefix() {
    // An early return on the first mismatched byte turns the token into
    // something guessable one byte at a time.
    assert!(super::secrets_match("hunter2", "hunter2"));
    assert!(!super::secrets_match("hunter3", "hunter2"));
    assert!(!super::secrets_match("hunter", "hunter2"));
    assert!(!super::secrets_match("hunter22", "hunter2"));
    assert!(!super::secrets_match("hunter2\0", "hunter2"));
    assert!(!super::secrets_match("", "hunter2"));
    assert!(!super::secrets_match("hunter2", ""));
    // Not a match, and this is the whole of `router` takes a token by
    // value and cannot refuse an empty one on a caller's behalf, so an
    // empty expectation used to let an empty header through with a full
    // grant.
    assert!(!super::secrets_match("", ""));
}

fn assert_unknown_field_is_rejected<T>(mut value: serde_json::Value)
where
    T: DeserializeOwned,
{
    let serde_json::Value::Object(object) = &mut value else {
        panic!("test request must be an object");
    };
    object.insert(
        "unexpected_safety_field".to_owned(),
        serde_json::Value::Bool(true),
    );
    assert!(
        serde_json::from_value::<T>(value).is_err(),
        "unknown field was accepted"
    );
}

#[test]
fn mutating_request_bodies_reject_unknown_fields() {
    assert_unknown_field_is_rejected::<RunBody>(serde_json::json!({
        "hosts": "@all",
        "command": ["true"]
    }));
    assert_unknown_field_is_rejected::<CancelBody>(serde_json::json!({}));
    assert_unknown_field_is_rejected::<SubmitBody>(serde_json::json!({
        "manifest": "manifest",
        "idempotency_token": "token"
    }));
    assert_unknown_field_is_rejected::<ResumeBody>(serde_json::json!({
        "manifest_id": "manifest"
    }));
    let run_id = "a".repeat(64);
    let selected = serde_json::from_value::<ResumeBody>(serde_json::json!({
        "manifest_id": "manifest",
        "run_id": run_id
    }))
    .expect("resume accepts an optional run selector");
    assert_eq!(selected.run_id.as_deref(), Some(run_id.as_str()));
    let submit_run_id = "b".repeat(64);
    let submit = serde_json::from_value::<SubmitBody>(serde_json::json!({
        "manifest": "[manifest]\\nname = 'sweep'\\n",
        "idempotency_token": "retry-token",
        "run_id": submit_run_id,
        "plan_token": "approval"
    }))
    .expect("submit confirmation accepts its planned run identity");
    assert_eq!(submit.run_id.as_deref(), Some(submit_run_id.as_str()));
    assert_unknown_field_is_rejected::<SyncBody>(serde_json::json!({
        "profile": "profile"
    }));
    assert_unknown_field_is_rejected::<WatchControlBody>(serde_json::json!({
        "control_id": "control"
    }));
    assert_unknown_field_is_rejected::<CopyBody>(serde_json::json!({
        "hosts": "@all",
        "sources": ["source"],
        "destination": "destination"
    }));
    let legacy = serde_json::from_value::<CopyBody>(serde_json::json!({
        "hosts": "@all",
        "sources": ["source"],
        "destination": "destination"
    }))
    .unwrap();
    assert!(!legacy.mkpath, "omitted mkpath keeps the old wire default");
    let enabled = serde_json::from_value::<CopyBody>(serde_json::json!({
        "hosts": "@all",
        "sources": ["source"],
        "destination": "destination",
        "mkpath": true
    }))
    .unwrap();
    assert!(enabled.mkpath);
    assert_unknown_field_is_rejected::<FetchBody>(serde_json::json!({
        "hosts": "@all",
        "remote": "remote",
        "into": "{host}"
    }));
    assert_unknown_field_is_rejected::<WakeBody>(serde_json::json!({
        "hosts": "@all"
    }));
}

#[test]
fn free_query_keeps_the_minimum_memory_filter() {
    let query: super::FreeQueryInput = serde_json::from_value(serde_json::json!({
        "min_free_mem_mb": 4096
    }))
    .expect("minimum free memory is a declared query field");

    assert_eq!(query.min_free_mem_mb, Some(4096));
}

#[test]
fn method_refusal_names_the_allowed_methods() {
    let mut headers = HeaderMap::new();
    headers.insert(header::ALLOW, "GET, HEAD".parse().unwrap());

    let (code, text) = super::refusal_code_and_text(
        StatusCode::METHOD_NOT_ALLOWED,
        &Method::POST,
        "/api/v1/free",
        &headers,
        "framework refusal".to_owned(),
    );

    assert_eq!(code, ErrorCode::InvalidArguments);
    assert_eq!(
        text,
        "POST is not allowed on /api/v1/free; this path accepts GET, HEAD"
    );
}

#[test]
fn loopback_and_private_addresses_bind_without_argument() {
    for text in [
        "127.0.0.1:8080",
        "192.168.1.5:8080",
        "10.254.0.2:8080",
        "172.16.0.1:8080",
        // The tailnet range, which is where this is meant to live.
        "100.64.0.42:8080",
        "[::1]:8080",
    ] {
        let addr: SocketAddr = text.parse().unwrap();
        assert!(super::is_private(&addr), "{text}");
    }
}

#[test]
fn a_public_address_needs_saying_out_loud() {
    // This listener reaches every host in the inventory. Binding it to the
    // world by typing one flag wrong is not a mistake worth allowing.
    for text in [
        "0.0.0.0:8080",
        "8.8.8.8:8080",
        // 100.64.0.0/**10**, not 100.0.0.0/8. Testing the first octet
        // alone — which the first draft did — waved these through as if
        // they were tailnet addresses. They are ordinary internet.
        "100.0.0.1:8080",
        "100.63.255.255:8080",
        "100.128.0.1:8080",
        "100.255.255.255:8080",
    ] {
        let addr: SocketAddr = text.parse().unwrap();
        assert!(!super::is_private(&addr), "{text}");
    }
}

#[test]
fn the_carrier_grade_nat_range_is_its_real_boundaries() {
    for text in ["100.64.0.0:1", "100.100.100.100:1", "100.127.255.255:1"] {
        let addr: SocketAddr = text.parse().unwrap();
        assert!(super::is_private(&addr), "{text}");
    }
}

#[tokio::test]
async fn a_public_bind_is_refused_and_an_empty_token_is_refused_first() {
    let deck = Spacedeck::new(
        spacedeck::Config::default(),
        spacedeck::Inventory::default(),
        SshTransport::from_user_config("nobody".to_owned()),
        PlanStore::at(
            spacedeck_test_support::scratch_root()
                .join(format!("spacedeck-serve-test-{}", process::id())),
        ),
        None,
        None,
    );
    let public: SocketAddr = "0.0.0.0:0".parse().unwrap();

    let error = super::serve_http(
        deck.clone(),
        ServeOptions {
            addr: public,
            token: String::new(),
            readonly_token: None,
            allow_public_bind: true,
            cockpit_dir: None,
            mcp_origins: Vec::new(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error, ServeError::NoToken);

    let error = super::serve_http(
        deck,
        ServeOptions {
            addr: public,
            token: "t".to_owned(),
            readonly_token: None,
            allow_public_bind: false,
            cockpit_dir: None,
            mcp_origins: Vec::new(),
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ServeError::PublicBind { .. }), "{error}");
}

#[test]
fn a_token_the_first_frame_cannot_carry_is_refused_before_binding() {
    let options = |token: String, readonly_token: Option<String>| ServeOptions {
        addr: "127.0.0.1:0".parse().unwrap(),
        token,
        readonly_token,
        allow_public_bind: false,
        cockpit_dir: None,
        mcp_origins: Vec::new(),
    };
    let longest = "t".repeat(MAX_CLIENT_FRAME_BYTES);
    let longest_readonly = "r".repeat(MAX_CLIENT_FRAME_BYTES);
    super::check_servable(&options(longest.clone(), Some(longest_readonly))).unwrap();

    let error = super::check_servable(&options(format!("{longest}t"), None)).unwrap_err();
    assert_eq!(
        error,
        ServeError::TokenTooLong {
            which: "bearer token",
            length: MAX_CLIENT_FRAME_BYTES + 1,
            max: MAX_CLIENT_FRAME_BYTES,
        }
    );
    let error =
        super::check_servable(&options("t".to_owned(), Some(format!("{longest}r")))).unwrap_err();
    assert!(
        matches!(
            error,
            ServeError::TokenTooLong {
                which: "read-only token",
                ..
            }
        ),
        "{error}"
    );
}

/// A read-only token equal to the full one would be answered with the full
/// grant, so a library embedder is refused before binding exactly as the CLI
/// is.
#[test]
fn a_read_only_token_equal_to_the_full_one_is_refused_before_binding() {
    let options = |readonly_token: Option<&str>| ServeOptions {
        addr: "127.0.0.1:0".parse().unwrap(),
        token: "full".to_owned(),
        readonly_token: readonly_token.map(str::to_owned),
        allow_public_bind: false,
        cockpit_dir: None,
        mcp_origins: Vec::new(),
    };
    assert_eq!(
        super::check_servable(&options(Some("full"))),
        Err(ServeError::ReadOnlyTokenIsFull)
    );
    super::check_servable(&options(Some("reads"))).unwrap();
    super::check_servable(&options(None)).unwrap();
}

#[test]
fn a_peer_quota_is_per_address_and_given_back() {
    let slots = PeerSlots::default();
    let one: IpAddr = "100.64.0.1".parse().unwrap();
    let two: IpAddr = "100.64.0.2".parse().unwrap();

    let held: Vec<_> = (0..4)
        .map(|_| slots.try_acquire(one, 4, None).unwrap())
        .collect();
    assert!(slots.try_acquire(one, 4, None).is_none(), "past the quota");
    // Another address is untouched by the first one's use of its share.
    let other = slots.try_acquire(two, 4, None).expect("a different peer");
    assert_eq!(slots.held(one), Some(4));
    assert_eq!(slots.held(two), Some(1));

    drop(held);
    drop(other);
    assert_eq!(slots.held(one), Some(0));
    assert!(
        slots.0.lock().unwrap().is_empty(),
        "no entry outlives its peer"
    );
    // A zero quota refuses without leaving an entry behind.
    assert!(slots.try_acquire(one, 0, None).is_none());
    assert!(slots.0.lock().unwrap().is_empty());
}

#[test]
fn a_poisoned_peer_quota_refuses_admission_and_skips_cleanup() {
    let slots = PeerSlots::default();
    let peer: IpAddr = "100.64.0.9".parse().unwrap();
    let permit = slots
        .try_acquire(peer, 2, None)
        .expect("healthy peer quota admits a place");

    let poison_slots = slots.clone();
    let panic = thread::spawn(move || {
        let _guard = poison_slots.0.lock().unwrap();
        panic!("poison the peer quota map");
    })
    .join();
    assert!(panic.is_err(), "the joined thread poisoned the quota map");

    assert!(
        slots.try_acquire(peer, 2, None).is_none(),
        "poisoned quota state must refuse admission"
    );
    assert_eq!(slots.held(peer), None, "poisoned state stays unavailable");

    // Dropping a live permit after another thread poisons the map must not
    // panic or claim that its place was released.
    drop(permit);
    assert!(slots.try_acquire(peer, 2, None).is_none());
}

#[test]
fn every_loopback_peer_shares_one_key() {
    // Behind `tailscale serve` every client arrives from loopback, so a
    // per-address share there was one share for the whole tailnet.
    for text in [
        "127.0.0.1",
        "127.0.0.2",
        "127.255.255.254",
        "::1",
        "::ffff:127.0.0.1",
    ] {
        let peer: IpAddr = text.parse().unwrap();
        assert_eq!(super::peer_key(peer), PeerKey::Loopback, "{text}");
    }
    for text in ["100.64.0.1", "192.168.1.5", "8.8.8.8"] {
        let peer: IpAddr = text.parse().unwrap();
        assert_eq!(super::peer_key(peer), PeerKey::Address(peer), "{text}");
    }
    // A v4 peer through a dual-stack socket is still that v4 peer.
    let mapped: IpAddr = "::ffff:100.64.0.1".parse().unwrap();
    assert_eq!(
        super::peer_key(mapped),
        PeerKey::Address("100.64.0.1".parse().unwrap())
    );
}

#[test]
fn a_global_unicast_ipv6_peer_is_counted_by_its_slash_64() {
    let one: IpAddr = "2001:db8:a1e0:ab12:4843:cd96:6258:b240".parse().unwrap();
    let same_64: IpAddr = "2001:db8:a1e0:ab12::1".parse().unwrap();
    let other_64: IpAddr = "2001:db8:a1e0:ab13::1".parse().unwrap();
    assert_eq!(
        super::peer_key(one),
        PeerKey::Address("2001:db8:a1e0:ab12::".parse().unwrap())
    );
    assert_eq!(super::peer_key(one), super::peer_key(same_64));
    assert_ne!(super::peer_key(one), super::peer_key(other_64));

    // A host rotating through its own /64 shares one quota.
    let slots = PeerSlots::default();
    let first = slots.try_acquire(one, 2, None).unwrap();
    let second = slots.try_acquire(same_64, 2, None).unwrap();
    assert!(
        slots.try_acquire(one, 2, None).is_none(),
        "the /64's quota is spent"
    );
    let other = slots
        .try_acquire(other_64, 2, None)
        .expect("a different /64");
    drop((first, second, other));
    assert!(slots.0.lock().unwrap().is_empty());
}

#[test]
fn a_unique_local_or_link_local_ipv6_peer_is_counted_by_its_full_address() {
    // Every tailnet node's address sits in Tailscale's one ULA /64, and
    // every LAN host shares its link's /64, so keying these by /64 gave the
    // whole tailnet one peer's share.
    for (one, other) in [
        ("fd00:aa55::1", "fd00:aa55::2"),
        ("fc00::1", "fc00::2"),
        ("fe80::1", "fe80::2"),
        ("febf:ffff::1", "febf:ffff::2"),
    ] {
        let one: IpAddr = one.parse().unwrap();
        let other: IpAddr = other.parse().unwrap();
        assert_eq!(super::peer_key(one), PeerKey::Address(one), "{one}");
        assert_ne!(
            super::peer_key(one),
            super::peer_key(other),
            "{one} and {other}"
        );
    }
    // Global unicast is still counted by its /64.
    let global: IpAddr = "2001:db8:1:2:3:4:5:6".parse().unwrap();
    assert_eq!(
        super::peer_key(global),
        PeerKey::Address("2001:db8:1:2::".parse().unwrap())
    );
    // Just outside fe80::/10 and fc00::/7 is not local.
    let outside: IpAddr = "fec0::1:2:3:4".parse().unwrap();
    assert_eq!(
        super::peer_key(outside),
        PeerKey::Address("fec0::".parse().unwrap())
    );

    let slots = PeerSlots::default();
    let one: IpAddr = "fd00:aa55::1".parse().unwrap();
    let two: IpAddr = "fd00:aa55::2".parse().unwrap();
    let held = slots.try_acquire(one, 1, None).unwrap();
    assert!(slots.try_acquire(one, 1, None).is_none());
    let other = slots
        .try_acquire(two, 1, None)
        .expect("another tailnet node has its own share");
    drop((held, other));
}

#[test]
fn a_loopback_peer_is_never_refused_a_per_peer_place_and_counts_nothing() {
    let slots = PeerSlots::default();
    let loopback: IpAddr = "127.0.0.1".parse().unwrap();
    let held: Vec<_> = (0..8)
        .map(|_| {
            slots
                .try_acquire(loopback, 2, None)
                .expect("loopback has no quota")
        })
        .collect();
    // Even a zero quota admits it: without a loopback limit, only the
    // global connection cap bounds loopback.
    let zero = slots
        .try_acquire(loopback, 0, None)
        .expect("loopback has no quota");
    assert!(slots.0.lock().unwrap().is_empty(), "loopback was counted");
    drop(held);
    drop(zero);
    assert!(slots.0.lock().unwrap().is_empty());
}

#[test]
fn loopback_peers_share_one_counted_bucket_when_given_a_limit() {
    let slots = PeerSlots::default();
    let v4: IpAddr = "127.0.0.1".parse().unwrap();
    let other_v4: IpAddr = "127.0.0.2".parse().unwrap();
    let v6: IpAddr = "::1".parse().unwrap();
    // Three addresses, one bucket: a local account cannot multiply its
    // share by switching loopback address.
    let held = vec![
        slots.try_acquire(v4, 1, Some(3)).unwrap(),
        slots.try_acquire(other_v4, 1, Some(3)).unwrap(),
        slots.try_acquire(v6, 1, Some(3)).unwrap(),
    ];
    assert_eq!(slots.held(v4), Some(3));
    assert!(slots.try_acquire(v6, 99, Some(3)).is_none(), "bucket full");
    // The per-address quota is not what loopback is held to.
    assert!(slots.try_acquire(v4, 99, Some(3)).is_none());
    // Uncounted admission, the connection cap's, is untouched by it.
    let uncounted = slots.try_acquire(v4, 1, None).expect("no loopback limit");
    assert_eq!(slots.held(v4), Some(3));
    drop(uncounted);
    drop(held);
    assert!(slots.0.lock().unwrap().is_empty());
}

#[test]
fn a_full_loopback_bucket_leaves_pending_places_for_other_peers() {
    let peers = PeerSlots::default();
    let global = Arc::new(AtomicUsize::new(0));
    let loopback: IpAddr = "127.0.0.1".parse().unwrap();

    let held: Vec<_> = (0..MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS)
        .map(|_| {
            super::admit_pending_socket(&peers, &global, Some((loopback, 4)))
                .expect("within the loopback bucket")
        })
        .collect();
    let refusal = super::admit_pending_socket(&peers, &global, Some((loopback, 4)))
        .err()
        .expect("past the loopback bucket");
    assert!(refusal.contains("loopback"), "{refusal}");
    // The refused socket took no global place.
    assert_eq!(
        global.load(atomic::Ordering::Acquire),
        MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS
    );

    // Directly bound peers still get every remaining place, each within
    // its own share.
    let remaining = MAX_UNAUTHENTICATED_SOCKETS - MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS;
    assert!(remaining > 0);
    let tailnet: Vec<_> = (0..remaining)
        .map(|index| {
            let peer = IpAddr::V4(Ipv4Addr::new(100, 64, 0, u8::try_from(index + 1).unwrap()));
            super::admit_pending_socket(&peers, &global, Some((peer, 1)))
                .expect("a tailnet peer is admitted beside a full loopback bucket")
        })
        .collect();
    // The global ceiling still holds over all of them.
    let peer: IpAddr = "100.64.1.1".parse().unwrap();
    let refusal = super::admit_pending_socket(&peers, &global, Some((peer, 1)))
        .err()
        .expect("past the global ceiling");
    assert!(refusal.contains("the limit is 16"), "{refusal}");

    drop(held);
    drop(tailnet);
    assert_eq!(global.load(atomic::Ordering::Acquire), 0);
    assert!(peers.0.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn the_descriptor_targets_fall_back_under_macos_open_max() {
    // An unlimited hard limit: 65536 first, then macOS's OPEN_MAX, which
    // is what a Mac accepts after refusing the first.
    assert_eq!(super::descriptor_targets(256, None), vec![65_536, 10_240]);
    // A hard limit between the two: itself, then the fallback.
    assert_eq!(
        super::descriptor_targets(256, Some(20_000)),
        vec![20_000, 10_240]
    );
    // A hard limit below the fallback is asked for once.
    assert_eq!(super::descriptor_targets(256, Some(4_096)), vec![4_096]);
    // A soft limit already at or above the fallback only tries to go
    // higher.
    assert_eq!(super::descriptor_targets(10_240, None), vec![65_536]);
    assert_eq!(super::descriptor_targets(65_536, None), Vec::<u64>::new());
    // Never lower.
    assert_eq!(
        super::descriptor_targets(100_000, Some(1_000_000)),
        Vec::<u64>::new()
    );
}

#[test]
fn the_connection_cap_leaves_a_quarter_of_the_descriptors() {
    let limits = ServeLimits::default();
    assert_eq!(limits.max_connections, 1024);
    // Unknown or unlimited changes nothing.
    assert_eq!(limits.fitted_to_descriptors(None).max_connections, 1024);
    // systemd's usual soft limit: a full listener used to leave no
    // descriptor for the SSH dial the request was made for.
    assert_eq!(
        limits.fitted_to_descriptors(Some(1024)).max_connections,
        768
    );
    // A raised limit leaves the configured cap as it was.
    assert_eq!(
        limits.fitted_to_descriptors(Some(65_536)).max_connections,
        1024
    );
    assert_eq!(limits.fitted_to_descriptors(Some(4)).max_connections, 3);
    // Never zero: a listener that accepts nothing is not a listener.
    assert_eq!(limits.fitted_to_descriptors(Some(0)).max_connections, 1);
    // Only the cap moves.
    let fitted = limits.fitted_to_descriptors(Some(1024));
    assert_eq!(
        ServeLimits {
            max_connections: limits.max_connections,
            ..fitted
        },
        limits
    );
}

#[cfg(unix)]
#[test]
fn raising_the_descriptor_limit_never_lowers_it() {
    let before = rustix_process::getrlimit(Resource::Nofile).current;
    let after = super::raise_descriptor_limit();
    match (before, after) {
        (Some(before), Some(after)) => assert!(after >= before, "{before} -> {after}"),
        (None, None) => {}
        other => panic!("the limit changed kind: {other:?}"),
    }
}

struct NeverReadySink;

impl Sink<Message> for NeverReadySink {
    type Error = Infallible;

    fn poll_ready(
        self: Pin<&mut Self>,
        _cx: &mut task::Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Pending
    }

    fn start_send(self: Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
        Ok(())
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _cx: &mut task::Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Pending
    }

    fn poll_close(
        self: Pin<&mut Self>,
        _cx: &mut task::Context<'_>,
    ) -> Poll<Result<(), Self::Error>> {
        Poll::Pending
    }
}

#[tokio::test]
async fn a_slow_event_reader_hits_the_send_deadline() {
    let mut sink = NeverReadySink;
    assert!(matches!(
        super::send_event(&mut sink, "{}".to_owned()).await,
        SendResult::TimedOut
    ));
}
