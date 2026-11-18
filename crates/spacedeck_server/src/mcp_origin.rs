//! The `Origin` policy of the served MCP mount.
//!
//! Pure decisions over header text, so the listener's middleware only has to
//! fetch the headers and turn a refusal into a response.

use axum::http::Uri;
use std::fmt;
use std::fmt::{Display, Formatter};
use std::str::FromStr;

/// A browser origin the operator declared with `serve --mcp-origin`.
///
/// Holds only `http://authority` or `https://authority`, lower-cased, so
/// admitting a request is one comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpOrigin(String);

/// Why a declared origin was not taken.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "`{given}` is not an origin: give a scheme (`http` or `https`), a host and an optional port, with nothing after them, as in `https://deck.example`"
)]
pub struct OriginError {
    /// The text that was given.
    pub given: String,
}

impl FromStr for McpOrigin {
    type Err = OriginError;

    fn from_str(given: &str) -> Result<Self, Self::Err> {
        let refused = || OriginError {
            given: given.to_owned(),
        };
        let uri = given.parse::<Uri>().map_err(|_| refused())?;
        let scheme = uri.scheme_str().filter(|s| matches!(*s, "http" | "https"));
        let (Some(scheme), Some(authority)) = (scheme, uri.authority()) else {
            return Err(refused());
        };
        let origin = format!("{scheme}://{authority}").to_ascii_lowercase();
        // The parser accepts a path, a query and user information; an origin
        // has none, and a browser never sends a trailing slash.
        if authority.as_str().contains('@') || !origin.eq_ignore_ascii_case(given) {
            return Err(refused());
        }
        Ok(Self(origin))
    }
}

impl Display for McpOrigin {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Decides whether a request to the MCP mount may proceed.
///
/// `origins` is every `Origin` header the request carries and `host` the
/// authority it was sent to. None is admitted; one is admitted when its
/// authority is `host` or the operator declared it.
///
/// # Errors
///
/// The reason to hand the caller, naming the origin and the option.
pub fn admit(origins: &[&str], host: Option<&str>, declared: &[McpOrigin]) -> Result<(), String> {
    let origin = match origins {
        [] => return Ok(()),
        [origin] => *origin,
        _ => {
            return Err(
                "the request carries more than one Origin header; a browser sends one, and \
                 only an origin this server is at, or one declared with --mcp-origin, is \
                 admitted to /mcp"
                    .to_owned(),
            );
        }
    };
    let same = origin
        .split_once("://")
        .zip(host)
        .is_some_and(|((_, authority), host)| {
            !authority.is_empty() && authority.eq_ignore_ascii_case(host)
        });
    if same || declared.iter().any(|d| d.0.eq_ignore_ascii_case(origin)) {
        return Ok(());
    }
    Err(format!(
        "the origin `{origin}` is not this server's and was not declared; a page there may \
         not use /mcp. If it is yours, behind a proxy that rewrites Host, start serve with \
         --mcp-origin {origin}"
    ))
}

#[cfg(test)]
mod tests {
    use super::McpOrigin;

    fn declared(text: &str) -> Vec<McpOrigin> {
        vec![text.parse().unwrap()]
    }

    #[test]
    fn a_declared_origin_is_a_scheme_a_host_and_an_optional_port() {
        for good in [
            "https://deck.example",
            "http://127.0.0.1:7878",
            "https://[::1]:7878",
        ] {
            assert_eq!(good.parse::<McpOrigin>().unwrap().to_string(), good);
        }
        assert_eq!(
            "HTTPS://Deck.Example"
                .parse::<McpOrigin>()
                .unwrap()
                .to_string(),
            "https://deck.example"
        );
        for bad in [
            "",
            "deck.example",
            "https://",
            "https://deck.example/",
            "https://deck.example/path",
            "https://deck.example?q",
            "https://user@deck.example",
            "ftp://deck.example",
            "null",
            "*",
        ] {
            let error = bad.parse::<McpOrigin>().unwrap_err();
            assert_eq!(error.given, bad);
            assert!(
                error.to_string().contains("https://deck.example"),
                "{error}"
            );
        }
    }

    #[test]
    fn no_origin_and_the_servers_own_are_admitted() {
        assert_eq!(super::admit(&[], None, &[]), Ok(()));
        assert_eq!(super::admit(&[], Some("deck:1"), &[]), Ok(()));
        assert_eq!(
            super::admit(&["http://deck:1"], Some("deck:1"), &[]),
            Ok(())
        );
        assert_eq!(super::admit(&["https://Deck"], Some("deck"), &[]), Ok(()));
    }

    #[test]
    fn another_origin_is_refused_by_name_unless_declared() {
        let known = declared("https://deck.example");
        assert_eq!(
            super::admit(&["https://DECK.example"], Some("127.0.0.1:1"), &known),
            Ok(())
        );
        for (origin, host) in [
            ("https://evil.example", Some("deck:1")),
            ("http://deck:2", Some("deck:1")),
            ("http://deck.example", Some("127.0.0.1:1")),
            ("https://deck.example:444", Some("127.0.0.1:1")),
            ("null", Some("null")),
            ("deck:1", Some("deck:1")),
            ("http://deck:1", None),
            ("http://", Some("")),
        ] {
            let reason = super::admit(&[origin], host, &known).unwrap_err();
            assert!(
                reason.contains(&format!("--mcp-origin {origin}")),
                "{origin}: {reason}"
            );
        }
    }

    #[test]
    fn two_origin_headers_are_refused_even_when_each_would_pass() {
        let reason =
            super::admit(&["http://deck:1", "http://deck:1"], Some("deck:1"), &[]).unwrap_err();
        assert!(reason.contains("more than one Origin"), "{reason}");
        assert!(reason.contains("--mcp-origin"), "{reason}");
    }
}
