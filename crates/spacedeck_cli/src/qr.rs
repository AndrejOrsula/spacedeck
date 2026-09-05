//! The cockpit's URL as a QR code, for a phone.
//!
//! `serve` prints it under its banner so the phone opens the cockpit and
//! installs the PWA without anyone typing a tailnet address. The bearer token
//! is not in the code: it is entered on the phone, and a QR code is a thing
//! that gets photographed.

/// The QR code for `text`, as lines of half-height Unicode blocks, or `None`
/// when the text is too long to encode — which a URL is not.
#[must_use]
pub fn render(text: &str) -> Option<String> {
    let code = qrcode::QrCode::new(text.as_bytes()).ok()?;
    Some(
        code.render::<qrcode::render::unicode::Dense1x2>()
            .quiet_zone(true)
            .build(),
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn the_code_for_a_fixed_url_is_stable_and_square() {
        // Deterministic: the same URL always draws the same code, which is
        // what lets a phone that scanned it yesterday scan it again.
        let a = render("http://127.0.0.1:7878/").unwrap();
        let b = render("http://127.0.0.1:7878/").unwrap();
        assert_eq!(a, b);
        let lines: Vec<&str> = a.lines().collect();
        // Version 2 with the quiet zone: 33 modules wide, two rows per line.
        assert_eq!(lines.len(), 17, "{a}");
        assert!(lines.iter().all(|l| l.chars().count() == 33), "{a}");
        assert!(a.contains('█') && a.contains(' '), "{a}");
    }
}
