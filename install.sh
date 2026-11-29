#!/bin/sh
# Install the latest spacedeck release on Linux or macOS (x86_64 or arm64).
#
#   curl -fsSL https://raw.githubusercontent.com/AndrejOrsula/spacedeck/main/install.sh | sh
#
# The binary goes to ~/.local/bin and the browser dashboard bundle to
# ~/.local/share/spacedeck/cockpit. The archive's SHA-256 checksum is verified
# before anything is installed.
#
# Environment:
#   SPACEDECK_VERSION      release to install, such as 0.2.0 (default: latest)
#   SPACEDECK_INSTALL_DIR  directory for the binary (default: ~/.local/bin)
set -eu

repository=https://github.com/AndrejOrsula/spacedeck

fail() {
	printf 'spacedeck install: %s\n' "$*" >&2
	exit 1
}

main() {
	case "$(uname -s)" in
	Linux) system=unknown-linux-musl ;;
	Darwin) system=apple-darwin ;;
	*) fail "no prebuilt binary for $(uname -s); install with: cargo install --locked spacedeck_cli" ;;
	esac
	case "$(uname -m)" in
	x86_64 | amd64) arch=x86_64 ;;
	aarch64 | arm64) arch=aarch64 ;;
	*) fail "no prebuilt binary for $(uname -m); install with: cargo install --locked spacedeck_cli" ;;
	esac
	# Linux ships sha256sum and macOS ships shasum.
	if command -v sha256sum >/dev/null 2>&1; then
		sha256() { sha256sum "$1"; }
	elif command -v shasum >/dev/null 2>&1; then
		sha256() { shasum -a 256 "$1"; }
	else
		fail "sha256sum or shasum is required"
	fi
	for tool in curl tar mktemp; do
		command -v "$tool" >/dev/null 2>&1 || fail "$tool is required"
	done
	[ -n "${HOME:-}" ] || fail "HOME is not set"

	version=${SPACEDECK_VERSION:-}
	if [ -z "$version" ]; then
		# The latest-release page redirects to its tag, such as .../releases/tag/v0.2.0.
		latest=$(curl -fsSLo /dev/null -w '%{url_effective}' "$repository/releases/latest") ||
			fail "could not reach $repository"
		version=${latest##*/}
	fi
	version=${version#v}
	case "$version" in
	[0-9]*.[0-9]*.[0-9]*) ;;
	*) fail "no published release found" ;;
	esac

	name="spacedeck-$version-$arch-$system"
	url="$repository/releases/download/v$version/$name.tar.gz"
	bin_dir=${SPACEDECK_INSTALL_DIR:-$HOME/.local/bin}
	data_dir="${XDG_DATA_HOME:-$HOME/.local/share}/spacedeck"

	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp"' EXIT
	trap 'exit 1' HUP INT TERM

	printf 'Downloading spacedeck %s for %s\n' "$version" "$arch"
	curl -fsSL -o "$tmp/archive.tar.gz" "$url" || fail "could not download $url"
	curl -fsSL -o "$tmp/archive.sha256" "$url.sha256" || fail "could not download $url.sha256"
	expected=$(cut -d ' ' -f 1 "$tmp/archive.sha256")
	actual=$(sha256 "$tmp/archive.tar.gz" | cut -d ' ' -f 1)
	[ -n "$expected" ] && [ "$expected" = "$actual" ] || fail "checksum mismatch for $name.tar.gz"

	tar -xzf "$tmp/archive.tar.gz" -C "$tmp"
	[ -x "$tmp/$name/spacedeck" ] || fail "the archive has no spacedeck binary"
	mkdir -p "$bin_dir" "$data_dir"
	# Replace the binary by rename, so a running spacedeck keeps its old copy.
	cp "$tmp/$name/spacedeck" "$bin_dir/.spacedeck.new"
	chmod 755 "$bin_dir/.spacedeck.new"
	mv -f "$bin_dir/.spacedeck.new" "$bin_dir/spacedeck"
	if [ -d "$tmp/$name/cockpit" ]; then
		rm -rf "$data_dir/cockpit"
		cp -R "$tmp/$name/cockpit" "$data_dir/cockpit"
	fi

	printf 'Installed %s\n' "$("$bin_dir/spacedeck" --version)"
	printf '  binary:            %s\n' "$bin_dir/spacedeck"
	[ ! -d "$data_dir/cockpit" ] || printf '  browser dashboard: %s\n' "$data_dir/cockpit"
	case ":${PATH:-}:" in
	*":$bin_dir:"*) ;;
	*) printf 'Add %s to your PATH to run spacedeck.\n' "$bin_dir" ;;
	esac
}

# Everything runs from main, so a download cut short never executes a partial script.
main "$@"
