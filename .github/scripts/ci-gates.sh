#!/usr/bin/env bash
# Shared native and browser checks for CI and releases.

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
readonly SCRIPT_DIR
ROOT="$(cd -- "$SCRIPT_DIR/../.." && pwd)"
readonly ROOT
readonly CARGO_DENY_VERSION="0.21.0"
readonly CARGO_AUDIT_VERSION="0.23.0"
readonly CARGO_MACHETE_VERSION="0.9.2"
# Digests come from Mozilla SHA256SUMS and the geckodriver release assets.
readonly FIREFOX_VERSION="161.0"
readonly GECKODRIVER_VERSION="0.37.1"
case "$(uname -m)" in
    x86_64)
        readonly FIREFOX_PLATFORM="linux-x86_64"
        readonly FIREFOX_SHA256="3e9b1e5132d7b53b1ad968c7300281e90e6a0ef57d0656b1516202d686d25733"
        readonly GECKODRIVER_PLATFORM="linux64"
        readonly GECKODRIVER_SHA256="e815130ea95983e162ae91843b48d3a3ce991735635fce83a647afde21e09f7e"
        ;;
    aarch64)
        readonly FIREFOX_PLATFORM="linux-aarch64"
        readonly FIREFOX_SHA256="b3c2992292efc4a2f7ab6abe2de0ba6e15a482d41813e469c255a2528cacf10a"
        readonly GECKODRIVER_PLATFORM="linux-aarch64"
        readonly GECKODRIVER_SHA256="8fd90b951422fbad5b56539fb344dff66eb3f986d615d8d6fde9f1f62dad610c"
        ;;
    *)
        readonly FIREFOX_PLATFORM=""
        readonly FIREFOX_SHA256=""
        readonly GECKODRIVER_PLATFORM=""
        readonly GECKODRIVER_SHA256=""
        ;;
esac

tool_root() {
    printf '%s\n' "${SPACEDECK_CI_TOOLS:-${RUNNER_TEMP:-$ROOT/target}/spacedeck-tools}"
}

use_local_tools() {
    (( LOCAL_TOOLS_CONFIGURED == 0 )) || return 0
    local root
    root="$(tool_root)"
    mkdir -p "$root/bin"
    export PATH="$root/bin:$PATH"
    if [[ -n "${GITHUB_PATH:-}" ]]; then
        printf '%s\n' "$root/bin" >> "$GITHUB_PATH"
    fi
    LOCAL_TOOLS_CONFIGURED=1
}

cd "$ROOT"

lockfile_wasm_bindgen_version() {
    awk '
        /^name = "wasm-bindgen"$/ { in_package = 1; next }
        in_package && /^version = "/ {
            sub(/^version = "/, "")
            sub(/"$/, "")
            print
            exit
        }
        in_package && /^name = "/ { exit 1 }
    ' Cargo.lock
}

tool_reports_version() {
    local program="$1"
    local expected="$2"
    local actual

    command -v "$program" >/dev/null 2>&1 || return 1
    actual="$($program --version 2>/dev/null | awk 'NR == 1 { print; exit }')"
    [[ "$actual" == "$program $expected" ]]
}

ensure_wasm_bindgen() {
    local expected
    use_local_tools
    expected="$(lockfile_wasm_bindgen_version)"
    if [[ ! "$expected" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        printf 'Cargo.lock has no usable wasm-bindgen version\n' >&2
        return 1
    fi

    if ! tool_reports_version wasm-bindgen "$expected" || \
        ! tool_reports_version wasm-bindgen-test-runner "$expected"; then
        cargo install wasm-bindgen-cli --root "$(tool_root)" --version "$expected" --locked --force
    fi

    if ! tool_reports_version wasm-bindgen "$expected" || \
        ! tool_reports_version wasm-bindgen-test-runner "$expected"; then
        printf 'wasm-bindgen CLI and runner do not match Cargo.lock (%s)\n' "$expected" >&2
        return 1
    fi
    printf 'wasm-bindgen CLI and runner: %s\n' "$expected"
}

ensure_cargo_deny() {
    use_local_tools
    if ! tool_reports_version cargo-deny "$CARGO_DENY_VERSION"; then
        cargo install cargo-deny --root "$(tool_root)" \
            --version "$CARGO_DENY_VERSION" --locked --force
    fi

    if ! tool_reports_version cargo-deny "$CARGO_DENY_VERSION"; then
        printf 'cargo-deny is not the pinned version (%s)\n' "$CARGO_DENY_VERSION" >&2
        return 1
    fi
    printf 'cargo-deny: %s\n' "$CARGO_DENY_VERSION"
}

ensure_cargo_audit() {
    use_local_tools
    if ! tool_reports_version cargo-audit "$CARGO_AUDIT_VERSION"; then
        cargo install cargo-audit --root "$(tool_root)" \
            --version "$CARGO_AUDIT_VERSION" --locked --force
    fi

    if ! tool_reports_version cargo-audit "$CARGO_AUDIT_VERSION"; then
        printf 'cargo-audit is not the pinned version (%s)\n' "$CARGO_AUDIT_VERSION" >&2
        return 1
    fi
    printf 'cargo-audit: %s\n' "$CARGO_AUDIT_VERSION"
}

tool_reports_bare_version() {
    local program="$1"
    local expected="$2"
    local actual

    command -v "$program" >/dev/null 2>&1 || return 1
    actual="$($program --version 2>/dev/null | awk 'NR == 1 { print; exit }')"
    [[ "$actual" == "$expected" ]]
}

ensure_cargo_machete() {
    use_local_tools
    if ! tool_reports_bare_version cargo-machete "$CARGO_MACHETE_VERSION"; then
        cargo install cargo-machete --root "$(tool_root)" \
            --version "$CARGO_MACHETE_VERSION" --locked --force
    fi

    if ! tool_reports_bare_version cargo-machete "$CARGO_MACHETE_VERSION"; then
        printf 'cargo-machete is not the pinned version (%s)\n' "$CARGO_MACHETE_VERSION" >&2
        return 1
    fi
    printf 'cargo-machete: %s\n' "$CARGO_MACHETE_VERSION"
}

CI_ROOT=
CI_TMPDIR=
CI_MANAGED_ROOT=0
CI_ROOT_CREATED=0
CI_TMPDIR_CREATED=0
LOCAL_TOOLS_CONFIGURED=0

cleanup_ci_roots() {
    local status=$?
    local cleanup_status=0
    local path marker removal_status owned
    if (( CI_MANAGED_ROOT )); then
        for path in "$CI_TMPDIR" "$CI_ROOT"; do
            [[ -n "$path" ]] || continue
            marker="$path/.spacedeck-ci-owned"
            owned=0
            if [[ -f "$marker" ]]; then
                [[ "$(<"$marker")" == "$$" ]] && owned=1
            elif [[ "$path" == "$CI_ROOT" && "$CI_ROOT_CREATED" == 1 &&
                    ! -L "$path" && "${path##*/}" == spacedeck-ci.* ]]; then
                owned=1
            elif [[ "$path" == "$CI_TMPDIR" && "$CI_TMPDIR_CREATED" == 1 &&
                    ! -L "$path" && "${path##*/}" == sdci.* ]]; then
                owned=1
            fi
            if (( owned == 0 )); then
                printf 'refusing to remove unowned CI path: %s\n' "$path" >&2
                (( cleanup_status == 0 )) && cleanup_status=1
                continue
            fi
            if rm -rf -- "$path" && [[ ! -e "$path" ]]; then
                :
            else
                removal_status=$?
                (( cleanup_status == 0 )) && cleanup_status=${removal_status:-1}
            fi
        done
    fi
    if (( status == 0 && cleanup_status != 0 )); then
        return "$cleanup_status"
    fi
    return "$status"
}

# Names every Cargo configuration file above the checkout. Keys there that
# the environment cannot outrank (profiles, aliases, `net`) still apply, and
# the gate log is where a reader of its evidence can see that.
report_parent_cargo_config() {
    local dir file
    dir="$(dirname -- "$ROOT")"
    while :; do
        for file in "$dir/.cargo/config.toml" "$dir/.cargo/config"; do
            if [[ -f "$file" ]]; then
                printf 'parent Cargo configuration in effect: %s\n' "$file"
            fi
        done
        if [[ "$dir" == / ]]; then
            break
        fi
        dir="$(dirname -- "$dir")"
    done
}

setup_ci_environment() {
    if [[ -n "${SPACEDECK_CI_ROOT:-}" ]]; then
        [[ -d "$SPACEDECK_CI_ROOT" && -d "${TMPDIR:-}" ]] || {
            printf 'workflow CI path bootstrap is incomplete\n' >&2
            return 1
        }
        CI_ROOT="$SPACEDECK_CI_ROOT"
        CI_TMPDIR="${SPACEDECK_CI_TMPDIR:-$TMPDIR}"
    else
        local runner_root="${RUNNER_TEMP:-$ROOT/target}"
        local cargo_bin name
        mkdir -p "$runner_root"
        # Resolve the selected installed toolchain before redirecting rustup's
        # mutable homes. rustup honors rust-toolchain.toml and env overrides.
        if command -v rustup >/dev/null 2>&1; then
            cargo_bin="$(rustup which cargo)" || {
                printf 'cannot resolve the declared Rust toolchain\n' >&2
                return 1
            }
            export PATH="$(dirname -- "$cargo_bin"):$PATH"
        fi
        CI_ROOT="$(mktemp -d "$runner_root/spacedeck-ci.XXXXXX")"
        CI_ROOT_CREATED=1
        CI_MANAGED_ROOT=1
        trap cleanup_ci_roots EXIT
        chmod 700 "$CI_ROOT"
        printf '%s\n' "$$" > "$CI_ROOT/.spacedeck-ci-owned"
        CI_TMPDIR="$(mktemp -d /tmp/sdci.XXXXXX)"
        CI_TMPDIR_CREATED=1
        chmod 700 "$CI_TMPDIR"
        printf '%s\n' "$$" > "$CI_TMPDIR/.spacedeck-ci-owned"
        export SPACEDECK_CI_ROOT="$CI_ROOT" SPACEDECK_CI_TMPDIR="$CI_TMPDIR"
        for name in home xdg-config xdg-cache xdg-state xdg-data xdg-runtime \
            xdg-config-dirs xdg-data-dirs cargo rustup npm-cache corepack sccache cross tools; do
            mkdir -m 700 -p "$CI_ROOT/$name"
        done
        export HOME="$CI_ROOT/home"
        export XDG_CONFIG_HOME="$CI_ROOT/xdg-config"
        export XDG_CACHE_HOME="$CI_ROOT/xdg-cache"
        export XDG_STATE_HOME="$CI_ROOT/xdg-state"
        export XDG_DATA_HOME="$CI_ROOT/xdg-data"
        export XDG_RUNTIME_DIR="$CI_ROOT/xdg-runtime"
        export XDG_CONFIG_DIRS="$CI_ROOT/xdg-config-dirs"
        export XDG_DATA_DIRS="$CI_ROOT/xdg-data-dirs"
        export CARGO_HOME="$CI_ROOT/cargo" RUSTUP_HOME="$CI_ROOT/rustup"
        export NPM_CONFIG_CACHE="$CI_ROOT/npm-cache" COREPACK_HOME="$CI_ROOT/corepack"
        export SCCACHE_DIR="$CI_ROOT/sccache" CROSS_HOME="$CI_ROOT/cross"
        export SPACEDECK_CI_TOOLS="$CI_ROOT/tools"
        # Ignore an inherited target cache; keep Cargo output inside this
        # invocation's private root so concurrent sessions cannot share it.
        # A caller may opt into another target explicitly with SPACEDECK_CI_TARGET_DIR.
        export CARGO_TARGET_DIR="${SPACEDECK_CI_TARGET_DIR:-$CI_ROOT/target}"
    fi
    # An inherited sccache daemon keeps the storage it started with.
    export RUSTC_WRAPPER="" RUSTC_WORKSPACE_WRAPPER=""
    # A checkout below an account's HOME also inherits that account's
    # `.cargo/config.toml`: Cargo finds it by walking up from the working
    # directory, whatever CARGO_HOME says. The environment outranks
    # every config file, so an explicit RUSTFLAGS, empty unless the caller set
    # one, keeps a parent's `rustflags` (a host-specific linker,
    # `-Ctarget-cpu=native`) out of what the gate compiles. This workspace's
    # own configuration sets none.
    export RUSTFLAGS="${RUSTFLAGS-}"
    report_parent_cargo_config
    export TMPDIR="$CI_TMPDIR" TMP="$CI_TMPDIR" TEMP="$CI_TMPDIR"
    export PATH="$(tool_root)/bin:$PATH"
    mkdir -p "$(tool_root)/bin"
    trap cleanup_ci_roots EXIT
}

plant_state_sentinels() {
    local state_root="$XDG_STATE_HOME"
    mkdir -p "$state_root/spacedeck"
    : > "$state_root/spacedeck/audit.jsonl"
    : > "$state_root/spacedeck/usage.tsv"
    : > "$state_root/spacedeck/ledger.jsonl"
}

check_state_sentinels() {
    local status=0
    local file

    for file in "$XDG_STATE_HOME"/spacedeck/audit.jsonl "$XDG_STATE_HOME"/spacedeck/usage.tsv \
        "$XDG_STATE_HOME"/spacedeck/ledger.jsonl; do
        if [[ ! -f "$file" ]]; then
            printf 'state sentinel disappeared: %s\n' "$file" >&2
            status=1
        elif [[ -s "$file" ]]; then
            printf 'test suite wrote %s bytes to state sentinel %s\n' \
                "$(wc -c < "$file")" "$file" >&2
            status=1
        fi
    done

    if (( status != 0 )); then
        return "$status"
    fi
    printf 'audit, usage and ledger state sentinels untouched\n'
}

check_worktree_unchanged() {
    local before="$1"
    local after
    after="$(git status --porcelain --untracked-files=all)"
    if [[ "$before" != "$after" ]]; then
        printf 'worktree changed during native tests\n' >&2
        printf '%s\n' '--- before tests ---' >&2
        printf '%s\n' "$before" >&2
        printf '%s\n' '--- after tests ---' >&2
        printf '%s\n' "$after" >&2
        return 1
    fi
}

run_native_gate() {
    local worktree_before
    # Root writes through mode bits, so the tests that prove a read-only
    # directory is refused skip themselves there and would pass unexercised.
    if [[ "$(id -u)" == 0 ]]; then
        printf 'the native gate must not run as root: permission tests cannot be observed\n' >&2
        return 1
    fi
    python3 -B -m unittest discover -s .github/scripts/tests
    # The service worker's cache fallback, run against the real sw.js with
    # Cache Storage and fetch faked; both gate workflows verify Node 24 first.
    node --test crates/spacedeck_server/tests/support/sw_cache.cjs
    cargo fmt --all --check
    cargo test -p spacedeck_core --no-default-features --no-run --locked
    # --lib and separate invocations keep workspace/dev dependencies from
    # enabling optional RMCP support in the bare or HTTP-only server.
    cargo check -p spacedeck_server --lib --locked --no-default-features
    local features
    for features in mcp http mcp,http mcp-http; do
        cargo check -p spacedeck_server --lib --locked --no-default-features --features "$features"
    done
    cargo check -p spacedeck_server --lib --locked
    cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

    plant_state_sentinels
    worktree_before="$(git status --porcelain --untracked-files=all)"
    # Successful fixtures may diagnose unavailable prerequisites before returning.
    # Keep those diagnostics visible; a green aggregate is not runtime evidence
    # for a fixture whose prerequisite was absent.
    cargo test --workspace --all-features --locked -- --show-output
    check_worktree_unchanged "$worktree_before"
    check_state_sentinels

    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked
    cargo dev generate-all --mode check

    ensure_cargo_audit
    ensure_cargo_machete
    ensure_cargo_deny
    cargo audit --deny warnings
    cargo machete
    # Every tracked file, committed or not: a bare `git diff --check` sees only
    # unstaged edits and passes on the clean checkout CI starts from.
    git diff --check "$(git hash-object -t tree /dev/null)"
    cargo deny --locked --all-features check
}

download_verified() {
    local url="$1"
    local expected="$2"
    local archive="$3"

    if [[ ! -f "$archive" ]]; then
        curl --fail --location --silent --show-error --proto '=https' --tlsv1.2 \
            --output "$archive" "$url"
    fi
    if ! printf '%s  %s\n' "$expected" "$archive" | sha256sum --check --strict --status -; then
        printf 'checksum mismatch for %s\n' "$archive" >&2
        rm -f -- "$archive"
        return 1
    fi
}

prepare_browser() {
    local temp_root="${SPACEDECK_CI_ROOT:-${RUNNER_TEMP:-$ROOT/target}}"
    local browser_root="$temp_root/browser/$FIREFOX_VERSION-$GECKODRIVER_VERSION-$FIREFOX_PLATFORM"
    local firefox_archive="$browser_root/firefox-$FIREFOX_VERSION.tar.xz"
    local geckodriver_archive="$browser_root/geckodriver-$GECKODRIVER_VERSION.tar.gz"
    local firefox_url="https://ftp.mozilla.org/pub/firefox/releases/$FIREFOX_VERSION/$FIREFOX_PLATFORM/en-US/firefox-$FIREFOX_VERSION.tar.xz"
    local geckodriver_url="https://github.com/mozilla/geckodriver/releases/download/v$GECKODRIVER_VERSION/geckodriver-v$GECKODRIVER_VERSION-$GECKODRIVER_PLATFORM.tar.gz"
    local firefox_binary="$browser_root/firefox/firefox"
    local geckodriver_binary="$browser_root/geckodriver"
    local webdriver_json="$browser_root/webdriver.json"
    local firefox_report geckodriver_report

    if [[ -z "$FIREFOX_PLATFORM" ]]; then
        printf 'no pinned Firefox and geckodriver for host architecture %s\n' "$(uname -m)" >&2
        return 1
    fi
    mkdir -p "$browser_root"
    download_verified "$firefox_url" "$FIREFOX_SHA256" "$firefox_archive"
    download_verified "$geckodriver_url" "$GECKODRIVER_SHA256" "$geckodriver_archive"

    # Replace prior extracts with the verified archives.
    rm -rf -- "$browser_root/firefox" "$browser_root/geckodriver"
    tar -xJf "$firefox_archive" -C "$browser_root"
    tar -xzf "$geckodriver_archive" -C "$browser_root"

    firefox_report="$($firefox_binary --version)"
    if [[ "$firefox_report" != "Mozilla Firefox $FIREFOX_VERSION" ]]; then
        printf 'unexpected Firefox version: %s\n' "$firefox_report" >&2
        return 1
    fi
    geckodriver_report="$($geckodriver_binary --version)"
    if [[ "$geckodriver_report" != "geckodriver $GECKODRIVER_VERSION"* ]]; then
        printf 'unexpected geckodriver version\n' >&2
        return 1
    fi

    # Resolved, because /proc reports executables by their physical path.
    BROWSER_ROOT="$(cd -- "$browser_root" && pwd -P)"
    printf '{"moz:firefoxOptions":{"binary":"%s"}}\n' "$firefox_binary" > "$webdriver_json"
    export GECKODRIVER="$geckodriver_binary"
    export WASM_BINDGEN_TEST_WEBDRIVER_JSON="$webdriver_json"
    # The runner allows a whole suite 20 s once its page has loaded. The
    # cockpit's library suite waits on real retry timers and outgrew that on a
    # loaded host, which the runner reports only as "might have timed out"; a
    # stuck suite still ends.
    export WASM_BINDGEN_TEST_TIMEOUT="${WASM_BINDGEN_TEST_TIMEOUT:-300}"
    printf 'browser: Firefox %s, geckodriver %s\n' "$FIREFOX_VERSION" "$GECKODRIVER_VERSION"
}

BROWSER_ROOT=

# PIDs of this user's processes whose executable is inside the gate's own
# browser directory.  Matching the executable path, not a name, leaves every
# other browser on the host alone.
browser_processes() {
    local entry exe
    [[ -n "$BROWSER_ROOT" ]] || return 0
    for entry in /proc/[0-9]*; do
        [[ -O "$entry" ]] || continue
        exe="$(readlink -- "$entry/exe" 2>/dev/null)" || continue
        exe="${exe% (deleted)}"
        if [[ "$exe" == "$BROWSER_ROOT"/* ]]; then
            printf '%s\n' "${entry#/proc/}"
        fi
    done
    return 0
}

# Firefox helpers can outlive geckodriver. Reap the processes owned by this run.
reap_browser_processes() {
    local -a pids
    local signal attempt
    for signal in TERM KILL; do
        mapfile -t pids < <(browser_processes)
        (( ${#pids[@]} )) || return 0
        printf 'browser: sending %s to %d leftover process(es)\n' "$signal" "${#pids[@]}" >&2
        kill "-$signal" -- "${pids[@]}" 2>/dev/null || true
        for attempt in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
            mapfile -t pids < <(browser_processes)
            (( ${#pids[@]} )) || return 0
            sleep 0.25
        done
    done
    printf 'browser processes survived the gate: %s\n' "${pids[*]}" >&2
    return 1
}

run_wasm_gate() {
    cargo check -p spacedeck_core --target wasm32-unknown-unknown --no-default-features --locked
    cargo check -p spacedeck_tui --target wasm32-unknown-unknown --no-default-features --locked
    cargo check -p spacedeck_tui --target wasm32-unknown-unknown --no-default-features --features http --locked

    ensure_wasm_bindgen
    prepare_browser
    cargo clippy -p spacedeck_cockpit --target wasm32-unknown-unknown --all-targets --locked -- -D warnings
    local status=0
    cargo test -p spacedeck_cockpit --target wasm32-unknown-unknown --locked || status=$?
    if ! reap_browser_processes && (( status == 0 )); then
        status=1
    fi
    return "$status"
}

setup_ci_environment

case "${1:-all}" in
    all)
        run_native_gate
        run_wasm_gate
        ;;
    native)
        run_native_gate
        ;;
    wasm)
        run_wasm_gate
        ;;
    wasm-bindgen)
        ensure_wasm_bindgen
        ;;
    rustdoc)
        RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked
        ;;
    *)
        printf 'usage: %s [all|native|wasm|wasm-bindgen|rustdoc]\n' "$0" >&2
        exit 2
        ;;
esac
