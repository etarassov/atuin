#!/usr/bin/env bash
# Download, build from source, and install atuin from etarassov/atuin.
# For one-line use: curl -fsSL https://raw.githubusercontent.com/etarassov/atuin/main/scripts/install-fork-atuin.sh | bash
set -euo pipefail

REPO="${ATUIN_REPO:-https://github.com/etarassov/atuin.git}"
REF="${ATUIN_REF:-main}"
BUILD_DIR="${ATUIN_BUILD_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/atuin-fork-build}"
INSTALL_DIR="${INSTALL_DIR:-$HOME/.local/bin}"
TARGET_DIR="${CARGO_TARGET_DIR:-$BUILD_DIR/target}"
ATUIN_HOME="${ATUIN_HOME:-$HOME/.atuin}"
SKIP_SERVICE="${ATUIN_SKIP_SERVICE:-0}"

command -v git >/dev/null || { echo "please install git" >&2; exit 1; }
command -v cc >/dev/null || {
    if [[ "$(uname -s)" == "Darwin" ]]; then
        echo "a C compiler is needed: run xcode-select --install" >&2
    else
        echo "a C compiler is needed; on Debian/Ubuntu: sudo apt-get install -y build-essential" >&2
    fi
    exit 1
}

if [[ "$(uname -s)" == "Linux" ]]; then
    if command -v pkg-config >/dev/null && pkg-config --exists openssl; then
        :
    elif [[ -f /usr/include/openssl/ssl.h && -e /usr/lib/x86_64-linux-gnu/libssl.so ]]; then
        # Coder images have the OpenSSL files but not the pkg-config metadata.
        export OPENSSL_DIR=/usr OPENSSL_INCLUDE_DIR=/usr/include OPENSSL_LIB_DIR=/usr/lib/x86_64-linux-gnu
    else
        echo "OpenSSL development files are needed; on Debian/Ubuntu: sudo apt-get install -y libssl-dev pkg-config" >&2
        exit 1
    fi
fi

if [[ -e "$BUILD_DIR" && ! -d "$BUILD_DIR/.git" ]]; then
    echo "$BUILD_DIR exists but is not a git checkout; move it away or set ATUIN_BUILD_DIR" >&2
    exit 1
fi
if [[ -d "$BUILD_DIR/.git" && -n "$(git -C "$BUILD_DIR" status --porcelain)" ]]; then
    echo "$BUILD_DIR has local changes; move it away or set ATUIN_BUILD_DIR" >&2
    exit 1
fi
mkdir -p "$(dirname "$BUILD_DIR")"
if [[ -d "$BUILD_DIR/.git" ]]; then
    git -C "$BUILD_DIR" fetch --depth=1 origin "$REF"
    git -C "$BUILD_DIR" checkout --detach FETCH_HEAD
    git -C "$BUILD_DIR" reset --hard FETCH_HEAD
else
    git clone --depth=1 --branch "$REF" "$REPO" "$BUILD_DIR"
fi

channel="$(sed -n 's/^channel = "\([^"]*\)".*/\1/p' "$BUILD_DIR/rust-toolchain.toml")"
[[ -n "$channel" ]] || { echo "no Rust channel in $BUILD_DIR/rust-toolchain.toml" >&2; exit 1; }
CARGO_BIN="${CARGO_HOME:-$HOME/.cargo}/bin"
use_mise=0
if [[ -n "${ATUIN_USE_MISE:-}" ]] || command -v mise >/dev/null; then
    # A mise shim may exist without a configured default Rust version. Invoke
    # the checkout's exact pinned toolchain explicitly instead of that shim.
    mise install "rust@$channel"
    use_mise=1
else
    # rustup installs cargo into $CARGO_BIN, which a non-login shell often lacks on its path.
    [[ -d "$CARGO_BIN" ]] && export PATH="$CARGO_BIN:$PATH"
    if ! command -v rustup >/dev/null && ! command -v cargo >/dev/null; then
        echo "installing rustup into $CARGO_BIN (user-only, no system changes)" >&2
        curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | \
            sh -s -- -y --profile minimal --default-toolchain none --no-modify-path
        export PATH="$CARGO_BIN:$PATH"
    fi
    if command -v rustup >/dev/null; then
        # Install the pinned toolchain explicitly because some rustup versions
        # do not install it on demand from rust-toolchain.toml.
        rustup toolchain install "$channel" --profile minimal
    fi
fi

cd "$BUILD_DIR"
export CARGO_TARGET_DIR="$TARGET_DIR"
# macOS ships bash 3.2, which treats an empty "${array[@]}" as unbound under set -u.
if [[ "$use_mise" == 1 ]]; then
    mise exec "rust@$channel" -- cargo build --locked -p atuin --profile dist
else
    cargo build --locked -p atuin --profile dist
fi
"$TARGET_DIR/dist/atuin" --version

daemon_running=0
if [[ "$SKIP_SERVICE" != 1 && -f "$ATUIN_HOME/data/daemon.pid" ]] && command -v atuin >/dev/null; then
    if atuin daemon status >/dev/null 2>&1; then
        daemon_running=1
        atuin daemon stop >/dev/null 2>&1 || true
    fi
fi

if [[ "$daemon_running" == 1 && -f "$ATUIN_HOME/data/history.db" ]]; then
    backup="$ATUIN_HOME/data/history.db.bak-$(date -u +%Y%m%dT%H%M%SZ)"
    cp -p "$ATUIN_HOME/data/history.db" "$backup"
    echo "history backup: $backup"
fi

install -d "$INSTALL_DIR"
install -m 0755 "$TARGET_DIR/dist/atuin" "$INSTALL_DIR/atuin"
echo "installed $INSTALL_DIR/atuin"

if [[ "$daemon_running" == 1 ]]; then
    mkdir -p "$ATUIN_HOME/logs"
    nohup env PATH="$INSTALL_DIR:$PATH" atuin daemon start >>"$ATUIN_HOME/logs/atuin-install-daemon.log" 2>&1 </dev/null &
    echo "daemon restarted with the new binary"
fi

cat <<'EOF'

Done. If atuin is not found in a new shell, add this to your shell profile:
    export PATH="$HOME/.local/bin:$PATH"

Open the interactive search once (ctrl-r) to finish building the recent-history
cache. The next search should be fast. You can just close the search UI after
it opens.

Keep your shells and daemon on this one binary: older Atuin binaries will not
open a history database touched by this version.
EOF
