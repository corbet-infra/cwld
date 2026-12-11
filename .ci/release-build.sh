#!/usr/bin/env bash
# The files of a cwld release, made by the release run (`ccid release build`; the tests ran on the commit):
#   cwld-v<version>-x86_64-unknown-linux-musl       the runtime without the host drivers, one static executable (musl, linked by the
#                                                   toolchain's own rust-lld): `cwld ci serve` and everything that needs no libvirt
#   cwld-clnx-v<version>-x86_64-unknown-linux-gnu   the runtime with the Linux host drivers (feature `clnx`: `cwld follow`, `cwld reconcile`),
#                                                   dynamic against glibc and libvirt.so.0, which the packager points at its own libvirt
# The version and the output directory come from the release run; promotion adds SHA256SUMS.
set -euo pipefail
: "${CCID_RELEASE_DIR:?run by ccid release build}"
: "${CCID_RELEASE_VERSION:?run by ccid release build}"
root=$(git rev-parse --show-toplevel)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
git -C "$root" archive HEAD | tar -x -C "$work"
cd "$work"
export CARGO_TARGET_DIR="$work/target"

sysroot=$(rustc --print sysroot)
host=$(rustc -vV | sed -n 's/^host: //p')
cargo_home=${CARGO_HOME:-$HOME/.cargo}
# Build paths end up in panic messages and C objects: map every local prefix to a neutral one, so the binaries name no machine.
remap=(--remap-path-prefix="$work=/src" --remap-path-prefix="$sysroot=/rustc")
for src in "$cargo_home"/registry/src/*/ "$cargo_home"/git/checkouts/; do
  [ -d "$src" ] && remap+=(--remap-path-prefix="${src%/}=/cargo")
done

# 1. the static runtime, no host drivers
musl=x86_64-unknown-linux-musl
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER="$sysroot/lib/rustlib/$host/bin/rust-lld"
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_RUSTFLAGS="-C linker-flavor=ld.lld -C target-feature=+crt-static -C strip=symbols ${remap[*]}"
export CC_x86_64_unknown_linux_musl="${CC_x86_64_unknown_linux_musl:-cc}"
export CFLAGS_x86_64_unknown_linux_musl="-ffile-prefix-map=$work=/src -ffile-prefix-map=${cargo_home}=/cargo"
cargo build --locked --release --target "$musl" --bin cwld
out="$CCID_RELEASE_DIR/cwld-v${CCID_RELEASE_VERSION}-$musl"
install -m 0755 "$CARGO_TARGET_DIR/$musl/release/cwld" "$out"
file -b "$out" | grep -q 'static' || { echo "cwld is not statically linked: $(file -b "$out")" >&2; exit 1; }
[ "$(env -i "$out" --version)" = "cwld $CCID_RELEASE_VERSION" ] || { echo "cwld --version does not name $CCID_RELEASE_VERSION" >&2; exit 1; }
if grep -a -q -E "$work|$cargo_home|$sysroot" "$out"; then echo "a build path is left in cwld" >&2; exit 1; fi

# 2. the runtime with the host drivers: libvirt, pkg-config and the C compiler come from a pinned nixpkgs (substituted, never built)
gnu=x86_64-unknown-linux-gnu
nixpkgs='github:NixOS/nixpkgs/ffb3c9b700e759be2ef13237c9d8f953b32a1e46'
tool() { nix build --no-link --print-out-paths "$nixpkgs#$1" | grep -v -- '-man$' | head -n 1; }
libvirt=$(tool libvirt)
pkgconf=$(tool pkg-config)
gcc=$(tool gcc)
export PKG_CONFIG_PATH="$libvirt/lib/pkgconfig"
export PATH="$pkgconf/bin:$gcc/bin:$PATH"
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER="$gcc/bin/gcc"
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C strip=symbols ${remap[*]}"
cargo build --locked --release --target "$gnu" --features clnx --bin cwld
out="$CCID_RELEASE_DIR/cwld-clnx-v${CCID_RELEASE_VERSION}-$gnu"
install -m 0755 "$CARGO_TARGET_DIR/$gnu/release/cwld" "$out"
# It must be the dynamic build that needs libvirt, and it must answer with the released version (its runpath holds the libvirt it was linked against).
readelf -d "$out" | grep -q 'NEEDED.*libvirt\.so\.0' || { echo "cwld-clnx does not link libvirt" >&2; exit 1; }
[ "$(env -i "$out" --version)" = "cwld $CCID_RELEASE_VERSION" ] || { echo "cwld-clnx --version does not name $CCID_RELEASE_VERSION" >&2; exit 1; }
if grep -a -q -E "$work|$cargo_home|$sysroot" "$out"; then echo "a build path is left in cwld-clnx" >&2; exit 1; fi
