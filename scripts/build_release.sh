#!/usr/bin/env bash
# Build slipstream-client and slipstream-server for release, into dist/.
#
# They must run on old servers, so they are built against glibc 2.28 (Debian
# 10) and include OpenSSL. That makes OpenSSL's security fixes ours to ship:
# raise OPENSSL_VERSION and release again. Use only versions with long-term
# support.
set -euo pipefail

IMAGE_TAG="2026.12.19-1"
RUST_VERSION="1.100.1"
OPENSSL_VERSION="3.5.10"
OPENSSL_SHA256="809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03"
MAX_GLIBC="2.28"

cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ "${1:-}" != "--in-container" ]]; then
  mkdir -p dist
  exec "${CONTAINER_ENGINE:-docker}" run --rm -v "${PWD}:/src:ro" -v "${PWD}/dist:/dist" \
    "quay.io/pypa/manylinux_2_28_$(uname -m):${IMAGE_TAG}" /src/scripts/build_release.sh --in-container
fi

dnf install -q -y perl-IPC-Cmd perl-Time-Piece
curl -sSf https://sh.rustup.rs | sh -s -- -q -y --profile minimal --default-toolchain "${RUST_VERSION}"
# shellcheck disable=SC1091
. "${HOME}/.cargo/env"

mkdir /build
cd /build
curl -sSfLO "https://github.com/openssl/openssl/releases/download/openssl-${OPENSSL_VERSION}/openssl-${OPENSSL_VERSION}.tar.gz"
echo "${OPENSSL_SHA256}  openssl-${OPENSSL_VERSION}.tar.gz" | sha256sum -c -
tar xzf "openssl-${OPENSSL_VERSION}.tar.gz"
(
  cd "openssl-${OPENSSL_VERSION}"
  ./config --prefix=/opt/openssl --libdir=lib --openssldir=/usr/local/ssl no-shared no-module no-apps no-docs no-tests >/dev/null
  make -s -j"$(nproc)" >/dev/null
  make -s install_sw >/dev/null
)

cp -r /src slipstream
cd slipstream
rm -rf target .picoquic-build dist
git config --global --add safe.directory '*'
export OPENSSL_NO_VENDOR=1 OPENSSL_STATIC=1 OPENSSL_USE_STATIC_LIBS=TRUE
export OPENSSL_DIR=/opt/openssl OPENSSL_ROOT_DIR=/opt/openssl
cargo build --locked --release -p slipstream-client -p slipstream-server \
  --features openssl-static,picoquic-minimal-build

for name in slipstream-client slipstream-server; do
  bin="target/release/${name}"
  if readelf -d "${bin}" | grep -E 'NEEDED.*lib(ssl|crypto)'; then
    echo "${name} does not include OpenSSL" >&2
    exit 1
  fi
  openssl="$(grep -aoE 'OpenSSL [0-9]+\.[0-9]+\.[0-9]+[a-z]* ' "${bin}" | sort -u)" || true
  if [[ "${openssl}" != "OpenSSL ${OPENSSL_VERSION} " ]]; then
    echo "${name} should include only OpenSSL ${OPENSSL_VERSION}, found: ${openssl:-none}" >&2
    exit 1
  fi
  glibc="$(objdump -T "${bin}" | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -Vu | tail -1)"
  if [[ "$(printf '%s\n' "${glibc}" "${MAX_GLIBC}" | sort -V | tail -1)" != "${MAX_GLIBC}" ]]; then
    echo "${name} needs glibc ${glibc}" >&2
    exit 1
  fi
  install -m 755 "${bin}" /dist/
done
ls -l /dist
