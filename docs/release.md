# Release Checklist

## Prep
- Bump versions in `Cargo.toml` (workspace and crates) as needed.
- Ensure `Cargo.lock` is updated and committed.
- Confirm vendor/picoquic is at the intended commit and submodules are initialized.

## Validation
- `cargo fmt`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test -p slipstream-dns`
- `cargo test`

## Hygiene
- Verify build outputs stay untracked: `.interop/`, `.picoquic-build/`, `target/`.
- Regenerate vectors and docs if DNS behavior changed:
  `./scripts/gen_vectors.sh`, `docs/protocol.md`, `docs/dns-codec.md`.

## OpenSSL
The release binaries include OpenSSL, so its security fixes reach users only
through a new release here. `cargo audit` does not check this version.
- Compare `OPENSSL_VERSION` in `scripts/build_release.sh` with the latest 3.5.x
  on https://openssl-library.org/source/ and update it with its checksum.

## Release
- Merge to `main` and wait for CI to pass.
- Run the "Build and Release" workflow on `main`. It builds and tests the
  binaries, then tags and publishes them:
  `gh workflow run build-and-release.yml --repo net2share/slipstream-rust-build --ref main`
