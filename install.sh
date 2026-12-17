#!/bin/sh
# Installs dsa, the DataSportsAPI command line, from the latest release of
# github.com/datasportsapi/datasportsapi-go (macOS and Linux, amd64 and arm64).
#
#   curl -fsSL https://raw.githubusercontent.com/datasportsapi/datasportsapi-go/main/install.sh | sh
#
# DSA_VERSION=v0.2.22 picks a release; DSA_INSTALL_DIR picks the folder (default
# /usr/local/bin when it is writable, else ~/.local/bin). The archive's SHA-256 is
# checked against the release's checksums.txt before anything is installed; with the
# GitHub CLI, `gh attestation verify <archive> --repo datasportsapi/datasportsapi-go`
# also proves the archive was built by this repository's release workflow.
set -eu

# Everything runs from main, called on the last line: a download cut short runs nothing.
main() {
REPO="datasportsapi/datasportsapi-go"
VERSION="${DSA_VERSION:-latest}"

os="$(uname -s)"
case "$os" in
  Darwin) os=darwin ;;
  Linux) os=linux ;;
  *) echo "dsa: no prebuilt binary for $os; install with: go install github.com/${REPO}/cmd/dsa@latest" >&2; exit 1 ;;
esac
arch="$(uname -m)"
case "$arch" in
  x86_64 | amd64) arch=amd64 ;;
  arm64 | aarch64) arch=arm64 ;;
  *) echo "dsa: no prebuilt binary for $arch; install with: go install github.com/${REPO}/cmd/dsa@latest" >&2; exit 1 ;;
esac

if [ "$VERSION" = latest ]; then
  base="https://github.com/${REPO}/releases/latest/download"
else
  base="https://github.com/${REPO}/releases/download/${VERSION}"
fi
archive="dsa_${os}_${arch}.tar.gz"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT INT TERM

echo "Downloading ${archive} …"
curl --proto '=https' --tlsv1.2 -fsSL -o "${tmp}/${archive}" "${base}/${archive}"
curl --proto '=https' --tlsv1.2 -fsSL -o "${tmp}/checksums.txt" "${base}/checksums.txt"

want="$(grep " ${archive}\$" "${tmp}/checksums.txt" | cut -d' ' -f1)"
if command -v sha256sum >/dev/null 2>&1; then
  got="$(sha256sum "${tmp}/${archive}" | cut -d' ' -f1)"
else
  got="$(shasum -a 256 "${tmp}/${archive}" | cut -d' ' -f1)"
fi
if [ -z "$want" ] || [ "$want" != "$got" ]; then
  echo "dsa: the checksum of ${archive} does not match; nothing was installed" >&2
  exit 1
fi

tar -xzf "${tmp}/${archive}" -C "$tmp" dsa

dir="${DSA_INSTALL_DIR:-}"
if [ -z "$dir" ]; then
  if [ -w /usr/local/bin ]; then dir=/usr/local/bin; else dir="${HOME}/.local/bin"; fi
fi
mkdir -p "$dir"
install -m 0755 "${tmp}/dsa" "${dir}/dsa"
echo "Installed ${dir}/dsa ($("${dir}/dsa" version))"
case ":${PATH}:" in
  *":${dir}:"*) ;;
  *) echo "Add ${dir} to your PATH to run dsa from anywhere." ;;
esac
echo "Next: dsa login"
}

main "$@"
