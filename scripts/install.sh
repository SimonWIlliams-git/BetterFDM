#!/usr/bin/env sh
# BetterFDM installer for Linux and macOS (verifies SHA-256, zero root required).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/SimonWIlliams-git/BetterFDM/main/scripts/install.sh | sh
set -eu

REPO="SimonWIlliams-git/BetterFDM"
VERSION="${BETTERFDM_VERSION:-latest}"
INSTALL_DIR="${BETTERFDM_INSTALL_DIR:-$HOME/.local/bin}"

OS="$(uname -s)"
ARCH="$(uname -m)"

case "$OS" in
  Linux)
    case "$ARCH" in
      x86_64|amd64) TARGET="x86_64-unknown-linux-gnu" ;;
      *) echo "error: unsupported Linux architecture: $ARCH" >&2; exit 1 ;;
    esac
    ;;
  Darwin)
    case "$ARCH" in
      arm64|aarch64) TARGET="aarch64-apple-darwin" ;;
      x86_64)        TARGET="x86_64-apple-darwin" ;;
      *) echo "error: unsupported macOS architecture: $ARCH" >&2; exit 1 ;;
    esac
    ;;
  *)
    echo "error: unsupported OS: $OS (use scripts/install.ps1 on Windows)" >&2
    exit 1
    ;;
esac

if ! command -v curl >/dev/null 2>&1; then
  echo "error: curl is required to download BetterFDM" >&2
  exit 1
fi

if [ "$VERSION" = "latest" ]; then
  echo "Resolving latest BetterFDM release..."
  TAG="$(curl -fsSL "https://api.github.com/repos/${REPO}/releases/latest" \
    | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
  if [ -z "$TAG" ]; then
    echo "error: could not resolve latest release tag from GitHub" >&2
    exit 1
  fi
else
  case "$VERSION" in
    v*) TAG="$VERSION" ;;
    *)  TAG="v$VERSION" ;;
  esac
fi

ARCHIVE="betterfdm-${TAG}-${TARGET}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${TAG}"

TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT INT TERM

echo "Downloading ${ARCHIVE}..."
curl -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMPDIR}/${ARCHIVE}"
curl -fsSL "${BASE_URL}/SHA256SUMS.txt" -o "${TMPDIR}/SHA256SUMS.txt"

EXPECTED="$(awk -v name="$ARCHIVE" '$2 == name || $2 == "*"name { print tolower($1); exit }' "${TMPDIR}/SHA256SUMS.txt")"
if [ -z "$EXPECTED" ]; then
  echo "error: ${ARCHIVE} not found in SHA256SUMS.txt; aborting." >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL="$(sha256sum "${TMPDIR}/${ARCHIVE}" | awk '{ print tolower($1) }')"
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL="$(shasum -a 256 "${TMPDIR}/${ARCHIVE}" | awk '{ print tolower($1) }')"
else
  echo "error: neither sha256sum nor shasum found to verify archive integrity" >&2
  exit 1
fi

if [ "$ACTUAL" != "$EXPECTED" ]; then
  echo "error: SHA-256 verification failed! Expected ${EXPECTED}, got ${ACTUAL}." >&2
  exit 1
fi
echo "SHA-256 verified: ${ACTUAL}"

tar -xzf "${TMPDIR}/${ARCHIVE}" -C "$TMPDIR"
STAGE_DIR="${TMPDIR}/betterfdm-${TAG}-${TARGET}"

mkdir -p "$INSTALL_DIR"
for bin in BetterFDM betterfdm betterfdmd; do
  if [ -f "${STAGE_DIR}/${bin}" ]; then
    cp "${STAGE_DIR}/${bin}" "${INSTALL_DIR}/${bin}"
    chmod 0755 "${INSTALL_DIR}/${bin}"
  fi
done

echo ""
echo "BetterFDM ${TAG} installed to ${INSTALL_DIR}"
case ":$PATH:" in
  *":${INSTALL_DIR}:"*) ;;
  *)
    echo "Note: add ${INSTALL_DIR} to your PATH, e.g.:"
    echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    ;;
esac
echo "Next steps:"
echo "  betterfdmd --print-token   # Starts daemon + WebUI at http://127.0.0.1:47219/"
echo "  betterfdm doctor           # Verifies installation & daemon status"
