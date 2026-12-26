#!/bin/bash
# Developer ID signing and notarization on a macOS GitHub runner.
# Copy to .github/scripts/macos-notarize.sh; the workflow steps are in project-conventions
# references/github-actions.md. macOS runners have Bash 3.2 only.
#
# Usage:
#   macos-notarize.sh import       put the certificate in a throwaway keychain and export
#                                  SIGN_KEYCHAIN for the later steps
#   macos-notarize.sh submit ZIP   notarize ZIP; without "Accepted", print Apple's log and exit 1
# Env (the secrets of the same names):
#   import: APPLE_CERTIFICATE, APPLE_CERTIFICATE_PASSWORD, KEYCHAIN_PASSWORD
#   submit: APPLE_ID, APPLE_PASSWORD, APPLE_TEAM_ID
set -euo pipefail

need() {
  local n
  for n in "$@"; do
    [ -n "${!n:-}" ] || { echo "::error::secret $n is missing (gh-apple-secrets.sh push <owner/repo>)"; exit 1; }
  done
}

case "${1:-}" in
import)
  need APPLE_CERTIFICATE APPLE_CERTIFICATE_PASSWORD KEYCHAIN_PASSWORD
  keychain="$RUNNER_TEMP/signing.keychain-db"
  p12="$RUNNER_TEMP/cert.p12"
  printf '%s' "$APPLE_CERTIFICATE" | base64 --decode >"$p12"
  security create-keychain -p "$KEYCHAIN_PASSWORD" "$keychain"
  security set-keychain-settings -lut 3600 "$keychain"
  security unlock-keychain -p "$KEYCHAIN_PASSWORD" "$keychain"
  security import "$p12" -k "$keychain" -P "$APPLE_CERTIFICATE_PASSWORD" -T /usr/bin/codesign
  rm "$p12"
  security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$KEYCHAIN_PASSWORD" "$keychain" >/dev/null
  # shellcheck disable=SC2046
  security list-keychains -d user -s "$keychain" $(security list-keychains -d user | tr -d '"')
  echo "SIGN_KEYCHAIN=$keychain" >>"$GITHUB_ENV"
  ;;
submit)
  zip=${2:?usage: macos-notarize.sh submit ZIP}
  need APPLE_ID APPLE_PASSWORD APPLE_TEAM_ID
  auth=(--apple-id "$APPLE_ID" --password "$APPLE_PASSWORD" --team-id "$APPLE_TEAM_ID")
  result="$RUNNER_TEMP/notary.json"
  xcrun notarytool submit "$zip" "${auth[@]}" --wait --timeout 30m --output-format json >"$result" || true
  cat "$result"
  id=$(plutil -extract id raw -o - "$result" 2>/dev/null || true)
  status=$(plutil -extract status raw -o - "$result" 2>/dev/null || true)
  if [ "$status" != Accepted ]; then
    [ -z "$id" ] || xcrun notarytool log "$id" "${auth[@]}"
    echo "::error::notarization of $(basename "$zip") ended as ${status:-no answer}"
    exit 1
  fi
  ;;
*)
  sed -n '2,13p' "$0"
  exit 2
  ;;
esac
