#!/usr/bin/env bash
set -euo pipefail

output_file="$(mktemp)"
trap 'rm "$output_file"' EXIT

for scope in production tests; do
  args=(-tags sqlite_fts5)
  if [[ "$scope" == tests ]]; then
    args=(-test "${args[@]}")
  fi
  if ! CGO_ENABLED=1 go run golang.org/x/tools/cmd/deadcode@v0.54.0 "${args[@]}" ./... > "$output_file"; then
    cat "$output_file"
    exit 1
  fi
  # internal/meowcaller is a vendored library (see its VENDORED.md): much of
  # its API (group calls, video, call links) is intentionally not wired up
  # yet, so unreachable findings there are expected and not failures.
  filtered_file="$(mktemp)"
  grep -v '^internal/meowcaller/' "$output_file" > "$filtered_file" || true
  if [[ -s "$filtered_file" ]]; then
    printf 'Unreachable code in %s scope:\n' "$scope" >&2
    cat "$filtered_file"
    rm "$filtered_file"
    exit 1
  fi
  rm "$filtered_file"
done
