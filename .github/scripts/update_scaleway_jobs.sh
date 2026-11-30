#!/usr/bin/env bash
# Sets the image and the startup command of every Scaleway job listed in .github/scaleway_jobs.yml.
#
# Usage: update_scaleway_jobs.sh <registry endpoint> <image tag> [--dry-run]
# Needs scw (configured), yq (mikefarah, preinstalled on GitHub runners) and jq.
# With --dry-run, prints the scw commands instead of running them (the job ids are still looked up).
set -euo pipefail

REGISTRY="$1"
TAG="$2"
DRY_RUN="${3:-}"
CONFIG="$(dirname "$0")/../scaleway_jobs.yml"

# scaleway/action-scw exports SCW_DEFAULT_PROJECT_ID even when no project is given, and the CLI
# refuses an empty one ("default project ID cannot be empty"): the jobs are looked up in the whole organization
if [ -z "${SCW_DEFAULT_PROJECT_ID:-}" ]; then
  unset SCW_DEFAULT_PROJECT_ID
fi

REGION=$(yq -r '.region' "$CONFIG")
# Every job definition of the organization, looked up once
DEFINITIONS=$(scw jobs definition list region="$REGION" -o json)

failed=()
count=$(yq '.jobs | length' "$CONFIG")
for i in $(seq 0 $((count - 1))); do
  name=$(yq -r ".jobs[$i].name" "$CONFIG")
  image=$(yq -r ".jobs[$i].image" "$CONFIG")

  ids=$(jq -r --arg name "$name" '[.[] | select(.name == $name) | .id] | join(" ")' <<<"$DEFINITIONS")
  if [ -z "$ids" ] || [ "$(wc -w <<<"$ids")" -ne 1 ]; then
    echo "::error::job definition '$name': expected one match in Scaleway, found '${ids}'"
    failed+=("$name")
    continue
  fi

  args=(jobs definition update "$ids" region="$REGION" "image-uri=$REGISTRY/$image:$TAG")
  j=0
  while IFS= read -r arg; do
    args+=("startup-command.$j=$arg")
    j=$((j + 1))
  done < <(yq -r ".jobs[$i].startup_command[]" "$CONFIG")

  echo "Updating $name ($ids)"
  if [ "$DRY_RUN" = "--dry-run" ]; then
    printf '  scw'; printf ' %q' "${args[@]}"; echo
  elif ! scw "${args[@]}" -o json >/dev/null; then
    echo "::error::update of job definition '$name' failed"
    failed+=("$name")
  fi
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "Jobs not updated: ${failed[*]}"
  exit 1
fi
