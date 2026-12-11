#!/usr/bin/env bash
# Builds the two deployed images (quotaclimat_base, quotaclimat_with_media_tools) from a fresh clone
# of main as it is on GitHub, checks that no local file got into them, and pushes them to a Scaleway
# registry.
# Manual replacement for the build step of .github/workflows/deploy-main.yml when GitHub Actions
# cannot run (e.g. account locked for billing).
#
# Usage: manual_build_and_push.sh [options]
#   --registry <endpoint>   registry namespace (default: rg.fr-par.scw.cloud/namespace-barometre, the
#                           production registry, where only main goes)
#   --suffix <suffix>       added to the image names (default: _manual -> quotaclimat_base_manual)
#   --prod-names            allow an empty suffix, i.e. the production image names
#   --latest / --no-latest  also tag latest, or not (default: yes, except with --prod-names)
#   --no-push               build and check only
#
# Always builds the latest commit of main of dataforgoodfr/quotaclimat, never a branch: the images
# are tagged with its short SHA and, by default, latest. With --prod-names, latest is opt-in
# (--latest): Windmill runs quotaclimat_base:latest, so it puts the image in production at the next
# main-pipeline.
# Log in to the registry first: scw registry login (or docker login rg.fr-par.scw.cloud -u nologin).
# Needs git and docker with buildx. Images are built for linux/amd64 (Scaleway), also on Apple Silicon.
set -euo pipefail

REPO=https://github.com/dataforgoodfr/quotaclimat
REGISTRY=rg.fr-par.scw.cloud/namespace-barometre
SUFFIX=_manual
PROD_NAMES=false
PUSH=true
LATEST=""

while [ $# -gt 0 ]; do
  case "$1" in
    --registry) REGISTRY="$2"; shift 2 ;;
    --suffix) SUFFIX="$2"; shift 2 ;;
    --prod-names) PROD_NAMES=true; shift ;;
    --latest) LATEST=true; shift ;;
    --no-latest) LATEST=false; shift ;;
    --no-push) PUSH=false; shift ;;
    -h|--help) sed -n '2,21p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

if [ -z "$SUFFIX" ] && [ "$PROD_NAMES" != true ]; then
  echo "An empty suffix pushes the production image names: add --prod-names to confirm." >&2
  exit 2
fi
if [ -z "$LATEST" ]; then
  if [ "$PROD_NAMES" = true ]; then LATEST=false; else LATEST=true; fi
fi

# Fresh clone: only the files tracked by git get into the images (no .env, no downloaded seeds,
# no local change), whatever the state of the repository the script is run from
WORKDIR=$(mktemp -d)
trap 'rm -rf "$WORKDIR"' EXIT
echo "Cloning main of $REPO into $WORKDIR"
git clone --quiet --filter=blob:none --single-branch --branch main "$REPO" "$WORKDIR/src"
SHA=$(git -C "$WORKDIR/src" rev-parse --short=8 HEAD)
echo "Building main at $SHA: $(git -C "$WORKDIR/src" log -1 --format=%s)"

# Same build arguments as deploy-main.yml. Behind a local HTTPS proxy (127.0.0.1), the build steps
# need the host network to reach it; the proxy arguments are not kept in the image.
BUILD_ARGS=(--platform linux/amd64 --build-arg "APT_REFRESH=$(date -u +%Y-%m)")
if [ -n "${HTTPS_PROXY:-}" ]; then
  BUILD_ARGS+=(--network host --build-arg "HTTPS_PROXY=$HTTPS_PROXY" --build-arg "https_proxy=$HTTPS_PROXY")
fi

IMAGES=()
for spec in "quotaclimat_base:runtime-base" "quotaclimat_with_media_tools:runtime-media"; do
  name="${spec%%:*}"
  runtime="${spec##*:}"
  image="$REGISTRY/$name$SUFFIX:$SHA"
  echo "Building $image"
  docker buildx build "${BUILD_ARGS[@]}" --build-arg "RUNTIME=$runtime" -t "$image" --load "$WORKDIR/src"

  # Every file of /app outside the venv must be tracked by git: anything else (a local .env, seeds
  # downloaded from Google Sheets, data from the buckets) would be published with the image
  docker run --rm --platform linux/amd64 --entrypoint sh "$image" -c \
    'cd /app && find . -path ./.venv -prune -o -type f -print' | sed 's|^\./||' | sort > "$WORKDIR/image_files"
  git -C "$WORKDIR/src" -c core.quotePath=false ls-files | sort > "$WORKDIR/git_files"
  found=$(comm -23 "$WORKDIR/image_files" "$WORKDIR/git_files")
  if [ -n "$found" ]; then
    echo "Files not tracked by git in $image:" >&2
    echo "$found" >&2
    exit 1
  fi
  echo "Checked: the $(wc -l < "$WORKDIR/image_files") files of /app (venv aside) are all tracked by git"
  IMAGES+=("$image")
  if [ "$LATEST" = true ]; then
    docker tag "$image" "${image%:*}:latest"
    IMAGES+=("${image%:*}:latest")
  fi
done

if [ "$PUSH" != true ]; then
  echo "Built and checked (not pushed):"
  printf '  %s\n' "${IMAGES[@]}"
  exit 0
fi

for image in "${IMAGES[@]}"; do
  docker push "$image"
done

echo "Pushed:"
printf '  %s\n' "${IMAGES[@]}"
echo "To point the Scaleway jobs at them (only with the production names and registry):"
echo "  .github/scripts/update_scaleway_jobs.sh \"$REGISTRY\" \"$SHA\" --dry-run"
