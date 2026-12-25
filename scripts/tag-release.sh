#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: $0 <vX.Y.Z> [--apply]" >&2
  exit 1
fi

VERSION="$1"
APPLY="${2:-}"

if ! [[ "$VERSION" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "Error: version must match semver tag format vX.Y.Z (got: $VERSION)" >&2
  exit 1
fi

TAGS=(
  "$VERSION"
  "pkg/storage/redis/$VERSION"
  "pkg/health/k8s/$VERSION"
  "cmd/shard-manager/$VERSION"
)

echo "Reminder: bump github.com/espen7/shard require versions in submodule go.mod files before tagging."
echo ""

if [ "$APPLY" != "--apply" ]; then
  echo "Dry run. Tags that would be created:"
  for tag in "${TAGS[@]}"; do
    echo "  git tag -a $tag -m \"Release $tag\""
  done
  echo ""
  echo "Re-run with --apply to create the tags, then push with:"
  echo "  git push origin ${TAGS[*]}"
  exit 0
fi

for tag in "${TAGS[@]}"; do
  git tag -a "$tag" -m "Release $tag"
  echo "Created tag: $tag"
done

echo ""
echo "Push all tags with:"
echo "  git push origin ${TAGS[*]}"
