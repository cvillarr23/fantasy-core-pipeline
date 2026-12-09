#!/usr/bin/env bash
# Decide whether this run may publish its image. Usage: check-publish-head.sh <branch> <sha>
#
# Prints `superseded=true|false` to $GITHUB_OUTPUT (stdout when unset). A run is
# superseded only when the remote branch head exists and differs from <sha>.
# Always exits 0: a superseded run is a success that simply skips the push.
set -euo pipefail

branch=${1:?usage: check-publish-head.sh <branch> <sha>}
sha=${2:?usage: check-publish-head.sh <branch> <sha>}

current=$(git ls-remote origin "refs/heads/${branch}" | cut -f1)
if [ -n "$current" ] && [ "$current" != "$sha" ]; then
  echo "superseded=true" >> "${GITHUB_OUTPUT:-/dev/stdout}"
  echo "::notice::Superseded by ${current}: not publishing ${sha}"
else
  echo "superseded=false" >> "${GITHUB_OUTPUT:-/dev/stdout}"
fi
