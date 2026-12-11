#!/usr/bin/env bash
# Exercises check-publish-head.sh against a local bare origin for both orders in
# which two back-to-back merges can start their publish jobs.
set -euo pipefail
# The check writes to $GITHUB_OUTPUT when set (as in Actions); the test reads stdout.
unset GITHUB_OUTPUT

here=$(cd "$(dirname "$0")" && pwd)
check="$here/check-publish-head.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@example.com GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@example.com

git init -q --bare "$tmp/origin.git"
git init -q -b main "$tmp/work"
cd "$tmp/work"
git remote add origin "$tmp/origin.git"

git commit -q --allow-empty -m older
older=$(git rev-parse HEAD)
git commit -q --allow-empty -m newer
newer=$(git rev-parse HEAD)

fail=0
expect() { # <label> <branch> <sha> <expected>
  local got
  got=$("$check" "$2" "$3" | grep '^superseded=' )
  if [ "$got" = "superseded=$4" ]; then echo "ok   $1"; else echo "FAIL $1: got '$got', want superseded=$4"; fail=1; fi
}

# Single merge: the only commit is the head.
git push -q origin "$older:refs/heads/main"
expect "single merge publishes" main "$older" false

# Both merges have landed; the head is the newer commit.
git push -q origin "$newer:refs/heads/main"

# Order 1: the newer commit's job reaches its check first, then the older one's.
expect "order 1: newer job publishes" main "$newer" false
expect "order 1: older job skips" main "$older" true

# Order 2: the older commit's job reaches its check first, then the newer one's.
expect "order 2: older job skips" main "$older" true
expect "order 2: newer job publishes" main "$newer" false

# Older job checks before the newer commit lands: it publishes, and the newer
# commit's own run publishes after it, so the newer image still ends up on top.
git push -q -f origin "$older:refs/heads/main"
expect "older job checks before newer lands: publishes" main "$older" false

# Unknown branch on the remote: nothing to be superseded by.
expect "missing branch publishes" gone "$older" false

# The notice names the superseding commit.
git push -q -f origin "$newer:refs/heads/main"
"$check" main "$older" | grep -q "Superseded by $newer" && echo "ok   notice names head" || { echo "FAIL notice"; fail=1; }

exit "$fail"
