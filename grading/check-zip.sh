#!/usr/bin/env bash
# Checks a hand-in zip the way grading does, without a cluster:
#   grading/check-zip.sh ../term-project-g07.zip
# Prints the repo directory it found and the commit that will be graded. Exit 1 = refused.
set -euo pipefail
zip="${1:?usage: check-zip.sh <hand-in.zip> [extract-dir]}"
dest="${2:-$(mktemp -d)}"
fail() { echo "REFUSED: $*" >&2; exit 1; }

unzip -q "$zip" -d "$dest" || fail "not a readable zip"
gits=$(find "$dest" -maxdepth 3 -type d -name .git | head -2)
[ -n "$gits" ] || fail "no .git directory: zip the whole repository (git archive drops .git)"
[ "$(printf '%s\n' "$gits" | wc -l)" -eq 1 ] || fail "more than one git repository in the zip"
repo="$(dirname "$gits")"

missing=""
for f in deploy.sh undeploy.sh DESIGN.md TESTING.md MEMBERS.md config; do
  [ -e "$repo/$f" ] || missing="$missing $f"
done
[ -z "$missing" ] || fail "missing at the repo root:$missing"
langs=0; [ -d "$repo/operator/go" ] && langs=$((langs+1)); [ -d "$repo/operator/ts" ] && langs=$((langs+1))
[ "$langs" -eq 1 ] || fail "operator/ must contain exactly one of go/ or ts/"
[ -x "$repo/deploy.sh" ] || fail "deploy.sh is not executable (chmod +x deploy.sh, then commit)"

git -C "$repo" rev-parse --verify -q HEAD >/dev/null || fail "the repository has no commits"
dirty=$(git -C "$repo" status --porcelain --untracked-files=no)
[ -z "$dirty" ] || fail "uncommitted changes to tracked files (commit them, or they are not graded):
$dirty"
for f in deploy.sh DESIGN.md MEMBERS.md; do
  git -C "$repo" ls-files --error-unmatch "$f" >/dev/null 2>&1 || fail "$f is not committed"
done

echo "OK: $repo"
echo "graded commit: $(git -C "$repo" log -1 --format='%h %ad %s' --date=iso)"
echo "authors:"; git -C "$repo" shortlog -sne HEAD | sed 's/^/  /'
