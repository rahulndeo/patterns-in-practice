#!/usr/bin/env bash
# Pre-publish check: run from the repo root before tagging a release or
# changing visibility. Prints BLOCK lines (fix before publishing) and WARN
# lines (worth a look), then exits non-zero if anything blocked.
#
#   bash scripts/prepublish_check.sh
#
# It checks only what git tracks, so local, ignored files never trip it.
set -uo pipefail

blocks=0
block() { echo "BLOCK: $*"; blocks=$((blocks + 1)); }
warn()  { echo "WARN:  $*"; }

git rev-parse --is-inside-work-tree >/dev/null 2>&1 || { echo "not a git repository"; exit 2; }

# Required project files.
for f in README.md LICENSE CONTRIBUTING.md CODE_OF_CONDUCT.md SECURITY.md CHANGELOG.md; do
  git ls-files --error-unmatch "$f" >/dev/null 2>&1 || block "missing $f"
done

# Likely secrets in tracked text files. Values are never printed.
patterns='(AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----|ghp_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{40,}|xox[abpr]-[A-Za-z0-9-]{10,}|sk-[A-Za-z0-9_-]{20,})'
git grep -I -n -E "$patterns" -- . ':!scripts/prepublish_check.sh' 2>/dev/null |
  while IFS=: read -r file line _; do
    echo "BLOCK: possible secret at $file:$line (value hidden)"
  done | tee /tmp/prepublish_secrets.$$ 
[ -s /tmp/prepublish_secrets.$$ ] && blocks=$((blocks + $(wc -l </tmp/prepublish_secrets.$$)))
rm -f /tmp/prepublish_secrets.$$

# Files that should not be tracked: env files, binaries, large files.
git ls-files | grep -E '(^|/)\.env(\..*)?$' | while read -r f; do echo "BLOCK: env file tracked: $f"; done
while read -r f; do
  [ -f "$f" ] || continue
  size=$(wc -c <"$f")
  [ "$size" -gt 1048576 ] && warn "large file ($((size / 1024)) KB): $f"
  if ! grep -Iq . "$f" 2>/dev/null && [ "$size" -gt 0 ]; then
    case "$f" in
      *.png|*.jpg|*.jpeg|*.gif|*.svg|*.ico|*.pdf) ;;
      *) warn "binary file tracked: $f" ;;
    esac
  fi
done < <(git ls-files)

# Unfinished markers in docs a reader will see.
git grep -n -I -E 'TODO|FIXME|XXX' -- '*.md' | while IFS=: read -r file line _; do
  warn "unfinished marker in $file:$line"
done

# Commit author emails should be personal or GitHub noreply.
git log --format='%ae' | sort -u | while read -r email; do
  case "$email" in
    *@users.noreply.github.com|noreply@anthropic.com) ;;
    *) warn "commit author email: $email (check it is not a work address)" ;;
  esac
done

if [ "$blocks" -gt 0 ]; then
  echo "prepublish: $blocks blocking issue(s)"
  exit 1
fi
echo "prepublish: no blocking issues"
