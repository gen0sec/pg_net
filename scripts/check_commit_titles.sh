#! /usr/bin/env bash
# Usage: check_commit_titles.sh <base> <head>
#
# Checks that the commits between base and head have conventional titles.
# --first-parent leaves out the commits a merge brings in, such as upstream's.
set -euo pipefail

types='feat|fix|docs|style|refactor|test|build|perf|ci|chore|revert|merge|wip'
valid="^($types)(\([^()]+\))?!?: .|^(Merge|Revert|Reapply) "

titles=$(git log --first-parent --format=%s "$1..$2" --)

failed=0
while IFS= read -r title; do
  [[ -z $title ]] && continue
  if [[ $title =~ $valid ]]; then
    printf 'ok      %s\n' "$title"
  else
    printf 'invalid %s\n' "$title"
    failed=1
  fi
done <<<"$titles"

if ((failed)); then
  echo "Commit titles must follow https://www.conventionalcommits.org" >&2
fi
exit "$failed"
