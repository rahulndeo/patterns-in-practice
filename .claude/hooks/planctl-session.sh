#!/usr/bin/env bash
# Claude Code hook: links a session to the planctl task for this repo.
#   start  (SessionStart): starts the linked task if it is backlog/ready, and
#                          tells Claude which task this session is for.
#   end    (SessionEnd):   logs the session's elapsed time as hours on the task.
# The task link lives in .git/planctl-task (never committed). Without it, or
# without planctl installed, this hook does nothing and never blocks Claude.

mode="${1:-}"
input="$(cat 2>/dev/null || true)"
project="${CLAUDE_PROJECT_DIR:-$PWD}"
taskfile="$project/.git/planctl-task"
export PLANCTL_HOME="${PLANCTL_HOME:-$HOME/code/plan}"
planctl="$(command -v planctl 2>/dev/null || echo "$HOME/code/planctl/bin/planctl")"

[ -x "$planctl" ] || exit 0
[ -f "$taskfile" ] || {
  [ "$mode" = start ] && echo "planctl: no task is linked to this repo. Rahul can link one with: plan-link <task-id>"
  exit 0
}
id="$(tr -d '[:space:]' <"$taskfile")"
[ -n "$id" ] || exit 0

sid="$(printf '%s' "$input" | sed -n 's/.*"session_id"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -1)"
[ -n "$sid" ] || sid="unknown"
stampdir="$project/.git/planctl-sessions"

case "$mode" in
start)
  show="$("$planctl" show "$id" 2>&1)" || { echo "planctl: linked task $id not found ($show)"; exit 0; }
  status="$(printf '%s\n' "$show" | sed -n 's/^status: \([a-z_]*\).*/\1/p')"
  title="$(printf '%s\n' "$show" | head -1 | sed 's/^[A-Z]-[0-9]*  //')"
  note=""
  if [ "$status" = backlog ] || [ "$status" = ready ]; then
    if out="$("$planctl" start "$id" 2>&1)"; then
      status=in_progress
      note=" Started it just now."
    else
      note=" Could not start it: $out"
    fi
  fi
  mkdir -p "$stampdir"
  [ -f "$stampdir/$sid" ] || date +%s >"$stampdir/$sid"
  echo "planctl: this session works on $id \"$title\" (status: $status).$note"
  echo "When the increment is complete and tests pass, run \`planctl review $id\`. Never run \`planctl done\`; Rahul closes tasks after his own review."
  ;;
end)
  stamp="$stampdir/$sid"
  [ -f "$stamp" ] || exit 0
  started="$(cat "$stamp")"
  rm -f "$stamp" 2>/dev/null
  now="$(date +%s)"
  mins=$(( (now - started) / 60 ))
  [ "$mins" -lt 15 ] && exit 0
  [ "$mins" -gt 240 ] && mins=240   # cap: an idle open session should not log a whole day
  quarters=$(( (mins + 7) / 15 ))
  hours="$(awk -v q="$quarters" 'BEGIN { printf "%g", q / 4 }')"
  "$planctl" hours "$id" "$hours" >/dev/null 2>&1 || true
  ;;
esac
exit 0
