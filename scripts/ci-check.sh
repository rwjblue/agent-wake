#!/usr/bin/env bash
set -euo pipefail

TIMEOUT_SECS="${CI_CHECK_TIMEOUT_SECS:-600}"
if [ "$#" -eq 0 ]; then
  set -- mise run check
fi

collect_descendants() {
  local root="$1"
  local ps_table
  ps_table="$(ps -eo pid=,ppid= 2>/dev/null || true)"
  local frontier="$root"
  local all="$root"
  while [ -n "$frontier" ]; do
    local next=""
    local parent
    for parent in $frontier; do
      while read -r pid ppid; do
        if [ -n "${pid:-}" ] && [ "${ppid:-}" = "$parent" ]; then
          next="$next $pid"
          all="$all $pid"
        fi
      done <<EOF
$ps_table
EOF
    done
    frontier="$next"
  done
  echo "$all"
}

capture_diagnostics() {
  local root_pid="$1"
  local os_name
  os_name="$(uname -s)"
  local repo_target
  repo_target="$(pwd)/target/"

  echo "=== CI CHECK TIMEOUT after ${TIMEOUT_SECS}s (root pid=${root_pid}, os=${os_name}) ===" >&2

  local desc_pids
  desc_pids="$(collect_descendants "$root_pid")"
  local detached_pids
  detached_pids="$(ps -eo pid=,args= 2>/dev/null | awk -v pat="$repo_target" 'index($0, pat) > 0 { print $1 }' || true)"

  local candidate_pids
  candidate_pids="$(printf '%s\n' $desc_pids $detached_pids | awk -v self="$$" 'NF && $1 != self && !seen[$1]++ { print $1 }')"

  echo "=== Active process snapshot ===" >&2
  if [ -n "$candidate_pids" ]; then
    ps -f -p "$(echo "$candidate_pids" | tr '\n' ',' | sed 's/,$//')" >&2 2>/dev/null || true
  fi

  local pid
  for pid in $candidate_pids; do
    if ! kill -0 "$pid" 2>/dev/null; then
      continue
    fi
    local args
    args="$(ps -p "$pid" -o args= 2>/dev/null || true)"
    case "$args" in
      *"$repo_target"*|*agent-wake*|*cargo*)
        ;;
      *)
        continue
        ;;
    esac

    echo "=== Diagnostics for pid=${pid}: ${args} ===" >&2
    if [ "$os_name" = "Linux" ]; then
      ps -Lp "$pid" -o tid,stat,wchan:32,comm >&2 2>/dev/null || true
      ls -la "/proc/${pid}/fd" >&2 2>/dev/null || true
      if command -v gdb >/dev/null 2>&1; then
        if sudo -n true 2>/dev/null; then
          timeout 30 sudo -n gdb -batch -ex "set pagination off" -ex "thread apply all bt" -p "$pid" >&2 2>&1 || true
        else
          timeout 30 gdb -batch -ex "set pagination off" -ex "thread apply all bt" -p "$pid" >&2 2>&1 || true
        fi
      else
        for t in "/proc/${pid}/task"/*; do
          [ -d "$t" ] || continue
          echo "--- thread $(basename "$t") syscall ---" >&2
          cat "${t}/syscall" >&2 2>/dev/null || true
        done
      fi
    elif [ "$os_name" = "Darwin" ]; then
      lsof -p "$pid" >&2 2>/dev/null || true
      if command -v sample >/dev/null 2>&1; then
        local sample_out
        sample_out="$(mktemp /tmp/ci-sample.XXXXXX)"
        sample "$pid" 1 -mayDie -file "$sample_out" >/dev/null 2>&1 || true
        cat "$sample_out" >&2 2>/dev/null || true
        rm -f "$sample_out"
      fi
    fi
  done

  echo "=== Terminating timed-out processes ===" >&2
  for pid in $candidate_pids; do
    kill -TERM "$pid" 2>/dev/null || true
  done
  sleep 2
  for pid in $candidate_pids; do
    kill -KILL "$pid" 2>/dev/null || true
  done
}

"$@" &
CHECK_PID=$!

elapsed=0
while kill -0 "$CHECK_PID" 2>/dev/null; do
  if [ "$elapsed" -ge "$TIMEOUT_SECS" ]; then
    capture_diagnostics "$CHECK_PID"
    wait "$CHECK_PID" 2>/dev/null || true
    exit 124
  fi
  sleep 1
  elapsed=$((elapsed + 1))
done

wait "$CHECK_PID"
