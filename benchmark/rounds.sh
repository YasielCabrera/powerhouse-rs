#!/usr/bin/env bash
# rounds.sh <own|pg|workers> <round>: every server once, with an empty store.
# The order turns with the round. For `workers`, `ts` has worker threads and
# `plain` is the same server without them.
set -u
store="$1"; round="$2"; here="$(cd "$(dirname "$0")" && pwd)"; failed=0
case "$store/$((round % 3))" in
  workers/0) sides="ts new plain" ;;
  workers/1) sides="new plain ts" ;;
  workers/*) sides="plain ts new" ;;
  */0) sides="ts new old" ;;
  */1) sides="new old ts" ;;
  *) sides="old ts new" ;;
esac
for side in $sides; do
  name="$store-$side-$round"; args=(); target=rust
  case "$side" in ts|plain) target=ts ;; esac
  unset REACTOR_WORKERS
  [ "$store/$side" = workers/ts ] && export REACTOR_WORKERS=auto
  if [ "$store" != own ]; then
    docker exec reactor-postgres createdb -U postgres "r_${side}"
    args=(--pg "postgres://postgres:postgres@localhost:5433/r_${side}")
  fi
  RUST_BIN="$here/bin/$side/ph-switchboard" timeout -k 5 600 node "$here/bench.mjs" "$target" "$name" "${args[@]}" > "$here/$name.log" 2>&1
  code=$?
  tail -n 1 "$here/$name.log" | cut -c 1-300
  if [ $code -ne 0 ]; then
    echo "$name ended with $code"; failed=1; mkdir -p "$here/results"
    { echo "exit $code"; tail -n 20 "$here/$name.log"; tail -n 20 "$here/work/$name/server.log"; } > "$here/results/$name.failed.txt"
    pkill -KILL -f switchboard; sleep 2
  fi
  sleep 5
done
exit $failed
