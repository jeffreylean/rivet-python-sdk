#!/bin/bash
# Usage: engine-lock.sh <command> [args...]
# Runs <command> while holding the machine-wide engine lock, because every local Rivet engine
# binds the same ports (6420 and 6421). Waits while another live process holds the lock, takes
# over a lock whose holder died, and refuses to run when something outside the lock already
# serves port 6420. A host stops the engine it started only when its actors stop within the
# 4-second local shutdown cap; past it the host exits first, and on macOS the engine outlives it.
# So when the command ends, an engine it started is stopped by PID. RIVETKIT_ENGINE_LOCK names
# the lock directory.
LOCK=${RIVETKIT_ENGINE_LOCK:-/tmp/rivetkit-engine.lock}
if [ $# -eq 0 ]; then
	echo "usage: engine-lock.sh <command> [args...]" >&2
	exit 2
fi
while ! mkdir "$LOCK" 2>/dev/null; do
	if [ -f "$LOCK/pid" ] && ! kill -0 "$(cat "$LOCK/pid")" 2>/dev/null; then
		rm -f "$LOCK/pid"
		rmdir "$LOCK" 2>/dev/null
		continue
	fi
	echo "waiting for the engine lock $LOCK held by $(cat "$LOCK/pid" 2>/dev/null)" >&2
	sleep 10
done
echo $$ >"$LOCK/pid"
OWN_PORT=0
release() {
	local engine
	engine=$(lsof -nP -t -iTCP:6420 -sTCP:LISTEN 2>/dev/null | head -1)
	if [ "$OWN_PORT" = 1 ] && [ -n "$engine" ] && ps -o command= -p "$engine" | grep -q rivet-engine; then
		kill "$engine"
		for _ in $(seq 1 20); do
			kill -0 "$engine" 2>/dev/null || break
			sleep 0.5
		done
	fi
	rm -f "$LOCK/pid"
	rmdir "$LOCK" 2>/dev/null
}
trap release EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if lsof -nP -iTCP:6420 -sTCP:LISTEN >/dev/null 2>&1; then
	echo "refusing: port 6420 is already served outside the engine lock:" >&2
	lsof -nP -iTCP:6420 -sTCP:LISTEN >&2
	exit 3
fi
OWN_PORT=1
"$@"
