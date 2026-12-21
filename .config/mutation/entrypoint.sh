#!/bin/sh
# Runs inside the mutation container. /src is the repository, mounted
# read-only; gomu works on a copy so its overlays and history never touch it.
# Reports and the incremental history are kept in /out between runs.
set -eu

mkdir -p /work
tar -C /src --exclude=./.bin --exclude=./.cache --exclude=./docs -cf - . | tar -C /work --no-same-owner -xf -
cd /work

if [ -f /out/.gomu_history.json ]; then
	cp /out/.gomu_history.json .
fi

# Reports left from an earlier run would read as this run's.
rm -f /out/mutation-report.json /out/mutation-report.html /out/mutation-report.txt

status=0
gomu run "$@" || status=$?

for f in .gomu_history.json mutation-report.json mutation-report.html mutation-report.txt; do
	if [ -f "$f" ]; then
		cp "$f" /out/
	fi
done

exit "$status"
