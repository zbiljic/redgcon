#!/usr/bin/env bash
# Runs gomu mutation testing in a Docker container with CPU, memory and
# process limits. Arguments are passed to `gomu run`, after
# --incremental=false: gomu's incremental mode diffs against main and skips
# a branch that changed only tests. Pass --incremental=true to opt in; it
# needs .git to be a directory, so it doesn't work from a git worktree.
#
# Don't run gomu on the host. When a test times out, gomu v0.3.0 kills only
# `go test` and not the test binary, so a mutant that loops forever keeps
# using CPU and memory (it crashed a 10-core, 32 GB Mac). Here the container
# caps the damage, --init reaps orphans, and -timeout makes each test binary
# stop itself soon after gomu gives up on it.
#
# Environment:
#   MUTATION_CPUS     CPUs for the container (default 2)
#   MUTATION_MEMORY   memory for the container, no swap (default 2g)
#   MUTATION_WORKERS  gomu workers (default MUTATION_CPUS)
#   MUTATION_TIMEOUT  seconds per mutant test run (default 30); gomu's
#                     --timeout and go test's -timeout can't be passed, so
#                     the two deadlines stay in step
set -euo pipefail

root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
image="redgcon-mutation"
cpus="${MUTATION_CPUS:-2}"
memory="${MUTATION_MEMORY:-2g}"
workers="${MUTATION_WORKERS:-$cpus}"
timeout="${MUTATION_TIMEOUT:-30}"
out="$root/.cache/mutation"

if ! [[ $timeout =~ ^[1-9][0-9]*$ ]]; then
	echo "mutation: MUTATION_TIMEOUT must be a whole number of seconds above 0" >&2
	exit 2
fi
for arg in "$@"; do
	case "$arg" in
	-timeout | -timeout=* | --timeout | --timeout=* | -test.timeout | -test.timeout=* | --test.timeout | --test.timeout=*)
		echo "mutation: set MUTATION_TIMEOUT instead of passing $arg" >&2
		exit 2
		;;
	esac
done

if ! docker info >/dev/null 2>&1; then
	echo "mutation: Docker is not running; start Docker Desktop and retry" >&2
	exit 1
fi

docker build --quiet --tag "$image" "$root/.config/mutation" >/dev/null
mkdir -p "$out"

tty=--tty=false
if [ -t 1 ]; then
	tty=--tty=true
fi

# TINI_KILL_PROCESS_GROUP makes Ctrl-C reach gomu and its tests, not only the
# entrypoint shell. The fixed name keeps a second run from starting while one
# is live, and lets `docker stop redgcon-mutation` reach a run whose client
# was killed.
exec docker run --rm --init "$tty" --name redgcon-mutation \
	--env TINI_KILL_PROCESS_GROUP=1 \
	--cpus "$cpus" --cpu-shares 256 \
	--memory "$memory" --memory-swap "$memory" \
	--pids-limit 512 \
	--env GOTOOLCHAIN=local \
	--env GOFLAGS="-timeout=$((timeout + 10))s" \
	--mount type=bind,src="$root",dst=/src,readonly \
	--mount type=bind,src="$out",dst=/out \
	--mount type=volume,src=redgcon-mutation-gomod,dst=/go/pkg/mod \
	--mount type=volume,src=redgcon-mutation-gocache,dst=/root/.cache/go-build \
	"$image" --incremental=false --workers "$workers" --timeout "$timeout" "$@"
