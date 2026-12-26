#!/usr/bin/env bash
# Checks the example servers with official clients in Docker, so none of them
# has to be installed on the host: examples/server with redis-cli and
# redis-benchmark (check.sh), and examples/rest with the Upstash client
# (upstash/check.mjs).
set -euo pipefail

root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"

if ! docker info >/dev/null 2>&1; then
	echo "compat: Docker is not running; start Docker Desktop and retry" >&2
	exit 1
fi

# check builds the image of a Dockerfile and runs it, by ID: another tree's
# run can retag it.
check() {
	local id
	id="$(docker build --quiet --file "$root/.config/compat/$1" --tag "$2" "$root")"
	docker run --rm "$id"
}

check Dockerfile redgcon-compat
check upstash/Dockerfile redgcon-compat-upstash
