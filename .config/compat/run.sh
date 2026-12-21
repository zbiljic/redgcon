#!/usr/bin/env bash
# Checks the example server with redis-cli and redis-benchmark in Docker.
# It builds an image with the server and an official Redis release and runs
# check.sh in it, so neither tool has to be installed on the host.
set -euo pipefail

root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
image="redgcon-compat"

if ! docker info >/dev/null 2>&1; then
	echo "compat: Docker is not running; start Docker Desktop and retry" >&2
	exit 1
fi

# Run the image this build made, by ID: another tree's run can retag it.
id="$(docker build --quiet --file "$root/.config/compat/Dockerfile" --tag "$image" "$root")"
exec docker run --rm "$id"
