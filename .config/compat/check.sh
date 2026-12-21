#!/usr/bin/env bash
# Runs inside the compat image (.config/compat/Dockerfile): starts the
# example server and checks that redis-cli and redis-benchmark from an
# official Redis release get the replies Redis would give. redis-cli prints
# raw replies because its output is not a terminal. Exits 1 on the first
# mismatch, printing what was expected and what came back.
set -euo pipefail

port=6380
redgcon-server -addr "127.0.0.1:$port" &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT

# Wait up to 10 seconds for the server to answer. Each try has its own
# timeout, so a server that accepts but never replies can't stall the wait.
deadline=$((SECONDS + 10))
while :; do
	if [ "$(timeout 1 redis-cli -p "$port" PING 2>/dev/null || true)" = PONG ]; then
		break
	fi
	if ((SECONDS >= deadline)); then
		echo "FAIL server did not answer PING within 10 seconds" >&2
		exit 1
	fi
	sleep 0.1
done

# fail prints a failed check with what was expected and what came back.
fail() {
	echo "FAIL $1"
	echo "  expected: $2"
	echo "  actual:   $3"
	exit 1
}

# expect runs a command and checks its output, without trailing newlines,
# is want.
expect() {
	local want="$1" got
	shift
	got="$("$@" 2>&1)" || fail "$*" "$want (exit 0)" "$got (exit $?)"
	if [ "$got" != "$want" ]; then
		fail "$*" "$want" "$got"
	fi
	echo "ok   $*"
}

cli=(redis-cli -p "$port")
expect OK "${cli[@]}" SET k v
expect v "${cli[@]}" GET k
expect 1 "${cli[@]}" INCR n
expect 2 "${cli[@]}" INCR n
expect "" "${cli[@]}" GET missing
expect v redis-cli -3 -p "$port" GET k
expect 0 redis-cli -n 1 -p "$port" DBSIZE
expect "ERR value is not an integer or out of range" "${cli[@]}" INCR k

count="$("${cli[@]}" COMMAND COUNT)"
if ! [[ $count =~ ^[1-9][0-9]*$ ]]; then
	fail "COMMAND COUNT" "a positive integer" "$count"
fi
echo "ok   ${cli[*]} COMMAND COUNT ($count)"

out="$(printf 'SET a 1\r\nGET a\r\n' | "${cli[@]}" --pipe 2>&1)" || fail "--pipe" "exit 0" "$out (exit $?)"
last="$(tail -n 1 <<<"$out")"
if [ "$last" != "errors: 0, replies: 2" ]; then
	fail "--pipe" "errors: 0, replies: 2" "$last"
fi
echo "ok   ${cli[*]} --pipe"

# bench runs redis-benchmark with --csv and checks it has a row with a rate
# above 0 for each test in tests and no error. It warns that it could not
# read the server's CONFIG, which the example server doesn't have; that
# line is left out.
bench() {
	local tests="$1" out rows test rate
	shift
	out="$(redis-benchmark "$@" --csv 2>&1)" || fail "redis-benchmark $*" "exit 0" "$out (exit $?)"
	out="$(grep -v '^WARNING: Could not fetch server CONFIG$' <<<"$out" || true)"
	if grep -E 'ERR|Error' <<<"$out" >/dev/null; then
		fail "redis-benchmark $*" "no error" "$out"
	fi
	rows="$(grep -c '^"[A-Z_]*","' <<<"$out" || true)"
	for test in $tests; do
		rate="$(awk -F'"' -v t="$test" '$2 == t { print $4 }' <<<"$out")"
		if ! awk -v r="$rate" 'BEGIN { exit !(r + 0 > 0) }'; then
			fail "redis-benchmark $* ($test)" "a rate above 0" "${rate:-no row} in: $out"
		fi
	done
	echo "ok   redis-benchmark $* ($rows tests)"
}

bench "PING_INLINE PING_MBULK SET GET INCR" -p "$port" -t ping,set,get,incr -n 100000 -c 50 -P 16
bench "PING_INLINE PING_MBULK GET" -3 -p "$port" -t ping,get -n 10000 -c 1

echo "compat: all checks passed"
