// Runs inside the image of the Dockerfile next to it: starts examples/rest and
// checks that the official @upstash/redis client gets from it what it gets
// from Redis.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { after, before, beforeEach, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { Redis } from "@upstash/redis";

const url = "http://127.0.0.1:8080";
const token = randomBytes(32).toString("hex");
let server;

before(async () => {
  server = spawn("/usr/local/bin/redgcon-rest", ["-addr", "127.0.0.1:6380", "-http", "127.0.0.1:8080"], {
    env: { REDGCON_REST_TOKEN: token },
    stdio: "inherit",
  });
  // Wait up to 10 seconds for the server to answer.
  for (const deadline = Date.now() + 10_000; ; await sleep(50)) {
    try {
      await fetch(url, { signal: AbortSignal.timeout(1000) });
      return;
    } catch (err) {
      if (Date.now() > deadline) throw new Error("the server did not answer within 10 seconds", { cause: err });
    }
  }
});

after(() => server.kill());

beforeEach(async () => {
  await new Redis({ url, token }).flushdb();
});

// With default options the client sends commands to /pipeline and asks for
// base64. Set and get must work without either too.
const options = {
  "default options": {},
  "no automatic pipelining": { enableAutoPipelining: false },
  "base64 responses": { responseEncoding: "base64" },
  "plain responses": { responseEncoding: false },
  "plain responses without automatic pipelining": { responseEncoding: false, enableAutoPipelining: false },
};
for (const [name, opts] of Object.entries(options)) {
  test(`set and get with ${name}`, async () => {
    const redis = new Redis({ url, token, ...opts });
    const values = {
      string: "hello",
      number: 42,
      fraction: 1.5,
      object: { a: 1, b: [true, null, "x"] },
      boolean: true,
      unicode: "žluťoučký 😀 \u0000 \"quoted\"\n",
      ok: "OK",
      empty: "",
    };
    for (const [key, value] of Object.entries(values)) {
      assert.equal(await redis.set(key, value), "OK", key);
      assert.deepEqual(await redis.get(key), value, key);
    }
    assert.equal(await redis.get("missing"), null);
  });
}

test("expiry", async () => {
  const redis = new Redis({ url, token });
  assert.equal(await redis.set("k", "v", { ex: 100 }), "OK");
  const ttl = await redis.ttl("k");
  assert.ok(ttl > 90 && ttl <= 100, `ttl is ${ttl}`);
  assert.equal(await redis.expire("k", 1000), 1);
  assert.ok((await redis.ttl("k")) > 900);
  assert.equal(await redis.ttl("missing"), -2);
});

test("incr, exists, del and dbsize", async () => {
  const redis = new Redis({ url, token });
  assert.equal(await redis.incr("n"), 1);
  assert.equal(await redis.incr("n"), 2);
  assert.equal(await redis.set("k", "v"), "OK");
  assert.equal(await redis.dbsize(), 2);
  assert.equal(await redis.exists("n", "k", "missing"), 2);
  assert.equal(await redis.del("n", "k", "missing"), 2);
  assert.equal(await redis.dbsize(), 0);
});

test("calls made at once", async () => {
  const redis = new Redis({ url, token });
  const got = await Promise.all([
    redis.set("a", "1a"),
    redis.incr("n"),
    redis.get("a"),
    redis.incr("n"),
    redis.get("missing"),
  ]);
  assert.deepEqual(got, ["OK", 1, "1a", 2, null]);
});

test("a pipeline with an error", async () => {
  const redis = new Redis({ url, token });
  const got = await redis.pipeline().set("k", "text").incr("k").get("k").exec({ keepErrors: true });
  assert.equal(got.length, 3);
  assert.equal(got[0].result, "OK");
  assert.match(got[1].error, /ERR value is not an integer or out of range/);
  assert.equal(got[2].result, "text");
  assert.equal(got[2].error, undefined);
});

test("errors", async () => {
  const redis = new Redis({ url, token });
  await redis.set("k", "text");
  await assert.rejects(redis.incr("k"), /ERR value is not an integer or out of range/);
  for (const enableAutoPipelining of [true, false]) {
    const wrong = new Redis({ url, token: "wrong", enableAutoPipelining });
    await assert.rejects(wrong.get("k"), /WRONGPASS/);
  }
});
