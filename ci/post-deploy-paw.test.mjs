import test from "node:test";
import assert from "node:assert/strict";
import { endpointFor, overallStatus, parseEnvironments, parseMcpMessages } from "./post-deploy-paw.mjs";

test("environment config parses unique named HTTP targets", () => {
  const environments = parseEnvironments(JSON.stringify([
    { name: "dev-1", url: "http://127.0.0.1:18080/paw/" },
    { name: "stable", url: "https://example.com/paw/?x=1" },
  ]));
  assert.deepEqual(environments, [
    { name: "dev-1", url: "http://127.0.0.1:18080/paw/" },
    { name: "stable", url: "https://example.com/paw/?x=1" },
  ]);
});

test("environment config rejects malformed and ambiguous targets", () => {
  const invalid = [
    ["not-json", /valid JSON/],
    ["{}", /non-empty array/],
    ["[]", /non-empty array/],
    [[null], /must be an object/],
    [[{ name: "bad name", url: "http://example.com" }], /invalid name/],
    [[{ name: "dev", url: "not-a-url" }], /invalid URL/],
    [[{ name: "dev", url: "file:///tmp/paw" }], /must be HTTP/],
    [[{ name: "dev", url: "http://user:pass@example.com" }], /without credentials/],
    [[{ name: "dev", url: "http://example.com/#fragment" }], /without credentials or a fragment/],
    [[{ name: "dev", url: "http://one.example" }, { name: "dev", url: "http://two.example" }], /duplicate environment name/],
  ];
  for (const [value, expected] of invalid) {
    const raw = typeof value === "string" ? value : JSON.stringify(value);
    assert.throws(() => parseEnvironments(raw), expected, raw);
  }
});

test("MCP parser accepts a plain JSON-RPC response", () => {
  const message = { jsonrpc: "2.0", id: 7, result: { content: [{ text: "{}" }] } };
  assert.deepEqual(parseMcpMessages(JSON.stringify(message), 7), [message]);
  assert.deepEqual(parseMcpMessages(JSON.stringify(message), 8), []);
});

test("MCP parser collects matching SSE data and ignores malformed blocks", () => {
  const one = { jsonrpc: "2.0", id: 3, result: { ok: true } };
  const two = { jsonrpc: "2.0", id: 4, result: { ok: false } };
  const raw = [
    "event: message",
    `data: ${JSON.stringify(one)}`,
    "",
    "data: {not-json}",
    "",
    `data: ${JSON.stringify(two)}`,
    "",
  ].join("\r\n");
  assert.deepEqual(parseMcpMessages(raw, 4), [two]);
  assert.deepEqual(parseMcpMessages(raw), [one, two]);
  assert.deepEqual(parseMcpMessages(null), []);
});

test("MCP parser joins multiline SSE data fields", () => {
  const raw = "data: {\"jsonrpc\":\"2.0\",\"id\":9,\ndata: \"result\":{\"ok\":true}}\n\n";
  assert.deepEqual(parseMcpMessages(raw, 9), [{ jsonrpc: "2.0", id: 9, result: { ok: true } }]);
});

test("deployment endpoints derive from the origin, not a page subpath", () => {
  assert.equal(endpointFor("http://example.com/paw/?g=x", "/config"), "http://example.com/config");
  assert.equal(endpointFor("https://example.com/paw/", "/mcp"), "https://example.com/mcp");
});

test("aggregate status fails on an environment or required check failure", () => {
  assert.equal(overallStatus([{ status: "passed", checks: [{ status: "passed" }, { status: "limited" }] }]), "passed");
  assert.equal(overallStatus([{ status: "failed", checks: [] }]), "failed");
  assert.equal(overallStatus([{ status: "running", checks: [{ status: "failed" }] }]), "failed");
  assert.equal(overallStatus([{ status: "passed", checks: [{ status: "limited" }] }, { status: "failed", checks: [] }]), "failed");
});
