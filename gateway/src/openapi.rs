use serde_json::{json, Value};

pub const SCALAR_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>chorux-gateway API Reference</title>
  <style>body { margin: 0; background: #0f1117; }</style>
</head>
<body>
  <script id="api-reference" data-url="openapi.json" data-configuration='{"theme":"kepler","darkMode":true}'></script>
  <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference"></script>
</body>
</html>"#;

pub fn openapi_spec() -> Value {
    let version = env!("CHORUX_BUILD_VERSION");
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "chorux-gateway multi-universe API",
            "version": version,
            "description": "Consolidated multi-universe HTTP, SSE, and Streamable HTTP MCP gateway backed by a realtime Redis plane directory (no static JSON, HA-ready)."
        },
        "paths": {
            "/health": {
                "get": {
                    "tags": ["Health"],
                    "summary": "Gateway health and active plane count",
                    "responses": { "200": { "description": "Healthy", "content": { "application/json": { "schema": { "type": "object" } } } } }
                }
            },
            "/openapi.json": {
                "get": {
                    "tags": ["Discovery"],
                    "summary": "OpenAPI 3.1 specification",
                    "responses": { "200": { "description": "OpenAPI 3.1 JSON", "content": { "application/json": { "schema": { "type": "object" } } } } }
                }
            },
            "/v3/api-docs": {
                "get": {
                    "tags": ["Discovery"],
                    "summary": "OpenAPI 3.1 specification (alias)",
                    "responses": { "200": { "description": "OpenAPI 3.1 JSON", "content": { "application/json": { "schema": { "type": "object" } } } } }
                }
            },
            "/docs": {
                "get": {
                    "tags": ["Discovery"],
                    "summary": "Interactive Scalar API explorer",
                    "responses": { "200": { "description": "HTML documentation page", "content": { "text/html": { "schema": { "type": "string" } } } } }
                }
            },
            "/planes": {
                "get": {
                    "tags": ["Directory"],
                    "summary": "List live planes from centralised Redis directory + bootstrap config",
                    "responses": { "200": { "description": "Live planes list", "content": { "application/json": { "schema": { "$ref": "#/components/schemas/PlanesResponse" } } } } }
                },
                "post": {
                    "tags": ["Directory"],
                    "summary": "Register or update a plane in the centralised Redis directory (realtime, zero restart)",
                    "requestBody": {
                        "required": true,
                        "content": { "application/json": { "schema": { "$ref": "#/components/schemas/RegisterPlaneRequest" } } }
                    },
                    "responses": {
                        "200": { "description": "Plane registered" },
                        "400": { "description": "Illegal plane name or base URL" },
                        "503": { "description": "Redis directory not configured" }
                    }
                }
            },
            "/planes/{plane}": {
                "delete": {
                    "tags": ["Directory"],
                    "summary": "Remove a manually registered plane from the centralised Redis directory",
                    "parameters": [{ "name": "plane", "in": "path", "required": true, "schema": { "type": "string" } }],
                    "responses": {
                        "200": { "description": "Plane removed" },
                        "503": { "description": "Redis directory not configured" }
                    }
                }
            },
            "/rooms": {
                "get": {
                    "tags": ["Consolidated"],
                    "summary": "Aggregated live rooms across every discovered plane",
                    "responses": { "200": { "description": "Multi-plane rooms snapshot", "content": { "application/json": { "schema": { "type": "object" } } } } }
                }
            },
            "/namespace": {
                "get": {
                    "tags": ["Consolidated"],
                    "summary": "Aggregated namespace entries across every discovered plane",
                    "responses": { "200": { "description": "Multi-plane namespace snapshot", "content": { "application/json": { "schema": { "type": "object" } } } } }
                }
            },
            "/mcp": {
                "post": {
                    "tags": ["MCP"],
                    "summary": "Consolidated multi-universe Streamable HTTP MCP endpoint (universe parameter on every tool)",
                    "responses": { "200": { "description": "JSON-RPC response" }, "400": { "description": "Transport or session refusal" } }
                },
                "delete": {
                    "tags": ["MCP"],
                    "summary": "End gateway MCP session and release held seats in every universe",
                    "responses": { "200": { "description": "Session closed" } }
                }
            },
            "/u/{universe}/mcp": {
                "post": {
                    "tags": ["Per-Universe"],
                    "summary": "Pinned-universe Streamable HTTP MCP door for stock clients",
                    "parameters": [{ "name": "universe", "in": "path", "required": true, "schema": { "type": "string" } }],
                    "responses": { "200": { "description": "JSON-RPC response" }, "404": { "description": "Unknown universe" } }
                },
                "delete": {
                    "tags": ["Per-Universe"],
                    "summary": "End pinned-universe MCP session",
                    "parameters": [{ "name": "universe", "in": "path", "required": true, "schema": { "type": "string" } }],
                    "responses": { "200": { "description": "Session closed" } }
                }
            },
            "/u/{universe}/rooms/events.stream": {
                "get": {
                    "tags": ["Per-Universe"],
                    "summary": "Verbatim room-directory SSE stream proxy for one universe",
                    "parameters": [
                        { "name": "universe", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": { "200": { "description": "SSE stream", "content": { "text/event-stream": { "schema": { "type": "string" } } } } }
                }
            },
            "/u/{universe}/rooms/{group}/events.stream": {
                "get": {
                    "tags": ["Per-Universe"],
                    "summary": "Verbatim SSE event stream proxy for one room on one universe",
                    "parameters": [
                        { "name": "universe", "in": "path", "required": true, "schema": { "type": "string" } },
                        { "name": "group", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": { "200": { "description": "SSE stream", "content": { "text/event-stream": { "schema": { "type": "string" } } } } }
                }
            },
            "/u/{universe}/{path}": {
                "get": {
                    "tags": ["Per-Universe"],
                    "summary": "HTTP GET pass-through to a plane daemon (rooms, namespace, schedules, .well-known, openapi.json, docs)",
                    "parameters": [
                        { "name": "universe", "in": "path", "required": true, "schema": { "type": "string" } },
                        { "name": "path", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": { "200": { "description": "Upstream response" }, "404": { "description": "Unknown universe" } }
                }
            }
        },
        "components": {
            "schemas": {
                "PlaneEntry": {
                    "type": "object",
                    "properties": {
                        "plane": { "type": "string" },
                        "base": { "type": "string" },
                        "version": { "type": ["string", "null"] },
                        "rooms": { "type": ["integer", "null"] },
                        "occupants": { "type": ["integer", "null"] },
                        "source": { "type": "string" },
                        "updatedAt": { "type": ["string", "null"] }
                    },
                    "required": ["plane", "base", "source"]
                },
                "PlanesResponse": {
                    "type": "object",
                    "properties": {
                        "planes": { "type": "array", "items": { "$ref": "#/components/schemas/PlaneEntry" } },
                        "redisConfigured": { "type": "boolean" }
                    },
                    "required": ["planes", "redisConfigured"]
                },
                "RegisterPlaneRequest": {
                    "type": "object",
                    "properties": {
                        "plane": { "type": "string" },
                        "base": { "type": "string" }
                    },
                    "required": ["plane", "base"]
                }
            }
        }
    })
}
