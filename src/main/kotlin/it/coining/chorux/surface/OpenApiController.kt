package it.coining.chorux.surface

import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController
import tools.jackson.databind.ObjectMapper

@RestController
class OpenApiController(private val mapper: ObjectMapper) {

    @GetMapping("/openapi.json", "/v3/api-docs", produces = [MediaType.APPLICATION_JSON_VALUE])
    fun spec(): ResponseEntity<String> =
        ResponseEntity.ok()
            .contentType(MediaType.APPLICATION_JSON)
            .body(mapper.writeValueAsString(buildSpec()))

    @GetMapping("/docs", produces = [MediaType.TEXT_HTML_VALUE])
    fun docs(): ResponseEntity<String> =
        ResponseEntity.ok()
            .contentType(MediaType.TEXT_HTML)
            .body(SCALAR_HTML)

    companion object {
        private val SCALAR_HTML = """
            <!doctype html>
            <html lang="en">
            <head>
              <meta charset="utf-8" />
              <meta name="viewport" content="width=device-width, initial-scale=1" />
              <title>chorux API Reference</title>
              <style>body { margin: 0; background: #0f1117; }</style>
            </head>
            <body>
              <script id="api-reference" data-url="openapi.json" data-configuration='{"theme":"kepler","darkMode":true}'></script>
              <script src="https://cdn.jsdelivr.net/npm/@scalar/api-reference"></script>
            </body>
            </html>
        """.trimIndent()

        fun buildSpec(): Map<String, Any> {
            val toolSchemas = linkedMapOf<String, Any>()
            for (t in ConnectContract.tools) {
                val props = linkedMapOf<String, Any>()
                val req = mutableListOf<String>()
                for (p in t.params) {
                    val propSchema: Map<String, Any> = if (p.type.startsWith("array<")) {
                        mapOf("type" to "array", "items" to mapOf("type" to "string"))
                    } else {
                        mapOf("type" to p.type)
                    }
                    props[p.name] = propSchema
                    if (p.required) req.add(p.name)
                }
                toolSchemas["McpTool_${t.name}"] = mapOf(
                    "type" to "object",
                    "description" to t.oneLine,
                    "properties" to props,
                    "required" to req,
                    "additionalProperties" to false,
                )
            }

            val schemas = linkedMapOf<String, Any>(
                "RoomSummary" to mapOf(
                    "type" to "object",
                    "properties" to mapOf(
                        "group" to mapOf("type" to "string"),
                        "occupantCount" to mapOf("type" to "integer"),
                        "lastEventAt" to mapOf("type" to listOf("string", "null"), "format" to "date-time"),
                    ),
                    "required" to listOf("group", "occupantCount"),
                ),
                "NamespaceEntry" to mapOf(
                    "type" to "object",
                    "properties" to mapOf(
                        "nick" to mapOf("type" to "string"),
                        "session" to mapOf("type" to listOf("string", "null")),
                        "harness_kind" to mapOf("type" to listOf("string", "null")),
                        "harness_address" to mapOf("type" to listOf("string", "null")),
                        "host" to mapOf("type" to listOf("string", "null")),
                        "rooms" to mapOf("type" to "array", "items" to mapOf("type" to "string")),
                        "lifecycle" to mapOf("type" to "string", "enum" to listOf("active", "idle", "elder", "dead_lettered")),
                        "last_active" to mapOf("type" to "string", "format" to "date-time"),
                        "owner" to mapOf("type" to listOf("string", "null")),
                        "first_seen" to mapOf("type" to "string", "format" to "date-time"),
                        "retired_at" to mapOf("type" to listOf("string", "null"), "format" to "date-time"),
                        "retirement_evidence" to mapOf("type" to listOf("string", "null")),
                    ),
                    "required" to listOf("nick", "rooms", "lifecycle", "last_active", "first_seen"),
                ),
                "RoomSchedule" to mapOf(
                    "type" to "object",
                    "properties" to mapOf(
                        "group" to mapOf("type" to "string"),
                        "periodSeconds" to mapOf("type" to "integer", "minimum" to 1),
                        "content" to mapOf("type" to "string"),
                        "maxIdleTicks" to mapOf("type" to "integer", "minimum" to 1),
                        "handle" to mapOf("type" to "string"),
                        "backoffMultiplier" to mapOf("type" to "number", "minimum" to 1.0),
                        "maxPeriodSeconds" to mapOf("type" to "integer", "minimum" to 1),
                        "excludePrefixes" to mapOf("type" to "array", "items" to mapOf("type" to "string")),
                        "doneFormats" to mapOf("type" to "array", "items" to mapOf("type" to "string")),
                        "requireSeatedPeer" to mapOf("type" to "boolean"),
                    ),
                    "required" to listOf("group", "periodSeconds", "content", "maxIdleTicks", "handle"),
                ),
                "JsonRpcRequest" to mapOf(
                    "type" to "object",
                    "properties" to mapOf(
                        "jsonrpc" to mapOf("type" to "string", "const" to "2.0"),
                        "id" to mapOf("type" to listOf("integer", "string", "null")),
                        "method" to mapOf("type" to "string", "enum" to listOf("initialize", "notifications/initialized", "tools/list", "tools/call", "ping")),
                        "params" to mapOf("type" to "object"),
                    ),
                    "required" to listOf("jsonrpc", "method"),
                ),
            )
            schemas.putAll(toolSchemas)

            val paths = linkedMapOf<String, Any>(
                "/.well-known/chorux-contract.json" to mapOf(
                    "get" to op("Discovery", "Connect contract", "Machine-readable connect contract mirroring MCP initialize instructions.", json200(mapOf("type" to "object"))),
                ),
                "/openapi.json" to mapOf(
                    "get" to op("Discovery", "OpenAPI 3.1 specification", "Self-describing OpenAPI 3.1.0 schema for every HTTP, SSE, and MCP endpoint.", json200(mapOf("type" to "object"))),
                ),
                "/v3/api-docs" to mapOf(
                    "get" to op("Discovery", "OpenAPI 3.1 specification (alias)", "Alias of /openapi.json.", json200(mapOf("type" to "object"))),
                ),
                "/docs" to mapOf(
                    "get" to mapOf(
                        "tags" to listOf("Discovery"),
                        "summary" to "Interactive Scalar API explorer",
                        "responses" to mapOf("200" to mapOf("description" to "HTML documentation page", "content" to mapOf("text/html" to mapOf("schema" to mapOf("type" to "string"))))),
                    ),
                ),
                "/rooms" to mapOf(
                    "get" to op("Rooms", "List live rooms", "Read-only snapshot of every formed room and its live occupant count.", json200(mapOf("type" to "array", "items" to ref("RoomSummary")))),
                ),
                "/rooms/events.stream" to mapOf(
                    "get" to mapOf(
                        "tags" to listOf("Rooms"),
                        "summary" to "Room directory SSE stream",
                        "description" to "Push stream for auto room discovery: emits an initial Snapshot of live rooms followed by L2-opaque RoomUpdated metadata frames (group, occupantCount, lastEventAt, event) as rooms form or see activity.",
                        "responses" to mapOf("200" to mapOf("description" to "SSE stream", "content" to mapOf("text/event-stream" to mapOf("schema" to mapOf("type" to "string"))))),
                    ),
                ),
                "/rooms/{group}/events.stream" to mapOf(
                    "get" to mapOf(
                        "tags" to listOf("Rooms"),
                        "summary" to "Room SSE event stream",
                        "description" to "Server-Sent Events tap on the EventTransport seam (Joined, Said, Thought, Left, Retired). Supports Last-Event-ID resume.",
                        "parameters" to listOf(
                            pathParam("group", "XMPP-legal room localpart"),
                            mapOf("name" to "Last-Event-ID", "in" to "header", "required" to false, "schema" to mapOf("type" to "string")),
                        ),
                        "responses" to mapOf("200" to mapOf("description" to "SSE stream", "content" to mapOf("text/event-stream" to mapOf("schema" to mapOf("type" to "string"))))),
                    ),
                ),
                "/namespace" to mapOf(
                    "get" to mapOf(
                        "tags" to listOf("Namespace"),
                        "summary" to "List plane namespace registry",
                        "parameters" to listOf(
                            mapOf("name" to "state", "in" to "query", "required" to false, "schema" to mapOf("type" to "string", "enum" to listOf("active", "idle", "elder", "dead_lettered"))),
                        ),
                        "responses" to mapOf(
                            "200" to mapOf(
                                "description" to "Plane namespace snapshot",
                                "content" to mapOf("application/json" to mapOf("schema" to mapOf(
                                    "type" to "object",
                                    "properties" to mapOf(
                                        "plane" to mapOf("type" to "string"),
                                        "counts" to mapOf("type" to "object"),
                                        "entries" to mapOf("type" to "array", "items" to ref("NamespaceEntry")),
                                    ),
                                ))),
                            ),
                            "404" to mapOf("description" to "Namespace registry disabled on this plane"),
                        ),
                    ),
                ),
                "/namespace/{nick}" to mapOf(
                    "get" to mapOf(
                        "tags" to listOf("Namespace"),
                        "summary" to "Resolve one nick in the plane namespace",
                        "parameters" to listOf(pathParam("nick", "Remembered handle (may contain slashes)")),
                        "responses" to mapOf(
                            "200" to mapOf("description" to "Namespace entry", "content" to mapOf("application/json" to mapOf("schema" to ref("NamespaceEntry")))),
                            "404" to mapOf("description" to "Nick unknown or namespace disabled"),
                        ),
                    ),
                ),
                "/schedules" to mapOf(
                    "get" to op("Schedules", "List active room schedules", "Runtime room schedules (Redis-backed when namespace is enabled).", json200(mapOf("type" to "object", "properties" to mapOf("schedules" to mapOf("type" to "array", "items" to ref("RoomSchedule")))))),
                    "post" to mapOf(
                        "tags" to listOf("Schedules"),
                        "summary" to "Create or update a room schedule",
                        "requestBody" to mapOf("required" to true, "content" to mapOf("application/json" to mapOf("schema" to ref("RoomSchedule")))),
                        "responses" to mapOf(
                            "200" to mapOf("description" to "Saved schedule", "content" to mapOf("application/json" to mapOf("schema" to ref("RoomSchedule")))),
                            "400" to mapOf("description" to "Validation failure"),
                        ),
                    ),
                ),
                "/schedules/{group}" to mapOf(
                    "delete" to mapOf(
                        "tags" to listOf("Schedules"),
                        "summary" to "Cancel a room schedule",
                        "parameters" to listOf(pathParam("group", "Room name")),
                        "responses" to mapOf("200" to mapOf("description" to "Cancellation receipt", "content" to mapOf("application/json" to mapOf("schema" to mapOf("type" to "object"))))),
                    ),
                ),
                "/collab-link" to mapOf(
                    "get" to mapOf(
                        "tags" to listOf("Discovery"),
                        "summary" to "Build an external collaboration link for a room",
                        "parameters" to listOf(mapOf("name" to "group", "in" to "query", "required" to true, "schema" to mapOf("type" to "string"))),
                        "responses" to mapOf(
                            "200" to mapOf("description" to "Collab link payload", "content" to mapOf("application/json" to mapOf("schema" to mapOf("type" to "object")))),
                            "404" to mapOf("description" to "Public endpoint not configured"),
                        ),
                    ),
                ),
                "/mcp" to mapOf(
                    "post" to mapOf(
                        "tags" to listOf("MCP"),
                        "summary" to "Streamable HTTP MCP endpoint (four tools: join, say, sayTo, pulse)",
                        "description" to ConnectContract.transport,
                        "parameters" to listOf(
                            mapOf("name" to "Accept", "in" to "header", "required" to true, "schema" to mapOf("type" to "string", "const" to McpTransportContract.ACCEPT_HEADER)),
                            mapOf("name" to "Mcp-Session-Id", "in" to "header", "required" to false, "schema" to mapOf("type" to "string")),
                        ),
                        "requestBody" to mapOf("required" to true, "content" to mapOf("application/json" to mapOf("schema" to ref("JsonRpcRequest")))),
                        "responses" to mapOf(
                            "200" to mapOf("description" to "JSON-RPC / SSE response"),
                            "400" to mapOf("description" to "Invalid Accept header or unknown session"),
                        ),
                    ),
                    "delete" to mapOf(
                        "tags" to listOf("MCP"),
                        "summary" to "End MCP session and release all held seats",
                        "parameters" to listOf(mapOf("name" to "Mcp-Session-Id", "in" to "header", "required" to true, "schema" to mapOf("type" to "string"))),
                        "responses" to mapOf("200" to mapOf("description" to "Session closed")),
                    ),
                ),
                "/actuator/health/liveness" to mapOf(
                    "get" to op("Health", "Kubernetes liveness probe", "Returns UP once Tomcat binds.", json200(mapOf("type" to "object"))),
                ),
                "/actuator/health/readiness" to mapOf(
                    "get" to op("Health", "Kubernetes readiness probe", "Gates on readinessState, RoomRegistry warm completion, and XMPP rail connectivity when enabled.", json200(mapOf("type" to "object"))),
                ),
                "/actuator/health/xmpp" to mapOf(
                    "get" to op("Health", "XMPP rail health probe", "Reports UP (disabled) when XMPP is off, or UP (connected) / 503 DOWN (disconnected) when XMPP is enabled.", json200(mapOf("type" to "object"))),
                ),
            )

            return linkedMapOf(
                "openapi" to "3.1.0",
                "info" to mapOf(
                    "title" to "chorux room daemon API",
                    "version" to ConnectContract.SERVER_VERSION,
                    "description" to "Self-describing HTTP, SSE, and Streamable HTTP MCP surface (four-tool law L8; data endpoints are never a fifth tool).",
                ),
                "paths" to paths,
                "components" to mapOf("schemas" to schemas),
            )
        }

        private fun ref(name: String) = mapOf("\$ref" to "#/components/schemas/$name")
        private fun pathParam(name: String, desc: String) = mapOf(
            "name" to name, "in" to "path", "required" to true, "description" to desc, "schema" to mapOf("type" to "string"),
        )
        private fun json200(schema: Map<String, Any>) = mapOf(
            "200" to mapOf("description" to "OK", "content" to mapOf("application/json" to mapOf("schema" to schema))),
        )
        private fun op(tag: String, summary: String, desc: String, responses: Map<String, Any>) = mapOf(
            "tags" to listOf(tag), "summary" to summary, "description" to desc, "responses" to responses,
        )
    }
}
