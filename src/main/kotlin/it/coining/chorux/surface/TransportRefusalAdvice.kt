package it.coining.chorux.surface

import io.modelcontextprotocol.spec.McpError
import org.springframework.http.HttpStatusCode
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice

/**
 * The edge renderer for transport refusals that arrive as THROWN [McpError]s
 * (the router wrapper in [McpSurfaceWiring] renders the handed-to-body form;
 * both go through [render], so the shapes cannot drift). Serialized raw, an
 * McpError is a stack trace at a client's terminal and a map of the daemon's
 * internals to any caller; the message is the only part a client can act on.
 */
@RestControllerAdvice
class TransportRefusalAdvice {

    @ExceptionHandler(McpError::class)
    fun refused(e: McpError): ResponseEntity<Map<String, Any?>> =
        ResponseEntity.status(HttpStatusCode.valueOf(400))
            .contentType(MediaType.APPLICATION_JSON)
            .body(render(e.message ?: e.toString()))

    companion object {
        /** The wire shape of a refusal — one renderer, two entry points. */
        fun render(message: String): Map<String, Any?> {
            val error = linkedMapOf<String, Any?>("message" to message)
            if (message.contains("Accept", ignoreCase = true)) {
                error["accept"] = McpTransportContract.ACCEPT_HEADER
                error["fix"] = "send `Accept: ${McpTransportContract.ACCEPT_HEADER}` on every POST to this endpoint (docs/16)"
            }
            return linkedMapOf("jsonrpc" to "2.0", "error" to error)
        }
    }
}
