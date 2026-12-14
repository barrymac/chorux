package it.coining.chorux.surface

import it.coining.chorux.message.EventTransport
import it.coining.chorux.room.RoomRegistry
import it.coining.chorux.transport.mcp.McpDialogueTransport
import io.modelcontextprotocol.spec.HttpHeaders
import io.modelcontextprotocol.spec.McpError
import org.slf4j.LoggerFactory
import org.springframework.ai.mcp.server.webmvc.transport.WebMvcStreamableServerTransportProvider
import org.springframework.ai.tool.method.MethodToolCallbackProvider
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpMethod
import org.springframework.http.HttpStatusCode
import org.springframework.http.MediaType
import org.springframework.web.servlet.function.EntityResponse
import org.springframework.web.servlet.function.HandlerFunction
import org.springframework.web.servlet.function.RouterFunction
import org.springframework.web.servlet.function.ServerResponse
import java.util.Optional

/**
 * MCP wiring — the adoption wedge (docs/03-mcp-first-adoption.md).
 * Spring AI 2 turns every [Tool]-annotated method into an MCP tool; the
 * surface stays three tools wide and everything else is nudges.
 */
@Configuration
class McpSurfaceWiring {
    @Bean
    fun chatRoomToolCallbacks(tools: ChatRoomTools): MethodToolCallbackProvider =
        MethodToolCallbackProvider.builder().toolObjects(tools).build()

    /**
     * Connection end is a seat fact (docs/02: Left is seat release). MCP session
     * DELETE is the disconnect hook: the transport provider calls
     * removeSession(sessionId) on DELETE — this bean is the same router the
     * autoconfigure would mint (name-pinned, so the autoconfigure backs off),
     * wrapped to observe the DELETE's session id and release every seat that
     * connection claimed, Left per docs/02. Claims are connection-scoped (L19),
     * so no lease machinery is needed: the wire's own end IS the release.
     *
     * The wrapper is also the adapted layer for two transport-edge behaviours
     * that belong to a deployment, never to the protocol (docs/16):
     * - the Accept rule is stated once, at the edge ([TransportAcceptContract]),
     *   so the refusal names the header value to send instead of echoing the
     *   transport's internals;
     * - any refusal the transport expresses as an [McpError] body is rendered
     *   as a message, never as a serialized stack trace.
     *
     * Every call it ANSWERED re-touches the connection's clock (docs/02): a
     * call in flight is still life, so a holder whose call was running as the
     * window closed is released by the next tick, never mid-call.
     */
    private val log = LoggerFactory.getLogger(McpSurfaceWiring::class.java)
    private lateinit var liveness: it.coining.chorux.room.HolderLiveness

    @Bean
    fun webMvcStreamableServerRouterFunction(
        provider: WebMvcStreamableServerTransportProvider,
        registry: RoomRegistry,
        liveness: it.coining.chorux.room.HolderLiveness,
        dialogue: McpDialogueTransport,
        transports: List<EventTransport>,
    ): RouterFunction<ServerResponse> {
        this.liveness = liveness
        val delegate = provider.routerFunction
        return RouterFunction { request ->
            val onMcpEndpoint = request.path().let { it == MCP_PATH || it == "$MCP_PATH/" }
            val accept = if (onMcpEndpoint && request.method() == HttpMethod.POST) TransportAcceptContract.strictAcceptOf(request.headers().asHttpHeaders()) else null
            if (accept != null) {
                return@RouterFunction Optional.of(HandlerFunction { refuse(request) })
            }
            delegate.route(request).map { handler ->
                HandlerFunction { req ->
                    val response = handler.handle(req)
                    if (req.method() == HttpMethod.DELETE) {
                        req.headers().firstHeader(HttpHeaders.MCP_SESSION_ID)?.let { sid ->
                            val released = registry.releaseWithEvents(sid)
                            released.values.flatten().forEach { left ->
                                transports.forEach { tap ->
                                    try { tap.emit(left) } catch (e: Exception) {
                                        log.warn("DELETE tap {} emit failed for Left in {}: {}", tap::class.simpleName, left.group, e.message)
                                    }
                                }
                            }
                            // the connection's clock dies with it (docs/14): no
                            // stale liveness entry for a session that is gone
                            liveness.forget(sid)
                            dialogue.release(sid)
                        }
                    } else {
                        // the call the wire just answered is life (docs/02); a
                        // session the transport no longer knows has none
                        req.headers().firstHeader(HttpHeaders.MCP_SESSION_ID)
                            ?.takeIf { !isError(response) }
                            ?.let(::lingered)
                    }
                    refusedBy(response) ?: response
                }
            }
        }
    }

    /**
     * Any call on this connection IS its life (docs/02 "Holder liveness"):
     * re-touch AFTER the call was answered, so a holder whose call was running
     * as the window closed is released by the next tick — never mid-call.
     */
    fun lingered(sid: String, answered: java.time.Instant = java.time.Instant.now()) {
        liveness.touch(sid, answered)
    }

    /** The Accept rule's single statement, in the terms the client can act on (docs/16). */
    private fun refuse(request: org.springframework.web.servlet.function.ServerRequest): ServerResponse =
        ServerResponse.status(HttpStatusCode.valueOf(400))
            .contentType(MediaType.APPLICATION_JSON)
            .body(TransportRefusalAdvice.render(TransportAcceptContract.refusalMessage(request.headers().asHttpHeaders())))

    /** 404 = the transport no longer knows the session (docs/16): no clock to touch. */
    private fun isError(response: ServerResponse) = response.statusCode().isError

    /**
     * The transport's own refusal body, re-rendered legibly; null when the response is not a refusal.
     * The entity is read through the [EntityResponse] API the built responses implement — a raw
     * [McpError] serialized as-is would put a stack trace and the daemon's internals on a client's
     * wire (the 629/632 wire capture), which docs/16 forbids: the message is the only part a
     * client can act on.
     */
    private fun refusedBy(response: ServerResponse): ServerResponse? {
        val refusal = (response as? EntityResponse<*>)?.entity() as? McpError ?: return null
        return ServerResponse.status(response.statusCode())
            .contentType(MediaType.APPLICATION_JSON)
            .body(TransportRefusalAdvice.render(refusal.message ?: ""))
    }

    private companion object {
        /** The streamable endpoint the transport serves (spring-ai's default base URL). */
        const val MCP_PATH = "/mcp"
    }
}
