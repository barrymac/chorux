package it.coining.chorux.surface

import jakarta.servlet.FilterChain
import jakarta.servlet.ReadListener
import jakarta.servlet.ServletInputStream
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletRequestWrapper
import jakarta.servlet.http.HttpServletResponse
import org.springframework.core.Ordered
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.filter.OncePerRequestFilter
import tools.jackson.databind.json.JsonMapper
import java.io.BufferedReader
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStreamReader
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets

/**
 * THE BODY SHIELD — the transport edge owns the request body (card 19283bfc,
 * docs/16). The streamable transport parses every POST against the servlet's
 * LIVE input stream, and its single refusal branch answers ANY read or parse
 * failure — including a transient one the container's own request lifecycle
 * produced under load — as HTTP 400 / JSON-RPC -32600 "Invalid message
 * format": a CLIENT error. A well-formed client cannot fix that verdict by
 * resending the same bytes (our own contract text tells it so), which is
 * exactly the wire-captured degradation: initializes that mint standalone
 * refused 400 once a one-second poll cadence was live on the same endpoint,
 * apparent until daemon restart.
 *
 * The shield reads the whole frame ONCE, at the edge, before routing and
 * before any async response lifecycle can touch the stream, and re-serves it
 * from a stable buffer: the transport's parse can no longer depend on
 * servlet stream state, and every later read of the frame is byte-identical.
 * A genuinely torn frame (fewer bytes than the request declares) becomes a
 * loud, RETRYABLE refusal that names the tear and closes the connection —
 * never the -32600 shape a client would read as its own protocol's fault.
 */
@Component
class TransportBodyShield : OncePerRequestFilter(), Ordered {

    override fun getOrder(): Int = Ordered.HIGHEST_PRECEDENCE

    override fun shouldNotFilter(request: HttpServletRequest): Boolean {
        val path = request.requestURI.removePrefix(request.contextPath)
        val onMcpEndpoint = path == MCP_PATH || path == "$MCP_PATH/"
        return !(onMcpEndpoint && "POST".equals(request.method, ignoreCase = true))
    }

    override fun doFilterInternal(
        request: HttpServletRequest,
        response: HttpServletResponse,
        chain: FilterChain,
    ) {
        val body = try {
            readFrame(request, FRAME_LIMIT)
        } catch (e: IOException) {
            response.refuse(
                HTTP_RETRYABLE,
                "the transport could not read this request's body (read failed mid-frame: ${e.message}) " +
                    "— the request never reached the room; resend it, the session is unchanged",
                close = true,
            )
            return
        }
        if (body.size > FRAME_LIMIT) {
            response.refuse(
                HTTP_FRAME_TOO_LARGE,
                "the request frame exceeds the transport's ${FRAME_LIMIT}-byte body limit — " +
                    "the streamable endpoint carries JSON-RPC frames, not payloads",
                close = false,
            )
            return
        }
        val declared = request.contentLength
        if (declared >= 0 && body.size != declared) {
            response.refuse(
                HTTP_RETRYABLE,
                "the transport read ${body.size} of $declared declared bytes — a torn frame, never the " +
                    "client's protocol; resend it on a fresh connection",
                close = true,
            )
            return
        }
        chain.doFilter(ReplayedBody(request, body), response)
    }

    /**
     * Reads the whole frame, stopping the moment it exceeds [limit] (the
     * caller renders the oversize verdict; an unbounded edge read is a
     * resource-exhaustion door, and MCP frames are small by construction).
     */
    private fun readFrame(request: HttpServletRequest, limit: Int): ByteArray {
        val input = request.inputStream
        val frame = ByteArrayOutputStream()
        val chunk = ByteArray(8192)
        while (true) {
            val read = input.read(chunk)
            if (read < 0) {
                return frame.toByteArray()
            }
            frame.write(chunk, 0, read)
            if (frame.size() > limit) {
                return frame.toByteArray()
            }
        }
    }

    private fun HttpServletResponse.refuse(status: Int, message: String, close: Boolean) {
        this.status = status
        this.contentType = MediaType.APPLICATION_JSON_VALUE
        if (close) {
            this.setHeader(HttpHeaders.CONNECTION, "close")
        }
        this.writer.write(RENDERER.writeValueAsString(TransportRefusalAdvice.render(message)))
    }

    /**
     * The frame, held: any number of later reads see the same bytes — the
     * parse downstream never touches the servlet's live stream again.
     */
    private class ReplayedBody(request: HttpServletRequest, private val frame: ByteArray) :
        HttpServletRequestWrapper(request) {

        override fun getInputStream(): ServletInputStream = FrameStream(frame)

        override fun getReader(): BufferedReader =
            BufferedReader(InputStreamReader(FrameStream(frame), encoding()))

        private fun encoding() = characterEncoding?.let { runCatching { Charset.forName(it) }.getOrNull() }
            ?: StandardCharsets.ISO_8859_1
    }

    private class FrameStream(frame: ByteArray) : ServletInputStream() {
        private val source = ByteArrayInputStream(frame)

        override fun read(): Int = source.read()

        override fun read(b: ByteArray, off: Int, len: Int): Int = source.read(b, off, len)

        override fun available(): Int = source.available()

        override fun isFinished(): Boolean = source.available() == 0

        override fun isReady(): Boolean = true

        override fun setReadListener(readListener: ReadListener?) {
            // the shield re-serves synchronous reads only; nothing downstream
            // ever registers an async body listener, and pretending to honour
            // one would be a silent no-op
            if (readListener != null) {
                throw IllegalArgumentException("the body shield re-serves frames synchronously")
            }
        }
    }

    private companion object {
        /** The streamable endpoint this shield guards (the wiring's own path). */
        const val MCP_PATH = "/mcp"

        /** The frame ceiling: JSON-RPC frames are small; larger is not a frame. */
        const val FRAME_LIMIT = 1024 * 1024

        /** A torn or unreadable frame is the transport's fault, retryable. */
        const val HTTP_RETRYABLE = 503

        /** A frame past the ceiling is refused, never truncated. */
        const val HTTP_FRAME_TOO_LARGE = 413

        /** One refusal body shape with the advice's renderer — no second shape to drift. */
        val RENDERER: JsonMapper = JsonMapper.builder().build()
    }
}
