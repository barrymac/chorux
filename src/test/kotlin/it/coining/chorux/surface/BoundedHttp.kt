package it.coining.chorux.surface

import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/**
 * The suite's one way to await a /mcp exchange: bounded on the WHOLE
 * response — headers AND body.
 *
 * `HttpClient.send(..., ofString())` under `HttpRequest.timeout` bounds only
 * until the headers arrive (the JDK contract), and every id-bearing POST on
 * the streamable transport is answered as an SSE body whose TERMINATION is
 * itself part of the contract (surface/MethodNotFoundStreamCompletionTest
 * pins the one wedge the SDK shipped, in 2.0.0). A POST whose stream never
 * closes therefore parks `send()` forever — no exception, no verdict — and
 * the JVM waits for the pipeline's own timeout: PR #163's pull_request
 * pipeline (965) was cancelled at Woodpecker's 60-minute limit with no
 * failing step named, while the push leg on the identical tree was green in
 * five minutes and the suite green locally every time.
 *
 * `sendAsync` plus a bounded `get` turns that wedge into a red which names
 * its test within seconds — the only honest verdict a completion contract
 * can give. The per-test default timeout (build.gradle.kts) is the belt;
 * this is the suspenders that says WHY.
 */
internal object BoundedHttp {
    /** one whole exchange: an SSE answer on the streamable transport closes in well under a second */
    const val WHOLE_EXCHANGE_SECONDS = 20L

    fun send(http: HttpClient, request: HttpRequest): HttpResponse<String> =
        try {
            http.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .get(WHOLE_EXCHANGE_SECONDS, TimeUnit.SECONDS)
        } catch (e: TimeoutException) {
            throw AssertionError(
                "${request.method()} ${request.uri()} did not complete within ${WHOLE_EXCHANGE_SECONDS}s — " +
                    "either the daemon never answered or the body never terminated " +
                    "(the streamable-transport wedge class: a red here, never a hang)",
                e,
            )
        } catch (e: ExecutionException) {
            // the exchange failed outright: surface the cause as send() would have
            throw e.cause ?: e
        }
}
