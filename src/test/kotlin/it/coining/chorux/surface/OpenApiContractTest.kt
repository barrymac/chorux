package it.coining.chorux.surface

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import tools.jackson.databind.ObjectMapper
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.extension
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OpenApiContractTest {

    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var mapper: ObjectMapper

    @Test
    fun `openapi spec serves 3_1_0, links from connect contract, serves Scalar docs, and covers every REST controller route`() {
        val client = HttpClient.newHttpClient()

        val contractRes = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port/.well-known/chorux-contract.json")).GET().build(),
            HttpResponse.BodyHandlers.ofString(),
        )
        assertEquals(200, contractRes.statusCode())
        val contractJson = mapper.readTree(contractRes.body())
        assertEquals("/openapi.json", contractJson.get("openapiPath").asText())
        assertEquals("/docs", contractJson.get("docsPath").asText())

        val specRes = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port/openapi.json")).GET().build(),
            HttpResponse.BodyHandlers.ofString(),
        )
        assertEquals(200, specRes.statusCode())
        val spec = mapper.readTree(specRes.body())
        assertEquals("3.1.0", spec.get("openapi").asText())
        assertEquals(ConnectContract.SERVER_VERSION, spec.get("info").get("version").asText())

        val schemas = spec.get("components").get("schemas")
        for (tool in ConnectContract.tools) {
            assertTrue(schemas.has("McpTool_${tool.name}"), "Missing MCP tool schema McpTool_${tool.name}")
        }

        val paths = spec.get("paths")
        val mappingRegex = Regex("""@(Get|Post|Delete|Put|Patch)Mapping\(([^)]*)\)""")
        val pathStringRegex = Regex(""""(/[^"]*)"""")
        val surfaceRoot = Path.of("src/main/kotlin/it/coining/chorux/surface")
        val missing = mutableListOf<String>()

        Files.walk(surfaceRoot).use { stream ->
            stream.filter { it.isRegularFile() && it.extension == "kt" }.forEach { file ->
                val text = file.readText()
                for (match in mappingRegex.findAll(text)) {
                    val method = match.groupValues[1].lowercase()
                    val args = match.groupValues[2]
                    val routeStrings = pathStringRegex.findAll(args).map { it.groupValues[1] }.toList()
                    for (rawRoute in routeStrings) {
                        val normalized = rawRoute.replace("{*", "{")
                        val pathNode = paths.get(normalized)
                        if (pathNode == null || !pathNode.has(method)) {
                            missing.add("${method.uppercase()} $normalized (from ${file.fileName})")
                        }
                    }
                }
            }
        }
        assertTrue(missing.isEmpty(), "OpenAPI drift — undocumented controller routes: $missing")

        val docsRes = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port/docs")).GET().build(),
            HttpResponse.BodyHandlers.ofString(),
        )
        assertEquals(200, docsRes.statusCode())
        assertTrue(docsRes.body().contains("data-url=\"openapi.json\""), "/docs must reference relative openapi.json for reverse-proxy prefix safety")
        assertTrue(docsRes.body().contains("@scalar/api-reference"), "/docs must mount Scalar API Reference")
    }
}
