package it.coining.chorux

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.extension
import kotlin.io.path.isRegularFile
import kotlin.io.path.readText
import kotlin.io.path.relativeTo

class ShapeGatesTest {

    private val mainKotlinRoot: Path = Path.of("src/main/kotlin/it/coining/chorux")

    private val allowedPackages = setOf("config", "eval", "harness", "message", "room", "surface", "transport")
    private val allowedTools = setOf("join", "say", "sayTo", "pulse")
    private val forbiddenProtocolLiterals = listOf(
        "room-heartbeat",
        "heartbeat check-in",
        "grafana-bridge",
        "chorux-commons",
        "chorux-ops",
        "ee-dev",
        "ee-test",
    )
    private val privateIpv4 = Regex("""\b(?:10\.\d+\.\d+\.\d+|192\.168\.\d+\.\d+|172\.(?:1[6-9]|2\d|3[01])\.\d+\.\d+)\b""")
    private val clusterSvc = Regex("""\.svc(?:\.cluster\.local)?\b""")

    private fun mainKotlinFiles(): List<Path> =
        Files.walk(mainKotlinRoot).use { stream ->
            stream.filter { it.isRegularFile() && it.extension == "kt" }.sorted().toList()
        }

    private fun stripComments(src: String): String =
        src.replace(Regex("""/\*[\s\S]*?\*/"""), "")
            .lineSequence()
            .filterNot { it.trimStart().startsWith("//") }
            .joinToString("\n")

    private fun scanForbiddenLiterals(code: String): List<String> {
        val executable = stripComments(code).lowercase()
        val hits = mutableListOf<String>()
        for (lit in forbiddenProtocolLiterals) {
            if (executable.contains(lit)) hits.add("protocol-literal:$lit")
        }
        if (privateIpv4.containsMatchIn(executable)) hits.add("private-ipv4")
        if (clusterSvc.containsMatchIn(executable)) hits.add("cluster-svc")
        return hits
    }

    @Test
    fun `WALL package-closure keeps core subpackages closed`() {
        val actual = Files.list(mainKotlinRoot).use { stream ->
            stream.filter { Files.isDirectory(it) }.map { it.fileName.toString() }.toList().toSet()
        }
        assertEquals(allowedPackages, actual, "Unexpected subpackage in core — a new verb requires a doc case first")
    }

    @Test
    fun `WALL four-tools enforces L8 across all main Kotlin sources`() {
        val toolRegex = Regex("""@Tool\([^\n]*\)\s*fun\s+([A-Za-z0-9_]+)\s*\(""")
        val found = mainKotlinFiles().flatMap { file ->
            toolRegex.findAll(stripComments(file.readText())).map { it.groupValues[1] }.toList()
        }.toSet()
        assertEquals(allowedTools, found, "Tool surface drifted from the four-tool law (L8)")
    }

    @Test
    fun `WALL dependency-direction keeps message independent and eval isolated from room and surface`() {
        val violations = mutableListOf<String>()
        for (file in mainKotlinFiles()) {
            val rel = file.relativeTo(mainKotlinRoot).toString()
            val imports = file.readText().lineSequence().filter { it.trimStart().startsWith("import ") }.toList()
            if (rel.startsWith("message/")) {
                imports.filter {
                    it.contains("it.coining.chorux.room.") ||
                        it.contains("it.coining.chorux.surface.") ||
                        it.contains("it.coining.chorux.transport.")
                }.forEach { violations.add("$rel -> $it") }
            }
            if (rel.startsWith("room/") || rel.startsWith("surface/")) {
                imports.filter {
                    it.contains("it.coining.chorux.eval.") ||
                        it.contains("it.coining.chorux.harness.")
                }.forEach { violations.add("$rel -> $it") }
            }
        }
        assertTrue(violations.isEmpty(), "Dependency-direction violations: $violations")
    }

    @Test
    fun `WALL protocol-agnostic-core forbids hardcoded protocol strings and infra addresses`() {
        val violations = mutableListOf<String>()
        for (file in mainKotlinFiles()) {
            val rel = file.relativeTo(mainKotlinRoot).toString()
            val hits = scanForbiddenLiterals(file.readText())
            if (hits.isNotEmpty()) violations.add("$rel -> $hits")
        }
        assertTrue(violations.isEmpty(), "Protocol or infra literal leaked into core: $violations")
    }

    @Test
    fun `WALL self-test proves protocol-agnostic lint fires on planted violations`() {
        val syntheticIp = listOf("10", "0", "0", "1").joinToString(".")
        val planted = """val handle = "room-heartbeat"; val url = "http://$syntheticIp/mcp""""
        val hits = scanForbiddenLiterals(planted)
        assertTrue("protocol-literal:room-heartbeat" in hits, "Self-test failed to catch planted protocol literal")
        assertTrue("private-ipv4" in hits, "Self-test failed to catch planted private IPv4")
    }

    @Test
    fun `RATCHET config-defaults may only fall relative to shape-baseline`() {
        val valueDefaultRegex = Regex("""@Value\("\\\$\{[^}]+:[^}]*\}"\)""")
        val count = mainKotlinFiles().sumOf { file ->
            valueDefaultRegex.findAll(stripComments(file.readText())).count()
        }
        val baselineText = Path.of("src/test/resources/shape-baseline.json").readText()
        val maxAllowed = Regex(""""configDefaultsMax"\s*:\s*(\d+)""").find(baselineText)!!.groupValues[1].toInt()
        assertTrue(count > 0, "Ratchet regex matched zero @Value defaults — verify the pattern still matches Kotlin syntax")
        assertTrue(
            count <= maxAllowed,
            "Config-default ratchet regressed: found $count @Value defaults in core (max allowed $maxAllowed)",
        )
    }
}
