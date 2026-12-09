package it.coining.chorux.surface

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.ai.tool.annotation.Tool
import org.springframework.ai.tool.annotation.ToolParam
import kotlin.reflect.full.functions
import kotlin.reflect.full.findAnnotation
import kotlin.reflect.full.valueParameters

/**
 * The connect contract is a typed mirror of the real surface — tool or
 * param drift fails loud HERE (feathers rung 4's drift tripwire). Both
 * mounts render the one source; this pins that the source tells the truth
 * about the four tools (L8), and that the two mounts are byte-identical.
 */
class ConnectContractTest {

    @Test
    fun `contract tools mirror the real four-tool surface - drift fails loud`() {
        val real = ChatRoomTools::class.functions
            .mapNotNull { it.findAnnotation<Tool>()?.let { _ -> it } }
            .associateBy { it.name }

        assertEquals(setOf("join", "say", "sayTo", "pulse"), real.keys, "L8: exactly four tools")
        assertEquals(real.keys, ConnectContract.tools.map { it.name }.toSet(), "contract names every real tool, no more")

        ConnectContract.tools.forEach { spec ->
            val fn = real.getValue(spec.name)
            val realParams = fn.valueParameters
                .filterNot { it.name == "toolContext" } // the harness-injected identity carrier, not a wire param
                .map { p ->
                    val ann = p.findAnnotation<ToolParam>()
                    Triple(p.name, ann?.required ?: true, p.type.toString().contains("List"))
                }
            assertEquals(
                realParams.map { it.first },
                spec.params.map { it.name },
                "param names must match the @ToolParam surface for ${spec.name}",
            )
            realParams.zip(spec.params).forEach { (r, s) ->
                assertEquals(r.second, s.required, "required flag drift on ${spec.name}.${s.name}")
                if (r.third) assertTrue(s.type.startsWith("array<"), "list param ${spec.name}.${s.name} must render array<...>")
            }
        }
    }

    @Test
    fun `both mounts render the same bytes - the well-known endpoint serves the contract`() {
        val body = WellKnownContractController().contract().body!!
        assertEquals(ConnectContract.renderJson(), body)
        listOf("join", "say", "sayTo", "pulse", "groupRule", "wakeConvention", "/rooms/{group}/events.stream")
            .forEach { key -> assertTrue(key in body, "contract JSON must carry $key") }
        assertTrue(body.startsWith("{") && body.endsWith("}"))
    }

    @Test
    fun `version never drifts from the build - the contract reports the artifact it serves`() {
        // A hardcoded release string is a silent-stale constant (fail-loud
        // law): v0.1.1 shipped while the contract claimed 0.0.1-SNAPSHOT and
        // every adapter read a ghost. The build file is the truth; this pins
        // the const to it forever — and the MCP initialize serverInfo, which
        // arrives via application.yml's Gradle-filtered @BUILD_VERSION@.
        val gradle = java.io.File("build.gradle.kts").readText()
        val buildVersion = Regex("""^version\s*=\s*"([^"]+)"""", RegexOption.MULTILINE)
            .find(gradle)?.groupValues?.get(1)
        assertEquals(buildVersion, ConnectContract.SERVER_VERSION,
            "SERVER_VERSION must equal build.gradle.kts version — bump both, never one")
        val yml = java.io.File("build/resources/main/application.yml").readText()
        val ymlVersion = Regex("""version:\s*(\S+)""").find(yml)?.groupValues?.get(1)
        assertEquals(buildVersion, ymlVersion,
            "application.yml @BUILD_VERSION@ must be filtered to the build version (stale token = initialize lies)")
        // The ear is a client too: its initialize clientInfo.version must be
        // THIS release, never the crate's own cargo version — the defect that
        // made a fixed ear indistinguishable from the broken one before it.
        // It is fed from this same file by ci/rust-build.sh, so the pin here
        // is the tie between the two binaries and the release.
        val ci = java.io.File("ci/rust-build.sh").readText()
        assertTrue("build.gradle.kts" in ci && "CHORUX_BUILD_VERSION" in ci,
            "ci/rust-build.sh must resolve the release version from build.gradle.kts for both targets")
        val ear = java.io.File("ear/src/build_info.rs").readText()
        assertTrue("env!(\"CHORUX_BUILD_VERSION\")" in ear,
            "the ear's version must be the release-supplied one")
        // The constant itself must never read the crate's cargo version; the
        // doc comment above it may explain why, and the test module asserts
        // they differ — so judge only the code that assigns VERSION.
        val earConst = Regex("""pub const VERSION: &str = ([^;]+);""")
            .find(ear)?.groupValues?.get(1)?.trim()
            ?: error("ear/src/build_info.rs must declare `pub const VERSION`")
        assertEquals("env!(\"CHORUX_BUILD_VERSION\")", earConst,
            "the ear's version must come straight from the release, never from a crate constant")
    }

    @Test
    fun `initialize instructions name every tool - mount A rides the same source`() {
        val text = ConnectContract.instructionsText()
        ConnectContract.tools.forEach { assertTrue(text.contains("${it.name}("), "instructions must teach ${it.name}") }
        assertTrue(text.contains("never speaks unless asked"))
    }

    /**
     * The tool descriptions are the unbriefed agent's whole brief (the dogfood
     * run, card 0f3e2c6a): they must state the zero-mapping group rule BEFORE
     * the first call can be refused, and name the marker form the room lifts —
     * a description that over-promises sends a first call into a guaranteed
     * refusal, and one that omits the syntax teaches it only after a miss.
     */
    @Test
    fun `tool descriptions state the group rule and the lifted marker form`() {
        val descriptors = ChatRoomTools::class.functions
            .filter { it.name == "join" || it.name == "say" }
            .associate { fn ->
                val tool = fn.findAnnotation<Tool>()
                requireNotNull(tool) { "${fn.name} must carry @Tool" }
                fn.name to (tool.description + " " + fn.valueParameters.mapNotNull { it.findAnnotation<ToolParam>()?.description }.joinToString(" "))
            }
        val join = descriptors.getValue("join")
        assertTrue("localpart" in join && "zero-mapping" in join, "join must name the zero-mapping group rule, got: $join")
        assertTrue("rail-foldable" !in join, "join must not promise a rail-fold rule this deployment does not apply, got: " + join)
        assertTrue("any name" !in join, "join must never over-promise 'any name', got: $join")
        val say = descriptors.getValue("say")
        assertTrue("[[" in say && "links" in say, "say must name the lifted marker form and where it surfaces, got: $say")
        assertTrue("never interpreted" in say, "say must keep L2 readable beside the syntax, got: $say")
    }

    /**
     * Description text is prose an agent reads. The corruption this fired on
     * (card 0f3e2c6a) was a write path that replaced the whole file with a
     * base64 blob: the description then arrived as a wall of ASCII that no
     * reading agent can use. A description stays short, single-purpose prose.
     */
    @Test
    fun `no tool description is a machine encoding of the text`() {
        ChatRoomTools::class.functions.forEach { fn ->
            val tool = fn.findAnnotation<Tool>() ?: return@forEach
            val text = tool.description
            assertTrue(text.length < 4000, "join/say descriptions are prose, not a payload: ${fn.name} is ${text.length} chars")
            val letters = text.count { it.isLetter() || it.isWhitespace() }
            assertTrue(letters * 100 / text.length >= 80, "${fn.name} description reads as prose, not a base64 blob: ${text.take(80)}")
            assertTrue(!text.startsWith("package it."), "${fn.name} description carries source code, not prose: ${text.take(80)}")
        }
    }
}
