plugins {
	kotlin("jvm") version "2.3.21"
	kotlin("plugin.spring") version "2.3.21"
	groovy
	id("org.springframework.boot") version "4.1.2"
	id("io.spring.dependency-management") version "1.1.7"
}

group = "it.coining"
version = "1.0.16"
description = "The fleet coordination-signal plane — chorus + x. It's just a chat room."

java {
	toolchain {
		languageVersion = JavaLanguageVersion.of(21)
	}
}

// The JP battery wire (jpEval below) carries its own main, so the bootJar's
// single-main resolution needs the room's entry point pinned loud.
springBoot {
	mainClass.set("it.coining.chorux.ChoruxApplicationKt")
}

repositories {
	// Same routing law as settings.gradle.kts: the Google-hosted Maven
	// Central mirror is PRIMARY, mavenCentral() stays as fallback.
	maven {
		name = "GoogleMavenCentral"
		url = uri("https://maven-central.storage-download.googleapis.com/maven2")
	}
	// Smack 4.4.8 declares org.jxmpp:jxmpp-core, org.jxmpp:jxmpp-jid and
	// org.minidns:minidns-core with dynamic ranges ([1.0.0,1.0.999]). Gradle
	// resolves a dynamic version by reading maven-metadata.xml from EVERY
	// declared repository, not just the first that answers, so an unfiltered
	// mavenCentral() still decides the outcome when it rate-limits (429) the
	// metadata request. These groups are served by the mirror; Central is
	// excluded for them so its refusal can never disable the repository and
	// fail the build. Every other artifact keeps the Central fallback.
	mavenCentral {
		content {
			excludeGroup("org.jxmpp")
			excludeGroup("org.minidns")
		}
	}
}

extra["springAiVersion"] = "2.0.1"

dependencies {
	implementation("org.springframework.boot:spring-boot-starter-actuator")
	implementation("org.springframework.boot:spring-boot-starter-webmvc")
	implementation("org.jetbrains.kotlin:kotlin-reflect")
	implementation("org.springframework.ai:spring-ai-starter-mcp-server-webmvc")
	implementation("tools.jackson.module:jackson-module-kotlin")
	implementation("tools.jackson.core:jackson-databind")
	implementation("org.apache.groovy:groovy:4.0.24")
	implementation("io.micrometer:micrometer-registry-prometheus")
	// The namespace registry's store (docs/02): the fleet's shared Redis, one
	// per plane, this daemon the only writer. Version comes from the Boot BOM
	// (7.4.1 at time of writing) — the boring single-node client, no cluster,
	// no Spring Data abstraction on top of it.
	implementation("redis.clients:jedis")
	// The L11 seam's first real mechanism (docs/07): a standard public XMPP
	// client library — connects to any compliant server on the planet.
	implementation("org.igniterealtime.smack:smack-java8:4.4.8")
	implementation("org.igniterealtime.smack:smack-tcp:4.4.8")
	implementation("org.igniterealtime.smack:smack-extensions:4.4.8")
	testImplementation("org.springframework.boot:spring-boot-starter-actuator-test")
	testImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
	testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
	testImplementation("org.clojure:clojure:1.12.1")
	testImplementation("org.spockframework:spock-core:2.3-groovy-4.0")
	// The namespace registry's test Redis: an in-JVM server speaking the real
	// protocol (jedis-mock) — the full suite runs with zero external infra,
	// so public CI stays green without provisioning a store.
	testImplementation("com.github.fppt:jedis-mock:1.1.21")
	testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

sourceSets {
	main {
		// Data-as-code (L15): the reference ledger ships in the jar as Clojure
		// source — consumable by any JVM consumer that puts Clojure on its own
		// classpath; zero boot cost here since nothing loads it at runtime.
		resources.srcDir("src/main/clojure")
	}
}

dependencyManagement {
	imports {
		mavenBom("org.springframework.ai:spring-ai-bom:${property("springAiVersion")}")
	}
	// MCP Java SDK pinned AHEAD of the spring-ai-bom (which manages 2.0.0):
	// 2.0.0's streamable method-not-found branch (McpStreamableServerSession
	// .responseStream, requestHandler==null) sends the -32601 error event but
	// never closes the POST response stream — any HTTP client awaiting
	// response completion holds the connection open indefinitely. Fixed
	// upstream in 2.0.1 (the error branch closes the transport gracefully).
	// Regression pin: surface/MethodNotFoundStreamCompletionTest — remove
	// or bump this pin only with that test green on the new resolution.
	dependencies {
		dependency("io.modelcontextprotocol.sdk:mcp:2.0.1")
		dependency("io.modelcontextprotocol.sdk:mcp-core:2.0.1")
		dependency("io.modelcontextprotocol.sdk:mcp-json-jackson3:2.0.1")
	}
}

kotlin {
	compilerOptions {
		freeCompilerArgs.addAll("-Xjsr305=strict", "-Xannotation-default-target=param-property")
	}
}

tasks.withType<Test> {
	useJUnitPlatform()
	// A hung test must red as itself, never as a cancelled pipeline. PR #163's
	// pull_request pipeline (965) ran until Woodpecker's 60-minute limit and
	// was cancelled — no failing step, no failing test named — while the push
	// leg on the identical tree was green in five minutes and the suite green
	// locally on every run. Nothing in a test is worth waiting an hour for:
	// the suite's own longest bound is the cadence stress's 120 s
	// (TransportCadenceStressTest.BOUND_SECONDS), so every testable and
	// lifecycle method gets a preemptive default 1.5x that.
	// Preemptive (SEPARATE_THREAD) is the point: the same-thread mode only
	// reports a timeout AFTER the body returns, which a wedge never does.
	systemProperty("junit.jupiter.execution.timeout.default", "180 s")
	systemProperty("junit.jupiter.execution.timeout.thread.mode.default", "SEPARATE_THREAD")
}

// the version's single truth is `version` above: @BUILD_VERSION@ in
// application.yml is filtered in here (line filter, not a template engine —
// the yml's ${ENV:default} placeholders must pass through untouched)
tasks.processResources {
	// the version must be an INPUT: without it the filter's up-to-date
	// caching serves a stale filtered yml after a version bump (the
	// tripwire caught exactly that, 2026-11-09)
	inputs.property("buildVersion", project.version.toString())
	filesMatching("application.yml") {
		filter { line -> line.replace("@BUILD_VERSION@", project.version.toString()) }
	}
}

// The JP wire, degen-simple: JP_BATTERY=cards/<eval>/battery.json ./gradlew -q jpEval
tasks.register<JavaExec>("jpEval") {
	group = "application"
	description = "Run a pre-registered judgement battery (JP_BATTERY=path) against the System One API"
	mainClass.set("it.coining.chorux.eval.JudgementBatteryKt")
	classpath = sourceSets.main.get().runtimeClasspath
}
