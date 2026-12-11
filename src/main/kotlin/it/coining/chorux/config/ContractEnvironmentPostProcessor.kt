package it.coining.chorux.config

import it.coining.chorux.surface.ConnectContract
import org.springframework.boot.SpringApplication
import org.springframework.boot.env.EnvironmentPostProcessor
import org.springframework.core.env.MapPropertySource

/**
 * Mount A of the connect contract (feathers rung 4): the MCP initialize
 * instructions come from the ONE typed source — ConnectContract. If a
 * divergent hand-written copy sits in the config, startup refuses loud
 * (no silent defaults, ever); the yml block is retired.
 */
class ContractEnvironmentPostProcessor : EnvironmentPostProcessor {
    override fun postProcessEnvironment(environment: org.springframework.core.env.ConfigurableEnvironment, application: SpringApplication) {
        val key = "spring.ai.mcp.server.instructions"
        val existing = environment.getProperty(key)
        if (existing != null && existing != ConnectContract.instructionsText()) {
            throw IllegalStateException(
                "$key is hand-set and DIVERGES from the typed connect contract — the contract is " +
                "the single source (feathers rung 4); remove the copy or make it match, never both"
            )
        }
        environment.propertySources.addFirst(
            MapPropertySource("chorux-connect-contract", mapOf(key to ConnectContract.instructionsText()))
        )
    }
}
