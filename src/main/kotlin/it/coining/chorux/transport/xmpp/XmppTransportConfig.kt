package it.coining.chorux.transport.xmpp

import it.coining.chorux.message.EventTransport
import it.coining.chorux.room.PlaneRedisStore
import it.coining.chorux.room.RoomRegistry
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/**
 * chorux.transport.xmpp.* (docs/07) — fail-loud: with the transport enabled,
 * every missing value is named at once at startup; absent or disabled means
 * honest single-node, exactly as day one. No silent defaults, no wire facts
 * in any file that can reach a public tree.
 */
@ConfigurationProperties("chorux.transport.xmpp")
data class XmppTransportProperties(
    var enabled: Boolean = false,
    var host: String = "",
    var port: Int = 5222,
    var serviceName: String = "",
    var username: String = "",
    var password: String = "",
    var resource: String = "",
    var mucDomain: String = "",
    var nick: String = "",
    /** Optional per-replica suffix (e.g. k8s pod name via Downward API) so HA replicas never collide on XMPP resource/MUC nick. Blank = single-node verbatim resource/nick. */
    var instanceId: String = "",
    /** Optional CA pin (a CA cert or a bundle) for rails behind a private CA — absent = JVM default trust (docs/07). Two lawful forms: PEM CONTENT (a secret's natural shape, the env carries the cert itself) or a PATH to a PEM file; anything else refuses startup loud. */
    var trustCaPem: String = "",
    /**
     * The seam's room passkeys (docs/07, L11): group name -> the room's secret on the rail.
     * Unwired (no key in application.yml) by design — the map is a deployment's own
     * vocabulary, and an empty map is `no gated rooms`: formation stays gateless, exactly
     * as day one (L4/L5). A group named here is enforced BY THE RAIL at the boundary, never
     * by the room; the secret arrives out of band (L13) and is delivered beside the link.
     */
    var roomPasskeys: Map<String, String> = emptyMap(),
) {
    /** The card's bar: refuse startup naming ALL missing values, never the first only. */
    fun requireComplete() {
        if (!enabled) return
        val missing = listOf(
            "chorux.transport.xmpp.host" to host,
            "chorux.transport.xmpp.service-name" to serviceName,
            "chorux.transport.xmpp.username" to username,
            "chorux.transport.xmpp.password" to password,
            "chorux.transport.xmpp.muc-domain" to mucDomain,
            "chorux.transport.xmpp.nick" to nick,
            "chorux.transport.xmpp.resource" to resource,
        ).filter { it.second.isBlank() }.map { it.first }
        // A passkey entry is a claim that a room is gated: a blank secret or a blank
        // group name is a gated room that would be born open — refused, never defaulted.
        val gated = roomPasskeys.filter { it.key.isBlank() || it.value.isBlank() }
            .keys
            .map { if (it.isBlank()) "chorux.transport.xmpp.room-passkeys.<blank group>" else "chorux.transport.xmpp.room-passkeys.$it" }
            .distinct()
        check(missing.isEmpty() && gated.isEmpty()) {
            "chorux.transport.xmpp is enabled but missing: ${(missing + gated).joinToString(", ")} — refusing to start (fail-loud, docs/01 L11; no silent defaults)"
        }
    }
}

@Configuration
@EnableConfigurationProperties(XmppTransportProperties::class)
class XmppTransportWiring {

    @Bean
    @ConditionalOnProperty("chorux.transport.xmpp.enabled", havingValue = "true")
    fun xmppEventTransport(
        props: XmppTransportProperties,
        registry: RoomRegistry,
        transports: List<EventTransport>,
        redisStore: ObjectProvider<PlaneRedisStore>,
    ): XmppEventTransport {
        props.requireComplete()
        return XmppEventTransport(props, registry, transports, redisStore.ifAvailable)
    }
}
