package it.coining.chorux.surface

import it.coining.chorux.transport.xmpp.XmppEventTransport
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.stereotype.Component

@Component("xmppRailHealthIndicator")
class XmppHealthIndicator(
    private val xmpp: ObjectProvider<XmppEventTransport>,
) : HealthIndicator {

    override fun health(): Health {
        val transport = xmpp.ifAvailable
            ?: return Health.up().withDetail("state", "disabled").build()

        val builder = if (transport.isConnected()) {
            Health.up().withDetail("state", "connected")
        } else {
            Health.down().withDetail("state", "disconnected")
        }
        builder
            .withDetail("host", transport.targetHost())
            .withDetail("resource", transport.effectiveResource())
            .withDetail("queueDepth", transport.queueDepth())
        transport.lastError()?.let { builder.withDetail("lastError", it) }
        return builder.build()
    }
}
