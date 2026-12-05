package it.coining.chorux.surface

import it.coining.chorux.room.RoomRegistry
import org.springframework.boot.health.contributor.Health
import org.springframework.boot.health.contributor.HealthIndicator
import org.springframework.stereotype.Component

@Component("roomWarmHealthIndicator")
class RoomWarmReadinessIndicator(
    private val registry: RoomRegistry,
) : HealthIndicator {

    override fun health(): Health {
        val err = registry.warmFailure()
        if (err != null) {
            return Health.down(err).withDetail("state", "failed").build()
        }
        if (!registry.isWarmed()) {
            return Health.outOfService().withDetail("state", "warming").build()
        }
        return Health.up()
            .withDetail("state", "warmed")
            .withDetail("rooms", registry.snapshot().size)
            .build()
    }
}
