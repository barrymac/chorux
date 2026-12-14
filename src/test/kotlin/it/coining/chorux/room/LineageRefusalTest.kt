package it.coining.chorux.room

import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

/** The lineage-aware refusals (2026-11-20 churn receipts): the refusal teaches the recovery. */
internal class LineageRefusalTest {
    private val claims = SeatClaims("g")

    @Test
    fun `same seatSession lineage supersedes zombie connection while preserving single-holder L1`() {
        val (_, first1) = claims.join("omo", "conn-1", seatSession = "lin-A")
        assertTrue(first1)
        val (occ2, first2) = claims.join("omo", "conn-2", seatSession = "lin-A")
        assertTrue(!first2, "superseding own lineage does not emit a duplicate first-join")
        assertTrue(occ2.seatSession == "lin-A")
        claims.requireHeld("omo", "conn-2")
        assertThrows(IllegalStateException::class.java) { claims.requireHeld("omo", "conn-1") }
    }

    @Test
    fun `foreign holder keeps the classic guidance`() {
        claims.join("omo", "conn-1", seatSession = "lin-A")
        val ex = assertThrows(IllegalStateException::class.java) {
            claims.join("omo", "conn-2", seatSession = "lin-B")
        }
        assertTrue(ex.message!!.contains("another live connection"), "foreign holder: ${ex.message}")
        assertTrue(!ex.message!!.contains("YOUR OWN"), "no false own-lineage claim: ${ex.message}")
    }

    @Test
    fun `say refusal carries the revival hint`() {
        val ex = assertThrows(IllegalArgumentException::class.java) { claims.requireHeld("ghost", "conn-9") }
        assertTrue(ex.message!!.contains("lineage revival"), "the say refusal teaches the recovery: ${ex.message}")
    }

    @Test
    fun `occupant carries the declared seatSession for the comparison`() {
        claims.join("omo", "conn-1", seatSession = "lin-A")
        assertTrue(claims.occupantsList().any { it.seatSession == "lin-A" }, "the pulse exposes the lineage")
    }
}
