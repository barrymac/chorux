package it.coining.chorux.surface

import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController

/**
 * Mount B of the connect contract (feathers rung 4): a plain data endpoint
 * rendering the SAME typed source the MCP initialize instructions render
 * from. Not a tool, never in tools/call — L8: four tools is the law.
 */
@RestController
class WellKnownContractController {
    @GetMapping("/.well-known/chorux-contract.json", produces = [MediaType.APPLICATION_JSON_VALUE])
    fun contract(): ResponseEntity<String> =
        ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(ConnectContract.renderJson())
}
