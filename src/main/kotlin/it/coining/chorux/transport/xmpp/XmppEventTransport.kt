package it.coining.chorux.transport.xmpp

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.EventTransport
import it.coining.chorux.room.PlaneRedisStore
import it.coining.chorux.room.RoomRegistry
import org.jivesoftware.smack.ConnectionListener
import org.jivesoftware.smack.ReconnectionManager
import org.jivesoftware.smack.SmackException
import org.jivesoftware.smack.XMPPConnection
import org.jivesoftware.smack.packet.Message
import org.jivesoftware.smack.packet.MessageBuilder
import org.jivesoftware.smack.tcp.XMPPTCPConnection
import org.jivesoftware.smack.tcp.XMPPTCPConnectionConfiguration
import org.jivesoftware.smackx.muc.MultiUserChat
import org.jivesoftware.smackx.muc.MultiUserChatManager
import org.jivesoftware.smackx.muc.ParticipantStatusListener
import org.jivesoftware.smackx.ping.PingManager
import org.jxmpp.jid.EntityBareJid
import org.jxmpp.jid.EntityFullJid
import org.jxmpp.jid.impl.JidCreate
import org.jxmpp.jid.parts.Resourcepart
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import redis.clients.jedis.params.SetParams
import java.security.KeyStore
import java.security.MessageDigest
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.LinkedBlockingDeque
import java.util.concurrent.TimeUnit

/**
 * The first real mechanism at the L11 seam (docs/07): one deployment is one
 * JID (the harness identity, L19); a chorux group maps to the MUC localpart
 * verbatim and forms reflexively both ways (L5).
 */
open class XmppEventTransport(
    private val props: XmppTransportProperties,
    private val registry: RoomRegistry,
    /** All seam taps except this one (Spring self-excludes the bean under creation): local sinks hear the room's whole timeline (docs/07). */
    private val transports: List<EventTransport> = emptyList(),
    /** Optional shared plane Redis store for HA inbound MUC stanza & presence deduplication. */
    private val redisStore: PlaneRedisStore? = null,
) : EventTransport, SmartLifecycle {

    companion object {
        const val EMIT_QUEUE_CAPACITY = 1000
        const val PING_SECONDS = 60
        const val REDIAL_SECONDS = 5L
        const val MIRROR_SESSION = "xmpp-rail-mirror"
        const val MIRROR_HANDLE_PREFIX = "rail/"

        fun mirrorHandle(handle: String): String =
            if (handle.startsWith(MIRROR_HANDLE_PREFIX)) handle else "$MIRROR_HANDLE_PREFIX$handle"
    }

    private val log = LoggerFactory.getLogger(XmppEventTransport::class.java)
    private val passkeys = RoomPasskeys.of(props)
    private val lifecycleLock = Any()
    @Volatile private var connection: XMPPTCPConnection? = null
    private val mucs = ConcurrentHashMap<String, MultiUserChat>()
    /** Persisted set of MUC groups this mirror has joined so reconnects rejoin every room automatically. */
    private val joinedGroups = ConcurrentHashMap.newKeySet<String>()
    private val instanceSuffix: String = props.instanceId.trim()
        .replace(Regex("[^A-Za-z0-9._-]"), "-")
        .trim('-')
        .takeLast(24)

    open fun effectiveResource(): String =
        if (instanceSuffix.isBlank()) props.resource else "${props.resource}-$instanceSuffix"

    open fun effectiveNick(): String =
        if (instanceSuffix.isBlank()) props.nick else "${props.nick}-$instanceSuffix"

    internal fun isPeerMirrorNick(from: String): Boolean =
        from == props.nick || from == effectiveNick() || from.startsWith("${props.nick}-")

    @Volatile private var connected = false
    @Volatile private var lastError: String? = null
    @Volatile private var running = false

    open fun isConnected(): Boolean = connected && connection?.let { it.isConnected && it.isAuthenticated } == true
    open fun lastError(): String? = lastError
    open fun queueDepth(): Int = queue.size
    open fun targetHost(): String = "${props.host}:${props.port}"

    internal fun trackedJoinedGroups(): Set<String> = joinedGroups.toSet()

    private data class PendingEmit(val event: ChatEvent, val body: String)

    private val queue = LinkedBlockingDeque<PendingEmit>(EMIT_QUEUE_CAPACITY)
    @Volatile private var worker: Thread? = null

    /** Boot tolerance: the room serves with the rail down; the worker dials in the background. Never throws. */
    override fun start() {
        synchronized(lifecycleLock) {
            if (running) return
            running = true
            val t = Thread({ workLoop() }, "chorux-xmpp-mirror").apply { isDaemon = true }
            worker = t
            t.start()
        }
    }

    override fun stop() {
        val currentWorker: Thread?
        synchronized(lifecycleLock) {
            running = false
            currentWorker = worker
            worker = null
            dropConnection()
        }
        currentWorker?.interrupt()
    }

    override fun isRunning(): Boolean = running
    override fun getPhase(): Int = Int.MAX_VALUE

    override fun emit(event: ChatEvent) {
        val body = WireEnvelope.encode(event) ?: return
        joinedGroups.add(event.group)
        if (!queue.offer(PendingEmit(event, body))) {
            log.error("xmpp mirror queue full ({} events) — dropping {} in {}", EMIT_QUEUE_CAPACITY, event::class.simpleName, event.group)
        }
    }

    private fun workLoop() {
        while (running) {
            val conn = try {
                ensureConnection()
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt(); return
            } catch (e: Exception) {
                lastError = "${e::class.simpleName}: ${e.message ?: "dial failed"}"
                log.error("xmpp rail not up ({}), redialing in {}s", e.toString(), REDIAL_SECONDS)
                if (!sleepInterruptibly(REDIAL_SECONDS)) return
                continue
            }
            val pending = try {
                queue.poll(REDIAL_SECONDS, TimeUnit.SECONDS) ?: continue
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt(); return
            }
            try {
                mucFor(pending.event.group, conn).sendMessage(buildMessage(pending.event.group, pending.body, conn))
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt(); return
            } catch (e: Exception) {
                lastError = "${e::class.simpleName}: ${e.message ?: "send failed"}"
                log.error("xmpp mirror failed for {} in {}: {}", pending.event::class.simpleName, pending.event.group, e.toString())
                if (!queue.offerFirst(pending)) {
                    log.error("xmpp mirror queue full ({} events) — dropping {} in {}", EMIT_QUEUE_CAPACITY, pending.event::class.simpleName, pending.event.group)
                }
                dropConnection()
            }
        }
    }

    private fun sleepInterruptibly(seconds: Long): Boolean = try {
        Thread.sleep(seconds * 1000); true
    } catch (e: InterruptedException) {
        Thread.currentThread().interrupt(); false
    }

    /**
     * The supervisor's dial (Armstrong): serialized under [lifecycleLock]; builds
     * a fresh connection and immediately rejoins every group in [joinedGroups] so
     * quiet rooms never go deaf after a rail blip.
     */
    private fun ensureConnection(): XMPPTCPConnection {
        synchronized(lifecycleLock) {
            connection?.takeIf { connected && it.isConnected }?.let { return it }
            dropConnection()
            val builder = XMPPTCPConnectionConfiguration.builder()
                .setHost(props.host)
                .setPort(props.port)
                .setXmppDomain(JidCreate.domainBareFrom(props.serviceName))
            pinnedTrustManager()?.let { tm ->
                builder.setCustomX509TrustManager(tm)
                builder.setHostnameVerifier { _, _ -> true }
            }
            val conn = XMPPTCPConnection(builder.build())
            ReconnectionManager.getInstanceFor(conn).disableAutomaticReconnection()
            conn.addConnectionListener(object : ConnectionListener {
                override fun connectionClosed() {
                    connected = false
                    lastError = "connection closed"
                }

                override fun connectionClosedOnError(e: Exception) {
                    connected = false
                    lastError = "${e::class.simpleName}: ${e.message ?: "stream error"}"
                }
            })
            val res = effectiveResource()
            conn.connect()
            conn.login(props.username, props.password, Resourcepart.from(res))
            PingManager.getInstanceFor(conn).apply {
                setPingInterval(PING_SECONDS)
                registerPingFailedListener {
                    log.error("xmpp rail ping failed — the tap is declared dead; the supervisor redials")
                    connected = false
                    lastError = "xmpp ping failed"
                }
            }
            connection = conn
            connected = true
            lastError = null
            log.info("xmpp rail up: {}@{}/{} as {}", props.username, props.serviceName, res, effectiveNick())
            // Rejoin all previously joined MUCs on the fresh connection so inbound traffic resumes immediately
            for (g in joinedGroups.toList()) {
                try {
                    if (!mucs.containsKey(g)) {
                        mucs[g] = joinMuc(g, conn)
                    }
                } catch (e: Exception) {
                    log.warn("xmpp reconnect failed to rejoin MUC '{}': {}", g, e.message)
                }
            }
            return conn
        }
    }

    private fun dropConnection() {
        synchronized(lifecycleLock) {
            connected = false
            mucs.clear()
            connection?.let {
                try { ReconnectionManager.getInstanceFor(it).disableAutomaticReconnection() } catch (_: Exception) {}
                try { it.disconnect() } catch (_: Exception) {}
            }
            connection = null
        }
    }

    private fun buildMessage(group: String, body: String, conn: XMPPTCPConnection): MessageBuilder =
        conn.stanzaFactory.buildMessageStanza()
            .to(roomJid(group))
            .ofType(Message.Type.groupchat)
            .setBody(body)

    private fun roomJid(group: String): EntityBareJid = JidCreate.entityBareFrom("$group@${props.mucDomain}")

    override fun sayTo(event: ChatEvent.Said, nick: String) {
        if (nick.isBlank())
            throw IllegalArgumentException("UNDELIVERABLE: blank addressee nick (dialogue tier, docs/10)")
        val live = connection?.takeIf { connected && it.isConnected }
            ?: throw IllegalStateException("UNDELIVERABLE: xmpp transport not running (dialogue tier, docs/10)")
        val jid = occupantJid(event.group, nick)
        try {
            val muc = mucFor(event.group, live)
            if (muc.occupants.none { it.resourcepart.toString() == nick })
                throw IllegalArgumentException("UNDELIVERABLE: no occupant '$nick' in ${event.group} (dialogue tier, docs/10)")
            val body = WireEnvelope.encode(event)
                ?: throw IllegalArgumentException("UNDELIVERABLE: Left never travels (docs/02)")
            muc.createPrivateChat(jid, null).sendMessage(body)
        } catch (e: SmackException.NotConnectedException) {
            connected = false
            throw IllegalStateException("UNDELIVERABLE: rail not connected (dialogue tier, docs/10)", e)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            throw IllegalStateException("UNDELIVERABLE: interrupted mid-send (dialogue tier, docs/10)", e)
        }
    }

    internal fun occupantJid(group: String, nick: String): EntityFullJid {
        val full = JidCreate.entityFullFrom("$group@${props.mucDomain}/$nick")
        require(full.localpart.toString() == group && full.resourcepart.toString() == nick) {
            "UNDELIVERABLE: '$group/$nick' does not survive the rail's parser unchanged (identity stays bytes, docs/10)"
        }
        return full
    }

    /** Local sinks hear the room's whole timeline — a local tap cannot loop, and an ear that hears half the room is half an ear (docs/07). */
    internal fun tapLocal(event: ChatEvent) {
        transports.filter { it !== this }.forEach { tap ->
            try {
                tap.emit(event)
            } catch (e: Exception) {
                log.warn("xmpp local tap {} emit failed for {} in {}: {}", tap::class.simpleName, event::class.simpleName, event.group, e.message)
            }
        }
    }

    internal fun pinnedTrustManager(): X509TrustManager? {
        val pin = props.trustCaPem.trim()
        if (pin.isBlank()) return null
        val source: java.io.InputStream = if (pin.startsWith("-----BEGIN")) {
            pin.byteInputStream()
        } else {
            val file = java.io.File(pin)
            require(file.isFile) {
                "chorux.transport.xmpp.trust-ca-pem is neither PEM content nor an existing file " +
                    "(starts '${pin.take(20).replace("\n", " ")}…') — fail-loud, docs/01"
            }
            file.inputStream()
        }
        return source.use { fis ->
            @Suppress("UNCHECKED_CAST")
            val certs: Collection<X509Certificate> = try {
                CertificateFactory.getInstance("X.509").generateCertificates(fis) as Collection<X509Certificate>
            } catch (e: java.security.cert.CertificateException) {
                emptyList()
            }
            require(certs.isNotEmpty()) {
                "chorux.transport.xmpp.trust-ca-pem holds no parseable certificate — refusing an empty trust anchor (fail-loud, docs/01)"
            }
            val ks = KeyStore.getInstance(KeyStore.getDefaultType())
            ks.load(null, null)
            certs.forEachIndexed { i, c -> ks.setCertificateEntry("chorux-trust-$i", c) }
            val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
            tmf.init(ks)
            tmf.trustManagers.filterIsInstance<X509TrustManager>().first()
        }
    }

    /** Synchronized with [lifecycleLock] so a dropped connection can never insert a dead MUC handle into [mucs]. */
    private fun mucFor(group: String, conn: XMPPTCPConnection): MultiUserChat {
        joinedGroups.add(group)
        mucs[group]?.let { existing ->
            if (connected && connection === conn) return existing
        }
        return synchronized(lifecycleLock) {
            check(connected && connection === conn && conn.isConnected) {
                "xmpp rail connection changed or closed while joining MUC '$group'"
            }
            mucs[group] ?: joinMuc(group, conn).also { mucs[group] = it }
        }
    }

    /**
     * Reflexive formation (L5): attach message & participant listeners BEFORE
     * `createOrJoin` so initial MUC history and roster presence are never missed.
     */
    private fun joinMuc(group: String, conn: XMPPTCPConnection): MultiUserChat {
        val muc = MultiUserChatManager.getInstanceFor(conn).getMultiUserChat(roomJid(group))
        muc.addMessageListener { stanza ->
            val from = stanza.from?.asEntityFullJidIfPossible()?.resourcepart?.toString().orEmpty()
            if (from.isNotBlank() && !isPeerMirrorNick(from)) try {
                val body = stanza.body ?: ""
                if (claimInboundStanza(group, from, stanza.stanzaId, body)) {
                    ingest(WireEnvelope.decode(body, group, from), group, from)
                }
            } catch (e: Exception) {
                log.warn("xmpp ingest dead-lettered in {} (origin {}, at {}): {}", group, from, Instant.now(), e.toString())
            }
        }
        muc.addParticipantStatusListener(object : ParticipantStatusListener {
            override fun joined(participant: EntityFullJid) {
                val nick = participant.resourcepart.toString()
                if (!isPeerMirrorNick(nick) && claimInboundPresence(group, nick, "join")) try {
                    val (_, _, joined) = registry.formOrJoinWithEvent(group, mirrorHandle(nick), MIRROR_SESSION)
                    if (joined != null) tapLocal(joined)
                } catch (e: Exception) {
                    log.warn("xmpp mirror presence dead-lettered: join {} in {} as {}: {}", nick, group, MIRROR_SESSION, e.toString())
                }
            }

            override fun left(participant: EntityFullJid) {
                val nick = participant.resourcepart.toString()
                if (!isPeerMirrorNick(nick) && claimInboundPresence(group, nick, "leave")) try {
                    val left = registry.room(group)?.releaseWithEvent(mirrorHandle(nick), MIRROR_SESSION)
                    if (left != null) tapLocal(left)
                } catch (e: Exception) {
                    log.warn("xmpp mirror presence dead-lettered: left {} in {} as {}: {}", nick, group, MIRROR_SESSION, e.toString())
                }
            }
        })
        val nick = Resourcepart.from(effectiveNick())
        val passkey = passkeys.passkey(group)
        if (passkey == null) {
            muc.createOrJoin(nick)?.makeInstant()
        } else {
            val created = muc.createOrJoin(muc.getEnterConfigurationBuilder(nick).withPassword(passkey).build())
            if (created != null) {
                created.getConfigFormManager().setAndEnablePassword(passkey)
                created.makeInstant()
            }
        }
        return muc
    }

    /** HA inbound deduplication: when multiple replicas share a Redis plane store, only the first pod claims a given MUC stanza. */
    private fun claimInboundStanza(group: String, from: String, stanzaId: String?, body: String): Boolean {
        val store = redisStore ?: return true
        val fingerprint = if (!stanzaId.isNullOrBlank()) "$group:$stanzaId" else {
            val digest = MessageDigest.getInstance("SHA-256")
                .digest("$group|$from|$body".toByteArray(Charsets.UTF_8))
                .joinToString("") { "%02x".format(it) }
                .take(24)
            "$group:$digest"
        }
        val key = "chorux:${store.plane}:xmpp:seen:$fingerprint"
        return try {
            store.pool.resource.use { j ->
                j.set(key, "1", SetParams.setParams().nx().ex(60L)) == "OK"
            }
        } catch (e: Exception) {
            log.warn("xmpp inbound dedup redis error (refusing duplicate ingest): {}", e.toString())
            false
        }
    }

    /** HA presence deduplication: prevents N-way duplicate Joined/Left across sibling replicas. */
    internal fun claimInboundPresence(group: String, nick: String, kind: String): Boolean {
        val store = redisStore ?: return true
        val key = "chorux:${store.plane}:xmpp:pres:$group:$kind:$nick"
        return try {
            store.pool.resource.use { j ->
                j.set(key, "1", SetParams.setParams().nx().ex(5L)) == "OK"
            }
        } catch (e: Exception) {
            log.warn("xmpp presence dedup redis error for {} {} in {}: {}", kind, nick, group, e.toString())
            false
        }
    }

    internal fun ingest(event: ChatEvent, group: String, handle: String) {
        val qualified = mirrorHandle(event.handle)
        try {
            val recorded: ChatEvent? = when (event) {
                is ChatEvent.Said -> {
                    val room = registry.formOrJoin(group, qualified, MIRROR_SESSION).first
                    room.say(qualified, MIRROR_SESSION, event.text, event.formats)
                }
                is ChatEvent.Thought -> {
                    val room = registry.formOrJoin(group, qualified, MIRROR_SESSION).first
                    room.think(qualified, MIRROR_SESSION, event.trace)
                }
                is ChatEvent.Joined -> {
                    registry.formOrJoinWithEvent(group, qualified, MIRROR_SESSION, event.formats).third
                }
                is ChatEvent.Left -> {
                    registry.room(group)?.releaseWithEvent(qualified, MIRROR_SESSION)
                }
                is ChatEvent.Retired -> {
                    registry.room(group)?.retire(qualified, event.evidence, MIRROR_SESSION)
                }
            }
            if (recorded != null) tapLocal(recorded)
        } catch (e: Exception) {
            val detail = when (event) {
                is ChatEvent.Said -> "said \"${event.text}\""
                is ChatEvent.Thought -> "thought \"${event.trace}\""
                is ChatEvent.Retired -> "retire ${event.evidence}"
                else -> event::class.simpleName ?: "event"
            }
            log.warn(
                "xmpp ingest dead-lettered in {} as {} (origin {}, at {}): {}: {}",
                group, qualified, handle, event.at, detail, e.toString()
            )
        }
    }
}
