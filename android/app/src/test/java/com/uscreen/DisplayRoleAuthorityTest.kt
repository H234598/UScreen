package com.uscreen

import com.uscreen.DisplayRoleRequest.Role.EXTENDED
import com.uscreen.DisplayRoleRequest.Role.MIRROR
import java.io.IOException
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import okio.ByteString.Companion.toByteString
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Test

class DisplayRoleAuthorityTest {
    private val binding = "01".repeat(16)
    private val challenge = "02".repeat(16)
    private val requestId = "03".repeat(16)
    private val key = "ab".repeat(32)
    private val capability = "0:mirror:capability:none:none"
    private val store = MemoryStore()
    private val authority = DisplayRoleAuthority(store)
    private var pollSerial = 0L

    @Test fun bootstrappingMatchesFixedProofAndCannotReplaceAnExistingBindingOrKey() {
        assertNull(choose(EXTENDED))
        assertNull(poll(capability))
        assertNull(authority.provision(binding, challenge, key.uppercase()))
        val result = "USCREEN_ROLE_PROVISION_V2:$binding:$challenge:" +
            "8b4090dfd406ef5de7bdf8133d17c638606567caf2f8753f9e8655a21abe605c"
        assertEquals(result, authority.provision(binding, challenge, key))
        assertEquals(result, DisplayRoleAuthority(store).provision(binding, challenge, key))
        assertEquals(1, store.writes)
        assertNull(choose(EXTENDED))
        assertNull(authority.provision("04".repeat(16), challenge, key))
        assertNull(authority.provision(binding, challenge, "cd".repeat(32)))
        assertEquals(1, store.writes)
    }

    @Test fun checkpointAndResultMatchIndependentWireVectorsAndSeparateProofDomains() {
        val freshMac = "0a6bf9796465f3d8200e41df2262f650672d5e224003b16694a8a7b566106db7"
        val established = listOf(binding, key, capability, "$requestId:extended", "0").joinToString("\n")
        store.value = established
        val expected = "USCREEN_ROLE_POLL_V2:$binding:$challenge:0:$requestId:extended:0:" +
            "2ecca9e7b15ec5c0a3ec009713ecbea3990b6084124c53b3cf815b008f58679d"
        assertEquals(expected, authority.poll(binding, challenge, capability, freshMac))
        assertNull(authority.poll(binding, "04".repeat(16), capability, freshMac))
        assertNull(authority.poll("04".repeat(16), challenge, capability, freshMac))
        assertNull(authority.poll(binding, challenge, capability, "8b4090dfd406ef5de7bdf8133d17c638606567caf2f8753f9e8655a21abe605c"))
        assertNull(authority.poll(binding, challenge, capability, proof("request", "$binding:$challenge:$capability")))
        assertNull(authority.poll(binding, challenge, capability, proof("checkpoint", "$binding:$challenge:$capability", "cd".repeat(32))))
        assertEquals(0, store.writes)

        val confirmed = "1:extended:confirmed:$requestId:extended"
        val confirmedMac = "d2b53446662a4251e97364f523a7e0bf011d4a245e90fe9652b60a4bcf8049a9"
        assertEquals(
            "USCREEN_ROLE_POLL_V2:$binding:$challenge:1:none:none:none:" +
                "fd4ccc75289464538154dabb6afe38ed0802a467458d12d6621e1c52ecaf250b",
            authority.poll(binding, challenge, confirmed, confirmedMac),
        )
        assertEquals(1, store.writes)
    }

    @Test fun bothRoleDirectionsAreConfirmedWithDurableMonotonicCheckpoints() {
        establish()
        val extension = checkNotNull(choose(EXTENDED))
        val firstCommit = "1:extended:confirmed:${extension.id}:extended"
        val matchingReply = poll(firstCommit)
        assertEquals(reply(challenge, "1:none:none:none"), matchingReply)
        val restarted = DisplayRoleAuthority(store)
        val nextChallenge = "04".repeat(16)
        assertEquals(reply(nextChallenge, "1:none:none:none"), poll(firstCommit, nextChallenge, restarted))
        assertNotEquals(matchingReply, poll(firstCommit, nextChallenge, restarted))
        assertEquals(4, store.writes)
        assertNull(poll(capability, nextChallenge, restarted))
        assertNull(poll("1:mirror:capability:none:none", nextChallenge, restarted))

        val mirror = checkNotNull(choose(MIRROR, restarted))
        assertEquals(reply(challenge, "1:${mirror.id}:mirror:1"), poll(firstCommit))
        assertNull(poll("2:extended:confirmed:${mirror.id}:extended"))
        assertEquals(reply(challenge, "2:none:none:none"), poll("2:mirror:confirmed:${mirror.id}:mirror"))
        assertNull(poll(firstCommit))
        assertEquals(6, store.writes)
    }

    @Test fun supersededResultLeavesNewestChoiceAndItsOriginalBaseRevisionIntact() {
        establish()
        val old = checkNotNull(choose(EXTENDED))
        val latest = checkNotNull(choose(MIRROR))
        val oldCommit = "1:extended:confirmed:${old.id}:extended"
        val pending = "1:${latest.id}:mirror:0"
        assertEquals(reply(challenge, pending), poll(oldCommit))
        val nextChallenge = "04".repeat(16)
        assertEquals(reply(nextChallenge, pending), poll(oldCommit, nextChallenge, DisplayRoleAuthority(store)))
        assertNull(poll(capability))
        val changed = "2:extended:changed:${latest.id}:mirror"
        assertEquals(reply(challenge, "2:none:none:none"), poll(changed))
        val newest = checkNotNull(choose(MIRROR))
        assertEquals(reply(challenge, "2:${newest.id}:mirror:2"), poll(changed))
    }

    @Test fun refusesMalformedCheckpointEvenWithValidProof() {
        establish()
        for (invalid in listOf(
            "01:mirror:capability:none:none",
            "+1:mirror:capability:none:none",
            "-1:mirror:capability:none:none",
            "9223372036854775808:mirror:capability:none:none",
            "1:graphics:capability:none:none",
            "1:mirror:capability:$requestId:mirror",
            "1:mirror:confirmed:$requestId:extended",
            "1:mirror:changed:none:none",
            "1:mirror:pending:$requestId:mirror",
            "1:mirror:capability:none:none:",
        )) {
            assertNull(invalid, poll(invalid))
        }
        assertEquals(2, store.writes)
    }

    @Test fun durableWriteFailureReturnsNoSuccessForProvisionChoiceOrCheckpoint() {
        store.failWrites = true
        assertNull(authority.provision(binding, challenge, key))
        assertNull(store.value)
        store.failWrites = false
        establish()
        store.failWrites = true
        assertNull(choose(MIRROR))
        assertEquals(reply(challenge, "0:none:none:none"), poll(capability))
        store.failWrites = false
        val request = checkNotNull(choose(EXTENDED))
        val noSlot = "1:mirror:no_slot:${request.id}:extended"
        store.failWrites = true
        assertNull(poll(noSlot))
        assertEquals(reply(challenge, "0:${request.id}:extended:0"), poll(capability))
        store.failWrites = false
        assertEquals(reply(challenge, "1:none:none:none"), poll(noSlot, to = DisplayRoleAuthority(store)))
    }

    @Test fun corruptedPrivateStateCannotBeTreatedAsAnUnprovisionedDevice() {
        store.value = "invalid"
        assertNull(authority.provision(binding, challenge, key))
        assertNull(poll(capability))
        assertNull(choose(MIRROR))
        assertEquals(0, store.writes)
    }

    @Test fun presentsOnlyVerifiedCapabilitiesAndDurablyRecordedChoices() {
        assertNull(authority.presentation.value.effective)
        assertNotNull(authority.provision(binding, challenge, key))
        assertNull(authority.presentation.value.effective)
        assertNull(authority.epoch.grant.value)
        assertNull(authority.poll(binding, challenge, capability, "00".repeat(32)))
        assertNull(authority.epoch.grant.value)
        assertNotNull(poll(capability))
        assertEquals(MIRROR, authority.presentation.value.effective)

        store.failWrites = true
        assertNull(choose(EXTENDED))
        assertNull(authority.presentation.value.pending)
        store.failWrites = false
        val request = checkNotNull(choose(EXTENDED))
        assertEquals(MIRROR, authority.presentation.value.effective)
        assertEquals(request, authority.presentation.value.pending)

        val restarted = DisplayRoleAuthority(store)
        restarted.refreshPresentation()
        assertNull(restarted.epoch.grant.value)
        assertEquals(request, restarted.presentation.value.pending)
        assertNotNull(poll(capability, to = restarted))
        assertNull(restarted.epoch.grant.value)
        assertEquals(request, restarted.presentation.value.pending)
    }

    @Test fun aLegacyAuthenticatedCheckpointIsOnlyHistoryUntilTheCurrentSessionIsProved() {
        establish()
        assertEquals(MIRROR, authority.presentation.value.effective)
        assertNull(authority.presentation.value.currentSelection(EXTENDED, authority.epoch.grant.value))
        assertNull(authority.presentation.value.currentSelection(MIRROR, authority.epoch.grant.value))
        assertNull(authority.recordChoice(EXTENDED))
        assertNull(authority.presentation.value.pending)
    }

    @Test fun acceptsThePinnedLeaseVectorsOnlyAfterTheExactCurrentHello() {
        val nonce = "05".repeat(16)
        val gate = DisplayRoleEpoch { nonce }
        val fresh = DisplayRoleAuthority(store, gate)
        val owner = Any()
        val socket = Any()
        val checkpointMac = "3e5c16cfece08c2447fe0eb9b013dd9214640e78eea0a88876d1805e3288c654"
        store.value = listOf(binding, key, capability, "$requestId:extended", "0").joinToString("\n")
        val poll = { fresh.poll(binding, challenge, capability, checkpointMac, nonce, "7") }

        assertNull(poll())
        gate.start(owner)
        assertEquals(nonce, gate.offer(owner, socket))
        gate.accept(owner, Any(), MIRROR)
        assertNull(poll())
        gate.accept(owner, socket, MIRROR)
        val epochOnly = proof("checkpoint_epoch", "$binding:$challenge:$nonce:$capability")
        assertNull(fresh.poll(binding, challenge, capability, epochOnly, nonce))
        assertNull(fresh.poll(binding, challenge, capability, epochOnly, nonce, "7"))
        assertNull(fresh.poll(binding, challenge, capability, checkpointMac, pollSerial = "7"))
        for (invalid in listOf("0", "-1", "07", "+7", "9223372036854775808")) {
            assertNull(fresh.poll(binding, challenge, capability, checkpointMac, nonce, invalid))
        }
        assertEquals(
            "USCREEN_ROLE_POLL_V2:$binding:$challenge:0:$requestId:extended:0:" +
                "fd8c4fe51771764e002cb703d932dce21c508a472183245ea2461363d2b63371",
            poll(),
        )
        val grant = checkNotNull(gate.grant.value)
        assertEquals(MIRROR, fresh.presentation.value.currentSelection(MIRROR, grant))
        assertNull(fresh.presentation.value.currentSelection(EXTENDED, grant))

        gate.disconnect(owner, socket)
        assertNull(poll())
        assertNull(fresh.recordChoice(EXTENDED, grant, owner))
        assertEquals(requestId, fresh.presentation.value.pending?.id)
        assertEquals(0, store.writes)
    }

    @Test fun stopDisconnectAndHandoffRejectChoicesStagedBeforeAtomicReplacement() {
        establish()
        val gate = authority.epoch
        val owner = Any()
        val before = store.value
        for (invalidation in listOf<(Any) -> Unit>(
            { gate.stop(owner) },
            { socket -> gate.disconnect(owner, socket) },
            { gate.offer(owner, Any()) },
        )) {
            gate.start(owner)
            val socket = Any()
            val nonce = checkNotNull(gate.offer(owner, socket))
            gate.accept(owner, socket, MIRROR)
            assertNotNull(epochPoll(capability, nonce))
            val grant = checkNotNull(gate.grant.value)
            store.beforeCommit = { invalidation(socket) }
            assertNull(authority.recordChoice(EXTENDED, grant, owner))
            store.beforeCommit = null
            assertEquals(before, store.value)
            assertNull(authority.presentation.value.pending)
            assertNull(epochPoll(capability, nonce))
            assertNull(authority.recordChoice(EXTENDED, grant, owner))
        }
        assertNotNull(choose(EXTENDED))
    }

    @Test fun anOldSignedPollCannotAuthorizeAReplacementWithTheSameRoleAndRevision() {
        establish()
        val gate = authority.epoch
        val oldOwner = Any()
        val firstSocket = Any()
        gate.start(oldOwner)
        val oldNonce = checkNotNull(gate.offer(oldOwner, firstSocket))
        gate.accept(oldOwner, firstSocket, MIRROR)
        assertNotNull(epochPoll(capability, oldNonce))
        val oldGrant = checkNotNull(gate.grant.value)
        val pending = checkNotNull(authority.recordChoice(EXTENDED, oldGrant, oldOwner))

        val newOwner = Any()
        val newSocket = Any()
        gate.start(newOwner)
        val newNonce = checkNotNull(gate.offer(newOwner, newSocket))
        gate.accept(newOwner, newSocket, MIRROR)
        assertNotEquals(oldNonce, newNonce)
        assertNull(epochPoll(capability, oldNonce))
        assertNull(gate.grant.value)
        assertEquals(pending, authority.presentation.value.pending)
        assertNotNull(epochPoll(capability, newNonce))
        gate.stop(oldOwner)
        gate.disconnect(oldOwner, firstSocket)
        val newGrant = checkNotNull(gate.grant.value)
        assertEquals(newNonce, newGrant.epoch)
        assertNull(authority.recordChoice(MIRROR, oldGrant, oldOwner))
        assertNull(authority.recordChoice(MIRROR, newGrant, oldOwner))
        assertEquals(pending, authority.presentation.value.pending)
    }

    @Test fun elapsedHostLeaseCannotPublishAfterStagedWriteReachedTheDeadline() {
        var now = 100L
        val gate = DisplayRoleEpoch(elapsedMillis = { now })
        val fresh = DisplayRoleAuthority(store, gate)
        val owner = Any()
        val socket = Any()
        establish()
        gate.start(owner)
        val nonce = checkNotNull(gate.offer(owner, socket))
        gate.accept(owner, socket, MIRROR)
        assertNotNull(epochPoll(capability, nonce, fresh))
        val grant = checkNotNull(gate.grant.value)
        val before = store.value
        store.beforeCommit = { now = 4_100L }
        assertNull(fresh.recordChoice(EXTENDED, grant, owner))
        assertEquals(before, store.value)
        assertNull(fresh.presentation.value.pending)
    }

    @Test fun replayOnTheStillOpenSocketCannotRenewAnAcceptedPoll() {
        var now = 100L
        val gate = DisplayRoleEpoch(elapsedMillis = { now })
        val fresh = DisplayRoleAuthority(store, gate)
        val owner = Any()
        val socket = Any()
        establish()
        gate.start(owner)
        val nonce = checkNotNull(gate.offer(owner, socket))
        gate.accept(owner, socket, MIRROR)
        assertNotNull(epochPoll(capability, nonce, fresh, serial = 4))
        val first = checkNotNull(gate.grant.value)
        assertEquals(4_100L, first.expiresAtMillis)

        now = 3_900L
        assertNull(epochPoll(capability, nonce, fresh, serial = 4))
        assertNull(epochPoll(capability, nonce, fresh, serial = 3))
        assertEquals(first, gate.grant.value)
        now = 4_099L
        assertEquals(1L, gate.remainingMillis(first))
        now = 4_100L
        assertNotNull(poll(capability, to = fresh))
        assertNull(fresh.recordChoice(EXTENDED, first, owner))
        assertNull(fresh.presentation.value.pending)
        assertNotNull(epochPoll(capability, nonce, fresh, serial = 5))
        val renewed = checkNotNull(gate.grant.value)
        assertEquals(8_100L, renewed.expiresAtMillis)
        assertNotNull(fresh.recordChoice(EXTENDED, renewed, owner))
    }

    @Test fun deliveryDelayAndPostAuthenticationWriteFailureRespectTheLeaseBoundary() {
        var now = 1_000L
        val gate = DisplayRoleEpoch(elapsedMillis = { now })
        val fresh = DisplayRoleAuthority(store, gate)
        val owner = Any()
        val socket = Any()
        establish()
        gate.start(owner)
        val nonce = checkNotNull(gate.offer(owner, socket))
        gate.accept(owner, socket, MIRROR)
        val oldArrival = now
        val unseenProof = proof("checkpoint_lease", "$binding:$challenge:$nonce:3:$capability")
        now = 5_000L
        assertNull(epochPoll(capability, nonce, fresh, serial = 2, arrivedAtMillis = oldArrival))
        // A higher signed message never admitted on this session is a new arrival.
        // This authorizes only the four-second UI lease, not a live Host commit.
        assertNotNull(fresh.poll(binding, challenge, capability, unseenProof, nonce, "3", now))
        val current = checkNotNull(gate.grant.value)
        assertEquals(9_000L, current.expiresAtMillis)

        val next = "1:mirror:unavailable:$requestId:extended"
        store.failWrites = true
        assertNull(epochPoll(next, nonce, fresh, serial = 4))
        store.failWrites = false
        now = 5_100L
        assertNull(epochPoll(next, nonce, fresh, serial = 4))
        assertEquals(current, gate.grant.value)
        assertNotNull(epochPoll(next, nonce, fresh, serial = 5))
        assertEquals(1L, gate.grant.value?.revision)
    }

    @Test fun presentsAndRestoresOnlyTheLatestLocallyCorrelatedHostResult() {
        establish()
        val earlier = checkNotNull(choose(EXTENDED))
        val latest = checkNotNull(choose(MIRROR))
        assertNotNull(poll("1:extended:confirmed:${earlier.id}:extended"))
        assertEquals(EXTENDED, authority.presentation.value.effective)
        assertEquals(latest, authority.presentation.value.pending)
        assertNull(authority.presentation.value.resolution)

        val noSlot = "2:extended:no_slot:${latest.id}:mirror"
        store.failWrites = true
        assertNull(poll(noSlot))
        assertEquals(latest, authority.presentation.value.pending)
        assertNull(authority.presentation.value.resolution)
        store.failWrites = false
        assertNotNull(poll(noSlot))
        val denied = DisplayRoleAuthority.Resolution(latest, DisplayRoleAuthority.Outcome.NO_SLOT)
        assertEquals(denied, authority.presentation.value.resolution)
        assertNull(authority.presentation.value.pending)
        assertEquals(EXTENDED, authority.presentation.value.effective)

        val restarted = DisplayRoleAuthority(store)
        restarted.refreshPresentation()
        assertEquals(denied, restarted.presentation.value.resolution)
        assertNotNull(poll("3:extended:unavailable:${earlier.id}:extended", to = restarted))
        assertEquals(denied, restarted.presentation.value.resolution)
        val retry = checkNotNull(choose(MIRROR, restarted))
        assertNull(restarted.presentation.value.resolution)
        assertNotNull(poll("4:mirror:confirmed:${retry.id}:mirror", to = restarted))
        assertEquals(MIRROR, restarted.presentation.value.effective)
        assertEquals(DisplayRoleAuthority.Outcome.CONFIRMED, restarted.presentation.value.resolution?.outcome)
        assertNull(restarted.presentation.value.pending)
    }

    @Test fun eitherDirectionKeepsTheOldSelectionUntilTheReplacementControlOwnerConfirms() {
        establish()
        val gate = authority.epoch
        val owner = Any()
        gate.start(owner)
        var socket = Any()
        var nonce = checkNotNull(gate.offer(owner, socket))
        gate.accept(owner, socket, MIRROR)
        assertNotNull(epochPoll(capability, nonce))

        for ((revision, roles) in listOf(MIRROR to EXTENDED, EXTENDED to MIRROR).withIndex()) {
            val (oldRole, target) = roles
            val request = checkNotNull(authority.recordChoice(target, gate.grant.value, owner))
            val result = "${revision + 1}:${target.wireName}:confirmed:${request.id}:${target.wireName}"
            assertEquals(oldRole, authority.presentation.value.currentSelection(oldRole, gate.grant.value))
            assertEquals(request, authority.presentation.value.pending)
            gate.disconnect(owner, socket)
            val staleNonce = nonce
            val stale = Any()
            socket = stale
            nonce = checkNotNull(gate.offer(owner, socket))
            gate.accept(owner, socket, target)
            assertNull(epochPoll(result, staleNonce))
            assertEquals(request, authority.presentation.value.pending)
            assertNull(authority.presentation.value.currentSelection(target, gate.grant.value))
            assertNotNull(epochPoll(result, nonce))
            assertEquals(target, authority.presentation.value.currentSelection(target, gate.grant.value))
            assertNull(authority.presentation.value.pending)
        }
    }

    private fun choose(role: DisplayRoleRequest.Role, to: DisplayRoleAuthority = authority): DisplayRoleRequest? {
        val effective = to.presentation.value.effective ?: return to.recordChoice(role)
        val owner = Any()
        val socket = Any()
        to.epoch.start(owner)
        val nonce = checkNotNull(to.epoch.offer(owner, socket))
        to.epoch.accept(owner, socket, effective)
        val checkpoint = checkNotNull(store.value).split('\n')[2]
        assertNotNull(epochPoll(checkpoint, nonce, to))
        return to.recordChoice(role, to.epoch.grant.value, owner)
    }

    private fun epochPoll(
        checkpoint: String,
        epoch: String,
        to: DisplayRoleAuthority = authority,
        serial: Long = ++pollSerial,
        arrivedAtMillis: Long = to.epoch.nowMillis(),
    ): String? = to.poll(
        binding, challenge, checkpoint, proof("checkpoint_lease", "$binding:$challenge:$epoch:$serial:$checkpoint"),
        epoch, serial.toString(), arrivedAtMillis,
    )

    private fun establish() {
        assertNotNull(authority.provision(binding, challenge, key))
        assertEquals(reply(challenge, "0:none:none:none"), poll(capability))
    }

    private fun poll(checkpoint: String, nonce: String = challenge, to: DisplayRoleAuthority = authority): String? =
        to.poll(binding, nonce, checkpoint, proof("checkpoint", "$binding:$nonce:$checkpoint"))

    private fun reply(nonce: String, status: String): String {
        val fields = "$binding:$nonce:$status"
        return "USCREEN_ROLE_POLL_V2:$fields:${proof("request", fields)}"
    }

    private fun proof(domain: String, fields: String, secret: String = key): String {
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(secret.toByteArray(Charsets.US_ASCII), "HmacSHA256"))
        return mac.doFinal("uscreen-role-dump-v2:$domain:$fields".toByteArray(Charsets.US_ASCII)).toByteString().hex()
    }

    private class MemoryStore : DisplayRoleAuthority.Store {
        var value: String? = null
        var writes = 0
        var failWrites = false
        var beforeCommit: (() -> Unit)? = null

        override fun read(): String? = value

        override fun write(value: String, commit: (() -> Unit) -> Boolean): Boolean {
            if (failWrites) throw IOException("Synthetic storage failure")
            beforeCommit?.invoke()
            return commit {
                this.value = value
                writes++
            }
        }
    }
}
