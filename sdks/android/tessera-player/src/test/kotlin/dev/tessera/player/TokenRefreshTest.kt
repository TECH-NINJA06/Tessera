package dev.tessera.player

import dev.tessera.player.TokenRefreshPolicy.Decision
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class TokenRefreshTest {
    /** A JWS shaped like the edge's viewer tokens; the signature is not checked client-side. */
    private fun jws(payload: String): String {
        val b64 = { s: String -> java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(s.toByteArray()) }
        return "${b64("""{"alg":"EdDSA","typ":"JWT","kid":"k1"}""")}.${b64(payload)}.c2ln"
    }

    @Test
    fun readsExpiry() {
        assertEquals(1_800_000_000L, ViewerToken.expiry(jws("""{"sub":"PID","aud":"v","exp":1800000000}""")))
        assertNull(ViewerToken.expiry(jws("""{"sub":"PID","aud":"v"}""")))
        assertNull(ViewerToken.expiry("not-a-token"))
        assertNull(ViewerToken.expiry("a.@@@.c"))
        assertNull(ViewerToken.expiry(null))
        for (n in 0..6) {
            val s = "x".repeat(n) + "\u00e9"
            val enc = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(s.toByteArray())
            assertEquals(s, String(ViewerToken.base64Url(enc)!!))
        }
    }

    @Test
    fun schedulesAMinuteBeforeExpiry() {
        val p = TokenRefreshPolicy()
        val now = 1_000_000_000_000L
        val token = jws("""{"exp":${now / 1000 + 600}}""")
        assertEquals(540_000L, p.refreshDelayMs(token, now))
        assertEquals("already close to expiry: soon, not in a hot loop", 5_000L, p.refreshDelayMs(token, now + 590_000))
        assertEquals(5_000L, p.refreshDelayMs(token, now + 3_600_000))
        assertNull("unsigned playback: nothing to refresh", p.refreshDelayMs(null, now))
    }

    @Test
    fun refreshesOnceOnAuthFailure() {
        val p = TokenRefreshPolicy()
        assertEquals(Decision.REFRESH, p.onAuthFailure(0))
        assertEquals("one fetch at a time", Decision.WAIT, p.onAuthFailure(100))
        assertTrue(p.reloadPending)
        assertTrue("reload with the new token", p.completed(500, ok = true))
        assertFalse(p.reloadPending)
        assertEquals("the fresh token was refused too", Decision.GIVE_UP, p.onAuthFailure(2_000))
        assertEquals("much later, expiry again: refresh", Decision.REFRESH, p.onAuthFailure(60_000))
        assertFalse("the fetch failed: report it, no reload", p.completed(60_500, ok = false))
        assertEquals(Decision.REFRESH, p.onAuthFailure(61_000))
    }

    @Test
    fun proactiveTokensAreUsedWithoutAFetch() {
        val p = TokenRefreshPolicy()
        assertTrue(p.begin())
        assertFalse("already fetching", p.begin())
        assertFalse("nothing failed: keep the token for later", p.completed(1_000, ok = true))
        assertEquals("a newer token is in hand", Decision.RELOAD, p.onAuthFailure(50_000, newerToken = true))
        assertEquals(Decision.GIVE_UP, p.onAuthFailure(51_000, newerToken = false))
    }

    @Test
    fun authFailureDuringAProactiveFetchWaitsForIt() {
        val p = TokenRefreshPolicy()
        assertTrue(p.begin())
        assertEquals(Decision.WAIT, p.onAuthFailure(10))
        assertTrue(p.completed(20, ok = true))
    }

    @Test
    fun manifestUrlCarriesTheToken() {
        assertEquals("https://e.example/PID.m3u8?token=a.b%2Bc.d", TesseraPlayer.manifestUrl("https://e.example/", "PID", TesseraPlayer.StreamFormat.HLS, "a.b+c.d"))
        assertEquals("https://e.example/PID.mpd", TesseraPlayer.manifestUrl("https://e.example", "PID", TesseraPlayer.StreamFormat.DASH, null))
        val id = TesseraPlayer.newSessionId()
        assertTrue(id, Regex("[0-9a-f]{24}").matches(id))
    }
}
