package dev.tessera.player

import org.json.JSONArray
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Test
import java.io.File

/** The shared beacon spec (player/fixtures/beacons.json), also asserted by player/test.mjs and the iOS tests. */
class BeaconSpecTest {
    private val spec = JSONObject(File(System.getProperty("tessera.beaconSpec") ?: "../../../player/fixtures/beacons.json").readText())

    @Test
    fun sessionsMatchTheWebPlayer() {
        val sessions = spec.getJSONArray("sessions")
        var checked = 0
        for (i in 0 until sessions.length()) {
            val s = sessions.getJSONObject(i)
            var clock = s.getLong("clock")
            val q = QoeTracker(s.getString("session_id")) { clock }
            val ctx = s.getJSONObject("context")
            val format = ctx.getString("format")
            val viewer = ctx.optString("viewer_id").ifEmpty { null }
            val steps = s.getJSONArray("steps")
            for (j in 0 until steps.length()) {
                val step = steps.getJSONObject(j)
                val at = "${s.getString("name")}, step $j"
                clock += step.optLong("wait", 0)
                val args = step.optJSONArray("args") ?: JSONArray()
                when {
                    step.has("do") -> {
                        val event = when (val m = step.getString("do")) {
                            "requested" -> q.requested().let { null }
                            "playing" -> q.playing()
                            "waiting" -> q.waiting()
                            "paused" -> q.paused().let { null }
                            "switched" -> q.switched(args.getLong(0), args.optString(1))
                            "served" -> q.served(args.getString(0))
                            "failed" -> q.failed(args.getString(0))
                            "delivered" -> q.delivered(args.getLong(0), args.getString(1)).let { null }
                            else -> error("unknown step $m")
                        }
                        assertEquals(at, if (step.isNull("emits")) null else step.getString("emits"), event)
                        if (event != null) {
                            assertBody(at, step.getJSONObject("body"), beaconBody(q, event, format, viewer))
                            checked++
                        }
                    }
                    step.has("set") -> when (step.getString("set")) {
                        "dropped_frames" -> q.droppedFrames = step.getLong("value")
                        "p2p_rejected" -> q.p2pRejected = step.getLong("value")
                    }
                    step.has("send") -> {
                        val extra = step.optJSONObject("extra")?.toMap().orEmpty()
                        assertBody(at, step.getJSONObject("body"), beaconBody(q, step.getString("send"), format, viewer, extra))
                        checked++
                    }
                }
            }
        }
        assert(checked >= 15) { "only $checked beacons checked" }
    }

    @Test
    fun timingAndPlayerName() {
        assertEquals(spec.getLong("heartbeat_every_ms"), QoeTracker.HEARTBEAT_EVERY_MS)
        assertEquals(spec.getJSONObject("players").getString("android"), QoeTracker.PLAYER)
    }

    @Test
    fun helpersMatchTheWebPlayer() {
        val families = spec.getJSONArray("codec_family")
        for (i in 0 until families.length()) {
            val c = families.getJSONArray(i)
            assertEquals(c.getString(0), c.getString(1), Media.codecFamily(c.getString(0)))
        }
        val rungs = spec.getJSONArray("rung_label")
        for (i in 0 until rungs.length()) {
            val r = rungs.getJSONArray(i)
            assertEquals(r.getString(3), Media.rungLabel(r.getString(0), if (r.isNull(1)) null else r.getString(1), r.getInt(2)))
        }
        val cdn = spec.getJSONObject("cdn_of")
        val cases = cdn.getJSONArray("cases")
        for (i in 0 until cases.length()) {
            val c = cases.getJSONArray(i)
            assertEquals(c.getString(0), if (c.isNull(1)) null else c.getString(1), Media.cdnOf(c.getString(0), cdn.getString("edge")))
        }
        val dh = spec.getJSONObject("decode_health")
        val health = DecodeHealth(dh.getDouble("max_ratio"), dh.getLong("min_frames"))
        val samples = dh.getJSONArray("samples")
        for (i in 0 until samples.length()) {
            val s = samples.getJSONArray(i)
            assertEquals("sample $i", if (s.isNull(2)) null else s.getString(2), health.sample(s.getLong(0), s.getLong(1)))
        }
    }

    @Test
    fun jsonWriterRoundTrips() {
        val body = mapOf("a" to "quote \" slash \\ newline \n tab \t ctl \u0001", "n" to 3_000_000L, "d" to 1.5, "z" to 2.0)
        val back = JSONObject(Json.encode(body))
        assertEquals(body["a"], back.getString("a"))
        assertEquals("""{"a":"x","n":3000000,"d":1.5,"z":2}""", Json.encode(mapOf("a" to "x", "n" to 3_000_000, "d" to 1.5, "z" to 2.0)))
    }

    /** Field by field, through the SDK's own JSON writer (what goes on the wire). */
    private fun assertBody(at: String, expected: JSONObject, actual: Map<String, Any?>) {
        val want = expected.toMap() + ("player" to spec.getJSONObject("players").getString("android"))
        val got = JSONObject(Json.encode(actual)).toMap()
        assertEquals("$at: fields", want.keys.sorted(), got.keys.sorted())
        for (k in want.keys) assertEquals("$at: $k", norm(want[k]), norm(got[k]))
    }

    private fun JSONObject.toMap(): Map<String, Any?> = keys().asSequence().associateWith { if (isNull(it)) null else get(it) }

    private fun norm(v: Any?): Any? = if (v is Number) v.toDouble() else v
}
