' Plays the configured playback ID and sends QoE beacons (start, rebuffer, bitrate, heartbeat, error, end).
sub init()
    m.video = m.top.findNode("video")
    m.status = m.top.findNode("status")
    m.heartbeat = m.top.findNode("heartbeat")
    m.video.observeField("state", "onVideoState")
    m.video.observeField("streamingSegment", "onSegment")
    m.heartbeat.observeField("fire", "onHeartbeat")
    m.session = CreateObject("roDeviceInfo").GetRandomUUID()
    m.clock = CreateObject("roTimespan")
    m.beaconUrl = ""
    m.qoe = { startupMs: invalid, rebufferCount: 0, rebufferMs: 0, watchMs: 0, bitrate: invalid, switches: 0, playingSince: invalid, stalledSince: invalid }
    m.video.setFocus(true)
end sub

sub onConfig()
    cfg = m.top.config
    if cfg = invalid or cfg.playbackId = invalid or cfg.playbackId = ""
        m.status.text = "No playback ID configured"
        return
    end if
    m.status.text = "Loading..."
    if cfg.backendUrl <> invalid and cfg.backendUrl <> ""
        ' The backend answers with GET /v1/playback-ids/{id}/device-url: the token is in hls_url.
        m.fetch = CreateObject("roSGNode", "HttpTask")
        m.fetch.url = cfg.backendUrl
        m.fetch.query = { playback_id: cfg.playbackId, device: "roku" }
        m.fetch.observeField("response", "onDeviceUrl")
        m.fetch.control = "RUN"
    else
        play(cfg.edge + "/" + cfg.playbackId + ".m3u8", cfg.edge + "/" + cfg.playbackId + "/beacon", cfg.playbackId)
    end if
end sub

sub onDeviceUrl()
    if m.fetch.status <> 200
        m.status.text = "Could not get a playback URL (HTTP " + m.fetch.status.ToStr() + ")"
        return
    end if
    json = ParseJson(m.fetch.response)
    if json = invalid or json.hls_url = invalid
        m.status.text = "The backend's answer has no hls_url"
        return
    end if
    play(json.hls_url, json.beacon_url, json.playback_id)
end sub

sub play(url as String, beaconUrl as Dynamic, title as Dynamic)
    content = CreateObject("roSGNode", "ContentNode")
    content.url = url
    content.streamFormat = "hls"
    if title <> invalid then content.title = title
    m.video.content = content
    if beaconUrl <> invalid then m.beaconUrl = beaconUrl
    m.clock.Mark()
    m.video.control = "play"
end sub

sub pauseClock(now as Integer)
    if m.qoe.playingSince <> invalid
        m.qoe.watchMs = m.qoe.watchMs + now - m.qoe.playingSince
        m.qoe.playingSince = invalid
    end if
end sub

sub onVideoState()
    state = m.video.state
    now = m.clock.TotalMilliseconds()
    if state = "playing"
        m.status.text = ""
        if m.qoe.stalledSince <> invalid
            m.qoe.rebufferMs = m.qoe.rebufferMs + now - m.qoe.stalledSince
            m.qoe.stalledSince = invalid
        end if
        if m.qoe.playingSince = invalid then m.qoe.playingSince = now
        if m.qoe.startupMs = invalid
            m.qoe.startupMs = now
            sendBeacon("start", {})
            m.heartbeat.control = "start"
        end if
    else if state = "buffering"
        if m.qoe.startupMs <> invalid and m.qoe.stalledSince = invalid
            pauseClock(now)
            m.qoe.stalledSince = now
            m.qoe.rebufferCount = m.qoe.rebufferCount + 1
            sendBeacon("rebuffer", {})
        end if
    else if state = "paused"
        pauseClock(now)
    else if state = "finished" or state = "stopped"
        pauseClock(now)
        m.heartbeat.control = "stop"
        sendBeacon("end", {})
    else if state = "error"
        m.status.text = "Playback error: " + m.video.errorMsg
        sendBeacon("error", { error: Left(m.video.errorMsg, 200) })
    end if
end sub

sub onSegment()
    seg = m.video.streamingSegment
    if seg = invalid or seg.segBitrateBps = invalid or seg.segBitrateBps = 0 then return
    bps = seg.segBitrateBps
    if m.qoe.bitrate <> invalid and bps <> m.qoe.bitrate
        m.qoe.switches = m.qoe.switches + 1
        m.qoe.bitrate = bps
        sendBeacon("bitrate", {})
    else
        m.qoe.bitrate = bps
    end if
end sub

sub onHeartbeat()
    sendBeacon("heartbeat", {})
end sub

sub sendBeacon(event as String, extra as Object)
    if m.beaconUrl = invalid or m.beaconUrl = "" then return
    now = m.clock.TotalMilliseconds()
    watch = m.qoe.watchMs
    if m.qoe.playingSince <> invalid then watch = watch + now - m.qoe.playingSince
    body = { session_id: m.session, event: event, player: "tessera-roku/0.1", format: "hls", watch_ms: watch, rebuffer_count: m.qoe.rebufferCount, rebuffer_ms: m.qoe.rebufferMs, bitrate_switches: m.qoe.switches, position_s: Int(m.video.position) }
    if m.qoe.startupMs <> invalid then body.startup_ms = m.qoe.startupMs
    if m.qoe.bitrate <> invalid then body.bitrate = m.qoe.bitrate
    body.Append(extra)
    task = CreateObject("roSGNode", "HttpTask")
    task.method = "POST"
    task.url = m.beaconUrl
    task.body = FormatJson(body)
    task.control = "RUN"
end sub

function onKeyEvent(key as String, press as Boolean) as Boolean
    ' Back leaves the channel (unhandled); close the QoE session first.
    if press and key = "back" then sendBeacon("end", {})
    return false
end function
