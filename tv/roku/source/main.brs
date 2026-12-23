' Tessera Roku channel: plays one playback ID (deep link contentId, else the manifest's) over HLS with a URL token.
sub Main(args as Dynamic)
    screen = CreateObject("roSGScreen")
    port = CreateObject("roMessagePort")
    screen.SetMessagePort(port)
    scene = screen.CreateScene("MainScene")
    screen.Show()
    info = CreateObject("roAppInfo")
    pid = info.GetValue("tessera_playback_id")
    if args <> invalid and args.contentId <> invalid and args.contentId <> ""
        pid = args.contentId
    end if
    scene.config = {
        backendUrl: info.GetValue("tessera_backend_url"),
        edge: info.GetValue("tessera_edge"),
        playbackId: pid
    }
    input = CreateObject("roInput")
    input.SetMessagePort(port)
    while true
        msg = wait(0, port)
        msgType = type(msg)
        if msgType = "roSGScreenEvent"
            if msg.IsScreenClosed() then return
        else if msgType = "roInputEvent"
            ' Deep link while running (ECP /input?contentId=...).
            ia = msg.GetInfo()
            if ia <> invalid and ia.contentId <> invalid
                cfg = scene.config
                cfg.playbackId = ia.contentId
                scene.config = cfg
            end if
        end if
    end while
end sub
