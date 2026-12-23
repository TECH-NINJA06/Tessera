' One HTTP request off the render thread: GET (device URL) or POST text/plain (beacon). No cookies, no auth headers.
sub init()
    m.top.functionName = "run"
end sub

sub run()
    xfer = CreateObject("roUrlTransfer")
    url = m.top.url
    q = m.top.query
    if q <> invalid
        sep = "?"
        if Instr(1, url, "?") > 0 then sep = "&"
        for each k in q
            url = url + sep + xfer.Escape(k) + "=" + xfer.Escape(q[k])
            sep = "&"
        end for
    end if
    xfer.SetUrl(url)
    xfer.SetCertificatesFile("common:/certs/ca-bundle.crt")
    xfer.InitClientCertificates()
    xfer.RetainBodyOnError(true)
    port = CreateObject("roMessagePort")
    xfer.SetMessagePort(port)
    if m.top.method = "POST"
        xfer.AddHeader("Content-Type", "text/plain")
        ok = xfer.AsyncPostFromString(m.top.body)
    else
        ok = xfer.AsyncGetToString()
    end if
    if not ok
        m.top.status = -1
        m.top.response = ""
        return
    end if
    msg = wait(15000, port)
    if type(msg) = "roUrlEvent"
        ' status first: observers watch response.
        m.top.status = msg.GetResponseCode()
        m.top.response = msg.GetString()
    else
        xfer.AsyncCancel()
        m.top.status = -1
        m.top.response = ""
    end if
end sub
