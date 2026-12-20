//! Viewer context for breakdowns, derived at the edge and never stored raw: the
//! User-Agent becomes device/OS/browser classes, the CDN's geo header becomes a
//! country code. No IP address or full User-Agent is kept.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientInfo {
    /// desktop, mobile, tablet, tv, other
    pub device: &'static str,
    /// windows, macos, ios, ipados, android, linux, chromeos, tvos, tizen, webos, roku, other
    pub os: &'static str,
    /// chrome, edge, firefox, safari, opera, samsung, native, other
    pub browser: &'static str,
}

pub fn classify(ua: &str) -> ClientInfo {
    let u = ua.to_ascii_lowercase();
    let has = |s: &str| u.contains(s);
    let tv = has("smart-tv") || has("smarttv") || has("tizen") || has("web0s") || has("webos") || has("appletv")
        || has("apple tv") || has("android tv") || has("googletv") || has("crkey") || has("roku")
        || (has("aft") && has("silk")) || has("bravia") || has("hbbtv");
    let os = if has("roku") {
        "roku"
    } else if has("tizen") {
        "tizen"
    } else if has("web0s") || has("webos") {
        "webos"
    } else if has("appletv") || has("apple tv") || has("tvos") {
        "tvos"
    } else if has("ipad") {
        "ipados"
    } else if has("iphone") || has("ipod") || (has("cfnetwork") && has("darwin") && !has("macintosh")) {
        "ios"
    } else if has("android") {
        "android"
    } else if has("cros") {
        "chromeos"
    } else if has("windows") {
        "windows"
    } else if has("mac os x") || has("macintosh") {
        "macos"
    } else if has("linux") || has("x11") {
        "linux"
    } else {
        "other"
    };
    let browser = if has("edg/") || has("edga/") || has("edgios/") {
        "edge"
    } else if has("opr/") || has("opera") {
        "opera"
    } else if has("samsungbrowser") {
        "samsung"
    } else if has("firefox/") || has("fxios/") {
        "firefox"
    } else if has("chrome/") || has("crios/") || has("chromium/") {
        "chrome"
    } else if has("safari/") && has("version/") {
        "safari"
    } else if has("exoplayer") || has("applecoremedia") || has("avplayer") || has("cfnetwork") || has("dalvik") {
        "native"
    } else {
        "other"
    };
    let device = if tv {
        "tv"
    } else if os == "ipados" || has("tablet") || (os == "android" && !has("mobile") && browser != "native") {
        "tablet"
    } else if has("mobi") || os == "ios" || (os == "android" && browser != "native") {
        "mobile"
    } else if matches!(os, "windows" | "macos" | "linux" | "chromeos") {
        "desktop"
    } else {
        "other"
    };
    ClientInfo { device, os, browser }
}

/// Geo headers set by CDNs and load balancers, first match wins.
pub const COUNTRY_HEADERS: &[&str] = &[
    "cloudfront-viewer-country",
    "cf-ipcountry",
    "x-vercel-ip-country",
    "fastly-geo-country",
    "x-country-code",
    "x-tessera-country",
];

/// An ISO 3166-1 alpha-2 code, upper case; `None` for unknown or anonymizer
/// codes (`XX`, `T1`).
pub fn country(value: &str) -> Option<String> {
    let v = value.trim();
    let ok = v.len() == 2 && v.bytes().all(|b| b.is_ascii_alphabetic());
    let v = v.to_ascii_uppercase();
    (ok && v != "XX" && v != "ZZ").then_some(v)
}

pub fn country_from<'a>(header: impl Fn(&str) -> Option<&'a str>) -> Option<String> {
    COUNTRY_HEADERS.iter().find_map(|h| header(h).and_then(country))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_common_agents() {
        let cases = [
            ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36", ("desktop", "windows", "chrome")),
            ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0", ("desktop", "windows", "edge")),
            ("Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15", ("desktop", "macos", "safari")),
            ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1", ("mobile", "ios", "safari")),
            ("Mozilla/5.0 (iPad; CPU OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1", ("tablet", "ipados", "safari")),
            ("Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36", ("mobile", "android", "chrome")),
            ("Mozilla/5.0 (Linux; Android 13; SM-X710) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36", ("tablet", "android", "chrome")),
            ("Mozilla/5.0 (X11; Linux x86_64; rv:133.0) Gecko/20100101 Firefox/133.0", ("desktop", "linux", "firefox")),
            ("Mozilla/5.0 (SMART-TV; LINUX; Tizen 6.0) AppleWebKit/537.36 (KHTML, like Gecko) 76.0.3809.146/6.0 TV Safari/537.36", ("tv", "tizen", "other")),
            ("Mozilla/5.0 (Web0S; Linux/SmartTV) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/87.0.4280.88 Safari/537.36", ("tv", "webos", "chrome")),
            ("Roku/DVP-12.5 (12.5.0.4174-AE)", ("tv", "roku", "other")),
            ("AppleCoreMedia/1.0.0.21F79 (iPhone; U; CPU OS 17_5 like Mac OS X; en_us)", ("mobile", "ios", "native")),
            ("ExoPlayerLib/2.19.1 (Linux; Android 14) ", ("other", "android", "native")),
            ("curl/8.5.0", ("other", "other", "other")),
        ];
        for (ua, (d, o, b)) in cases {
            let c = classify(ua);
            assert_eq!((c.device, c.os, c.browser), (d, o, b), "{ua}");
        }
    }

    #[test]
    fn countries() {
        assert_eq!(country("in").as_deref(), Some("IN"));
        assert_eq!(country(" US ").as_deref(), Some("US"));
        assert_eq!(country("XX"), None);
        assert_eq!(country("T1"), None);
        assert_eq!(country("USA"), None);
        let h = |n: &str| (n == "cf-ipcountry").then_some("de");
        assert_eq!(country_from(h).as_deref(), Some("DE"));
    }
}
