//! CMCD request logs from the shield (spec: "CMCD on segment requests gives the
//! shield and CDN logs per-request session context"). Requests that carry CMCD
//! (forwarded by the CDN as the `CMCD` query argument or the CMCD-* headers) are
//! written to ClickHouse's `cmcd_requests` with the shield's cache outcome.

use uuid::Uuid;

/// (tenant, asset) of a shield path:
/// - `/d3/<tenant>/<asset>/<revision>/<path>`
/// - `/t/<tenant>/<connection>/<root...>/<asset>/<revision>/<path>`: the first two
///   consecutive UUID segments after the connection.
pub fn target_of(path: &str) -> Option<(Uuid, Uuid)> {
    let uuid = |s: &str| Uuid::parse_str(s).ok().filter(|_| s.len() == 36);
    if let Some(rest) = path.strip_prefix("/d3/") {
        let mut it = rest.split('/');
        let tenant = uuid(it.next()?)?;
        let asset = uuid(it.next()?)?;
        uuid(it.next()?)?;
        return Some((tenant, asset));
    }
    let rest = path.strip_prefix("/t/")?;
    let segs: Vec<&str> = rest.split('/').collect();
    let tenant = uuid(segs.first()?)?;
    uuid(segs.get(1)?)?;
    segs[2..].windows(2).find_map(|w| uuid(w[1]).and(uuid(w[0])).map(|asset| (tenant, asset)))
}

/// The `CMCD` query argument, percent-decoded.
pub fn cmcd_query(query: Option<&str>) -> Option<String> {
    url::form_urlencoded::parse(query?.as_bytes()).find(|(k, _)| k == "CMCD").map(|(_, v)| v.into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn targets() {
        let (t, c, a, r) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        assert_eq!(target_of(&format!("/d3/{t}/{a}/{r}/cmaf/720p/chunk_00001.mp4")), Some((t, a)));
        assert_eq!(target_of(&format!("/t/{t}/{c}/tessera/{a}/{r}/cmaf/720p/seg_00001.m4s")), Some((t, a)));
        assert_eq!(target_of(&format!("/t/{t}/{c}/{a}/{r}/hls/master.m3u8")), Some((t, a)));
        assert_eq!(target_of(&format!("/t/{t}/{c}/tessera/{a}/x/seg.m4s")), None);
        assert_eq!(target_of("/t/x/y/z"), None);
        assert_eq!(target_of("/other"), None);
    }

    #[test]
    fn query() {
        assert_eq!(cmcd_query(Some("t=abc&CMCD=br%3D800%2Cot%3Dv%2Csid%3D%22s1%22")).as_deref(), Some(r#"br=800,ot=v,sid="s1""#));
        assert_eq!(cmcd_query(Some("t=abc")), None);
        assert_eq!(cmcd_query(None), None);
    }
}
