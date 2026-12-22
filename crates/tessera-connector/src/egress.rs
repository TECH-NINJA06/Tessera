//! Outbound HTTP to hosts a tenant chose: storage endpoints, webhook URLs, CDN health probes (Phase 3 week 33
//! security review, findings H1-H3: SSRF).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Whether an address is fit for a tenant-chosen request: not private, loopback, link-local (169.254.169.254, the
/// cloud metadata service), CGNAT, benchmarking, reserved, multicast or broadcast, and not an IPv6 form wrapping one…
pub fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => public_v6(v6),
    }
}

fn public_v4(v4: Ipv4Addr) -> bool {
    let o = v4.octets();
    !(v4.is_private()
        || v4.is_loopback()
        || v4.is_link_local()
        || v4.is_unspecified()
        || v4.is_broadcast()
        || v4.is_multicast()
        || v4.is_documentation()
        || o[0] == 0 // 0.0.0.0/8: "this network" (reaches localhost on Linux)
        || (o[0] == 100 && (o[1] & 0xc0) == 64) // 100.64.0.0/10 CGNAT (Alibaba metadata)
        || (o[0] == 192 && o[1] == 0 && o[2] == 0) // 192.0.0.0/24 protocol assignments
        || (o[0] == 198 && (o[1] & 0xfe) == 18) // 198.18.0.0/15 benchmarking
        || o[0] >= 240) // 240.0.0.0/4 reserved
}

fn public_v6(v6: Ipv6Addr) -> bool {
    let s = v6.segments();
    if let Some(v4) = v6.to_ipv4_mapped() {
        return public_v4(v4);
    }
    // ::a.b.c.d (deprecated IPv4-compatible), 64:ff9b::/96 (NAT64) and 2002::/16
    // (6to4) carry an IPv4 address that may be private.
    if s[..6] == [0, 0, 0, 0, 0, 0] || s[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        return !v6.is_unspecified() && !v6.is_loopback() && public_v4(Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8));
    }
    if s[0] == 0x2002 {
        return public_v4(Ipv4Addr::new((s[1] >> 8) as u8, s[1] as u8, (s[2] >> 8) as u8, s[2] as u8));
    }
    !(v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        || (s[0] & 0xfe00) == 0xfc00 // unique local (fd00:ec2::254, the AWS IPv6 metadata)
        || (s[0] & 0xffc0) == 0xfe80 // link-local
        || (s[0] & 0xffc0) == 0xfec0 // site-local (deprecated)
        || (s[0] == 0x2001 && s[1] == 0x0db8)) // documentation
}

/// Resolve `host` and keep only public addresses; an error when none is left.
pub async fn resolve_public(host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = host.parse::<IpAddr>() {
        return if is_public(ip) { Ok(vec![SocketAddr::new(ip, port)]) } else { Err(format!("{ip} is not a public address")) };
    }
    let all: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await.map_err(|e| format!("{host} does not resolve ({e})"))?.collect();
    // One private answer taints the name: a resolver mixing both is an attack.
    if let Some(a) = all.iter().find(|a| !is_public(a.ip())) {
        return Err(format!("{host} resolves to a non-public address ({})", a.ip()));
    }
    if all.is_empty() {
        return Err(format!("{host} does not resolve"));
    }
    Ok(all)
}

/// A DNS resolver that refuses non-public addresses (for reqwest 0.12 and 0.13).
#[derive(Debug, Clone, Default)]
pub struct PublicResolver;

#[derive(Debug)]
struct Refused(String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "egress refused: {}", self.0)
    }
}

impl std::error::Error for Refused {}

impl reqwest::dns::Resolve for PublicResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs = resolve_public(&host, 0).await.map_err(|e| Box::new(Refused(e)) as Box<dyn std::error::Error + Send + Sync>)?;
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

impl reqwest013::dns::Resolve for PublicResolver {
    fn resolve(&self, name: reqwest013::dns::Name) -> reqwest013::dns::Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs = resolve_public(&host, 0).await.map_err(|e| Box::new(Refused(e)) as Box<dyn std::error::Error + Send + Sync>)?;
            Ok(Box::new(addrs.into_iter()) as reqwest013::dns::Addrs)
        })
    }
}

/// A client builder for tenant-chosen URLs: public addresses only, no redirects, no proxy from the environment. (A
/// literal IP in the URL skips DNS: callers check literals with [`is_public`] before saving the URL;
pub fn public_client() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .dns_resolver(Arc::new(PublicResolver))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
}

/// Whether a URL's host, when it is a literal address, is public (literal addresses
/// skip the resolver). Names pass: [`PublicResolver`] checks them at connect time.
pub fn literal_ok(url: &str) -> bool {
    match url::Url::parse(url).ok().and_then(|u| u.host_str().map(|h| h.trim_start_matches('[').trim_end_matches(']').to_string())) {
        Some(h) => h.parse::<IpAddr>().map(is_public).unwrap_or(true),
        None => false,
    }
}

/// Check a tenant-chosen URL's host now (literal or resolved).
pub async fn check_url(url: &str) -> Result<(), String> {
    let u = url::Url::parse(url).map_err(|_| "not a valid URL".to_string())?;
    let host = u.host_str().ok_or("has no host")?;
    resolve_public(host, u.port_or_known_default().unwrap_or(443)).await.map(|_| ())
}

static GUARD: AtomicBool = AtomicBool::new(false);

/// From now on, storage connections this process opens connect to public
/// addresses only (production; off in development mode).
pub fn guard_storage(on: bool) {
    GUARD.store(on, Ordering::SeqCst);
}

pub fn storage_guarded() -> bool {
    GUARD.load(Ordering::SeqCst)
}

/// OpenDAL's HTTP transport with [`PublicResolver`] and no redirects.
pub fn opendal_transport() -> opendal::HttpTransporter {
    static T: std::sync::OnceLock<opendal::HttpTransporter> = std::sync::OnceLock::new();
    T.get_or_init(|| {
        let client = reqwest013::Client::builder()
            .dns_resolver(PublicResolver)
            .redirect(reqwest013::redirect::Policy::none())
            .no_proxy()
            .build()
            .expect("http client");
        opendal::HttpTransporter::new(opendal_http_transport_reqwest::ReqwestTransport::new(client))
    })
    .clone()
}

/// `op` with the guarded transport.
pub fn guarded(op: opendal::Operator) -> opendal::Operator {
    let ctx = op.context().with_http_transport(opendal_transport());
    op.with_context(ctx)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_public_addresses() {
        for bad in [
            "127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.169.254", "0.0.0.0", "0.1.2.3",
            "100.100.100.200", "198.18.0.1", "240.0.0.1", "255.255.255.255", "224.0.0.1", "192.0.0.170",
            "::1", "::", "fd00:ec2::254", "fe80::1", "::ffff:169.254.169.254", "::ffff:127.0.0.1",
            "::127.0.0.1", "64:ff9b::a9fe:a9fe", "2002:a9fe:a9fe::1", "2002:0a00:0001::", "ff02::1",
        ] {
            assert!(!is_public(bad.parse().unwrap()), "{bad} must not be public");
        }
        for good in ["8.8.8.8", "1.1.1.1", "52.95.110.1", "2606:4700::1111", "64:ff9b::808:808", "2002:0808:0808::1"] {
            assert!(is_public(good.parse().unwrap()), "{good} is public");
        }
    }

    #[tokio::test]
    async fn resolver_refuses_private_names() {
        assert!(resolve_public("localhost", 80).await.unwrap_err().contains("non-public"));
        assert!(resolve_public("[::1]", 80).await.is_err());
        assert!(resolve_public("169.254.169.254", 80).await.is_err());
        assert_eq!(resolve_public("8.8.8.8", 53).await.unwrap(), vec!["8.8.8.8:53".parse().unwrap()]);
        assert!(check_url("http://127.0.0.1:9/x").await.is_err());
    }

    #[tokio::test]
    async fn clients_do_not_reach_private_hosts_by_name() {
        // A listener on loopback, reached by a name that resolves to it.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let _ = l.accept().await;
            }
        });
        let e = public_client().build().unwrap().get(format!("http://localhost:{port}/")).send().await.unwrap_err();
        assert!(format!("{e:?}").contains("non-public"), "{e:?}");
    }
}
