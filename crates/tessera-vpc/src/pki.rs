//! The VPC certificate authority: pool client certificates and the gateway's server certificate.

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    SanType, SerialNumber,
};
use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;
use zeroize::Zeroizing;

const CA_NAME: &str = "Tessera VPC worker CA";
pub const CA_VALIDITY: Duration = Duration::days(3650);
pub const CLIENT_VALIDITY: Duration = Duration::days(90);
pub const SERVER_VALIDITY: Duration = Duration::days(365);

/// SHA-256 of a certificate's DER: how D0 names it.
pub fn fingerprint(der: &[u8]) -> [u8; 32] {
    Sha256::digest(der).into()
}

/// The first certificate of a PEM bundle, as DER.
pub fn first_der(pem: &str) -> anyhow::Result<Vec<u8>> {
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject;
    let c = CertificateDer::pem_slice_iter(pem.as_bytes()).next().ok_or_else(|| anyhow::anyhow!("no certificate in PEM"))??;
    Ok(c.to_vec())
}

fn ca_params() -> CertificateParams {
    let mut p = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, CA_NAME);
    dn.push(DnType::OrganizationName, "Tessera");
    p.distinguished_name = dn;
    p.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    p.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign, KeyUsagePurpose::DigitalSignature];
    p
}

pub struct Ca {
    pub cert_pem: String,
    key: KeyPair,
}

/// A certificate and its new private key (PEM; the key is wiped on drop).
pub struct Issued {
    pub serial: Uuid,
    pub cert_pem: String,
    pub key_pem: Zeroizing<String>,
    pub fingerprint: [u8; 32],
    pub not_after: OffsetDateTime,
}

impl Ca {
    pub fn generate() -> anyhow::Result<Ca> {
        let key = KeyPair::generate()?;
        let mut p = ca_params();
        let now = OffsetDateTime::now_utc();
        p.not_before = now - Duration::hours(1);
        p.not_after = now + CA_VALIDITY;
        let cert = p.self_signed(&key)?;
        Ok(Ca { cert_pem: cert.pem(), key })
    }

    pub fn from_pem(cert_pem: &str, key_pem: &str) -> anyhow::Result<Ca> {
        Ok(Ca { cert_pem: cert_pem.to_string(), key: KeyPair::from_pem(key_pem)? })
    }

    pub fn key_pem(&self) -> Zeroizing<String> {
        Zeroizing::new(self.key.serialize_pem())
    }

    fn issue(&self, mut p: CertificateParams, validity: Duration) -> anyhow::Result<Issued> {
        let serial = Uuid::now_v7();
        let key = KeyPair::generate()?;
        let now = OffsetDateTime::now_utc();
        p.serial_number = Some(SerialNumber::from_slice(serial.as_bytes()));
        p.not_before = now - Duration::minutes(5);
        p.not_after = now + validity;
        let cert = p.signed_by(&key, &Issuer::new(ca_params(), &self.key))?;
        let not_after = p.not_after;
        Ok(Issued {
            serial,
            fingerprint: fingerprint(cert.der()),
            cert_pem: cert.pem(),
            key_pem: Zeroizing::new(key.serialize_pem()),
            not_after: not_after.replace_nanosecond(0).unwrap_or(not_after),
        })
    }

    /// A client certificate for a worker of `pool`.
    pub fn issue_client(&self, pool: Uuid, validity: Duration) -> anyhow::Result<Issued> {
        let mut p = CertificateParams::default();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, format!("tessera-vpc-pool {pool}"));
        p.distinguished_name = dn;
        p.subject_alt_names = vec![SanType::URI(format!("urn:tessera:vpc-pool:{pool}").try_into()?)];
        p.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        p.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        self.issue(p, validity)
    }

    /// The gateway's server certificate for `names` (DNS names or IP addresses).
    pub fn issue_server(&self, names: Vec<String>, validity: Duration) -> anyhow::Result<Issued> {
        let mut p = CertificateParams::new(names)?;
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, "tessera-vpc-gateway");
        p.distinguished_name = dn;
        p.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        p.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        self.issue(p, validity)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificates_chain_to_the_ca_after_a_reload() {
        let ca = Ca::generate().unwrap();
        let again = Ca::from_pem(&ca.cert_pem, &ca.key_pem()).unwrap();
        let pool = Uuid::now_v7();
        let c = again.issue_client(pool, CLIENT_VALIDITY).unwrap();
        assert_eq!(c.fingerprint, fingerprint(&first_der(&c.cert_pem).unwrap()));
        assert!(c.key_pem.contains("PRIVATE KEY") && c.not_after > OffsetDateTime::now_utc() + Duration::days(89));
        let mut roots = rustls::RootCertStore::empty();
        roots.add(rustls::pki_types::CertificateDer::from(first_der(&ca.cert_pem).unwrap())).unwrap();
        let v = rustls::server::WebPkiClientVerifier::builder_with_provider(roots.into(), crate::tls::provider()).build().unwrap();
        let der = rustls::pki_types::CertificateDer::from(first_der(&c.cert_pem).unwrap());
        assert!(v.verify_client_cert(&der, &[], rustls::pki_types::UnixTime::now()).is_ok());
        let other = Ca::generate().unwrap().issue_client(pool, CLIENT_VALIDITY).unwrap();
        let der = rustls::pki_types::CertificateDer::from(first_der(&other.cert_pem).unwrap());
        assert!(v.verify_client_cert(&der, &[], rustls::pki_types::UnixTime::now()).is_err());
    }
}
