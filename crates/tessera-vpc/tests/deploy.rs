//! The customer-VPC deploy assets parse and keep their promises: outbound only, no Tessera secrets, the bucket scoped.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

fn deploy() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy")
}

fn read(p: &Path) -> String {
    std::fs::read_to_string(p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
}

/// Every `.tf` file of a module, parsed, with its text.
fn module(dir: &Path) -> Vec<(String, hcl::Body)> {
    let mut out = vec![];
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "tf") {
            let text = read(&p);
            let body: hcl::Body = hcl::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", p.display()));
            out.push((text, body));
        }
    }
    assert!(out.len() >= 3, "{}: main, variables, outputs", dir.display());
    out
}

fn blocks<'a>(m: &'a [(String, hcl::Body)], ident: &'a str) -> impl Iterator<Item = &'a hcl::Block> + 'a {
    m.iter().flat_map(move |(_, b)| b.blocks().filter(move |x| x.identifier() == ident))
}

fn label(b: &hcl::Block, i: usize) -> String {
    b.labels().get(i).map(|l| l.as_str().to_string()).unwrap_or_default()
}

/// Every `var.x` the module uses is declared, and every declared variable is used.
fn variables_consistent(m: &[(String, hcl::Body)]) {
    let declared: BTreeSet<String> = blocks(m, "variable").map(|b| label(b, 0)).collect();
    let mut used = BTreeSet::new();
    for (text, _) in m {
        let mut rest = text.as_str();
        while let Some(i) = rest.find("var.") {
            let name: String = rest[i + 4..].chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
            used.insert(name);
            rest = &rest[i + 4..];
        }
    }
    assert_eq!(declared, used, "declared vs used variables");
}

#[test]
fn aws_module_is_outbound_only_and_bucket_scoped() {
    let m = module(&deploy().join("terraform/vpc-worker/aws"));
    variables_consistent(&m);
    let resources: Vec<&hcl::Block> = blocks(&m, "resource").collect();
    let kinds: BTreeSet<String> = resources.iter().map(|b| label(b, 0)).collect();
    for k in ["aws_iam_role", "aws_iam_role_policy", "aws_security_group", "aws_ecs_task_definition", "aws_ecs_service", "aws_vpc_endpoint", "aws_secretsmanager_secret"] {
        assert!(kinds.contains(k), "{k} missing: {kinds:?}");
    }
    // No ingress: neither a block in the group nor a separate rule.
    let sg = resources.iter().find(|b| label(b, 0) == "aws_security_group").unwrap();
    assert!(sg.body().blocks().all(|b| b.identifier() != "ingress"));
    assert!(sg.body().blocks().any(|b| b.identifier() == "egress"));
    assert!(!kinds.iter().any(|k| k.contains("ingress") || k == "aws_lb" || k == "aws_security_group_rule"), "{kinds:?}");
    let all: String = m.iter().map(|(t, _)| t.as_str()).collect();
    // Writes only under the Tessera root; no wildcard actions; no Tessera secrets in the account.
    assert!(all.contains(r#"Resource = [local.root_arn]"#) && all.contains("${var.bucket}/${var.tessera_root}/*"));
    assert!(!all.contains("\"s3:*\"") && !all.contains("\"*\""));
    for forbidden in ["TESSERA_DATABASE_URL", "TESSERA_MASTER_KEY", "TESSERA_TEMPORAL_URL", "TESSERA_WORKER_TOKEN", "access_key_id", "secret_access_key"] {
        assert!(!all.contains(forbidden), "{forbidden} in the AWS module");
    }
    assert!(all.contains("TESSERA_VPC_GATEWAY") && all.contains("assign_public_ip = false"));
    let key = blocks(&m, "variable").find(|b| label(b, 0) == "pool_key_pem").unwrap();
    assert!(key.body().attributes().any(|a| a.key() == "sensitive"));
}

#[test]
fn gcp_module_uses_workload_identity_and_scopes_writes() {
    let m = module(&deploy().join("terraform/vpc-worker/gcp"));
    variables_consistent(&m);
    let all: String = m.iter().map(|(t, _)| t.as_str()).collect();
    assert!(all.contains("roles/iam.workloadIdentityUser"));
    assert!(!all.contains("google_service_account_key"), "no keys for the bucket identity");
    let write = blocks(&m, "resource").find(|b| label(b, 0) == "google_storage_bucket_iam_member" && label(b, 1) == "write_root").unwrap();
    assert!(write.body().blocks().any(|b| b.identifier() == "condition"), "writes are conditioned on the root prefix");
    for forbidden in ["TESSERA_DATABASE_URL", "TESSERA_MASTER_KEY", "roles/storage.admin", "roles/owner"] {
        assert!(!all.contains(forbidden), "{forbidden} in the GCP module");
    }
}

/// Render the chart's templates the way `helm template` would for the expressions it uses.
fn render(template: &str, values: &serde_yaml::Value) -> String {
    let lookup = |path: &str| -> serde_yaml::Value {
        match path {
            ".Release.Name" => return serde_yaml::Value::String("test".into()),
            ".Chart.Name" => return serde_yaml::Value::String("tessera-vpc-worker".into()),
            _ => {}
        }
        let mut v = values;
        for k in path.strip_prefix(".Values.").unwrap_or_else(|| panic!("unsupported expression {path}")).split('.') {
            v = &v[k];
        }
        assert!(!v.is_null(), "{path} is not in values.yaml");
        v.clone()
    };
    let scalar = |v: &serde_yaml::Value| match v {
        serde_yaml::Value::String(s) => s.clone(),
        other => serde_yaml::to_string(other).unwrap().trim().to_string(),
    };
    let mut out = String::new();
    let mut rest = template;
    while let Some(i) = rest.find("{{") {
        out.push_str(&rest[..i]);
        let j = rest[i..].find("}}").expect("unclosed {{") + i;
        let expr = rest[i + 2..j].trim().trim_matches('-').trim();
        let mut parts = expr.split('|').map(str::trim);
        let mut v = scalar(&lookup(parts.next().unwrap()));
        for f in parts {
            if f == "quote" {
                v = serde_json::to_string(&v).unwrap();
            } else if let Some(d) = f.strip_prefix("default ") {
                if v.is_empty() {
                    v = d.trim_matches('"').to_string();
                }
            } else {
                panic!("unsupported filter {f}");
            }
        }
        out.push_str(&v);
        rest = &rest[j + 2..];
    }
    out.push_str(rest);
    out
}

#[test]
fn helm_chart_renders_an_outbound_only_worker() {
    let dir = deploy().join("helm/tessera-vpc-worker");
    let chart: serde_yaml::Value = serde_yaml::from_str(&read(&dir.join("Chart.yaml"))).unwrap();
    assert_eq!((chart["apiVersion"].as_str(), chart["name"].as_str()), (Some("v2"), Some("tessera-vpc-worker")));
    let values: serde_yaml::Value = serde_yaml::from_str(&read(&dir.join("values.yaml"))).unwrap();
    let mut docs = vec![];
    for e in std::fs::read_dir(dir.join("templates")).unwrap() {
        let p = e.unwrap().path();
        let text = render(&read(&p), &values);
        let doc: serde_yaml::Value = serde_yaml::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}\n{text}", p.display()));
        assert!(!text.contains("TESSERA_DATABASE_URL") && !text.contains("TESSERA_MASTER_KEY"), "{}", p.display());
        docs.push(doc);
    }
    let kinds: BTreeSet<&str> = docs.iter().filter_map(|d| d["kind"].as_str()).collect();
    assert_eq!(kinds, BTreeSet::from(["Deployment", "NetworkPolicy", "PodDisruptionBudget", "ServiceAccount"]), "no Service or Ingress: nothing listens");

    let dep = docs.iter().find(|d| d["kind"] == "Deployment").unwrap();
    let pod = &dep["spec"]["template"]["spec"];
    assert_eq!(pod["securityContext"]["runAsNonRoot"], serde_yaml::Value::Bool(true));
    let c = &pod["containers"][0];
    assert_eq!(c["image"].as_str(), Some("ghcr.io/tessera/tessera-worker:0.0.1"));
    assert!(c["ports"].is_null(), "the worker exposes no port");
    assert_eq!(c["securityContext"]["readOnlyRootFilesystem"], serde_yaml::Value::Bool(true));
    let env: Vec<(String, String)> = c["env"]
        .as_sequence()
        .unwrap()
        .iter()
        .map(|e| (e["name"].as_str().unwrap().to_string(), e["value"].as_str().unwrap_or_default().to_string()))
        .collect();
    let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
    assert_eq!(get("TESSERA_VPC"), Some("true"));
    assert_eq!(get("TESSERA_VPC_GATEWAY"), Some("vpc.tessera.example:7443"));
    assert_eq!(get("TESSERA_VPC_SLOTS"), Some("1"));
    let secret = pod["volumes"].as_sequence().unwrap().iter().find(|v| v["name"] == "pool-cert").unwrap();
    assert_eq!(secret["secret"]["secretName"].as_str(), Some("tessera-vpc-pool-cert"));
    let creds = pod["volumes"].as_sequence().unwrap().iter().find(|v| v["name"] == "credentials").unwrap();
    assert_eq!(creds["secret"]["secretName"].as_str(), Some("tessera-vpc-no-credentials"));

    let np = docs.iter().find(|d| d["kind"] == "NetworkPolicy").unwrap();
    assert_eq!(np["spec"]["ingress"].as_sequence().map(|s| s.len()), Some(0), "no ingress allowed");
    let types: Vec<&str> = np["spec"]["policyTypes"].as_sequence().unwrap().iter().filter_map(|t| t.as_str()).collect();
    assert_eq!(types, ["Ingress", "Egress"]);
    let to_gateway = np["spec"]["egress"].as_sequence().unwrap().iter().any(|r| r["to"][0]["ipBlock"]["cidr"] == "203.0.113.0/24");
    assert!(to_gateway);

    let sa = docs.iter().find(|d| d["kind"] == "ServiceAccount").unwrap();
    assert!(sa["metadata"]["annotations"]["eks.amazonaws.com/role-arn"].as_str().is_some_and(|a| a.starts_with("arn:aws:iam::")));
}
