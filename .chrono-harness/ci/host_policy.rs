//! Bind the host-specific steps which run outside the generated installer.
#[cfg(not(verus_keep_ghost))]
use verus_builtin_macros::verus;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

verus! {
pub fn host_inputs() -> [&'static str; 6] {
    [
        include_str!("../../.chrono-harness/ci/bootstrap.sh"),
        include_str!("../../.chrono-harness/setup.sh"),
        include_str!("../../.config/mise/conf.d/template-bootstrap.toml"),
        include_str!("../../.github/workflows/dependabot-auto-merge.yml"),
        include_str!("../../.github/workflows/library.yml"),
        include_str!("../../.github/workflows/file-checks.yml"),
    ]
}

pub fn accepted_step(i: usize, digest: &String) -> (ok: bool)
    ensures ok == (
        (i == 0 && digest@ == "5544fe42d3f768c3da8d46c29bc9e9ea329c18aba39eea3644f270d8f73ece6c"@) ||
        (i == 1 && digest@ == "75c828764768a3af2c44ef1116b56f221baab5aef07a017acfcd0535eda2ae82"@) ||
        (i == 2 && digest@ == "7f96d66413e53a285a283bb5cea89453a18b87623258ec9b7273e645f07cebe3"@) ||
        (i == 3 && digest@ == "78f1f31ef1f47f57776be03d8dcd2b9a46815578eb7373a37d938abd109509df"@) ||
        (i == 4 && digest@ == "a690942407a214b2ef758173b50196f7a5fae02aad8efd7f592a2df1716b04af"@) ||
        (i == 5 && digest@ == "286906369ae98607e273a3068c5ad38ec382a119cdfb97e43767643a5a2d146c"@)
    ),
{
    match i {
        0 => *digest == "5544fe42d3f768c3da8d46c29bc9e9ea329c18aba39eea3644f270d8f73ece6c".to_string(),
        1 => *digest == "75c828764768a3af2c44ef1116b56f221baab5aef07a017acfcd0535eda2ae82".to_string(),
        2 => *digest == "7f96d66413e53a285a283bb5cea89453a18b87623258ec9b7273e645f07cebe3".to_string(),
        3 => *digest == "78f1f31ef1f47f57776be03d8dcd2b9a46815578eb7373a37d938abd109509df".to_string(),
        4 => *digest == "a690942407a214b2ef758173b50196f7a5fae02aad8efd7f592a2df1716b04af".to_string(),
        5 => *digest == "286906369ae98607e273a3068c5ad38ec382a119cdfb97e43767643a5a2d146c".to_string(),
        _ => false,
    }
}

/// Test-only code and boundary-only source must be explicitly identified.
pub fn admitted_source(test: bool, adapter: bool, product: bool, proved: bool, routed: bool) -> (ok: bool)
    ensures ok == (routed && (
        (test && !product && !adapter) ||
        (!test && product && (adapter != proved))
    )),
{
    if !routed || test == product { return false; }
    if test { !adapter } else { adapter != proved }
}

pub fn required_plan(ops: &[String]) -> (ok: bool)
    ensures ok == (ops.len() == 5 && ops@[0]@ == "check.rust-contracts"@
        && ops@[1]@ == "prepare.business-proof"@ && ops@[2]@ == "verify.host"@
        && ops@[3]@ == "verify.business"@ && ops@[4]@ == "test.kameo"@),
{
    ops.len() == 5 && ops[0] == "check.rust-contracts".to_string()
        && ops[1] == "prepare.business-proof".to_string() && ops[2] == "verify.host".to_string()
        && ops[3] == "verify.business".to_string() && ops[4] == "test.kameo".to_string()
}
}

#[cfg(not(verus_keep_ghost))]
mod checks {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn host_steps_match_the_reviewed_deployment() {
        for (i, source) in host_inputs().iter().enumerate() {
            let hash = super::super::native::roadmap_digest(source);
            assert!(
                accepted_step(i, &hash),
                "unexpected host step {i}, sha256 {hash}"
            );
            assert!(!accepted_step(i, &String::new()));
        }
    }

    #[test]
    fn reject_unregistered_rust_exemptions() {
        let catalog: Value = serde_json::from_str(include_str!("../../spec/catalog.json")).unwrap();
        let registry: Value = serde_json::from_str(include_str!("../FILEMAP.json")).unwrap();
        let mut adapters: Vec<String> =
            serde_json::from_value(catalog["rust_sources"]["external_adapters"].clone()).unwrap();
        let mut tests: Vec<String> =
            serde_json::from_value(catalog["rust_sources"]["tests"].clone()).unwrap();
        for row in registry["files"].as_array().unwrap() {
            let path = row["path"].as_str().unwrap();
            if !path.ends_with(".rs") {
                continue;
            }
            let take = |paths: &mut Vec<String>| {
                paths
                    .iter()
                    .position(|s| s == path)
                    .map(|i| paths.remove(i))
                    .is_some()
            };
            let adapter = take(&mut adapters);
            let test = take(&mut tests);
            let routed =
                row["edges"].as_array().unwrap().iter().any(|edge| {
                    edge["kind"] == "test-execution" && edge["to"] == "test:kameo-tests"
                });
            let binding = &row["verification"];
            let proved = binding["role"] == "program"
                && binding["roots"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|root| root["operation"] == "verify.business");
            let product = row["surface"] == "product" && row["owner"] == "kameo";
            assert!(
                admitted_source(test, adapter, product, proved, routed),
                "{path}"
            );
            if test {
                assert_eq!(row["surface"], "test", "{path}");
            }
            if adapter {
                // The upstream inspector only permits contracts on program roots.
                // Keep uncompiled adapters ineligible for a declaration-only proof.
                assert_eq!(binding["role"], "data", "{path}");
            }
        }
        assert!(
            adapters.is_empty() && tests.is_empty(),
            "{adapters:?} {tests:?}"
        );
        assert!(!admitted_source(false, false, true, false, true));
        assert!(!admitted_source(false, false, false, false, true));
        assert!(!admitted_source(false, false, true, true, false));
    }

    #[test]
    fn mandatory_checks_cover_the_rust_unit() {
        let map: Value = serde_json::from_str(include_str!("../FILEMAP.json")).unwrap();
        let projects: Value = serde_json::from_str(include_str!("../projects.json")).unwrap();
        let answers = include_str!("../template-answers.yml");
        assert!(answers.lines().any(|line| line == "rust_contracts: true"));
        assert_eq!(map["require_new_file_classification"], true);
        let mut ops: Vec<String> = serde_json::from_value(
            map["execution_plans"]["test:kameo-tests"]["operations"].clone(),
        )
        .unwrap();
        assert!(required_plan(&ops));
        ops.remove(0);
        assert!(!required_plan(&ops));
        let unit = projects["scripts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "kameo")
            .unwrap();
        assert_eq!(
            unit["actions"]["contracts"],
            json!({
                "operation": "check.rust-contracts",
                "tool": "chrono-judge-registration",
                "argv": ["rust-contracts", ".chrono-harness/config.json"]
            })
        );
        let pr: Value = serde_json::from_str(include_str!("../pr-policy.json")).unwrap();
        assert_eq!(pr["required_checks"], json!(["check", "contract"]));
    }
}
