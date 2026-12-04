use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::Deserialize;
use taipe_core::log::{Kept, PLACEHOLDER, Redact};
use taipe_redact::{MIN_MATCH_LEN, MIN_PREFIX_LEN, RedactionRules, Rule, RuleError};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    rules: Vec<Rule>,
}

fn parse(toml: &str) -> Result<Vec<Rule>, toml::de::Error> {
    toml::from_str::<Config>(toml).map(|config| config.rules)
}

fn builtin() -> Vec<Rule> {
    parse(include_str!("../rules.toml")).unwrap()
}

fn rules() -> RedactionRules {
    RedactionRules::new(builtin()).unwrap()
}

fn whole(line: &str) -> Kept {
    Kept::Whole(Bytes::copy_from_slice(line.as_bytes()))
}

fn redacted(rules: &RedactionRules, line: &str) -> Option<String> {
    match rules.redact(&whole(line))? {
        Kept::Whole(bytes) => Some(String::from_utf8(bytes.to_vec()).unwrap()),
        Kept::Stub { .. } => panic!("a whole line came back as a stub"),
    }
}

fn stub(rules: &RedactionRules, prefix: &str, suffix: &str) -> Option<(String, String)> {
    let kept = Kept::Stub {
        prefix: Bytes::copy_from_slice(prefix.as_bytes()),
        suffix: Bytes::copy_from_slice(suffix.as_bytes()),
        chaining_values: Bytes::new(),
    };
    match rules.redact(&kept)? {
        Kept::Stub { prefix, suffix, .. } => Some((
            String::from_utf8(prefix.to_vec()).unwrap(),
            String::from_utf8(suffix.to_vec()).unwrap(),
        )),
        Kept::Whole(_) => panic!("a stub came back whole"),
    }
}

fn private_key() -> String {
    format!(
        r"-----BEGIN RSA PRIVATE KEY-----\n{}\n-----END RSA PRIVATE KEY-----",
        "aB3".repeat(30)
    )
}

fn samples() -> Vec<(&'static str, String)> {
    let alnum = |len| "aB3".repeat(len).chars().take(len).collect::<String>();
    let hex = |len| "a3f9".repeat(len).chars().take(len).collect::<String>();
    vec![
        ("aws-access-token", "AKIAIOSFODNN7EXAMPLE".to_owned()),
        ("github-pat", format!("ghp_{}", alnum(36))),
        ("github-oauth", format!("gho_{}", alnum(36))),
        ("github-app-token", format!("ghs_{}", alnum(36))),
        ("github-refresh-token", format!("ghr_{}", alnum(36))),
        ("github-fine-grained-pat", format!("github_pat_{}", alnum(82))),
        ("gitlab-pat", format!("glpat-{}", alnum(20))),
        ("anthropic-key", format!("sk-ant-oat01-{}", alnum(95))),
        ("openai-api-key", format!("sk-proj-{}T3BlbkFJ{}", alnum(74), alnum(74))),
        ("gcp-api-key", format!("AIza{}", alnum(35))),
        ("google-oauth-access-token", format!("ya29.{}", alnum(60))),
        ("huggingface-access-token", format!("hf_{}", "abC".repeat(12))),
        ("npm-access-token", format!("npm_{}", alnum(36))),
        ("pypi-upload-token", format!("pypi-AgEIcHlwaS5vcmc{}", alnum(60))),
        ("slack-bot-token", "xoxb-1234567890-1234567890-aBcDeF".to_owned()),
        ("slack-user-token", format!("xoxp-1234567890-1234567890-1234567890-{}", alnum(32))),
        ("slack-app-token", "xapp-1-A0123456789-1234567890123-abc123".to_owned()),
        ("slack-config-access-token", format!("xoxe.xoxp-1-{}", alnum(164).to_uppercase())),
        ("slack-config-refresh-token", format!("xoxe-1-{}", alnum(146).to_uppercase())),
        ("stripe-access-token", format!("sk_live_{}", alnum(24))),
        ("age-secret-key", format!("AGE-SECRET-KEY-1{}", &"QPZRY9X8GF".repeat(6)[..58])),
        ("digitalocean-pat", format!("dop_v1_{}", hex(64))),
        ("grafana-service-account-token", format!("glsa_{}_{}", alnum(32), hex(8))),
        ("sendgrid-api-token", format!("SG.{}.{}", alnum(22), alnum(43))),
        ("sentry-org-token", format!("sntrys_eyJpYXQiO{}", alnum(80))),
        ("shopify-access-token", format!("shpat_{}", hex(32))),
        ("vault-service-token", format!("hvs.{}", alnum(95))),
        ("docker-pat", format!("dckr_pat_{}", alnum(27))),
        ("tailscale-key", format!("tskey-auth-{}", alnum(40))),
        ("jwt", "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk".to_owned()),
        ("url-userinfo", "://admin:hunter2@".to_owned()),
        ("private-key", private_key()),
        ("private-key-truncated", format!(r"-----BEGIN PRIVATE KEY-----\n{}\n{}", alnum(64), alnum(20))),
    ]
}

#[test]
fn every_builtin_rule_has_a_sample() {
    let ids: Vec<String> = builtin().into_iter().map(|rule| rule.id).collect();
    let sampled: Vec<String> = samples().into_iter().map(|(id, _)| id.to_owned()).collect();
    assert_eq!(ids, sampled);
}

#[test]
fn redacts_each_builtin_rules_sample_inside_a_json_string() {
    let rules = rules();
    for (id, secret) in samples() {
        let line = format!(r#"{{"text":"token {secret} here"}}"#);
        assert_eq!(
            redacted(&rules, &line).as_deref(),
            Some(r#"{"text":"token [RDCTD] here"}"#),
            "{id}"
        );
    }
}

#[test]
fn each_builtin_rule_alone_redacts_its_sample() {
    for ((id, secret), rule) in samples().into_iter().zip(builtin()) {
        let rules = RedactionRules::new([rule]).unwrap();
        assert_eq!(
            redacted(&rules, &secret).as_deref(),
            Some("[RDCTD]"),
            "{id}"
        );
    }
}

#[test]
fn leaves_lines_without_secrets_alone() {
    let rules = rules();
    for line in [
        r#"{"text":"the AKIA prefix alone, ghp_short, sk-ant-api03-short"}"#,
        r#"{"text":"-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----"}"#,
        r#"{"text":"postgres://localhost:5432/db, user@example.com"}"#,
        "",
    ] {
        assert_eq!(redacted(&rules, line), None, "{line}");
    }
}

#[test]
fn redacts_every_secret_in_a_line() {
    let rules = rules();
    let line = format!(
        r#"{{"a":"AKIAIOSFODNN7EXAMPLE","b":"ghp_{}"}}"#,
        "x".repeat(36)
    );
    assert_eq!(
        redacted(&rules, &line).as_deref(),
        Some(r#"{"a":"[RDCTD]","b":"[RDCTD]"}"#)
    );
}

#[test]
fn a_match_runs_to_the_furthest_end_any_rule_reaches() {
    let rules = RedactionRules::new([
        Rule::new("short", "tok_[a-z]{8}"),
        Rule::new("long", "tok_[a-z]{8}[0-9]{8}"),
    ])
    .unwrap();
    assert_eq!(
        redacted(&rules, "x tok_abcdefgh12345678 y").as_deref(),
        Some("x [RDCTD] y")
    );
}

#[test]
fn a_private_key_keeps_its_closing_quote() {
    let rules = rules();
    let key = private_key();
    let line = format!(r#"{{"key":"{key}","next":"KEY-----"}}"#);
    assert_eq!(
        redacted(&rules, &line).as_deref(),
        Some(r#"{"key":"[RDCTD]","next":"KEY-----"}"#)
    );
}

#[test]
fn an_escape_before_a_secret_survives() {
    let rules = rules();
    assert_eq!(
        redacted(&rules, r#"{"text":"a\nAKIAIOSFODNN7EXAMPLE"}"#).as_deref(),
        Some(r#"{"text":"a\n[RDCTD]"}"#)
    );
}

#[test]
fn redacts_a_secret_the_prefix_cut_truncates() {
    let rules = rules();
    let prefix = format!(r#"{{"text":"token ghp_{}"#, "x".repeat(20));
    assert_eq!(
        stub(&rules, &prefix, r#"","n":1}"#),
        Some((
            r#"{"text":"token [RDCTD]"#.to_owned(),
            r#"","n":1}"#.to_owned()
        ))
    );
}

#[test]
fn keeps_a_cut_through_a_rules_literal_prefix() {
    let rules = rules();
    assert_eq!(stub(&rules, r#"{"text":"token gh"#, r#"","n":1}"#), None);
}

#[test]
fn keeps_a_finished_secret_before_the_prefix_cut_apart_from_it() {
    let rules = rules();
    assert_eq!(
        stub(
            &rules,
            r#"{"text":"AKIAIOSFODNN7EXAMPLE and more"#,
            r#"","n":1}"#
        ),
        Some((
            r#"{"text":"[RDCTD] and more"#.to_owned(),
            r#"","n":1}"#.to_owned()
        ))
    );
}

#[test]
fn redacts_a_token_run_opening_the_suffix() {
    let rules = rules();
    assert_eq!(
        stub(&rules, r#"{"text":""#, r#"aB3aB3aB3aB3","n":1}"#),
        Some((r#"{"text":""#.to_owned(), r#"[RDCTD]","n":1}"#.to_owned()))
    );
    assert_eq!(stub(&rules, r#"{"text":""#, r#"short","n":1}"#), None);
}

#[test]
fn redacts_whole_secrets_inside_either_half_of_a_stub() {
    let rules = rules();
    assert_eq!(
        stub(
            &rules,
            r#"{"a":"AKIAIOSFODNN7EXAMPLE","#,
            r#" "b":"AKIAIOSFODNN7EXAMPLE"}"#
        ),
        Some((
            r#"{"a":"[RDCTD]","#.to_owned(),
            r#" "b":"[RDCTD]"}"#.to_owned()
        ))
    );
}

#[test]
fn an_empty_rule_set_redacts_nothing() {
    let rules = RedactionRules::new([]).unwrap();
    assert_eq!(redacted(&rules, "AKIAIOSFODNN7EXAMPLE"), None);
    assert_eq!(
        stub(&rules, "ghp_xxxxxxxxxxxxxxxx", "xxxxxxxxxxxxxxxx"),
        None
    );
}

#[test]
fn rejects_rules_that_could_run_slow_or_destroy_text() {
    let reject = |regex: &str| RedactionRules::new([Rule::new("r", regex)]).unwrap_err();
    assert!(matches!(reject("tok_("), RuleError::Syntax { .. }));
    assert!(matches!(reject("tok_[a-z]+"), RuleError::Unbounded { .. }));
    assert!(matches!(
        reject("tok_[a-z]{20000}"),
        RuleError::Unbounded { .. }
    ));
    assert!(matches!(
        reject("tok_[a-z]{0,3}"),
        RuleError::TooShort { .. }
    ));
    assert!(matches!(reject("[a-z]{8,16}"), RuleError::NoPrefix { .. }));
    assert!(matches!(reject("t[a-z]{8,16}"), RuleError::NoPrefix { .. }));
}

#[test]
fn rejects_a_repeated_rule_id() {
    let error = RedactionRules::new([
        Rule::new("r", "tok_[a-z]{8}"),
        Rule::new("r", "tak_[a-z]{8}"),
    ])
    .unwrap_err();
    assert!(matches!(error, RuleError::Duplicate { id } if id == "r"));
}

#[test]
fn error_messages_name_the_rule_but_redaction_does_not() {
    let error = RedactionRules::new([Rule::new("my-rule", "tok_[a-z]+")]).unwrap_err();
    assert!(error.to_string().contains("my-rule"));
    let rules = rules();
    let out = redacted(&rules, "AKIAIOSFODNN7EXAMPLE").unwrap();
    assert_eq!(out.as_bytes(), PLACEHOLDER);
}

#[test]
fn adversarial_lines_take_linear_time() {
    let rules = rules();
    let started = Instant::now();
    for unit in [
        "-----BEGIN PRIVATE KEY-----",
        "ghp_",
        "xoxp-1234567890",
        "sk-proj-",
        "A",
    ] {
        let line = unit.repeat((1 << 20) / unit.len());
        rules.redact(&whole(&line));
        for end in ["", "\""] {
            rules.redact(&Kept::Stub {
                prefix: format!("{}{end}", &line[..1 << 16]).into(),
                suffix: Bytes::copy_from_slice(&line.as_bytes()[..1 << 16]),
                chaining_values: Bytes::new(),
            });
        }
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn too_many_candidates_at_the_prefix_cut_give_up_towards_redaction() {
    let rules = rules();
    let mut prefix = "-----BEGIN PRIVATE KEY-----x".repeat(600);
    prefix.push_str(r#"","n":1"#);
    let (prefix, _) = stub(&rules, &prefix, "}").unwrap();
    assert!(prefix.ends_with("[RDCTD]"), "{prefix}");
}

#[test]
fn parses_rules_from_toml() {
    let rules = parse(
        r#"
[[rules]]
id = "tok"
regex = '''tok_[a-z]{8}\b'''
"#,
    )
    .unwrap();
    assert_eq!(rules, [Rule::new("tok", r"tok_[a-z]{8}\b")]);
    assert!(parse("").is_err());
    assert_eq!(parse("rules = []").unwrap(), []);
}

#[test]
fn rejects_unknown_fields_in_the_rules_file() {
    for toml in [
        "rules = []\nallowlist = []",
        "[[rules]]\nid = \"tok\"\nregex = 'tok_[a-z]{8}'\nkeywords = [\"tok_\"]",
    ] {
        assert!(parse(toml).is_err(), "{toml}");
    }
}

#[test]
fn redacts_the_whole_run_of_a_longer_token() {
    let rules = rules();
    let token = format!("ghp_{}", "aB3".repeat(20));
    assert_eq!(
        redacted(&rules, &format!(r#"{{"t":"{token}"}}"#)).as_deref(),
        Some(r#"{"t":"[RDCTD]"}"#)
    );
}

#[test]
fn redacts_a_token_followed_by_a_word_byte() {
    let rules = rules();
    assert_eq!(
        redacted(&rules, r#"{"t":"AKIAIOSFODNN7EXAMPLE_backup"}"#).as_deref(),
        Some(r#"{"t":"[RDCTD]_backup"}"#)
    );
}

#[test]
fn redacts_a_private_key_with_no_end() {
    let rules = rules();
    let body = "aB3".repeat(40);
    let line = format!(r#"{{"t":"-----BEGIN RSA PRIVATE KEY-----\n{body}\n{body}","n":1}}"#);
    assert_eq!(
        redacted(&rules, &line).as_deref(),
        Some(r#"{"t":"[RDCTD]","n":1}"#)
    );
}

#[test]
fn redacts_the_password_in_a_url() {
    let rules = rules();
    assert_eq!(
        redacted(&rules, r#"{"t":"postgres://admin:hunter2@db:5432/app"}"#).as_deref(),
        Some(r#"{"t":"postgres[RDCTD]db:5432/app"}"#)
    );
}

#[test]
fn the_placeholder_is_shorter_than_any_match() {
    assert!(PLACEHOLDER.len() < MIN_MATCH_LEN);
}

#[test]
fn redaction_never_lengthens_a_whole_line_or_a_stub_s_suffix() {
    let rules = RedactionRules::new([Rule::new("short", "k3y[a-z]{5}")]).unwrap();
    let line = "k3yabcde ".repeat(100);
    let redacted = redacted(&rules, &line).unwrap();
    assert_eq!(redacted, "[RDCTD] ".repeat(100));
    for (_, secret) in samples() {
        let line = format!("{secret}{secret} {secret}");
        assert!(redacted_len(&line) <= line.len(), "{line}");
    }
    let suffix = r#"aB3aB3aB","n":1}"#;
    let (_, redacted) = stub(&rules, "{", suffix).unwrap();
    assert!(redacted.len() < suffix.len(), "{redacted}");
}

fn redacted_len(line: &str) -> usize {
    redacted(&rules(), line).map_or(line.len(), |line| line.len())
}

#[test]
fn a_prefix_redacted_at_its_cut_grows_by_at_most_the_placeholder_over_a_literal() {
    let rules = RedactionRules::new([Rule::new("short", "k3y[a-z]{5}")]).unwrap();
    let prefix = r#"{"t":"k3y"#;
    let (redacted, _) = stub(&rules, prefix, "}").unwrap();
    assert_eq!(redacted, r#"{"t":"[RDCTD]"#);
    assert_eq!(
        redacted.len() - prefix.len(),
        PLACEHOLDER.len() - MIN_PREFIX_LEN
    );
}
