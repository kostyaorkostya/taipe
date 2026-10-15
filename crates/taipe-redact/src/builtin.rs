//! Formats adapted from gitleaks' rules (<https://github.com/gitleaks/gitleaks>,
//! MIT, Copyright (c) 2019 Zachary Rice), with unbounded repetitions bounded,
//! trailing delimiter groups dropped, and no leading `\b`: in JSON a secret
//! may follow an escape such as `\n`, whose letter is a word byte.

use crate::Rule;

const RULES: &[(&str, &str)] = &[
    (
        "aws-access-token",
        r"(?:A3T[A-Z0-9]|AKIA|ASIA|ABIA|ACCA)[A-Z2-7]{16}\b",
    ),
    ("github-pat", r"ghp_[0-9a-zA-Z]{36}"),
    ("github-oauth", r"gho_[0-9a-zA-Z]{36}"),
    ("github-app-token", r"(?:ghu|ghs)_[0-9a-zA-Z]{36}"),
    ("github-refresh-token", r"ghr_[0-9a-zA-Z]{36}"),
    ("github-fine-grained-pat", r"github_pat_\w{82}"),
    ("gitlab-pat", r"glpat-[\w-]{20}"),
    ("anthropic-api-key", r"sk-ant-api03-[a-zA-Z0-9_\-]{93}AA"),
    (
        "anthropic-admin-api-key",
        r"sk-ant-admin01-[a-zA-Z0-9_\-]{93}AA",
    ),
    (
        "openai-api-key",
        r"sk-(?:(?:proj|svcacct|admin)-(?:[A-Za-z0-9_-]{74}|[A-Za-z0-9_-]{58})T3BlbkFJ(?:[A-Za-z0-9_-]{74}|[A-Za-z0-9_-]{58})|[a-zA-Z0-9]{20}T3BlbkFJ[a-zA-Z0-9]{20})\b",
    ),
    ("gcp-api-key", r"AIza[\w-]{35}"),
    ("huggingface-access-token", r"hf_(?i:[a-z]{34})\b"),
    ("npm-access-token", r"(?i)npm_[a-z0-9]{36}\b"),
    ("pypi-upload-token", r"pypi-AgEIcHlwaS5vcmc[\w-]{50,1000}"),
    (
        "slack-bot-token",
        r"xoxb-[0-9]{10,13}-[0-9]{10,13}[a-zA-Z0-9-]{0,64}",
    ),
    (
        "slack-user-token",
        r"xox[pe](?:-[0-9]{10,13}){3}-[a-zA-Z0-9-]{28,34}",
    ),
    (
        "slack-app-token",
        r"(?i)xapp-\d-[A-Z0-9]{1,64}-\d{1,64}-[a-z0-9]{1,128}",
    ),
    (
        "slack-config-access-token",
        r"(?i)xoxe\.xox[bp]-\d-[A-Z0-9]{163,166}",
    ),
    ("slack-config-refresh-token", r"(?i)xoxe-\d-[A-Z0-9]{146}"),
    (
        "stripe-access-token",
        r"(?:sk|rk)_(?:test|live|prod)_[a-zA-Z0-9]{10,99}\b",
    ),
    (
        "private-key",
        r#"(?i)-----BEGIN[ A-Z0-9_-]{0,100}PRIVATE KEY(?: BLOCK)?-----[^"]{64,16000}?KEY(?: BLOCK)?-----"#,
    ),
];

/// Returns the rules taipe redacts with unless configured otherwise.
pub fn builtin() -> Vec<Rule> {
    RULES
        .iter()
        .map(|&(id, regex)| Rule::new(id, regex))
        .collect()
}
