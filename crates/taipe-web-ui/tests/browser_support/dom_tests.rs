use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use jiff::Timestamp;
use taipe_core::index::{Kind, Printed, Timestamp as DocTimestamp};
use taipe_core::log::TopicId;
use taipe_core::registry::{Capabilities, ListedTopic, TopicPage};
use taipe_core::search::{
    Ambiguous, Candidate, Hit, Input, Page, SealedCursor, Shown, ShownDoc, ShownEntry, Snippet,
    TextPosition,
};
use taipe_wire::OsRandom;
use taipe_wire::noise::KEY_LEN;
use taipe_wire::query::{Answer, Limits, Reason, Unauthenticated};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_test::wasm_bindgen_test;
use web_sys::{Element, Event, HtmlElement, HtmlInputElement, KeyboardEvent};

use taipe_web_ui::dom::time::LocalTimeFormatter;
use taipe_web_ui::dom::{MountOptions, WebUiApp};
use taipe_web_ui::state::UiPrefs;
use taipe_web_ui::transport::{QueryTransport, TransportClock, TransportConfig};

use super::{DecodedRequest, ManualClock, MockNetwork, MockReply, PeerMode, test_credential};

struct TestMount {
    root: HtmlElement,
    app: WebUiApp,
}

impl Drop for TestMount {
    fn drop(&mut self) {
        self.root.remove();
    }
}

fn clear_storage() {
    if let Some(win) = web_sys::window()
        && let Ok(Some(storage)) = win.local_storage()
    {
        let _ = storage.clear();
    }
}

fn mount_app(
    network: &MockNetwork,
    clock: &ManualClock,
    time_formatter: LocalTimeFormatter,
    initial_hash: Option<String>,
) -> TestMount {
    let win = web_sys::window().unwrap();
    let doc = win.document().unwrap();
    let root: HtmlElement = doc.create_element("div").unwrap().unchecked_into();
    doc.body().unwrap().append_child(&root).unwrap();

    let net = network.clone();
    let clk = clock.clone();
    let now_clk = clock.clone();
    let options = MountOptions {
        time_formatter,
        now_fn: Box::new(move || now_clk.wall()),
        sync_location_hash: false,
        initial_hash,
        apply_document_theme: false,
    };
    let app = WebUiApp::mount(
        &root,
        move |on_event| {
            Ok(QueryTransport::new(
                "wss://taipe.test/ws".to_owned(),
                TransportConfig::default(),
                Box::new(net),
                Box::new(clk),
                Arc::new(OsRandom),
                on_event,
            ))
        },
        options,
    )
    .unwrap();
    TestMount { root, app }
}

fn click(root: &Element, selector: &str) {
    let el = root
        .query_selector(selector)
        .unwrap()
        .unwrap_or_else(|| panic!("missing element for click: {selector}"));
    el.unchecked_into::<HtmlElement>().click();
}

fn make_event(event_type: &str, cancelable: bool) -> Event {
    let ctor: js_sys::Function =
        js_sys::Reflect::get(&js_sys::global(), &JsValue::from_str("Event"))
            .unwrap()
            .unchecked_into();
    let opts = js_sys::Object::new();
    js_sys::Reflect::set(&opts, &JsValue::from_str("bubbles"), &JsValue::TRUE).unwrap();
    js_sys::Reflect::set(
        &opts,
        &JsValue::from_str("cancelable"),
        &JsValue::from_bool(cancelable),
    )
    .unwrap();
    let args = js_sys::Array::of2(&JsValue::from_str(event_type), &opts);
    js_sys::Reflect::construct(&ctor, &args)
        .unwrap()
        .unchecked_into()
}

fn set_input(root: &Element, selector: &str, value: &str) {
    let inp: HtmlInputElement = root
        .query_selector(selector)
        .unwrap()
        .unwrap_or_else(|| panic!("missing input: {selector}"))
        .unchecked_into();
    inp.set_value(value);
    inp.dispatch_event(&make_event("input", false)).unwrap();
}

fn submit_form(root: &Element, selector: &str) {
    let form = root
        .query_selector(selector)
        .unwrap()
        .unwrap_or_else(|| panic!("missing form: {selector}"));
    form.dispatch_event(&make_event("submit", true)).unwrap();
}

fn press_key(target: &web_sys::EventTarget, key: &str) {
    let ctor: js_sys::Function =
        js_sys::Reflect::get(&js_sys::global(), &JsValue::from_str("KeyboardEvent"))
            .unwrap()
            .unchecked_into();
    let opts = js_sys::Object::new();
    js_sys::Reflect::set(&opts, &JsValue::from_str("key"), &JsValue::from_str(key)).unwrap();
    js_sys::Reflect::set(&opts, &JsValue::from_str("bubbles"), &JsValue::TRUE).unwrap();
    js_sys::Reflect::set(&opts, &JsValue::from_str("cancelable"), &JsValue::TRUE).unwrap();
    let args = js_sys::Array::of2(&JsValue::from_str("keydown"), &opts);
    let ev: KeyboardEvent = js_sys::Reflect::construct(&ctor, &args)
        .unwrap()
        .unchecked_into();
    target.dispatch_event(&ev).unwrap();
}

fn sign_in_with_json(root: &Element, server_priv: [u8; KEY_LEN]) -> String {
    let cred = test_credential(server_priv);
    let priv_hex = hex::encode(cred.private_key());
    let srv_hex = cred.server_key_hex();
    let json = format!(r#"{{"private_key":"{priv_hex}","server_key":"{srv_hex}"}}"#);
    set_input(root, "input[name=\"server_key\"]", "");
    set_input(root, "input[name=\"secret\"]", &json);
    submit_form(root, "form[data-action=\"login-submit\"]");
    priv_hex
}

fn storage_contains(needle: &str, app: &WebUiApp) -> bool {
    if app.current_hash().contains(needle) {
        return true;
    }
    let Some(win) = web_sys::window() else {
        return false;
    };
    if win
        .location()
        .hash()
        .is_ok_and(|hash| hash.contains(needle))
    {
        return true;
    }
    for storage in [
        win.local_storage().ok().flatten(),
        win.session_storage().ok().flatten(),
    ]
    .into_iter()
    .flatten()
    {
        let len = storage.length().unwrap_or(0);
        for i in 0..len {
            if let Ok(Some(k)) = storage.key(i) {
                if k.contains(needle) {
                    return true;
                }
                if let Ok(Some(v)) = storage.get_item(&k)
                    && v.contains(needle)
                {
                    return true;
                }
            }
        }
    }
    false
}

fn login_inputs(root: &Element) -> (HtmlInputElement, HtmlInputElement) {
    let srv_in: HtmlInputElement = root
        .query_selector("input[name=\"server_key\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    let sec_in: HtmlInputElement = root
        .query_selector("input[name=\"secret\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    (srv_in, sec_in)
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end login input wipe, authenticating guard, auth failure, pair/JSON auth, and disconnect cleanup test"
)]
fn dom_login_wipes_inputs_accepts_json_and_pair_and_never_persists_creds() {
    clear_storage();
    let server_priv = [0x61; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);

    let (srv_in, sec_in) = login_inputs(&m.root);
    assert_eq!(
        srv_in.get_attribute("autocomplete").as_deref(),
        Some("username")
    );
    assert_eq!(sec_in.get_attribute("type").as_deref(), Some("password"));
    assert_eq!(
        sec_in.get_attribute("autocomplete").as_deref(),
        Some("current-password")
    );

    let bogus_secret = "deadbeef12345678";
    set_input(&m.root, "input[name=\"server_key\"]", "abcd");
    set_input(&m.root, "input[name=\"secret\"]", bogus_secret);
    submit_form(&m.root, "form[data-action=\"login-submit\"]");

    assert!(srv_in.value().is_empty(), "pre-submit server_key not wiped");
    assert!(sec_in.value().is_empty(), "pre-submit secret not wiped");
    let err_text = m
        .root
        .query_selector("[data-login-error]")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert!(
        !err_text.contains(bogus_secret),
        "leaked secret: {err_text}"
    );
    assert!(!m.app.is_authenticated());

    network.set_mode(PeerMode::Silent);
    let silent_cred = test_credential(server_priv);
    let (srv_silent, sec_silent) = login_inputs(&m.root);
    set_input(
        &m.root,
        "input[name=\"server_key\"]",
        &silent_cred.server_key_hex(),
    );
    set_input(
        &m.root,
        "input[name=\"secret\"]",
        &hex::encode(silent_cred.private_key()),
    );
    submit_form(&m.root, "form[data-action=\"login-submit\"]");
    assert_eq!(srv_silent.value(), "");
    assert_eq!(sec_silent.value(), "");
    let (srv_auth, sec_auth) = login_inputs(&m.root);
    assert!(srv_auth.disabled());
    assert!(sec_auth.disabled());
    submit_form(&m.root, "form[data-action=\"login-submit\"]");
    assert!(
        m.root
            .query_selector("[data-login-error]")
            .unwrap()
            .is_none(),
        "submit during Authenticating must be ignored"
    );
    clock.advance(11_000);
    assert!(
        m.root
            .query_selector("[data-login-error]")
            .unwrap()
            .is_some()
    );

    network.set_mode(PeerMode::CloseBeforeReply);
    let fail_cred = test_credential(server_priv);
    let fail_priv_hex = hex::encode(fail_cred.private_key());
    let (srv_fail, sec_fail) = login_inputs(&m.root);
    set_input(
        &m.root,
        "input[name=\"server_key\"]",
        &fail_cred.server_key_hex(),
    );
    set_input(&m.root, "input[name=\"secret\"]", &fail_priv_hex);
    submit_form(&m.root, "form[data-action=\"login-submit\"]");
    assert_eq!(srv_fail.value(), "");
    assert_eq!(sec_fail.value(), "");
    assert!(!m.app.is_authenticated());
    assert!(
        m.root
            .query_selector("[data-login-error]")
            .unwrap()
            .is_some()
    );
    assert!(!storage_contains(&fail_priv_hex, &m.app));

    network.set_mode(PeerMode::Normal);
    let pair_cred = test_credential(server_priv);
    let pair_priv_hex = hex::encode(pair_cred.private_key());
    let (srv_pair, sec_pair) = login_inputs(&m.root);
    set_input(
        &m.root,
        "input[name=\"server_key\"]",
        &pair_cred.server_key_hex(),
    );
    set_input(&m.root, "input[name=\"secret\"]", &pair_priv_hex);
    submit_form(&m.root, "form[data-action=\"login-submit\"]");
    assert_eq!(srv_pair.value(), "");
    assert_eq!(sec_pair.value(), "");
    assert!(m.app.is_authenticated());
    assert!(!storage_contains(&pair_priv_hex, &m.app));
    assert!(!storage_contains(&pair_cred.server_key_hex(), &m.app));

    set_input(&m.root, "[data-role=\"jump-input\"]", "stale-jump");
    click(&m.root, "[data-action=\"disconnect\"]");
    assert!(!m.app.is_authenticated());
    assert_eq!(m.app.last_copied_text(), None);

    let (srv_json, sec_json) = login_inputs(&m.root);
    let json_priv_hex = sign_in_with_json(&m.root, server_priv);
    assert_eq!(srv_json.value(), "");
    assert_eq!(sec_json.value(), "");
    assert!(m.app.is_authenticated());
    assert!(!storage_contains(&json_priv_hex, &m.app));
    let jump_after: HtmlInputElement = m
        .root
        .query_selector("[data-role=\"jump-input\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    assert_eq!(
        jump_after.value(),
        "",
        "disconnect must clear ephemeral jump input"
    );
}

#[wasm_bindgen_test]
fn dom_xss_hostile_text_renders_strictly_as_literal_text() {
    clear_storage();
    let hostile = "<script>window.__xss=1</script><img src=x onerror=window.__xss=1>";
    let server_priv = [0x62; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: format!("topic-{hostile}"),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { .. } => MockReply::Answer(Answer::Search(Page {
            hits: vec![Hit {
                reference: Printed("zzzzzzzz".to_owned()),
                kind: Kind::ToolCall,
                tool: Some(format!("tool-{hostile}")),
                session: Some(Printed("0d54d8fc".to_owned())),
                ts: Some(DocTimestamp(1_768_507_200_000)),
                snippet: Snippet {
                    text: format!("hit-{hostile}"),
                    start: 0,
                    matches: std::iter::once(4..12).collect(),
                },
                len: 80,
                truncated: false,
            }],
            next: None,
        })),
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![ShownEntry {
                reference: Printed("zzzzzzzz".to_owned()),
                named: true,
                redacted: false,
                docs: vec![ShownDoc {
                    kind: Kind::ToolOutput,
                    tool: Some(format!("tool-{hostile}")),
                    session: Some(Printed("0d54d8fc".to_owned())),
                    ts: Some(DocTimestamp(1_768_507_200_000)),
                    text: format!("doc-{hostile}"),
                    start: 0,
                    len: 80,
                    truncated: false,
                }],
                more: None,
            }],
            more_before: false,
            more_after: false,
        })),
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    click(&m.root, "[data-action=\"toggle-topic-menu\"]");
    set_input(&m.root, "[data-role=\"search-query-input\"]", "script");
    submit_form(&m.root, "form[data-action=\"search-submit\"]");

    let win = web_sys::window().unwrap();
    let xss_val = js_sys::Reflect::get(&win, &JsValue::from_str("__xss")).unwrap();
    assert!(xss_val.is_undefined(), "XSS payload executed: {xss_val:?}");
    assert_eq!(
        m.root.query_selector_all("script, img").unwrap().length(),
        0
    );

    let full_text = m.root.text_content().unwrap_or_default();
    assert!(full_text.contains(&format!("topic-{hostile}")));
    assert!(full_text.contains(&format!("tool-{hostile}")));
    assert!(full_text.contains(&format!("hit-{hostile}")));
    assert!(full_text.contains(&format!("doc-{hostile}")));
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end surgical DOM test asserts sibling identity across toggles, DST, continuations, and context loads"
)]
fn dom_search_show_surgical_updates_continuations_and_dst_timestamps() {
    clear_storage();
    let winter_ts = "2026-01-15T20:00:00Z"
        .parse::<Timestamp>()
        .unwrap()
        .as_millisecond();
    let summer_ts = "2026-07-15T20:00:00Z"
        .parse::<Timestamp>()
        .unwrap()
        .as_millisecond();

    let long_output = (0..18)
        .map(|n| format!("out-{n}"))
        .collect::<Vec<_>>()
        .join("\n");
    let long_len = long_output.len() as u64;
    let long_output_clone = long_output.clone();

    let server_priv = [0x63; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { .. } => MockReply::Answer(Answer::Search(Page {
            hits: vec![Hit {
                reference: Printed("mmmmmmmm".to_owned()),
                kind: Kind::ToolCall,
                tool: Some("Bash".to_owned()),
                session: Some(Printed("0d54d8fc".to_owned())),
                ts: Some(DocTimestamp(winter_ts)),
                snippet: Snippet {
                    text: "run cargo test".to_owned(),
                    start: 0,
                    matches: std::iter::once(4..9).collect(),
                },
                len: 14,
                truncated: false,
            }],
            next: None,
        })),
        DecodedRequest::Show { args, .. } => {
            if args.entry == "zzzzzzzz" && args.from.is_some() {
                return MockReply::Answer(Answer::Show(Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("zzzzzzzzkkkk".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::ToolOutput,
                            tool: Some("Bash".to_owned()),
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(winter_ts)),
                            text: "neighbor-tail".to_owned(),
                            start: long_len,
                            len: long_len + 13,
                            truncated: false,
                        }],
                        more: None,
                    }],
                    more_before: false,
                    more_after: false,
                }));
            }
            if args.entry == "mmmmmmmm" && args.from.is_some() {
                return MockReply::Answer(Answer::Show(Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("mmmmmmmm".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::ToolOutput,
                            tool: Some("Bash".to_owned()),
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(summer_ts)),
                            text: "named-tail".to_owned(),
                            start: 10,
                            len: 20,
                            truncated: false,
                        }],
                        more: None,
                    }],
                    more_before: false,
                    more_after: false,
                }));
            }
            if args.entry == "zzzzzzzzkkkk" && args.before > 0 && args.after == 0 {
                return MockReply::Answer(Answer::Show(Shown {
                    entries: vec![
                        ShownEntry {
                            reference: Printed("yyyyyyyy".to_owned()),
                            named: false,
                            redacted: false,
                            docs: vec![ShownDoc {
                                kind: Kind::Prompt,
                                tool: None,
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(winter_ts)),
                                text: "earlier-entry".to_owned(),
                                start: 0,
                                len: 13,
                                truncated: false,
                            }],
                            more: None,
                        },
                        ShownEntry {
                            reference: Printed("zzzzzzzzkkkk".to_owned()),
                            named: true,
                            redacted: false,
                            docs: vec![],
                            more: None,
                        },
                    ],
                    more_before: false,
                    more_after: false,
                }));
            }
            if args.entry == "mmmmmmmm" && args.after > 0 && args.before == 0 {
                return MockReply::Answer(Answer::Show(Shown {
                    entries: vec![
                        ShownEntry {
                            reference: Printed("mmmmmmmm".to_owned()),
                            named: true,
                            redacted: false,
                            docs: vec![],
                            more: None,
                        },
                        ShownEntry {
                            reference: Printed("kkkkkkkk".to_owned()),
                            named: false,
                            redacted: false,
                            docs: vec![ShownDoc {
                                kind: Kind::Response,
                                tool: None,
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(summer_ts)),
                                text: "later-entry".to_owned(),
                                start: 0,
                                len: 11,
                                truncated: false,
                            }],
                            more: None,
                        },
                    ],
                    more_before: false,
                    more_after: false,
                }));
            }
            MockReply::Answer(Answer::Show(Shown {
                entries: vec![
                    ShownEntry {
                        reference: Printed("zzzzzzzz".to_owned()),
                        named: false,
                        redacted: false,
                        docs: vec![
                            ShownDoc {
                                kind: Kind::Thinking,
                                tool: None,
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(winter_ts)),
                                text: "neighbor-thought".to_owned(),
                                start: 0,
                                len: 16,
                                truncated: false,
                            },
                            ShownDoc {
                                kind: Kind::ToolOutput,
                                tool: Some("Bash".to_owned()),
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(winter_ts)),
                                text: long_output_clone.clone(),
                                start: 0,
                                len: long_len + 13,
                                truncated: false,
                            },
                        ],
                        more: Some(TextPosition {
                            doc: 1,
                            offset: long_len,
                        }),
                    },
                    ShownEntry {
                        reference: Printed("mmmmmmmm".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![
                            ShownDoc {
                                kind: Kind::Thinking,
                                tool: None,
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(winter_ts)),
                                text: "named-thought".to_owned(),
                                start: 0,
                                len: 13,
                                truncated: false,
                            },
                            ShownDoc {
                                kind: Kind::ToolCall,
                                tool: Some("Bash".to_owned()),
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(summer_ts)),
                                text: r#"{"cmd":"cargo test","ok":true}"#.to_owned(),
                                start: 0,
                                len: 30,
                                truncated: false,
                            },
                            ShownDoc {
                                kind: Kind::ToolOutput,
                                tool: Some("Bash".to_owned()),
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(summer_ts)),
                                text: "named-head".to_owned(),
                                start: 0,
                                len: 20,
                                truncated: true,
                            },
                        ],
                        more: Some(TextPosition { doc: 2, offset: 10 }),
                    },
                ],
                more_before: true,
                more_after: true,
            }))
        }
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(
        &network,
        &clock,
        LocalTimeFormatter::for_time_zone("America/Los_Angeles"),
        None,
    );
    let _ = sign_in_with_json(&m.root, server_priv);

    assert!(
        m.root
            .query_selector("[data-slot=\"search-filters-panel\"]")
            .unwrap()
            .is_none(),
        "filters must be collapsed by default"
    );

    set_input(&m.root, "[data-role=\"search-query-input\"]", "cargo");
    submit_form(&m.root, "form[data-action=\"search-submit\"]");

    let mark = m
        .root
        .query_selector(".hit-snippet mark")
        .unwrap()
        .expect("snippet highlight mark");
    assert_eq!(mark.text_content().as_deref(), Some("cargo"));

    let neighbor_card_0 = m
        .root
        .query_selector(".doc-card[data-entry-ref=\"zzzzzzzz\"][data-doc-index=\"0\"]")
        .unwrap()
        .unwrap();
    let neighbor_card_1 = m
        .root
        .query_selector(".doc-card[data-entry-ref=\"zzzzzzzz\"][data-doc-index=\"1\"]")
        .unwrap()
        .unwrap();
    let named_card_0 = m
        .root
        .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"0\"]")
        .unwrap()
        .unwrap();
    let named_card_1 = m
        .root
        .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"1\"]")
        .unwrap()
        .unwrap();
    let named_card_2 = m
        .root
        .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"2\"]")
        .unwrap()
        .unwrap();

    assert!(neighbor_card_0.class_list().contains("is-collapsed"));
    assert!(neighbor_card_1.class_list().contains("is-collapsed"));
    assert!(!named_card_0.class_list().contains("is-collapsed"));
    assert!(!named_card_1.class_list().contains("is-collapsed"));
    assert!(!named_card_2.class_list().contains("is-collapsed"));

    let cut_badge = named_card_2
        .query_selector("[data-slot=\"cut-badge\"]")
        .unwrap()
        .unwrap();
    assert!(cut_badge.get_attribute("hidden").is_none());

    let pretty_body_before = named_card_1
        .query_selector(".doc-body")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert!(
        pretty_body_before.contains('\n'),
        "tool_call JSON must auto-pretty-print: {pretty_body_before}"
    );

    click(
        &m.root,
        ".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"0\"] [data-action=\"show-toggle-collapse\"]",
    );
    assert!(named_card_0.class_list().contains("is-collapsed"));
    assert!(
        m.root
            .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"1\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&named_card_1)),
        "sibling card DOM node must not be recreated on Collapse"
    );

    click(
        &m.root,
        ".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"1\"] [data-action=\"show-toggle-pretty\"]",
    );
    let raw_body = named_card_1
        .query_selector(".doc-body")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert_eq!(raw_body, r#"{"cmd":"cargo test","ok":true}"#);

    click(
        &m.root,
        ".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"1\"] [data-action=\"show-toggle-wrap\"]",
    );
    assert!(
        named_card_1
            .query_selector(".doc-body")
            .unwrap()
            .unwrap()
            .class_list()
            .contains("is-nowrap")
    );

    let winter_el = named_card_0
        .query_selector("[data-ts-ms]")
        .unwrap()
        .unwrap();
    let summer_el = named_card_1
        .query_selector("[data-ts-ms]")
        .unwrap()
        .unwrap();
    let winter_local = winter_el.text_content().unwrap();
    let summer_local = summer_el.text_content().unwrap();
    assert!(
        winter_local.starts_with("2026-01-15 12:00:00"),
        "expected PST UTC-8 winter time, got {winter_local}"
    );
    assert!(
        summer_local.starts_with("2026-07-15 13:00:00"),
        "expected PDT UTC-7 summer time, got {summer_local}"
    );

    click(&m.root, "[data-action=\"toggle-tz-menu\"]");
    click(&m.root, "[data-action=\"select-tz\"][data-tz=\"utc\"]");
    assert_eq!(
        winter_el.text_content().as_deref(),
        Some("2026-01-15 20:00:00Z")
    );
    assert_eq!(
        summer_el.text_content().as_deref(),
        Some("2026-07-15 20:00:00Z")
    );

    click(&m.root, "[data-action=\"toggle-tz-menu\"]");
    set_input(&m.root, "[data-role=\"tz-filter-input\"]", "tokyo");
    submit_form(&m.root, "form[data-action=\"tz-filter-submit\"]");
    assert!(
        winter_el
            .text_content()
            .unwrap()
            .starts_with("2026-01-16 05:00:00"),
        "expected JST UTC+9 time, got {:?}",
        winter_el.text_content()
    );
    assert_eq!(
        m.root
            .query_selector("[data-slot=\"tz-toggle\"]")
            .unwrap()
            .unwrap()
            .get_attribute("title")
            .as_deref(),
        Some("Display timezone: Asia/Tokyo")
    );

    click(&m.root, "[data-action=\"toggle-tz-menu\"]");
    set_input(&m.root, "[data-role=\"tz-filter-input\"]", "Mars/Olympus");
    submit_form(&m.root, "form[data-action=\"tz-filter-submit\"]");
    assert_eq!(
        m.root
            .query_selector("[data-slot=\"tz-error\"]")
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some("Unknown timezone")
    );
    let win = web_sys::window().unwrap();
    press_key(&win, "Escape");
    assert!(m.root.query_selector(".tz-menu").unwrap().is_none());
    assert!(named_card_0.class_list().contains("is-collapsed"));
    assert!(
        named_card_1
            .query_selector(".doc-body")
            .unwrap()
            .unwrap()
            .class_list()
            .contains("is-nowrap")
    );

    click(
        &m.root,
        "[data-action=\"show-load-more\"][data-entry-ref=\"zzzzzzzz\"]",
    );
    let neighbor_body_1 = neighbor_card_1
        .query_selector(".doc-body")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert!(neighbor_body_1.contains("neighbor-tail"));
    assert!(
        m.root
            .query_selector("[data-action=\"show-load-more\"][data-entry-ref=\"zzzzzzzz\"]")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        m.root
            .query_selector(
                ".show-entry[data-entry-ref=\"zzzzzzzzkkkk\"] [data-slot=\"entry-ref-label\"]"
            )
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some("zzzzzzzzkkkk")
    );
    click(
        &m.root,
        ".doc-card[data-entry-ref=\"zzzzzzzzkkkk\"][data-doc-index=\"0\"] [data-action=\"show-toggle-collapse\"]",
    );
    assert!(
        !neighbor_card_0.class_list().contains("is-collapsed"),
        "toggling Collapse after prefix extension must still work"
    );
    click(
        &m.root,
        ".doc-card[data-entry-ref=\"zzzzzzzzkkkk\"][data-doc-index=\"0\"] [data-action=\"show-copy-text\"]",
    );
    assert_eq!(
        m.app.last_copied_text().as_deref(),
        Some("neighbor-thought")
    );
    assert!(
        m.root
            .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"1\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&named_card_1))
    );

    click(&m.root, "[data-action=\"search-toggle-filters\"]");
    assert!(
        m.root
            .query_selector("[data-slot=\"search-filters-panel\"]")
            .unwrap()
            .is_some()
    );
    assert!(
        m.root
            .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"1\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&named_card_1)),
        "toggling filters must preserve split Show DOM nodes"
    );
    click(&m.root, "[data-action=\"search-toggle-filters\"]");

    click(
        &m.root,
        "[data-action=\"show-load-more\"][data-entry-ref=\"mmmmmmmm\"]",
    );
    let named_body_2 = named_card_2
        .query_selector(".doc-body")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert_eq!(named_body_2, "named-headnamed-tail");
    assert!(
        m.root
            .query_selector("[data-action=\"show-load-more\"][data-entry-ref=\"mmmmmmmm\"]")
            .unwrap()
            .is_none()
    );

    click(&m.root, "[data-action=\"show-load-earlier\"]");
    click(&m.root, "[data-action=\"show-load-later\"]");
    let entries = m.root.query_selector_all(".show-entry").unwrap();
    let refs: Vec<String> = (0..entries.length())
        .map(|i| {
            entries
                .item(i)
                .unwrap()
                .unchecked_into::<Element>()
                .get_attribute("data-entry-ref")
                .unwrap()
        })
        .collect();
    assert_eq!(
        refs,
        vec!["yyyyyyyy", "zzzzzzzzkkkk", "mmmmmmmm", "kkkkkkkk"]
    );
    assert!(
        m.root
            .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"1\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&named_card_1)),
        "load earlier/later must preserve existing card DOM nodes"
    );
    assert!(named_card_0.class_list().contains("is-collapsed"));
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end sessions list, session reader collapse, and inline Show(0,0) expand test"
)]
fn dom_sessions_reader_collapse_and_inline_expand() {
    clear_storage();
    let server_priv = [0x64; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let full_long_text = "FULL_DOC_".to_owned() + &"x".repeat(320);
    let full_clone = full_long_text.clone();
    let show_calls: Rc<RefCell<Vec<(u32, u32)>>> = Rc::new(RefCell::new(Vec::new()));
    let show_calls_ref = Rc::clone(&show_calls);

    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { args, .. } => {
            if args.query.collapse.is_some() {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![Hit {
                        reference: Printed("zzzzzzzz".to_owned()),
                        kind: Kind::Prompt,
                        tool: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        snippet: Snippet {
                            text: "main session summary".to_owned(),
                            start: 0,
                            matches: vec![],
                        },
                        len: 20,
                        truncated: false,
                    }],
                    next: None,
                }))
            } else {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![
                        Hit {
                            reference: Printed("zzzzzzzz".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "user prompt".to_owned(),
                                start: 0,
                                matches: vec![],
                            },
                            len: 11,
                            truncated: false,
                        },
                        Hit {
                            reference: Printed("yyyyyyyy".to_owned()),
                            kind: Kind::Thinking,
                            tool: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "internal reasoning".to_owned(),
                                start: 0,
                                matches: vec![],
                            },
                            len: 18,
                            truncated: false,
                        },
                        Hit {
                            reference: Printed("xxxxxxxx".to_owned()),
                            kind: Kind::ToolOutput,
                            tool: Some("Bash".to_owned()),
                            session: Some(Printed("aa11bb22".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: full_clone[..240].to_owned(),
                                start: 0,
                                matches: vec![],
                            },
                            len: full_clone.len() as u64,
                            truncated: false,
                        },
                    ],
                    next: None,
                }))
            }
        }
        DecodedRequest::Show { args, .. } => {
            show_calls_ref.borrow_mut().push((args.before, args.after));
            MockReply::Answer(Answer::Show(Shown {
                entries: vec![ShownEntry {
                    reference: Printed("xxxxxxxx".to_owned()),
                    named: true,
                    redacted: false,
                    docs: vec![ShownDoc {
                        kind: Kind::ToolOutput,
                        tool: Some("Bash".to_owned()),
                        session: Some(Printed("aa11bb22".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        text: full_clone.clone(),
                        start: 0,
                        len: full_clone.len() as u64,
                        truncated: false,
                    }],
                    more: None,
                }],
                more_before: false,
                more_after: false,
            }))
        }
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    click(&m.root, "[data-action=\"tab-sessions\"]");
    click(&m.root, ".session-item[data-session-handle=\"0d54d8fc\"]");

    let card_0 = m
        .root
        .query_selector(".session-entry[data-session-entry-idx=\"0\"]")
        .unwrap()
        .unwrap();
    let card_1 = m
        .root
        .query_selector(".session-entry[data-session-entry-idx=\"1\"]")
        .unwrap()
        .unwrap();
    let card_2 = m
        .root
        .query_selector(".session-entry[data-session-entry-idx=\"2\"]")
        .unwrap()
        .unwrap();

    assert!(!card_0.class_list().contains("is-collapsed"));
    assert!(card_1.class_list().contains("is-collapsed"));
    assert!(card_2.class_list().contains("is-collapsed"));
    assert!(
        m.root
            .query_selector("[data-slot=\"subagent-bar\"] [data-session-handle=\"aa11bb22\"]")
            .unwrap()
            .is_some()
    );

    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"1\"] [data-action=\"session-toggle-collapse\"]",
    );
    assert!(!card_1.class_list().contains("is-collapsed"));
    assert!(
        m.root
            .query_selector(".session-entry[data-session-entry-idx=\"0\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&card_0))
    );

    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"2\"] [data-action=\"session-toggle-collapse\"]",
    );
    assert!(!card_2.class_list().contains("is-collapsed"));
    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"2\"] [data-action=\"session-inline-expand\"]",
    );
    assert_eq!(*show_calls.borrow(), vec![(0, 0)]);
    assert!(!card_2.class_list().contains("is-collapsed"));
    assert_eq!(
        card_2
            .query_selector(".doc-body")
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some(full_long_text.as_str())
    );
    assert!(
        m.root
            .query_selector(".session-entry[data-session-entry-idx=\"0\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&card_0))
    );

    click(&m.root, "[data-action=\"session-toggle-full\"]");
    assert!(
        m.root
            .query_selector("[data-slot=\"sessions-split\"]")
            .unwrap()
            .unwrap()
            .class_list()
            .contains("is-full-reader")
    );
    click(&m.root, "[data-action=\"session-toggle-full\"]");
    assert!(
        !m.root
            .query_selector("[data-slot=\"sessions-split\"]")
            .unwrap()
            .unwrap()
            .class_list()
            .contains("is-full-reader")
    );
    click(&m.root, "[data-action=\"session-toggle-full\"]");
    click(&m.root, "[data-action=\"tab-sessions\"]");
    assert!(m.app.current_hash().contains("/sessions"));
    assert!(
        !m.root
            .query_selector("[data-slot=\"sessions-split\"]")
            .unwrap()
            .unwrap()
            .class_list()
            .contains("is-full-reader"),
        "returning to Route::Sessions after [Full] must restore the sessions list"
    );
}

#[wasm_bindgen_test]
fn dom_copy_cli_paste_cli_and_jump_box() {
    clear_storage();
    let topic_hex = "00112233445566778899aabbccddeeff";
    let server_priv = [0x65; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    let pasted = format!(
        "taipe --topic {topic_hex} search 'connection refused' --not panic --kind tool_call --since 7d"
    );
    set_input(&m.root, "[data-role=\"jump-input\"]", &pasted);
    submit_form(&m.root, "form[data-action=\"jump-submit\"]");

    assert!(
        m.root
            .query_selector("[data-slot=\"search-filters-panel\"]")
            .unwrap()
            .is_some()
    );
    click(&m.root, "[data-action=\"copy-cli\"]");
    assert_eq!(
        m.app.last_copied_text().as_deref(),
        Some(
            format!(
                "taipe --topic {topic_hex} search 'connection refused' --not panic --kind tool_call --since 7d"
            )
            .as_str()
        )
    );

    set_input(&m.root, "[data-role=\"jump-input\"]", "zzzzzzzz");
    submit_form(&m.root, "form[data-action=\"jump-submit\"]");
    assert_eq!(
        m.app.current_hash(),
        format!("#/t/{topic_hex}/show/zzzzzzzz")
    );

    click(&m.root, "[data-action=\"show-copy-ref\"]");
    assert_eq!(m.app.last_copied_text().as_deref(), Some("zzzzzzzz"));
    click(&m.root, "[data-action=\"show-copy-link\"]");
    assert!(
        m.app
            .last_copied_text()
            .unwrap()
            .ends_with(&format!("#/t/{topic_hex}/show/zzzzzzzz"))
    );
    click(&m.root, "[data-action=\"show-copy-text\"]");
    assert_eq!(
        m.app.last_copied_text().as_deref(),
        Some("verified browser doc")
    );

    set_input(&m.root, "[data-role=\"jump-input\"]", "0d54d8fc");
    submit_form(&m.root, "form[data-action=\"jump-submit\"]");
    assert_eq!(
        m.app.current_hash(),
        format!("#/t/{topic_hex}/session/0d54d8fc")
    );
}

type RecordedSearch = (Vec<String>, Option<SealedCursor>);

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end REASON_AMBIGUOUS picker and BUSY countdown cancellation test"
)]
fn dom_ambiguous_picker_and_busy_countdown_cancel() {
    clear_storage();
    let server_priv = [0x66; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let cursor = SealedCursor::new(b"cursor-page-2".to_vec().into()).unwrap();
    let cursor_expected = cursor.clone();
    let seen_searches: Rc<RefCell<Vec<RecordedSearch>>> = Rc::new(RefCell::new(Vec::new()));
    let seen_ref = Rc::clone(&seen_searches);
    let phase = Rc::new(RefCell::new(0u8));
    let phase_ref = Rc::clone(&phase);

    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { args, .. } => {
            seen_ref.borrow_mut().push((
                args.query
                    .filter
                    .sessions
                    .iter()
                    .map(ToString::to_string)
                    .collect(),
                args.query.after.clone(),
            ));
            let step = *phase_ref.borrow();
            match step {
                0 => {
                    *phase_ref.borrow_mut() = 1;
                    MockReply::Answer(Answer::Ambiguous(Ambiguous {
                        input: Input::Session(0),
                        candidates: vec![
                            Candidate {
                                handle: Printed("0d54d8fc".to_owned()),
                                ts: Some(DocTimestamp(1_768_507_200_000)),
                                kind: Kind::Prompt,
                                text: "first match".to_owned(),
                                len: 11,
                                tool: None,
                                session: None,
                                opens_cursor: true,
                            },
                            Candidate {
                                handle: Printed("0d99aaaa".to_owned()),
                                ts: Some(DocTimestamp(1_768_507_200_000)),
                                kind: Kind::Prompt,
                                text: "second match".to_owned(),
                                len: 12,
                                tool: None,
                                session: None,
                                opens_cursor: false,
                            },
                        ],
                        more: true,
                    }))
                }
                1 => {
                    *phase_ref.borrow_mut() = 2;
                    MockReply::Answer(Answer::Search(Page {
                        hits: vec![],
                        next: None,
                    }))
                }
                _ => MockReply::Fail(Unauthenticated::Busy {
                    retry_after_ms: 2_000,
                }),
            }
        }
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![],
            more_before: false,
            more_after: false,
        })),
    });

    let clock = ManualClock::new(1_000);
    let initial_hash = format!(
        "#/t/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/search?q=error&session=0d&cursor={}",
        taipe_query_cli::Cursor(cursor)
    );
    let m = mount_app(
        &network,
        &clock,
        LocalTimeFormatter::browser(),
        Some(initial_hash),
    );
    let _ = sign_in_with_json(&m.root, server_priv);

    assert!(
        m.root
            .query_selector("[data-ambiguous-target=\"search\"]")
            .unwrap()
            .is_some()
    );
    click(
        &m.root,
        "[data-action=\"select-ambiguous\"][data-candidate-index=\"0\"]",
    );
    let calls = seen_searches.borrow().clone();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, vec!["0d54d8fc".to_owned()]);
    assert_eq!(
        calls[1].1,
        Some(cursor_expected),
        "cursor must be preserved when candidate.opens_cursor is true"
    );

    set_input(&m.root, "[data-role=\"search-query-input\"]", "busytest");
    submit_form(&m.root, "form[data-action=\"search-submit\"]");

    let banner_t0 = m
        .root
        .query_selector("[data-retry-banner=\"active\"] .retry-banner-text")
        .unwrap()
        .expect("BUSY countdown banner")
        .text_content()
        .unwrap();
    assert!(banner_t0.contains("2.0s"), "got: {banner_t0}");

    clock.advance(500);
    let banner_t1 = m
        .root
        .query_selector("[data-retry-banner=\"active\"] .retry-banner-text")
        .unwrap()
        .expect("BUSY countdown banner after tick")
        .text_content()
        .unwrap();
    assert!(banner_t1.contains("1.5s"), "got: {banner_t1}");

    click(&m.root, "[data-action=\"cancel-retry\"]");
    assert!(
        m.root
            .query_selector("[data-retry-banner=\"active\"]")
            .unwrap()
            .is_none()
    );
    assert!(
        m.root
            .query_selector("[data-error-kind=\"cancelled\"]")
            .unwrap()
            .is_some()
    );
}

#[wasm_bindgen_test]
fn dom_shortcuts_modal_idle_status_disconnect_and_list_denied() {
    clear_storage();
    let server_priv = [0x67; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(|req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::Denied),
        DecodedRequest::Search { .. } => MockReply::Answer(Answer::Search(Page {
            hits: vec![],
            next: None,
        })),
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![],
            more_before: false,
            more_after: false,
        })),
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    assert!(
        m.root
            .query_selector("form[data-action=\"manual-topic-submit\"]")
            .unwrap()
            .is_some(),
        "no-list identity must show manual topic input"
    );
    let manual_hex = "0123456789abcdef0123456789abcdef";
    set_input(&m.root, "input[name=\"manual_topic\"]", manual_hex);
    submit_form(&m.root, "form[data-action=\"manual-topic-submit\"]");
    assert!(
        m.app
            .current_hash()
            .starts_with(&format!("#/t/{manual_hex}/"))
    );

    network.server_end_last(Reason::Idle);
    let conn_label = m
        .root
        .query_selector("[data-slot=\"conn-status\"] .conn-status-label")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert_eq!(conn_label, "Ready (authenticated)");

    let win = web_sys::window().unwrap();
    press_key(&win, "?");
    let modal = m
        .root
        .query_selector("[data-slot=\"shortcuts-modal\"]")
        .unwrap()
        .unwrap();
    assert!(modal.get_attribute("hidden").is_none());

    press_key(&win, "Escape");
    assert!(modal.get_attribute("hidden").is_some());

    press_key(&win, "f");
    assert!(
        m.root
            .query_selector("[data-slot=\"search-filters-panel\"]")
            .unwrap()
            .is_some()
    );

    let search_in: HtmlElement = m
        .root
        .query_selector("[data-role=\"search-query-input\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    press_key(&search_in, "?");
    assert!(
        modal.get_attribute("hidden").is_some(),
        "shortcuts must be suppressed while typing in inputs"
    );

    press_key(&win, "2");
    assert!(m.app.current_hash().contains("/sessions"));
    press_key(&win, "1");
    assert!(m.app.current_hash().contains("/search"));

    click(&m.root, "[data-action=\"cycle-theme\"]");
    let shell = m.root.query_selector(".taipe-shell").unwrap().unwrap();
    assert_eq!(shell.get_attribute("data-theme").as_deref(), Some("light"));
    click(&m.root, "[data-action=\"cycle-theme\"]");
    assert_eq!(shell.get_attribute("data-theme").as_deref(), Some("dark"));
    let saved_prefs = win
        .local_storage()
        .unwrap()
        .unwrap()
        .get_item(UiPrefs::STORAGE_KEY)
        .unwrap()
        .unwrap();
    assert!(saved_prefs.contains("\"dark\""), "saved: {saved_prefs}");

    click(&m.root, "[data-action=\"disconnect\"]");
    assert!(!m.app.is_authenticated());
    assert!(
        m.root
            .query_selector("form[data-action=\"login-submit\"]")
            .unwrap()
            .is_some()
    );
}

#[wasm_bindgen_test]
fn dom_csp_no_inline_style_attributes_and_cssom_split_width() {
    clear_storage();
    let browser_ts = LocalTimeFormatter::browser().format_local(1_768_507_200_000);
    assert!(
        browser_ts.starts_with("2026-01-"),
        "unexpected browser local timestamp: {browser_ts}"
    );

    let server_priv = [0x68; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);

    assert_eq!(m.root.query_selector_all("[style]").unwrap().length(), 0);
    let _ = sign_in_with_json(&m.root, server_priv);
    set_input(&m.root, "[data-role=\"search-query-input\"]", "hello");
    submit_form(&m.root, "form[data-action=\"search-submit\"]");

    assert_eq!(
        m.root.query_selector_all("[style]").unwrap().length(),
        0,
        "default render must emit zero style attributes"
    );

    let divider = m
        .root
        .query_selector("[data-role=\"split-divider\"]")
        .unwrap()
        .unwrap();
    press_key(&divider, "ArrowRight");

    let split: HtmlElement = m
        .root
        .query_selector("[data-slot=\"search-split\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    let prop = split.style().get_property_value("--split-width").unwrap();
    assert_eq!(prop.trim(), "50.00%");
    assert_eq!(
        m.root.query_selector_all("[style]").unwrap().length(),
        1,
        "only the CSSOM-resized split pane should reflect --split-width"
    );
}

#[wasm_bindgen_test]
fn dom_topic_caps_live_validation_chips_and_drop_cleanup() {
    clear_storage();
    let server_priv = [0x69; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(|req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![
                ListedTopic {
                    id: TopicId([0xaa; 16]),
                    name: "agents".to_owned(),
                    capabilities: Capabilities {
                        read: true,
                        search: true,
                    },
                },
                ListedTopic {
                    id: TopicId([0xbb; 16]),
                    name: "archive".to_owned(),
                    capabilities: Capabilities {
                        read: true,
                        search: false,
                    },
                },
                ListedTopic {
                    id: TopicId([0xcc; 16]),
                    name: "index".to_owned(),
                    capabilities: Capabilities {
                        read: false,
                        search: true,
                    },
                },
            ],
            more: false,
        })),
        DecodedRequest::Search { .. } => MockReply::Answer(Answer::Search(Page {
            hits: vec![],
            next: None,
        })),
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![],
            more_before: false,
            more_after: false,
        })),
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    let trigger_text = m
        .root
        .query_selector(".topic-trigger")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert!(trigger_text.starts_with("agents"), "got: {trigger_text}");
    assert!(!trigger_text.contains("read-only"));

    click(&m.root, "[data-action=\"toggle-topic-menu\"]");
    let menu_text = m
        .root
        .query_selector(".topic-menu")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert!(menu_text.contains("read, search"), "menu: {menu_text}");
    assert!(
        menu_text.contains("archive (read-only)") && menu_text.contains("read only"),
        "menu: {menu_text}"
    );
    assert!(
        menu_text.contains("index (search-only)") && menu_text.contains("search only"),
        "menu: {menu_text}"
    );

    set_input(&m.root, "[data-role=\"search-query-input\"]", "ab");
    assert!(
        m.root
            .query_selector("[data-validation-error=\"true\"]")
            .unwrap()
            .is_some(),
        "short 2-byte term must trigger live Query::check() validation banner"
    );

    set_input(
        &m.root,
        "[data-role=\"search-query-input\"]",
        r#""connection refused" zigbuild"#,
    );
    assert!(
        m.root
            .query_selector("[data-validation-error=\"true\"]")
            .unwrap()
            .is_none()
    );

    click(&m.root, "[data-action=\"search-toggle-mode\"]");
    let chips = m.root.query_selector_all(".chips-list .chip").unwrap();
    assert_eq!(chips.length(), 2);

    drop(m);
    let win = web_sys::window().unwrap();
    press_key(&win, "?");
}

fn simple_hit(reference: &str, session: &str, text: &str) -> Hit {
    Hit {
        reference: Printed(reference.to_owned()),
        kind: Kind::Prompt,
        tool: None,
        session: Some(Printed(session.to_owned())),
        ts: Some(DocTimestamp(1_768_507_200_000)),
        snippet: Snippet {
            text: text.to_owned(),
            start: 0,
            matches: vec![],
        },
        len: text.len() as u64,
        truncated: false,
    }
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end synchronous pagination append, outside-click menu close, and manual topic switch test"
)]
fn dom_load_more_pagination_manual_topic_cleanup_and_outside_menu_click() {
    clear_storage();
    let server_priv = [0x6a; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let list_calls = Rc::new(RefCell::new(0u32));
    let list_calls_ref = Rc::clone(&list_calls);
    let page2_cursor = SealedCursor::new(b"page-2".to_vec().into()).unwrap();
    let c_clone = page2_cursor.clone();

    network.set_responder(move |req| match req {
        DecodedRequest::List => {
            let mut n = list_calls_ref.borrow_mut();
            *n += 1;
            if *n == 1 {
                MockReply::Answer(Answer::List(TopicPage {
                    topics: vec![ListedTopic {
                        id: TopicId([0xaa; 16]),
                        name: "topic-one".to_owned(),
                        capabilities: Capabilities {
                            read: true,
                            search: true,
                        },
                    }],
                    more: true,
                }))
            } else {
                MockReply::Answer(Answer::List(TopicPage {
                    topics: vec![ListedTopic {
                        id: TopicId([0xbb; 16]),
                        name: "topic-two".to_owned(),
                        capabilities: Capabilities {
                            read: true,
                            search: true,
                        },
                    }],
                    more: false,
                }))
            }
        }
        DecodedRequest::Search { args, .. } => {
            let is_page2 = args.query.after.is_some();
            if args.query.collapse.is_some() {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![if is_page2 {
                        simple_hit("yyyyyyyy", "22222222", "session-page-2")
                    } else {
                        simple_hit("zzzzzzzz", "11111111", "session-page-1")
                    }],
                    next: (!is_page2).then(|| c_clone.clone()),
                }))
            } else if !args.query.filter.sessions.is_empty() {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![if is_page2 {
                        simple_hit("wwwwwwww", "11111111", "reader-entry-2")
                    } else {
                        simple_hit("xxxxxxxx", "11111111", "reader-entry-1")
                    }],
                    next: (!is_page2).then(|| c_clone.clone()),
                }))
            } else {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![if is_page2 {
                        simple_hit("vvvvvvvv", "11111111", "hit-page-2")
                    } else {
                        simple_hit("uuuuuuuu", "11111111", "hit-page-1")
                    }],
                    next: (!is_page2).then(|| c_clone.clone()),
                }))
            }
        }
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![],
            more_before: false,
            more_after: false,
        })),
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    click(&m.root, "[data-action=\"toggle-topic-menu\"]");
    assert_eq!(
        m.root.query_selector_all(".topic-option").unwrap().length(),
        2
    );
    click(&m.root, "[data-action=\"topics-load-more\"]");
    let menu_text = m
        .root
        .query_selector(".topic-menu")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert!(menu_text.contains("topic-one") && menu_text.contains("topic-two"));

    click(&m.root, ".brand");
    assert!(
        m.root.query_selector(".topic-menu").unwrap().is_none(),
        "clicking outside topic-selector must close the dropdown menu"
    );

    set_input(&m.root, "[data-role=\"search-query-input\"]", "paging");
    submit_form(&m.root, "form[data-action=\"search-submit\"]");
    let first_hit_node = m
        .root
        .query_selector(".hit-card[data-hit-index=\"0\"]")
        .unwrap()
        .unwrap();
    click(&m.root, "[data-action=\"search-load-more\"]");
    assert_eq!(m.root.query_selector_all(".hit-card").unwrap().length(), 2);
    assert!(
        m.root
            .query_selector(".hit-card[data-hit-index=\"0\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&first_hit_node)),
        "search-load-more must preserve page-1 hit DOM nodes and append page 2"
    );

    click(&m.root, "[data-action=\"tab-sessions\"]");
    click(&m.root, "[data-action=\"sessions-load-more\"]");
    assert_eq!(
        m.root.query_selector_all(".session-item").unwrap().length(),
        2
    );

    click(&m.root, ".session-item[data-session-handle=\"11111111\"]");
    click(&m.root, "[data-action=\"session-load-more\"]");
    assert_eq!(
        m.root
            .query_selector_all(".session-entry")
            .unwrap()
            .length(),
        2
    );

    drop(m);

    let net2 = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let seen_topics: Rc<RefCell<Vec<Option<TopicId>>>> = Rc::new(RefCell::new(Vec::new()));
    let seen_ref = Rc::clone(&seen_topics);
    let target_topic = TopicId([0x42; 16]);
    net2.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::Denied),
        DecodedRequest::Search { topic, .. } => {
            seen_ref.borrow_mut().push(*topic);
            if *topic == Some(target_topic) {
                MockReply::Answer(Answer::Denied)
            } else {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![simple_hit("zzzzzzzz", "11111111", "old-topic-hit")],
                    next: None,
                }))
            }
        }
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![],
            more_before: false,
            more_after: false,
        })),
    });
    let m2 = mount_app(&net2, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m2.root, server_priv);
    set_input(&m2.root, "[data-role=\"search-query-input\"]", "hello");
    submit_form(&m2.root, "form[data-action=\"search-submit\"]");
    assert_eq!(m2.root.query_selector_all(".hit-card").unwrap().length(), 1);

    let new_hex = hex::encode(target_topic.0);
    set_input(&m2.root, "input[name=\"manual_topic\"]", &new_hex);
    submit_form(&m2.root, "form[data-action=\"manual-topic-submit\"]");
    assert_eq!(
        m2.root.query_selector_all(".hit-card").unwrap().length(),
        0,
        "manual topic switch must clear prior topic hits"
    );
    assert_eq!(*seen_topics.borrow(), vec![None, Some(target_topic)]);
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end error banner, recovery, and invalid-input validation test"
)]
fn dom_error_banners_recovery_and_invalid_inputs() {
    clear_storage();
    let server_priv = [0x6b; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let search_step = Rc::new(RefCell::new(0u8));
    let search_step_ref = Rc::clone(&search_step);
    let show_fail = Rc::new(RefCell::new(false));
    let show_fail_ref = Rc::clone(&show_fail);
    let long_body = "Y".repeat(300);
    let long_body_clone = long_body.clone();

    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::Denied),
        DecodedRequest::Search { args, .. } => {
            if args.query.collapse.is_some() {
                return MockReply::Answer(Answer::Search(Page {
                    hits: vec![simple_hit("zzzzzzzz", "0d54d8fc", "sess")],
                    next: None,
                }));
            }
            if !args.query.filter.sessions.is_empty() {
                return MockReply::Answer(Answer::Search(Page {
                    hits: vec![Hit {
                        reference: Printed("xxxxxxxx".to_owned()),
                        kind: Kind::Prompt,
                        tool: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        snippet: Snippet {
                            text: long_body_clone[..240].to_owned(),
                            start: 0,
                            matches: vec![],
                        },
                        len: long_body_clone.len() as u64,
                        truncated: false,
                    }],
                    next: None,
                }));
            }
            let step = *search_step_ref.borrow();
            *search_step_ref.borrow_mut() = step + 1;
            match step {
                0 => MockReply::Answer(Answer::Stale(Some(Input::After))),
                1 => MockReply::Fail(Unauthenticated::Deadline),
                2 => MockReply::Answer(Answer::NotIndexed),
                3 => MockReply::Answer(Answer::Denied),
                _ => MockReply::Answer(Answer::Search(Page {
                    hits: vec![simple_hit("mmmmmmmm", "0d54d8fc", "recovered-hit")],
                    next: None,
                })),
            }
        }
        DecodedRequest::Show { args, .. } => {
            if args.from.is_some() || *show_fail_ref.borrow() {
                return MockReply::Answer(Answer::Stale(Some(Input::Entry)));
            }
            MockReply::Answer(Answer::Show(Shown {
                entries: vec![ShownEntry {
                    reference: Printed("mmmmmmmm".to_owned()),
                    named: true,
                    redacted: false,
                    docs: vec![ShownDoc {
                        kind: Kind::Response,
                        tool: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        text: "partial".to_owned(),
                        start: 0,
                        len: 40,
                        truncated: false,
                    }],
                    more: Some(TextPosition { doc: 0, offset: 7 }),
                }],
                more_before: false,
                more_after: false,
            }))
        }
    });

    let clock = ManualClock::new(1_000);
    let cursor = SealedCursor::new(b"stale-cur".to_vec().into()).unwrap();
    let hash = format!(
        "#/t/default/search?q=err&cursor={}",
        taipe_query_cli::Cursor(cursor)
    );
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), Some(hash));
    let _ = sign_in_with_json(&m.root, server_priv);

    assert!(
        m.root
            .query_selector("[data-error-kind=\"stale\"] [data-action=\"search-restart\"]")
            .unwrap()
            .is_some()
    );
    click(&m.root, "[data-action=\"search-restart\"]");
    assert!(
        m.root
            .query_selector("[data-error-kind=\"deadline\"] [data-action=\"search-retry\"]")
            .unwrap()
            .is_some()
    );
    click(&m.root, "[data-action=\"search-retry\"]");
    assert!(
        m.root
            .query_selector("[data-error-kind=\"not_indexed\"] [data-action=\"search-retry\"]")
            .unwrap()
            .is_some()
    );
    click(&m.root, "[data-action=\"search-retry\"]");
    assert!(
        m.root
            .query_selector("[data-error-kind=\"denied\"]")
            .unwrap()
            .is_some()
    );
    assert!(
        m.root
            .query_selector("[data-error-kind=\"denied\"] [data-action=\"search-retry\"]")
            .unwrap()
            .is_none()
    );

    submit_form(&m.root, "form[data-action=\"search-submit\"]");
    click(
        &m.root,
        "[data-action=\"show-load-more\"][data-entry-ref=\"mmmmmmmm\"]",
    );
    let footer_err = m
        .root
        .query_selector(".entry-footer .jump-error")
        .unwrap()
        .expect("continuation failure must render inside .entry-footer")
        .text_content()
        .unwrap();
    assert_ne!(footer_err, "");

    set_input(&m.root, "[data-role=\"jump-input\"]", "not a valid command");
    submit_form(&m.root, "form[data-action=\"jump-submit\"]");
    let jump_err = m
        .root
        .query_selector("[data-slot=\"jump-error\"]")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert_ne!(jump_err, "");

    set_input(&m.root, "input[name=\"manual_topic\"]", "not-32-hex");
    submit_form(&m.root, "form[data-action=\"manual-topic-submit\"]");
    let topic_err = m
        .root
        .query_selector("[data-slot=\"topic-selector\"] .jump-error")
        .unwrap()
        .expect("invalid manual topic must show inline error")
        .text_content()
        .unwrap();
    assert_ne!(topic_err, "");

    *show_fail.borrow_mut() = true;
    click(&m.root, "[data-action=\"tab-sessions\"]");
    click(&m.root, ".session-item[data-session-handle=\"0d54d8fc\"]");
    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] [data-action=\"session-inline-expand\"]",
    );
    let inline_err = m
        .root
        .query_selector(".session-entry-footer .jump-error")
        .unwrap()
        .expect("inline expand error must render inside .session-entry-footer")
        .text_content()
        .unwrap();
    assert_ne!(inline_err, "");
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end Search opens_cursor:false, Session, and Show REASON_AMBIGUOUS picker test"
)]
fn dom_ambiguous_session_show_and_opens_cursor_false() {
    clear_storage();
    let server_priv = [0x6c; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let seen_cursors: Rc<RefCell<Vec<Option<SealedCursor>>>> = Rc::new(RefCell::new(Vec::new()));
    let seen_cursors_ref = Rc::clone(&seen_cursors);
    let search_hits = Rc::new(RefCell::new(0u8));
    let search_hits_ref = Rc::clone(&search_hits);
    let show_calls = Rc::new(RefCell::new(0u8));
    let show_calls_ref = Rc::clone(&show_calls);

    let make_candidate = |handle: &str, opens_cursor: bool| Candidate {
        handle: Printed(handle.to_owned()),
        ts: Some(DocTimestamp(1_768_507_200_000)),
        kind: Kind::Prompt,
        text: format!("cand-{handle}"),
        len: 12,
        tool: None,
        session: None,
        opens_cursor,
    };

    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::Denied),
        DecodedRequest::Search { args, .. } => {
            if args.query.collapse.is_some() {
                return MockReply::Answer(Answer::Search(Page {
                    hits: vec![],
                    next: None,
                }));
            }
            if !args.query.terms.is_empty() {
                seen_cursors_ref.borrow_mut().push(args.query.after.clone());
                let n = *search_hits_ref.borrow();
                *search_hits_ref.borrow_mut() = n + 1;
                if n == 0 {
                    return MockReply::Answer(Answer::Ambiguous(Ambiguous {
                        input: Input::Session(0),
                        candidates: vec![make_candidate("0d99aaaa", false)],
                        more: false,
                    }));
                }
                return MockReply::Answer(Answer::Search(Page {
                    hits: vec![],
                    next: None,
                }));
            }
            if args.query.filter.sessions[0].to_string() == "0d" {
                MockReply::Answer(Answer::Ambiguous(Ambiguous {
                    input: Input::Session(0),
                    candidates: vec![make_candidate("0d54d8fc", false)],
                    more: false,
                }))
            } else {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![simple_hit("zzzzzzzz", "0d54d8fc", "session-resolved")],
                    next: None,
                }))
            }
        }
        DecodedRequest::Show { .. } => {
            let n = *show_calls_ref.borrow();
            *show_calls_ref.borrow_mut() = n + 1;
            if n == 0 {
                MockReply::Answer(Answer::Ambiguous(Ambiguous {
                    input: Input::Entry,
                    candidates: vec![make_candidate("zzzzzzzzkkkk", false)],
                    more: false,
                }))
            } else {
                MockReply::Answer(Answer::Show(Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("zzzzzzzzkkkk".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::Response,
                            tool: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            text: "show-resolved".to_owned(),
                            start: 0,
                            len: 13,
                            truncated: false,
                        }],
                        more: None,
                    }],
                    more_before: false,
                    more_after: false,
                }))
            }
        }
    });

    let clock = ManualClock::new(1_000);
    let cursor = SealedCursor::new(b"cur-drop".to_vec().into()).unwrap();
    let hash = format!(
        "#/t/default/search?q=err&session=0d&cursor={}",
        taipe_query_cli::Cursor(cursor)
    );
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), Some(hash));
    let _ = sign_in_with_json(&m.root, server_priv);

    click(
        &m.root,
        "[data-ambiguous-target=\"search\"] [data-action=\"select-ambiguous\"][data-candidate-index=\"0\"]",
    );
    let cursors = seen_cursors.borrow().clone();
    assert_eq!(cursors.len(), 2);
    assert!(cursors[0].is_some());
    assert_eq!(
        cursors[1], None,
        "opens_cursor: false must drop the cursor on retry"
    );

    set_input(&m.root, "[data-role=\"jump-input\"]", "0d");
    submit_form(&m.root, "form[data-action=\"jump-submit\"]");
    assert!(
        m.root
            .query_selector("[data-ambiguous-target=\"session\"]")
            .unwrap()
            .is_some()
    );
    click(
        &m.root,
        "[data-ambiguous-target=\"session\"] [data-action=\"select-ambiguous\"][data-candidate-index=\"0\"]",
    );
    assert!(m.app.current_hash().contains("/session/0d54d8fc"));
    assert!(
        m.root
            .text_content()
            .unwrap_or_default()
            .contains("session-resolved")
    );

    set_input(&m.root, "[data-role=\"jump-input\"]", "zzzz");
    submit_form(&m.root, "form[data-action=\"jump-submit\"]");
    assert!(
        m.root
            .query_selector("[data-ambiguous-target=\"show\"]")
            .unwrap()
            .is_some()
    );
    click(
        &m.root,
        "[data-ambiguous-target=\"show\"] [data-action=\"select-ambiguous\"][data-candidate-index=\"0\"]",
    );
    assert!(m.app.current_hash().contains("/show/zzzzzzzzkkkk"));
    assert!(
        m.root
            .text_content()
            .unwrap_or_default()
            .contains("show-resolved")
    );
}

struct ClipboardUndefinedGuard {
    navigator: web_sys::Navigator,
}

impl ClipboardUndefinedGuard {
    fn install(win: &web_sys::Window) -> Self {
        let navigator = win.navigator();
        let desc = js_sys::Object::new();
        js_sys::Reflect::set(&desc, &JsValue::from_str("value"), &JsValue::UNDEFINED).unwrap();
        js_sys::Reflect::set(&desc, &JsValue::from_str("configurable"), &JsValue::TRUE).unwrap();
        js_sys::Object::define_property(&navigator, &JsValue::from_str("clipboard"), &desc);
        Self { navigator }
    }
}

impl Drop for ClipboardUndefinedGuard {
    fn drop(&mut self) {
        let _ = js_sys::Reflect::delete_property(&self.navigator, &JsValue::from_str("clipboard"));
    }
}

struct WindowStateGuard {
    win: web_sys::Window,
    prev_hash: String,
    prev_theme: Option<String>,
}

impl WindowStateGuard {
    fn capture(win: &web_sys::Window) -> Self {
        let prev_hash = win.location().hash().unwrap_or_default();
        let prev_theme = win
            .document()
            .and_then(|d| d.document_element())
            .and_then(|el| el.get_attribute("data-theme"));
        Self {
            win: win.clone(),
            prev_hash,
            prev_theme,
        }
    }
}

impl Drop for WindowStateGuard {
    fn drop(&mut self) {
        let _ = self.win.location().set_hash(&self.prev_hash);
        if let Some(doc_el) = self.win.document().and_then(|d| d.document_element()) {
            match &self.prev_theme {
                Some(val) => {
                    let _ = doc_el.set_attribute("data-theme", val);
                }
                None => {
                    let _ = doc_el.remove_attribute("data-theme");
                }
            }
        }
    }
}

#[wasm_bindgen_test]
fn dom_clipboard_fallback_local_time_edges_and_hash_theme_sync() {
    clear_storage();

    let la = LocalTimeFormatter::for_time_zone("America/Los_Angeles");
    assert_eq!(la.format_local(i64::MIN), i64::MIN.to_string());
    assert_eq!(la.format_local(i64::MAX), i64::MAX.to_string());
    assert_eq!(
        LocalTimeFormatter::for_time_zone("Mars/Olympus").format_local(1_768_507_200_000),
        taipe_web_ui::format::format_utc_timestamp(1_768_507_200_000)
    );
    let pre_1000 = -46_388_678_400_000;
    assert_eq!(
        la.format_local(pre_1000),
        taipe_web_ui::format::format_utc_timestamp(pre_1000)
    );
    let year_1000_boundary = -30_610_216_800_000;
    assert_eq!(
        la.format_local(year_1000_boundary),
        taipe_web_ui::format::format_utc_timestamp(year_1000_boundary)
    );
    let la_midnight = "2026-01-15T08:00:00Z"
        .parse::<Timestamp>()
        .unwrap()
        .as_millisecond();
    let midnight_str = la.format_local(la_midnight);
    assert!(
        midnight_str.starts_with("2026-01-15 00:00:00"),
        "expected 00:00:00 midnight normalization, got: {midnight_str}"
    );

    let win = web_sys::window().unwrap();
    let _win_guard = WindowStateGuard::capture(&win);
    let doc = win.document().unwrap();
    let root: HtmlElement = doc.create_element("div").unwrap().unchecked_into();
    doc.body().unwrap().append_child(&root).unwrap();

    let server_priv = [0x6d; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let clock = ManualClock::new(1_000);
    let net_clone = network.clone();
    let clk_clone = clock.clone();
    let now_clk = clock.clone();

    let app = WebUiApp::mount(
        &root,
        move |on_event| {
            Ok(QueryTransport::new(
                "wss://taipe.test/ws".to_owned(),
                TransportConfig::default(),
                Box::new(net_clone),
                Box::new(clk_clone),
                Arc::new(OsRandom),
                on_event,
            ))
        },
        MountOptions {
            time_formatter: LocalTimeFormatter::browser(),
            now_fn: Box::new(move || now_clk.wall()),
            sync_location_hash: true,
            initial_hash: None,
            apply_document_theme: true,
        },
    )
    .unwrap();
    let _ = sign_in_with_json(&root, server_priv);

    click(&root, "[data-action=\"cycle-theme\"]");
    assert_eq!(
        doc.document_element()
            .unwrap()
            .get_attribute("data-theme")
            .as_deref(),
        Some("light")
    );
    click(&root, "[data-action=\"cycle-theme\"]");
    assert_eq!(
        doc.document_element()
            .unwrap()
            .get_attribute("data-theme")
            .as_deref(),
        Some("dark")
    );

    {
        let _clip_guard = ClipboardUndefinedGuard::install(&win);
        click(&root, "[data-action=\"copy-cli\"]");
        let toast = root
            .query_selector(".toast-pill")
            .unwrap()
            .expect("toast pill on clipboard unavailable");
        assert!(toast.get_attribute("data-last-copied").is_none());
        assert_eq!(
            toast.text_content().as_deref(),
            Some("Clipboard unavailable (requires HTTPS or localhost)")
        );
    }

    win.location()
        .set_hash("#/t/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/sessions")
        .unwrap();
    win.dispatch_event(&make_event("hashchange", false))
        .unwrap();
    assert_eq!(
        app.current_hash(),
        "#/t/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/sessions"
    );

    drop(app);
    root.remove();
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end regression test covering auxiliary cancellation across jump and j/k hit navigation"
)]
fn dom_view_transitions_cancel_stale_auxiliary_requests() {
    clear_storage();
    let server_priv = [0x6e; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 3 }, 60_000_000_000);
    let long_snippet = "LONG_ENTRY_".to_owned() + &"a".repeat(260);
    let long_clone = long_snippet.clone();
    let inline_busy_once = Rc::new(RefCell::new(true));
    let inline_busy_ref = Rc::clone(&inline_busy_once);
    let earlier_busy_once = Rc::new(RefCell::new(true));
    let earlier_busy_ref = Rc::clone(&earlier_busy_once);
    let stale_aux_retries = Rc::new(RefCell::new(0u32));
    let stale_aux_retries_ref = Rc::clone(&stale_aux_retries);

    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { args, .. } => {
            if args.query.collapse.is_some() {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![simple_hit("zzzzzzzz", "0d54d8fc", "session-row")],
                    next: None,
                }))
            } else if !args.query.filter.sessions.is_empty() {
                let is_prompt_filtered = args.query.filter.kinds == vec![Kind::Prompt];
                let hit = if is_prompt_filtered {
                    simple_hit("pppppppp", "0d54d8fc", "FILTERED_PROMPT_SNIPPET")
                } else {
                    Hit {
                        reference: Printed("xxxxxxxx".to_owned()),
                        kind: Kind::Prompt,
                        tool: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        snippet: Snippet {
                            text: long_clone[..240].to_owned(),
                            start: 0,
                            matches: vec![],
                        },
                        len: long_clone.len() as u64,
                        truncated: false,
                    }
                };
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![hit],
                    next: None,
                }))
            } else {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![
                        simple_hit("mmmmmmmm", "0d54d8fc", "first-hit"),
                        simple_hit("nnnnnnnn", "0d54d8fc", "second-hit"),
                    ],
                    next: None,
                }))
            }
        }
        DecodedRequest::Show { args, .. } => {
            if args.entry == "xxxxxxxx" {
                let mut busy = inline_busy_ref.borrow_mut();
                if *busy {
                    *busy = false;
                    return MockReply::Fail(Unauthenticated::Busy {
                        retry_after_ms: 500,
                    });
                }
                *stale_aux_retries_ref.borrow_mut() += 1;
                return MockReply::Answer(Answer::Show(Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("xxxxxxxx".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            text: "STALE_INLINE_PAYLOAD".to_owned(),
                            start: 0,
                            len: 20,
                            truncated: false,
                        }],
                        more: None,
                    }],
                    more_before: false,
                    more_after: false,
                }));
            }
            if args.entry == "mmmmmmmm" && args.before > 0 && args.after == 0 {
                let mut busy = earlier_busy_ref.borrow_mut();
                if *busy {
                    *busy = false;
                    return MockReply::Fail(Unauthenticated::Busy {
                        retry_after_ms: 500,
                    });
                }
                *stale_aux_retries_ref.borrow_mut() += 1;
                return MockReply::Answer(Answer::Show(Shown {
                    entries: vec![
                        ShownEntry {
                            reference: Printed("yyyyyyyy".to_owned()),
                            named: false,
                            redacted: false,
                            docs: vec![ShownDoc {
                                kind: Kind::Prompt,
                                tool: None,
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(1_768_507_200_000)),
                                text: "STALE_EARLIER_ENTRY".to_owned(),
                                start: 0,
                                len: 19,
                                truncated: false,
                            }],
                            more: None,
                        },
                        ShownEntry {
                            reference: Printed("mmmmmmmm".to_owned()),
                            named: true,
                            redacted: false,
                            docs: vec![],
                            more: None,
                        },
                    ],
                    more_before: false,
                    more_after: false,
                }));
            }
            MockReply::Answer(Answer::Show(Shown {
                entries: vec![ShownEntry {
                    reference: Printed(args.entry.clone()),
                    named: true,
                    redacted: false,
                    docs: vec![ShownDoc {
                        kind: Kind::Response,
                        tool: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        text: format!("fresh-body-{}", args.entry),
                        start: 0,
                        len: 20,
                        truncated: false,
                    }],
                    more: None,
                }],
                more_before: args.entry == "mmmmmmmm",
                more_after: false,
            }))
        }
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    click(&m.root, "[data-action=\"tab-sessions\"]");
    click(&m.root, ".session-item[data-session-handle=\"0d54d8fc\"]");

    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] [data-action=\"session-inline-expand\"]",
    );
    assert!(
        m.root
            .query_selector("[data-retry-banner=\"active\"]")
            .unwrap()
            .is_some(),
        "BUSY auxiliary request should enter retry backoff"
    );

    set_input(
        &m.root,
        "[data-role=\"jump-input\"]",
        "taipe session 0d54d8fc --kind prompt",
    );
    submit_form(&m.root, "form[data-action=\"jump-submit\"]");

    assert!(
        m.root
            .query_selector("[data-retry-banner=\"active\"]")
            .unwrap()
            .is_none(),
        "jump must cancel the pending auxiliary retry banner"
    );
    clock.advance(1_000);
    assert_eq!(
        *stale_aux_retries.borrow(),
        0,
        "cancelled session-inline-expand must not retry after jump"
    );
    let reader_text = m
        .root
        .query_selector("[data-slot=\"session-reader-pane\"]")
        .unwrap()
        .unwrap()
        .text_content()
        .unwrap();
    assert!(reader_text.contains("FILTERED_PROMPT_SNIPPET"));
    assert!(
        !reader_text.contains("STALE_INLINE_PAYLOAD"),
        "stale inline expand response corrupted jumped session view: {reader_text}"
    );

    set_input(&m.root, "[data-role=\"jump-input\"]", "taipe search cargo");
    submit_form(&m.root, "form[data-action=\"jump-submit\"]");

    click(&m.root, "[data-action=\"show-load-earlier\"]");
    assert!(
        m.root
            .query_selector("[data-retry-banner=\"active\"]")
            .unwrap()
            .is_some()
    );
    let win = web_sys::window().unwrap();
    press_key(&win, "j");
    press_key(&win, "k");

    assert!(
        m.root
            .query_selector("[data-retry-banner=\"active\"]")
            .unwrap()
            .is_none()
    );
    clock.advance(1_000);
    assert_eq!(
        *stale_aux_retries.borrow(),
        0,
        "cancelled show-load-earlier must not retry after j/k"
    );
    let show_pane = m
        .root
        .query_selector("[data-slot=\"show-pane\"]")
        .unwrap()
        .unwrap();
    assert!(
        show_pane
            .query_selector(".show-entry[data-entry-ref=\"mmmmmmmm\"]")
            .unwrap()
            .is_some()
    );
    assert!(
        show_pane
            .query_selector(".show-entry[data-entry-ref=\"yyyyyyyy\"]")
            .unwrap()
            .is_none(),
        "stale show-load-earlier response corrupted re-selected hit"
    );
    let show_text = show_pane.text_content().unwrap();
    assert!(show_text.contains("fresh-body-mmmmmmmm"));
    assert!(!show_text.contains("STALE_EARLIER_ENTRY"));

    network.set_auto_answer(false);
    click(&m.root, "[data-action=\"show-load-earlier\"]");
    press_key(&win, "j");
    press_key(&win, "k");

    assert!(network.answer_one_pending_on_last());
    let show_pane = m
        .root
        .query_selector("[data-slot=\"show-pane\"]")
        .unwrap()
        .unwrap();
    assert!(
        show_pane
            .query_selector(".show-entry[data-entry-ref=\"yyyyyyyy\"]")
            .unwrap()
            .is_none(),
        "late in-flight show-load-earlier response must be discarded"
    );
    assert_eq!(network.answer_all_pending_on_last(), 2);
    assert!(
        show_pane
            .query_selector(".show-entry[data-entry-ref=\"mmmmmmmm\"]")
            .unwrap()
            .is_some()
    );
    assert!(
        show_pane
            .query_selector(".show-entry[data-entry-ref=\"yyyyyyyy\"]")
            .unwrap()
            .is_none()
    );
}

struct DeferredClipboardCall {
    text: String,
    resolve: js_sys::Function,
    reject: js_sys::Function,
}

impl DeferredClipboardCall {
    fn resolve(&self) {
        let _ = self.resolve.call0(&JsValue::UNDEFINED);
    }

    fn reject(&self, reason: &str) {
        let _ = self
            .reject
            .call1(&JsValue::UNDEFINED, &JsValue::from_str(reason));
    }
}

struct ClipboardStubGuard {
    navigator: web_sys::Navigator,
    calls: Rc<RefCell<Vec<DeferredClipboardCall>>>,
    _write_text: wasm_bindgen::closure::Closure<dyn FnMut(String) -> js_sys::Promise>,
}

impl ClipboardStubGuard {
    fn install(win: &web_sys::Window) -> Self {
        let navigator = win.navigator();
        let calls: Rc<RefCell<Vec<DeferredClipboardCall>>> = Rc::new(RefCell::new(Vec::new()));
        let calls_ref = Rc::clone(&calls);

        let write_text =
            wasm_bindgen::closure::Closure::<dyn FnMut(String) -> js_sys::Promise>::new(
                move |text: String| {
                    let resolve_slot = Rc::new(RefCell::new(None));
                    let reject_slot = Rc::new(RefCell::new(None));
                    let r1 = Rc::clone(&resolve_slot);
                    let r2 = Rc::clone(&reject_slot);
                    let promise = js_sys::Promise::new(&mut |resolve, reject| {
                        *r1.borrow_mut() = Some(resolve);
                        *r2.borrow_mut() = Some(reject);
                    });
                    calls_ref.borrow_mut().push(DeferredClipboardCall {
                        text,
                        resolve: resolve_slot.borrow_mut().take().unwrap(),
                        reject: reject_slot.borrow_mut().take().unwrap(),
                    });
                    promise
                },
            );

        let ctor = js_sys::Reflect::get(win, &JsValue::from_str("Clipboard")).unwrap();
        let proto = js_sys::Reflect::get(&ctor, &JsValue::from_str("prototype")).unwrap();
        let stub = js_sys::Object::create(&proto.unchecked_into::<js_sys::Object>());
        js_sys::Reflect::set(
            &stub,
            &JsValue::from_str("writeText"),
            write_text.as_ref().unchecked_ref(),
        )
        .unwrap();

        let desc = js_sys::Object::new();
        js_sys::Reflect::set(&desc, &JsValue::from_str("value"), &stub).unwrap();
        js_sys::Reflect::set(&desc, &JsValue::from_str("configurable"), &JsValue::TRUE).unwrap();
        js_sys::Object::define_property(&navigator, &JsValue::from_str("clipboard"), &desc);

        Self {
            navigator,
            calls,
            _write_text: write_text,
        }
    }

    fn take_call(&self) -> DeferredClipboardCall {
        self.calls.borrow_mut().remove(0)
    }
}

impl Drop for ClipboardStubGuard {
    fn drop(&mut self) {
        let _ = js_sys::Reflect::delete_property(&self.navigator, &JsValue::from_str("clipboard"));
    }
}

async fn flush_microtasks() {
    for _ in 0..4 {
        let _ = wasm_bindgen_futures::JsFuture::from(js_sys::Promise::resolve(&JsValue::UNDEFINED))
            .await;
    }
}

async fn flush_macrotask(win: &web_sys::Window) {
    let promise = js_sys::Promise::new(&mut |resolve, _| {
        let _ = win.set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, 0);
    });
    let _ = wasm_bindgen_futures::JsFuture::from(promise).await;
}

struct WindowErrorGuard {
    target: web_sys::EventTarget,
    errors: Rc<std::cell::Cell<usize>>,
    rejections: Rc<std::cell::Cell<usize>>,
    on_error: Option<wasm_bindgen::closure::Closure<dyn FnMut(Event)>>,
    on_rejection: Option<wasm_bindgen::closure::Closure<dyn FnMut(Event)>>,
}

impl WindowErrorGuard {
    fn install(win: &web_sys::Window) -> Self {
        let target: web_sys::EventTarget = win.clone().unchecked_into();
        let errors = Rc::new(std::cell::Cell::new(0));
        let rejections = Rc::new(std::cell::Cell::new(0));

        let errors_ref = Rc::clone(&errors);
        let on_error = wasm_bindgen::closure::Closure::<dyn FnMut(Event)>::new(move |_ev| {
            errors_ref.set(errors_ref.get() + 1);
        });
        target
            .add_event_listener_with_callback("error", on_error.as_ref().unchecked_ref())
            .unwrap();

        let rejections_ref = Rc::clone(&rejections);
        let on_rejection = wasm_bindgen::closure::Closure::<dyn FnMut(Event)>::new(move |_ev| {
            rejections_ref.set(rejections_ref.get() + 1);
        });
        target
            .add_event_listener_with_callback(
                "unhandledrejection",
                on_rejection.as_ref().unchecked_ref(),
            )
            .unwrap();

        Self {
            target,
            errors,
            rejections,
            on_error: Some(on_error),
            on_rejection: Some(on_rejection),
        }
    }

    fn counts(&self) -> (usize, usize) {
        (self.errors.get(), self.rejections.get())
    }
}

impl Drop for WindowErrorGuard {
    fn drop(&mut self) {
        if let Some(cb) = self.on_error.take() {
            let _ = self
                .target
                .remove_event_listener_with_callback("error", cb.as_ref().unchecked_ref());
        }
        if let Some(cb) = self.on_rejection.take() {
            let _ = self.target.remove_event_listener_with_callback(
                "unhandledrejection",
                cb.as_ref().unchecked_ref(),
            );
        }
    }
}

fn toast_text(root: &Element) -> Option<String> {
    root.query_selector(".toast-pill")
        .unwrap()
        .and_then(|el| el.text_content())
}

#[wasm_bindgen_test]
async fn dom_clipboard_async_toast_resolve_reject_and_races() {
    clear_storage();
    let win = web_sys::window().unwrap();
    let stub = ClipboardStubGuard::install(&win);

    let server_priv = [0x6f; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let clock = ManualClock::new(1_000);

    {
        let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
        let _ = sign_in_with_json(&m.root, server_priv);

        click(&m.root, "[data-action=\"copy-cli\"]");
        assert_eq!(
            toast_text(&m.root),
            None,
            "copy must not show an optimistic toast before writeText settles"
        );
        let call = stub.take_call();
        assert_eq!(
            m.app.last_copied_text().as_deref(),
            Some(call.text.as_str())
        );
        call.reject("NotAllowedError");
        flush_microtasks().await;
        assert_eq!(
            toast_text(&m.root).as_deref(),
            Some("Copy failed (clipboard permission denied)")
        );
    }

    {
        let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
        let _ = sign_in_with_json(&m.root, server_priv);

        set_input(&m.root, "[data-role=\"jump-input\"]", "zzzzzzzz");
        submit_form(&m.root, "form[data-action=\"jump-submit\"]");

        click(&m.root, "[data-action=\"show-copy-cli\"]");
        assert_eq!(toast_text(&m.root), None);
        let ok_call = stub.take_call();
        ok_call.resolve();
        flush_microtasks().await;
        assert_eq!(toast_text(&m.root).as_deref(), Some("Copied CLI command"));

        click(&m.root, "[data-action=\"show-copy-cli\"]");
        let older = stub.take_call();
        click(&m.root, "[data-action=\"show-copy-ref\"]");
        let newer = stub.take_call();
        assert_eq!(newer.text, "zzzzzzzz");

        newer.resolve();
        flush_microtasks().await;
        assert_eq!(toast_text(&m.root).as_deref(), Some("Copied entry ref"));

        older.reject("stale failure");
        flush_microtasks().await;
        assert_eq!(
            toast_text(&m.root).as_deref(),
            Some("Copied entry ref"),
            "stale copy rejection must not overwrite a newer toast"
        );

        click(&m.root, "[data-action=\"show-copy-link\"]");
        let stale_first = stub.take_call();
        click(&m.root, "[data-action=\"show-copy-text\"]");
        let latest = stub.take_call();

        stale_first.reject("early stale failure");
        flush_microtasks().await;
        assert_eq!(
            toast_text(&m.root).as_deref(),
            Some("Copied entry ref"),
            "superseded copy settling early must not overwrite current toast"
        );

        latest.resolve();
        flush_microtasks().await;
        assert_eq!(toast_text(&m.root).as_deref(), Some("Copied doc text"));

        click(&m.root, "[data-action=\"show-copy-cli\"]");
        let before_disconnect = stub.take_call();
        click(&m.root, "[data-action=\"disconnect\"]");
        assert!(!m.app.is_authenticated());
        before_disconnect.resolve();
        flush_microtasks().await;
        assert_eq!(toast_text(&m.root), None);

        let _ = sign_in_with_json(&m.root, server_priv);
        assert!(m.app.is_authenticated());
        click(&m.root, "[data-action=\"show-copy-cli\"]");
        let cross_session = stub.take_call();
        click(&m.root, "[data-action=\"disconnect\"]");
        assert!(!m.app.is_authenticated());
        let _ = sign_in_with_json(&m.root, server_priv);
        assert!(m.app.is_authenticated());
        cross_session.resolve();
        flush_microtasks().await;
        assert_eq!(
            toast_text(&m.root),
            None,
            "pre-disconnect clipboard settlement must not show a toast after signing back in"
        );
    }
}

#[wasm_bindgen_test]
async fn dom_clipboard_drop_before_settlement_has_no_errors_or_toast() {
    clear_storage();
    let win = web_sys::window().unwrap();
    let stub = ClipboardStubGuard::install(&win);

    let server_priv = [0x70; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let clock = ManualClock::new(1_000);

    {
        let err_guard = WindowErrorGuard::install(&win);
        let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
        let _ = sign_in_with_json(&m.root, server_priv);
        let detached_root = m.root.clone();
        click(&m.root, "[data-action=\"copy-cli\"]");
        let pending_ok = stub.take_call();
        drop(m);
        pending_ok.resolve();
        flush_microtasks().await;
        flush_macrotask(&win).await;
        assert_eq!(err_guard.counts(), (0, 0));
        assert_eq!(toast_text(&detached_root), None);
    }
    {
        let err_guard = WindowErrorGuard::install(&win);
        let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
        let _ = sign_in_with_json(&m.root, server_priv);
        let detached_root = m.root.clone();
        click(&m.root, "[data-action=\"copy-cli\"]");
        let pending_err = stub.take_call();
        drop(m);
        pending_err.reject("dropped");
        flush_microtasks().await;
        flush_macrotask(&win).await;
        assert_eq!(err_guard.counts(), (0, 0));
        assert_eq!(toast_text(&detached_root), None);
    }
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end header toggle test verifies Show and 3-state Session reader cycling"
)]
fn dom_doc_header_click_toggles_show_and_cycles_session_excerpt() {
    clear_storage();
    let full_text = "full-tool-output-body-past-snippet".to_owned();
    let full_len = full_text.len() as u64;
    let full_text_clone = full_text.clone();
    let show_calls = Rc::new(RefCell::new(0usize));
    let show_calls_resp = Rc::clone(&show_calls);

    let server_priv = [0x71; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { args, .. } => {
            if args.query.collapse.is_some() {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![Hit {
                        reference: Printed("zzzzzzzz".to_owned()),
                        kind: Kind::Prompt,
                        tool: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        snippet: Snippet {
                            text: "session prompt".to_owned(),
                            start: 0,
                            matches: Vec::new(),
                        },
                        len: 14,
                        truncated: false,
                    }],
                    next: None,
                }))
            } else {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![Hit {
                        reference: Printed("mmmmmmmm".to_owned()),
                        kind: Kind::ToolOutput,
                        tool: Some("Bash".to_owned()),
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        snippet: Snippet {
                            text: "full-tool".to_owned(),
                            start: 0,
                            matches: Vec::new(),
                        },
                        len: full_len,
                        truncated: false,
                    }],
                    next: None,
                }))
            }
        }
        DecodedRequest::Show { .. } => {
            *show_calls_resp.borrow_mut() += 1;
            MockReply::Answer(Answer::Show(Shown {
                entries: vec![ShownEntry {
                    reference: Printed("mmmmmmmm".to_owned()),
                    named: true,
                    redacted: false,
                    docs: vec![ShownDoc {
                        kind: Kind::ToolOutput,
                        tool: Some("Bash".to_owned()),
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        text: full_text_clone.clone(),
                        start: 0,
                        len: full_len,
                        truncated: false,
                    }],
                    more: None,
                }],
                more_before: false,
                more_after: false,
            }))
        }
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    set_input(&m.root, "[data-role=\"search-query-input\"]", "tool");
    submit_form(&m.root, "form[data-action=\"search-submit\"]");
    let show_card = m
        .root
        .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"0\"]")
        .unwrap()
        .unwrap();
    assert!(!show_card.class_list().contains("is-collapsed"));
    assert!(
        show_card
            .query_selector(".doc-card-header > .card-meta > button.disclosure-btn")
            .unwrap()
            .is_some()
    );
    assert!(
        show_card
            .query_selector(".doc-controls [data-action=\"show-toggle-collapse\"]")
            .unwrap()
            .is_none()
    );
    click(
        &m.root,
        ".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"0\"] .doc-card-header",
    );
    assert!(show_card.class_list().contains("is-collapsed"));
    click(
        &m.root,
        ".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"0\"] .doc-card-header",
    );
    assert!(!show_card.class_list().contains("is-collapsed"));

    *show_calls.borrow_mut() = 0;
    click(&m.root, "[data-action=\"tab-sessions\"]");
    click(&m.root, ".session-item[data-session-handle=\"0d54d8fc\"]");
    let sess_card = m
        .root
        .query_selector(".session-entry[data-session-entry-idx=\"0\"]")
        .unwrap()
        .unwrap();
    assert!(sess_card.class_list().contains("is-collapsed"));

    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] .session-entry-header",
    );
    assert!(!sess_card.class_list().contains("is-collapsed"));
    assert_eq!(*show_calls.borrow(), 0);
    assert_eq!(
        sess_card
            .query_selector(".doc-body")
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some("full-tool")
    );

    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] .session-entry-header",
    );
    assert!(!sess_card.class_list().contains("is-collapsed"));
    assert_eq!(*show_calls.borrow(), 1);
    assert_eq!(
        sess_card
            .query_selector(".doc-body")
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some(full_text.as_str())
    );

    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] .session-entry-header",
    );
    assert!(sess_card.class_list().contains("is-collapsed"));
    assert_eq!(*show_calls.borrow(), 1);

    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] .session-entry-header",
    );
    assert!(!sess_card.class_list().contains("is-collapsed"));
    assert_eq!(*show_calls.borrow(), 1);
}

fn dispatch_wheel(target: &Element, delta_y: f64) {
    let ctor: js_sys::Function =
        js_sys::Reflect::get(&js_sys::global(), &JsValue::from_str("WheelEvent"))
            .unwrap()
            .unchecked_into();
    let opts = js_sys::Object::new();
    js_sys::Reflect::set(
        &opts,
        &JsValue::from_str("deltaY"),
        &JsValue::from_f64(delta_y),
    )
    .unwrap();
    js_sys::Reflect::set(&opts, &JsValue::from_str("bubbles"), &JsValue::TRUE).unwrap();
    js_sys::Reflect::set(&opts, &JsValue::from_str("cancelable"), &JsValue::TRUE).unwrap();
    let args = js_sys::Array::of2(&JsValue::from_str("wheel"), &opts);
    let ev: Event = js_sys::Reflect::construct(&ctor, &args)
        .unwrap()
        .unchecked_into();
    target.dispatch_event(&ev).unwrap();
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies sticky overscroll across Show earlier/later and Search/Sessions/Session load-more panes"
)]
fn dom_sticky_overscroll_triggers_earlier_later_and_load_more() {
    clear_storage();
    let c_hits = SealedCursor::new(b"hits-p2".to_vec().into()).unwrap();
    let c_sessions = SealedCursor::new(b"sessions-p2".to_vec().into()).unwrap();
    let c_session = SealedCursor::new(b"session-p2".to_vec().into()).unwrap();

    let server_priv = [0x72; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { args, .. } => {
            if args.query.collapse.is_some() {
                if args.query.after.is_some() {
                    MockReply::Answer(Answer::Search(Page {
                        hits: vec![Hit {
                            reference: Printed("ssssssss".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("11223344".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "second session".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 14,
                            truncated: false,
                        }],
                        next: None,
                    }))
                } else {
                    MockReply::Answer(Answer::Search(Page {
                        hits: vec![Hit {
                            reference: Printed("rrrrrrrr".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "first session".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 13,
                            truncated: false,
                        }],
                        next: Some(c_sessions.clone()),
                    }))
                }
            } else if !args.query.filter.sessions.is_empty() {
                if args.query.after.is_some() {
                    MockReply::Answer(Answer::Search(Page {
                        hits: vec![Hit {
                            reference: Printed("qqqqqqqq".to_owned()),
                            kind: Kind::Response,
                            tool: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "session-page-2".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 14,
                            truncated: false,
                        }],
                        next: None,
                    }))
                } else {
                    MockReply::Answer(Answer::Search(Page {
                        hits: vec![Hit {
                            reference: Printed("pppppppp".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "session-page-1".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 14,
                            truncated: false,
                        }],
                        next: Some(c_session.clone()),
                    }))
                }
            } else if args.query.after.is_some() {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![Hit {
                        reference: Printed("nnnnnnnn".to_owned()),
                        kind: Kind::Response,
                        tool: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        snippet: Snippet {
                            text: "hits-page-2".to_owned(),
                            start: 0,
                            matches: Vec::new(),
                        },
                        len: 11,
                        truncated: false,
                    }],
                    next: None,
                }))
            } else {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![Hit {
                        reference: Printed("mmmmmmmm".to_owned()),
                        kind: Kind::Prompt,
                        tool: None,
                        session: Some(Printed("0d54d8fc".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        snippet: Snippet {
                            text: "hits-page-1".to_owned(),
                            start: 0,
                            matches: Vec::new(),
                        },
                        len: 11,
                        truncated: false,
                    }],
                    next: Some(c_hits.clone()),
                }))
            }
        }
        DecodedRequest::Show { args, .. } => {
            if args.before > 0 && args.after == 0 {
                MockReply::Answer(Answer::Show(Shown {
                    entries: vec![
                        ShownEntry {
                            reference: Printed("yyyyyyyy".to_owned()),
                            named: false,
                            redacted: false,
                            docs: vec![ShownDoc {
                                kind: Kind::Prompt,
                                tool: None,
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(1_768_507_200_000)),
                                text: "earlier-overscroll-entry".to_owned(),
                                start: 0,
                                len: 24,
                                truncated: false,
                            }],
                            more: None,
                        },
                        ShownEntry {
                            reference: Printed("mmmmmmmm".to_owned()),
                            named: true,
                            redacted: false,
                            docs: vec![],
                            more: None,
                        },
                    ],
                    more_before: false,
                    more_after: false,
                }))
            } else if args.after > 0 && args.before == 0 {
                MockReply::Answer(Answer::Show(Shown {
                    entries: vec![
                        ShownEntry {
                            reference: Printed("mmmmmmmm".to_owned()),
                            named: true,
                            redacted: false,
                            docs: vec![],
                            more: None,
                        },
                        ShownEntry {
                            reference: Printed("kkkkkkkk".to_owned()),
                            named: false,
                            redacted: false,
                            docs: vec![ShownDoc {
                                kind: Kind::Response,
                                tool: None,
                                session: Some(Printed("0d54d8fc".to_owned())),
                                ts: Some(DocTimestamp(1_768_507_200_000)),
                                text: "later-overscroll-entry".to_owned(),
                                start: 0,
                                len: 22,
                                truncated: false,
                            }],
                            more: None,
                        },
                    ],
                    more_before: false,
                    more_after: false,
                }))
            } else {
                MockReply::Answer(Answer::Show(Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("mmmmmmmm".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("0d54d8fc".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            text: "middle-entry".to_owned(),
                            start: 0,
                            len: 12,
                            truncated: false,
                        }],
                        more: None,
                    }],
                    more_before: true,
                    more_after: true,
                }))
            }
        }
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    set_input(&m.root, "[data-role=\"search-query-input\"]", "hits");
    submit_form(&m.root, "form[data-action=\"search-submit\"]");

    let show_pane = m
        .root
        .query_selector("[data-slot=\"show-pane\"]")
        .unwrap()
        .unwrap();
    show_pane
        .dispatch_event(&make_event("scroll", false))
        .unwrap();
    clock.advance(50);
    dispatch_wheel(&show_pane, 150.0);
    let later_host = m
        .root
        .query_selector("[data-slot=\"show-later-host\"]")
        .unwrap()
        .unwrap();
    assert!(
        !later_host.class_list().contains("is-overscrolling"),
        "momentum tail within edge-pause must not arm overscroll"
    );

    clock.advance(200);
    dispatch_wheel(&show_pane, 100.0);
    assert!(later_host.class_list().contains("is-overscrolling"));
    assert_eq!(
        later_host
            .query_selector("button")
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some("Keep scrolling to load 10 later...")
    );
    show_pane
        .dispatch_event(&make_event("scroll", false))
        .unwrap();
    assert!(
        later_host.class_list().contains("is-overscrolling"),
        "spurious edge scroll event must not wipe overscroll progress"
    );
    clock.advance(50);
    dispatch_wheel(&show_pane, 100.0);
    assert!(
        show_pane
            .text_content()
            .unwrap()
            .contains("later-overscroll-entry")
    );
    assert!(!later_host.class_list().contains("is-overscrolling"));

    clock.advance(300);
    dispatch_wheel(&show_pane, -120.0);
    clock.advance(50);
    dispatch_wheel(&show_pane, -120.0);
    assert!(
        show_pane
            .text_content()
            .unwrap()
            .contains("earlier-overscroll-entry")
    );

    let hits_pane = m
        .root
        .query_selector("[data-slot=\"hits-pane\"]")
        .unwrap()
        .unwrap();
    clock.advance(300);
    dispatch_wheel(&hits_pane, 120.0);
    clock.advance(50);
    dispatch_wheel(&hits_pane, 120.0);
    assert!(hits_pane.text_content().unwrap().contains("hits-page-2"));

    click(&m.root, "[data-action=\"tab-sessions\"]");
    let sessions_pane = m
        .root
        .query_selector("[data-slot=\"sessions-list-pane\"]")
        .unwrap()
        .unwrap();
    clock.advance(300);
    dispatch_wheel(&sessions_pane, 220.0);
    assert!(
        sessions_pane
            .text_content()
            .unwrap()
            .contains("second session")
    );

    click(&m.root, ".session-item[data-session-handle=\"0d54d8fc\"]");
    let reader_pane = m
        .root
        .query_selector("[data-slot=\"session-reader-pane\"]")
        .unwrap()
        .unwrap();
    clock.advance(300);
    dispatch_wheel(&reader_pane, 220.0);
    assert!(
        reader_pane
            .text_content()
            .unwrap()
            .contains("session-page-2")
    );
}

#[wasm_bindgen_test]
fn dom_brand_click_navigates_to_clean_search_on_current_topic() {
    clear_storage();
    let topic_b = "ffeeddccbbaa99887766554433221100";
    let server_priv = [0x73; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![
                ListedTopic {
                    id: TopicId([0xaa; 16]),
                    name: "topic-a".to_owned(),
                    capabilities: Capabilities {
                        read: true,
                        search: true,
                    },
                },
                ListedTopic {
                    id: topic_b.parse::<taipe_query_cli::HexTopicId>().unwrap().0,
                    name: "topic-b".to_owned(),
                    capabilities: Capabilities {
                        read: true,
                        search: true,
                    },
                },
            ],
            more: false,
        })),
        DecodedRequest::Search { .. } => MockReply::Answer(Answer::Search(Page {
            hits: vec![Hit {
                reference: Printed("mmmmmmmm".to_owned()),
                kind: Kind::Prompt,
                tool: None,
                session: Some(Printed("0d54d8fc".to_owned())),
                ts: Some(DocTimestamp(1_768_507_200_000)),
                snippet: Snippet {
                    text: "hello".to_owned(),
                    start: 0,
                    matches: Vec::new(),
                },
                len: 5,
                truncated: false,
            }],
            next: None,
        })),
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![ShownEntry {
                reference: Printed("mmmmmmmm".to_owned()),
                named: true,
                redacted: false,
                docs: vec![ShownDoc {
                    kind: Kind::Prompt,
                    tool: None,
                    session: Some(Printed("0d54d8fc".to_owned())),
                    ts: Some(DocTimestamp(1_768_507_200_000)),
                    text: "hello".to_owned(),
                    start: 0,
                    len: 5,
                    truncated: false,
                }],
                more: None,
            }],
            more_before: false,
            more_after: false,
        })),
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);

    click(&m.root, "[data-action=\"toggle-topic-menu\"]");
    click(
        &m.root,
        &format!("[data-action=\"select-topic-item\"][data-topic-id=\"{topic_b}\"]"),
    );
    click(&m.root, "[data-action=\"tab-sessions\"]");
    click(&m.root, ".session-item[data-session-handle=\"0d54d8fc\"]");
    assert_eq!(
        m.app.current_hash(),
        format!("#/t/{topic_b}/session/0d54d8fc")
    );

    click(&m.root, "[data-action=\"go-home\"]");
    assert_eq!(m.app.current_hash(), format!("#/t/{topic_b}/search"));
    let query_in: HtmlInputElement = m
        .root
        .query_selector("[data-role=\"search-query-input\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    assert_eq!(query_in.value(), "");
    assert!(m.root.query_selector(".hit-card").unwrap().is_none());
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies vim-style h/l/j/k/Enter/Space navigation across Search and Sessions panes"
)]
fn dom_vim_navigation_in_sessions_and_show_panes() {
    clear_storage();
    let full_text = "full-session-tool-output-body-longer-than-snippet".to_owned();
    let full_len = full_text.len() as u64;
    let full_text_clone = full_text.clone();

    let server_priv = [0x74; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { args, .. } => {
            if args.query.collapse.is_some() {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![
                        Hit {
                            reference: Printed("aaaaaaaa".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("1111aaaa".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "session one".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 11,
                            truncated: false,
                        },
                        Hit {
                            reference: Printed("bbbbbbbb".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("2222bbbb".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "session two".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 11,
                            truncated: false,
                        },
                    ],
                    next: None,
                }))
            } else {
                let handle = args
                    .query
                    .filter
                    .sessions
                    .first()
                    .map_or_else(|| "1111aaaa".to_owned(), ToString::to_string);
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![
                        Hit {
                            reference: Printed("mmmmmmmm".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed(handle.clone())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: format!("prompt-{handle}"),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 15,
                            truncated: false,
                        },
                        Hit {
                            reference: Printed("nnnnnnnn".to_owned()),
                            kind: Kind::ToolOutput,
                            tool: Some("Bash".to_owned()),
                            session: Some(Printed(handle)),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "full-session".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: full_len,
                            truncated: false,
                        },
                    ],
                    next: None,
                }))
            }
        }
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![ShownEntry {
                reference: Printed("nnnnnnnn".to_owned()),
                named: true,
                redacted: false,
                docs: vec![ShownDoc {
                    kind: Kind::ToolOutput,
                    tool: Some("Bash".to_owned()),
                    session: Some(Printed("2222bbbb".to_owned())),
                    ts: Some(DocTimestamp(1_768_507_200_000)),
                    text: full_text_clone.clone(),
                    start: 0,
                    len: full_len,
                    truncated: false,
                }],
                more: None,
            }],
            more_before: false,
            more_after: false,
        })),
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);
    let win = web_sys::window().unwrap();

    press_key(&win, "2");
    let first_list_node = m
        .root
        .query_selector(".session-item[data-session-handle=\"1111aaaa\"]")
        .unwrap()
        .unwrap();

    press_key(&win, "j");
    assert!(m.app.current_hash().ends_with("/session/1111aaaa"));
    assert!(first_list_node.class_list().contains("is-selected"));

    press_key(&win, "j");
    assert!(m.app.current_hash().ends_with("/session/2222bbbb"));
    assert!(
        m.root
            .query_selector(".session-item[data-session-handle=\"1111aaaa\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&first_list_node)),
        "j/k in sessions list must surgically patch selection without recreating list nodes"
    );

    press_key(&win, "l");
    let card_0 = m
        .root
        .query_selector(".session-entry[data-session-entry-idx=\"0\"]")
        .unwrap()
        .unwrap();
    let card_1 = m
        .root
        .query_selector(".session-entry[data-session-entry-idx=\"1\"]")
        .unwrap()
        .unwrap();
    assert!(card_0.class_list().contains("is-focused"));

    press_key(&win, "j");
    assert!(!card_0.class_list().contains("is-focused"));
    assert!(card_1.class_list().contains("is-focused"));
    assert!(card_1.class_list().contains("is-collapsed"));

    press_key(&win, "Enter");
    assert!(!card_1.class_list().contains("is-collapsed"));
    assert_eq!(
        card_1
            .query_selector(".doc-body")
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some("full-session")
    );

    press_key(&win, " ");
    assert!(!card_1.class_list().contains("is-collapsed"));
    assert_eq!(
        card_1
            .query_selector(".doc-body")
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some(full_text.as_str())
    );

    press_key(&win, "Enter");
    assert!(card_1.class_list().contains("is-collapsed"));

    press_key(&win, "h");
    assert!(!card_1.class_list().contains("is-focused"));
    press_key(&win, "k");
    assert!(m.app.current_hash().ends_with("/session/1111aaaa"));

    press_key(&win, "G");
    assert!(m.app.current_hash().ends_with("/session/2222bbbb"));
    press_key(&win, "l");
    press_key(&win, "G");
    let last_card = m
        .root
        .query_selector(".session-entry[data-session-entry-idx=\"1\"]")
        .unwrap()
        .unwrap();
    assert!(last_card.class_list().contains("is-focused"));
}

#[wasm_bindgen_test]
fn dom_slash_focuses_search_from_sessions_show_and_session_reader() {
    clear_storage();
    let server_priv = [0x75; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { .. } => MockReply::Answer(Answer::Search(Page {
            hits: vec![Hit {
                reference: Printed("mmmmmmmm".to_owned()),
                kind: Kind::Prompt,
                tool: None,
                session: Some(Printed("0d54d8fc".to_owned())),
                ts: Some(DocTimestamp(1_768_507_200_000)),
                snippet: Snippet {
                    text: "hello".to_owned(),
                    start: 0,
                    matches: Vec::new(),
                },
                len: 5,
                truncated: false,
            }],
            next: None,
        })),
        DecodedRequest::Show { .. } => MockReply::Answer(Answer::Show(Shown {
            entries: vec![ShownEntry {
                reference: Printed("mmmmmmmm".to_owned()),
                named: true,
                redacted: false,
                docs: vec![ShownDoc {
                    kind: Kind::Prompt,
                    tool: None,
                    session: Some(Printed("0d54d8fc".to_owned())),
                    ts: Some(DocTimestamp(1_768_507_200_000)),
                    text: "hello".to_owned(),
                    start: 0,
                    len: 5,
                    truncated: false,
                }],
                more: None,
            }],
            more_before: false,
            more_after: false,
        })),
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);
    let win = web_sys::window().unwrap();
    let doc = win.document().unwrap();

    press_key(&win, "2");
    click(&m.root, ".session-item[data-session-handle=\"0d54d8fc\"]");
    assert!(m.app.current_hash().ends_with("/session/0d54d8fc"));

    press_key(&win, "/");
    assert!(m.app.current_hash().ends_with("/search"));
    let search_in = m
        .root
        .query_selector("[data-role=\"search-query-input\"]")
        .unwrap()
        .unwrap();
    assert_eq!(doc.active_element().as_ref(), Some(&search_in));
    let _ = search_in.clone().unchecked_into::<HtmlElement>().blur();

    press_key(&win, "2");
    click(&m.root, ".session-item[data-session-handle=\"0d54d8fc\"]");
    press_key(&win, "l");
    press_key(&win, "/");
    assert!(m.app.current_hash().contains("session=0d54d8fc"));
    let scoped_in = m
        .root
        .query_selector("[data-role=\"search-query-input\"]")
        .unwrap()
        .unwrap();
    assert_eq!(doc.active_element().as_ref(), Some(&scoped_in));
    assert!(
        m.root
            .query_selector("[data-slot=\"search-filters-panel\"]")
            .unwrap()
            .is_some()
    );
    let _ = scoped_in.unchecked_into::<HtmlElement>().blur();

    click(&m.root, "[data-action=\"show-open-full\"]");
    assert!(m.app.current_hash().contains("/show/mmmmmmmm"));
    press_key(&win, "/");
    assert!(m.app.current_hash().contains("/search"));
    let from_show_in = m
        .root
        .query_selector("[data-role=\"search-query-input\"]")
        .unwrap()
        .unwrap();
    assert_eq!(doc.active_element().as_ref(), Some(&from_show_in));
}

#[wasm_bindgen_test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies Full-mode h lock, modal shortcut gating, canonical TZ, manual load overscroll clear, and inline expand retry"
)]
fn dom_review_edge_cases_full_mode_modal_canonical_tz_and_inline_retry() {
    clear_storage();
    let fail_next_show = Rc::new(RefCell::new(true));
    let fail_next_show_resp = Rc::clone(&fail_next_show);
    let full_text = "full-recovered-body-after-retry-past-snippet".to_owned();
    let full_len = full_text.len() as u64;
    let full_text_clone = full_text.clone();
    let c_next = SealedCursor::new(b"sess-p2".to_vec().into()).unwrap();

    let server_priv = [0x76; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_responder(move |req| match req {
        DecodedRequest::List => MockReply::Answer(Answer::List(TopicPage {
            topics: vec![ListedTopic {
                id: TopicId([0xaa; 16]),
                name: "agents".to_owned(),
                capabilities: Capabilities {
                    read: true,
                    search: true,
                },
            }],
            more: false,
        })),
        DecodedRequest::Search { args, .. } => {
            if args.query.collapse.is_some() {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![
                        Hit {
                            reference: Printed("aaaaaaaa".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("1111aaaa".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "session one".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 11,
                            truncated: false,
                        },
                        Hit {
                            reference: Printed("bbbbbbbb".to_owned()),
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("2222bbbb".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            snippet: Snippet {
                                text: "session two".to_owned(),
                                start: 0,
                                matches: Vec::new(),
                            },
                            len: 11,
                            truncated: false,
                        },
                    ],
                    next: None,
                }))
            } else {
                MockReply::Answer(Answer::Search(Page {
                    hits: vec![Hit {
                        reference: Printed("mmmmmmmm".to_owned()),
                        kind: Kind::ToolOutput,
                        tool: Some("Bash".to_owned()),
                        session: Some(Printed("1111aaaa".to_owned())),
                        ts: Some(DocTimestamp(1_768_507_200_000)),
                        snippet: Snippet {
                            text: "full-recovered".to_owned(),
                            start: 0,
                            matches: Vec::new(),
                        },
                        len: full_len,
                        truncated: false,
                    }],
                    next: Some(c_next.clone()),
                }))
            }
        }
        DecodedRequest::Show { .. } => {
            if *fail_next_show_resp.borrow() {
                *fail_next_show_resp.borrow_mut() = false;
                MockReply::Fail(Unauthenticated::Deadline)
            } else {
                MockReply::Answer(Answer::Show(Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("mmmmmmmm".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::ToolOutput,
                            tool: Some("Bash".to_owned()),
                            session: Some(Printed("1111aaaa".to_owned())),
                            ts: Some(DocTimestamp(1_768_507_200_000)),
                            text: full_text_clone.clone(),
                            start: 0,
                            len: full_len,
                            truncated: false,
                        }],
                        more: None,
                    }],
                    more_before: false,
                    more_after: false,
                }))
            }
        }
    });

    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);
    let _ = sign_in_with_json(&m.root, server_priv);
    let win = web_sys::window().unwrap();

    click(&m.root, "[data-action=\"toggle-tz-menu\"]");
    set_input(
        &m.root,
        "[data-role=\"tz-filter-input\"]",
        "america/new_york",
    );
    submit_form(&m.root, "form[data-action=\"tz-filter-submit\"]");
    assert_eq!(
        m.root
            .query_selector("[data-slot=\"tz-toggle\"]")
            .unwrap()
            .unwrap()
            .get_attribute("title")
            .as_deref(),
        Some("Display timezone: America/New_York")
    );

    click(&m.root, "[data-action=\"toggle-tz-menu\"]");
    assert!(
        m.root
            .query_selector("[data-action=\"select-tz\"][data-tz=\"America/New_York\"].is-selected")
            .unwrap()
            .is_some()
    );
    press_key(&win, "Escape");

    press_key(&win, "2");
    click(&m.root, ".session-item[data-session-handle=\"1111aaaa\"]");
    click(&m.root, "[data-action=\"session-toggle-full\"]");
    press_key(&win, "h");
    press_key(&win, "j");
    assert!(
        m.app.current_hash().ends_with("/session/1111aaaa"),
        "h in Full session reader must not switch focus to the hidden left sessions list"
    );

    let reader_pane = m
        .root
        .query_selector("[data-slot=\"session-reader-pane\"]")
        .unwrap()
        .unwrap();
    clock.advance(200);
    dispatch_wheel(&reader_pane, 100.0);
    let footer = m
        .root
        .query_selector("[data-slot=\"session-reader-footer\"]")
        .unwrap()
        .unwrap();
    assert!(footer.class_list().contains("is-overscrolling"));
    click(&m.root, "[data-action=\"session-load-more\"]");
    assert!(
        !footer.class_list().contains("is-overscrolling"),
        "clicking Load more manually must clear active overscroll indicator"
    );

    let card = m
        .root
        .query_selector(".session-entry[data-session-entry-idx=\"0\"]")
        .unwrap()
        .unwrap();
    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] .session-entry-header",
    );
    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] .session-entry-header",
    );
    assert!(
        card.query_selector("[data-action=\"session-inline-expand\"]")
            .unwrap()
            .is_some(),
        "failed inline expansion must expose a Retry full doc button"
    );
    click(
        &m.root,
        ".session-entry[data-session-entry-idx=\"0\"] [data-action=\"session-inline-expand\"]",
    );
    assert_eq!(
        card.query_selector(".doc-body")
            .unwrap()
            .unwrap()
            .text_content()
            .as_deref(),
        Some(full_text.as_str())
    );

    press_key(&win, "?");
    press_key(&win, "/");
    assert!(
        m.app.current_hash().ends_with("/session/1111aaaa"),
        "shortcuts must not run while shortcuts modal is open"
    );
    press_key(&win, "Escape");
}
