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

fn storage_contains(needle: &str) -> bool {
    let Some(win) = web_sys::window() else {
        return false;
    };
    let Ok(Some(storage)) = win.local_storage() else {
        return false;
    };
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
    false
}

#[wasm_bindgen_test]
fn dom_login_wipes_inputs_accepts_json_and_pair_and_never_persists_creds() {
    clear_storage();
    let server_priv = [0x61; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let clock = ManualClock::new(1_000);
    let m = mount_app(&network, &clock, LocalTimeFormatter::browser(), None);

    let srv_in: HtmlInputElement = m
        .root
        .query_selector("input[name=\"server_key\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    let sec_in: HtmlInputElement = m
        .root
        .query_selector("input[name=\"secret\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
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

    let srv_after: HtmlInputElement = m
        .root
        .query_selector("input[name=\"server_key\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    let sec_after: HtmlInputElement = m
        .root
        .query_selector("input[name=\"secret\"]")
        .unwrap()
        .unwrap()
        .unchecked_into();
    assert_eq!(srv_after.value(), "");
    assert_eq!(sec_after.value(), "");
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

    network.set_mode(PeerMode::CloseBeforeReply);
    let fail_cred = test_credential(server_priv);
    let fail_priv_hex = hex::encode(fail_cred.private_key());
    set_input(
        &m.root,
        "input[name=\"server_key\"]",
        &fail_cred.server_key_hex(),
    );
    set_input(&m.root, "input[name=\"secret\"]", &fail_priv_hex);
    submit_form(&m.root, "form[data-action=\"login-submit\"]");
    assert!(!m.app.is_authenticated());
    assert!(
        m.root
            .query_selector("[data-login-error]")
            .unwrap()
            .is_some()
    );
    assert!(!storage_contains(&fail_priv_hex));

    network.set_mode(PeerMode::Normal);
    let pair_cred = test_credential(server_priv);
    let pair_priv_hex = hex::encode(pair_cred.private_key());
    set_input(
        &m.root,
        "input[name=\"server_key\"]",
        &pair_cred.server_key_hex(),
    );
    set_input(&m.root, "input[name=\"secret\"]", &pair_priv_hex);
    submit_form(&m.root, "form[data-action=\"login-submit\"]");
    assert!(m.app.is_authenticated());
    assert!(!storage_contains(&pair_priv_hex));
    assert!(!storage_contains(&pair_cred.server_key_hex()));

    click(&m.root, "[data-action=\"disconnect\"]");
    assert!(!m.app.is_authenticated());

    let json_priv_hex = sign_in_with_json(&m.root, server_priv);
    assert!(m.app.is_authenticated());
    assert!(!storage_contains(&json_priv_hex));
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
                        reference: Printed("zzzzzzzz".to_owned()),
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
            if args.entry == "zzzzzzzz" && args.before > 0 && args.after == 0 {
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
                            reference: Printed("zzzzzzzz".to_owned()),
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

    click(&m.root, "[data-action=\"toggle-timezone\"]");
    assert_eq!(
        winter_el.text_content().as_deref(),
        Some("2026-01-15 20:00:00Z")
    );
    assert_eq!(
        summer_el.text_content().as_deref(),
        Some("2026-07-15 20:00:00Z")
    );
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
    assert!(
        m.root
            .query_selector(".doc-card[data-entry-ref=\"mmmmmmmm\"][data-doc-index=\"1\"]")
            .unwrap()
            .unwrap()
            .is_same_node(Some(&named_card_1))
    );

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
    assert_eq!(refs, vec!["yyyyyyyy", "zzzzzzzz", "mmmmmmmm", "kkkkkkkk"]);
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
