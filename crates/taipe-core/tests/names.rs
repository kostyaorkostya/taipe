use taipe_core::index::{Kind, UnknownName, VariantArray};
use taipe_core::search::Order;

#[test]
fn kinds_are_named_as_the_cli_writes_them() {
    let names: Vec<&str> = Kind::VARIANTS.iter().map(|kind| kind.name()).collect();
    assert_eq!(
        names,
        [
            "prompt",
            "response",
            "tool_call",
            "tool_output",
            "thinking",
            "other"
        ]
    );
    for &kind in Kind::VARIANTS {
        assert_eq!(kind.name().parse(), Ok(kind));
    }
}

#[test]
fn orders_are_named_as_the_cli_writes_them() {
    for (name, order) in [
        ("relevance", Order::Relevance),
        ("newest", Order::Newest),
        ("oldest", Order::Oldest),
    ] {
        assert_eq!(order.name(), name);
        assert_eq!(name.parse(), Ok(order));
    }
}

#[test]
fn an_unknown_name_lists_the_known_ones() {
    let error = "tool".parse::<Kind>().unwrap_err();
    assert_eq!(
        error,
        UnknownName {
            name: "tool".to_owned(),
            known: Kind::VARIANTS.iter().map(|kind| kind.name()).collect(),
        }
    );
    assert_eq!(
        error.to_string(),
        "\"tool\" is not one of prompt, response, tool_call, tool_output, thinking, other"
    );
}
