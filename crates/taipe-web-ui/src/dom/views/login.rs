use web_sys::{Document, Element};

use crate::dom::el::{append, el_class, el_text, input, set_attr, submit_button};
use crate::state::AuthState;

pub fn render_login(doc: &Document, auth: &AuthState) -> Element {
    let screen = el_class(doc, "main", "login-screen");
    let card = el_class(doc, "section", "login-card");

    append(&card, &el_text(doc, "h1", "login-title", "taipe"));
    append(
        &card,
        &el_text(
            doc,
            "p",
            "login-subtitle",
            "Read-only query Web UI. Credentials stay in browser memory only.",
        ),
    );

    if let AuthState::SignedOut { error: Some(msg) } = auth {
        let err = el_text(doc, "div", "banner banner-danger", msg);
        set_attr(&err, "role", "alert");
        set_attr(&err, "data-login-error", "true");
        append(&card, &err);
    }

    let authenticating = matches!(auth, AuthState::Authenticating);
    let form = el_class(doc, "form", "login-form");
    set_attr(&form, "data-action", "login-submit");
    set_attr(&form, "method", "post");

    let server_field = el_class(doc, "div", "form-field");
    let server_label = el_text(
        doc,
        "label",
        "form-label",
        "Server public key (optional when pasting credential JSON)",
    );
    set_attr(&server_label, "for", "taipe-login-server-key");
    let server_input = input(doc, "text", "", "server_key");
    set_attr(&server_input, "id", "taipe-login-server-key");
    set_attr(&server_input, "autocomplete", "username");
    set_attr(&server_input, "spellcheck", "false");
    set_attr(&server_input, "placeholder", "64-hex server_key (optional)");
    server_input.set_disabled(authenticating);
    append(&server_field, &server_label);
    append(&server_field, &server_input);
    append(&form, &server_field);

    let secret_field = el_class(doc, "div", "form-field");
    let secret_label = el_text(doc, "label", "form-label", "Credential JSON or private key");
    set_attr(&secret_label, "for", "taipe-login-secret");
    let secret_input = input(doc, "password", "", "secret");
    set_attr(&secret_input, "id", "taipe-login-secret");
    set_attr(&secret_input, "autocomplete", "current-password");
    set_attr(&secret_input, "spellcheck", "false");
    set_attr(
        &secret_input,
        "placeholder",
        r#"{"private_key":"...","server_key":"..."} or 64-hex private_key"#,
    );
    secret_input.set_disabled(authenticating);
    append(&secret_field, &secret_label);
    append(&secret_field, &secret_input);
    append(&form, &secret_field);

    let actions = el_class(doc, "div", "login-actions");
    let submit = submit_button(
        doc,
        "btn-primary",
        if authenticating {
            "Connecting..."
        } else {
            "Sign in"
        },
    );
    submit.set_disabled(authenticating);
    append(&actions, &submit);
    append(
        &actions,
        &el_text(
            doc,
            "span",
            "login-hint",
            "Cleared from inputs immediately on submit.",
        ),
    );
    append(&form, &actions);

    append(&card, &form);
    append(&screen, &card);
    screen
}
