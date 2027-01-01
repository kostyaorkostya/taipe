use std::cell::Cell;
use std::rc::Rc;

use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use web_sys::{
    AddEventListenerOptions, Clipboard, Document, Element, Event, EventTarget, HtmlButtonElement,
    HtmlElement, HtmlInputElement, MediaQueryList, MediaQueryListEvent, Node,
    ScrollIntoViewOptions, ScrollLogicalPosition, Window,
};

use crate::state::UiPrefs;

pub struct ListenerGuard {
    target: EventTarget,
    event_type: &'static str,
    capture: bool,
    closure: Option<Closure<dyn FnMut(Event)>>,
}

impl ListenerGuard {
    pub fn attach<F>(
        target: &EventTarget,
        event_type: &'static str,
        mut handler: F,
    ) -> Result<Self, JsValue>
    where
        F: FnMut(Event) + 'static,
    {
        let closure = Closure::<dyn FnMut(Event)>::new(move |ev: Event| handler(ev));
        target.add_event_listener_with_callback(event_type, closure.as_ref().unchecked_ref())?;
        Ok(Self {
            target: target.clone(),
            event_type,
            capture: false,
            closure: Some(closure),
        })
    }

    pub fn attach_passive<F>(
        target: &EventTarget,
        event_type: &'static str,
        capture: bool,
        mut handler: F,
    ) -> Result<Self, JsValue>
    where
        F: FnMut(Event) + 'static,
    {
        let closure = Closure::<dyn FnMut(Event)>::new(move |ev: Event| handler(ev));
        let opts = AddEventListenerOptions::new();
        opts.set_capture(capture);
        opts.set_passive(true);
        target.add_event_listener_with_callback_and_add_event_listener_options(
            event_type,
            closure.as_ref().unchecked_ref(),
            &opts,
        )?;
        Ok(Self {
            target: target.clone(),
            event_type,
            capture,
            closure: Some(closure),
        })
    }
}

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        if let Some(closure) = self.closure.take() {
            if self.capture {
                let _ = self.target.remove_event_listener_with_callback_and_bool(
                    self.event_type,
                    closure.as_ref().unchecked_ref(),
                    true,
                );
            } else {
                let _ = self.target.remove_event_listener_with_callback(
                    self.event_type,
                    closure.as_ref().unchecked_ref(),
                );
            }
        }
    }
}

pub struct MediaQueryGuard {
    query: MediaQueryList,
    closure: Option<Closure<dyn FnMut(MediaQueryListEvent)>>,
}

impl MediaQueryGuard {
    pub fn attach<F>(query: MediaQueryList, mut handler: F) -> Result<Self, JsValue>
    where
        F: FnMut(bool) + 'static,
    {
        let closure =
            Closure::<dyn FnMut(MediaQueryListEvent)>::new(move |ev: MediaQueryListEvent| {
                handler(ev.matches());
            });
        query.add_event_listener_with_callback("change", closure.as_ref().unchecked_ref())?;
        Ok(Self {
            query,
            closure: Some(closure),
        })
    }
}

impl Drop for MediaQueryGuard {
    fn drop(&mut self) {
        if let Some(closure) = self.closure.take() {
            let _ = self
                .query
                .remove_event_listener_with_callback("change", closure.as_ref().unchecked_ref());
        }
    }
}

pub struct CallbackTimerGuard {
    window: Window,
    id: Option<i32>,
    cancelled: Rc<Cell<bool>>,
    closure: Option<Closure<dyn FnMut()>>,
}

impl CallbackTimerGuard {
    pub fn schedule<F>(window: &Window, delay_ms: i32, cb: F) -> Self
    where
        F: FnOnce() + 'static,
    {
        let cancelled = Rc::new(Cell::new(false));
        let closure = {
            let cancelled = Rc::clone(&cancelled);
            Closure::once(move || {
                if !cancelled.get() {
                    cb();
                }
            })
        };
        let id = window
            .set_timeout_with_callback_and_timeout_and_arguments_0(
                closure.as_ref().unchecked_ref(),
                delay_ms,
            )
            .ok();
        Self {
            window: window.clone(),
            id,
            cancelled,
            closure: Some(closure),
        }
    }
}

impl Drop for CallbackTimerGuard {
    fn drop(&mut self) {
        self.cancelled.set(true);
        if let Some(id) = self.id.take() {
            self.window.clear_timeout_with_handle(id);
        }
        self.closure = None;
    }
}

pub struct ToastTimerGuard {
    window: Window,
    id: Option<i32>,
    cancelled: Rc<Cell<bool>>,
    closure: Option<Closure<dyn FnMut()>>,
}

impl ToastTimerGuard {
    pub fn schedule(window: &Window, delay_ms: i32, host: Element) -> Self {
        let cancelled = Rc::new(Cell::new(false));
        let closure = {
            let cancelled = Rc::clone(&cancelled);
            Closure::once(move || {
                if !cancelled.get() {
                    clear_children(&host);
                }
            })
        };
        let id = window
            .set_timeout_with_callback_and_timeout_and_arguments_0(
                closure.as_ref().unchecked_ref(),
                delay_ms,
            )
            .ok();
        Self {
            window: window.clone(),
            id,
            cancelled,
            closure: Some(closure),
        }
    }
}

impl Drop for ToastTimerGuard {
    fn drop(&mut self) {
        self.cancelled.set(true);
        if let Some(id) = self.id.take() {
            self.window.clear_timeout_with_handle(id);
        }
        self.closure = None;
    }
}

pub fn el(doc: &Document, tag: &str) -> Element {
    doc.create_element(tag)
        .expect("standard HTML tag creation succeeds")
}

pub fn el_class(doc: &Document, tag: &str, class: &str) -> Element {
    let node = el(doc, tag);
    node.set_class_name(class);
    node
}

pub fn el_text(doc: &Document, tag: &str, class: &str, text: &str) -> Element {
    let node = el_class(doc, tag, class);
    node.set_text_content(Some(text));
    node
}

pub fn button(doc: &Document, class: &str, label: &str, action: &str) -> HtmlButtonElement {
    let node = el(doc, "button");
    if !class.is_empty() {
        node.set_class_name(class);
    }
    let _ = node.set_attribute("type", "button");
    let _ = node.set_attribute("data-action", action);
    node.set_text_content(Some(label));
    node.unchecked_into()
}

pub fn submit_button(doc: &Document, class: &str, label: &str) -> HtmlButtonElement {
    let node = el(doc, "button");
    if !class.is_empty() {
        node.set_class_name(class);
    }
    let _ = node.set_attribute("type", "submit");
    node.set_text_content(Some(label));
    node.unchecked_into()
}

pub fn input(doc: &Document, kind: &str, class: &str, name: &str) -> HtmlInputElement {
    let node = el(doc, "input");
    if !class.is_empty() {
        node.set_class_name(class);
    }
    let _ = node.set_attribute("type", kind);
    if !name.is_empty() {
        let _ = node.set_attribute("name", name);
    }
    node.unchecked_into()
}

pub fn clear_children(node: &Node) {
    while let Some(child) = node.first_child() {
        let _ = node.remove_child(&child);
    }
}

pub fn append(parent: &Node, child: &Node) {
    let _ = parent.append_child(child);
}

pub fn set_attr(node: &Element, name: &str, value: &str) {
    debug_assert_ne!(
        name.to_ascii_lowercase(),
        "style",
        "inline style attributes violate style-src 'self'"
    );
    let _ = node.set_attribute(name, value);
}

pub fn toggle_class(node: &Element, class: &str, enabled: bool) {
    let list = node.class_list();
    if enabled {
        let _ = list.add_1(class);
    } else {
        let _ = list.remove_1(class);
    }
}

pub fn closest_with_attr(target: Option<EventTarget>, attr: &str) -> Option<Element> {
    let node: Node = target?.dyn_into().ok()?;
    let element: Element = if let Ok(el) = node.clone().dyn_into::<Element>() {
        el
    } else {
        node.parent_element()?
    };
    element.closest(&format!("[{attr}]")).ok().flatten()
}

pub fn is_editable_target(target: Option<EventTarget>, doc: &Document) -> bool {
    let check_el = |el: &Element| -> bool {
        let tag = el.tag_name();
        if tag.eq_ignore_ascii_case("INPUT")
            || tag.eq_ignore_ascii_case("TEXTAREA")
            || tag.eq_ignore_ascii_case("SELECT")
        {
            return true;
        }
        el.dyn_ref::<HtmlElement>()
            .is_some_and(HtmlElement::is_content_editable)
    };
    if let Some(el) = target.and_then(|t| {
        let node: Node = t.dyn_into().ok()?;
        node.clone()
            .dyn_into::<Element>()
            .ok()
            .or_else(|| node.parent_element())
    }) && check_el(&el)
    {
        return true;
    }
    doc.active_element().is_some_and(|active| check_el(&active))
}

pub fn is_interactive_focus_target(target: Option<EventTarget>, doc: &Document) -> bool {
    let check_el = |el: &Element| -> bool {
        let tag = el.tag_name();
        if tag.eq_ignore_ascii_case("BUTTON")
            || tag.eq_ignore_ascii_case("A")
            || tag.eq_ignore_ascii_case("INPUT")
            || tag.eq_ignore_ascii_case("TEXTAREA")
            || tag.eq_ignore_ascii_case("SELECT")
        {
            return true;
        }
        el.get_attribute("data-role").as_deref() == Some("split-divider")
    };
    if let Some(el) = target.and_then(|t| {
        let node: Node = t.dyn_into().ok()?;
        node.clone()
            .dyn_into::<Element>()
            .ok()
            .or_else(|| node.parent_element())
    }) && check_el(&el)
    {
        return true;
    }
    doc.active_element().is_some_and(|active| check_el(&active))
}

pub fn scroll_into_view_nearest(el: &Element) {
    let opts = ScrollIntoViewOptions::new();
    opts.set_block(ScrollLogicalPosition::Nearest);
    el.scroll_into_view_with_scroll_into_view_options(&opts);
}

pub fn has_selection_inside(window: &Window, container: &Element) -> bool {
    let Ok(Some(selection)) = window.get_selection() else {
        return false;
    };
    if selection.is_collapsed() {
        return false;
    }
    selection
        .anchor_node()
        .is_some_and(|node| container.contains(Some(&node)))
}

pub fn load_prefs_from_storage(window: &Window) -> UiPrefs {
    let Ok(Some(storage)) = window.local_storage() else {
        return UiPrefs::default();
    };
    match storage.get_item(UiPrefs::STORAGE_KEY) {
        Ok(Some(raw)) => UiPrefs::from_json(&raw),
        _ => UiPrefs::default(),
    }
}

pub fn save_prefs_to_storage(window: &Window, json: &str) {
    if let Ok(Some(storage)) = window.local_storage() {
        let _ = storage.set_item(UiPrefs::STORAGE_KEY, json);
    }
}

pub fn write_to_clipboard(window: &Window, text: &str) -> Option<js_sys::Promise> {
    let val = js_sys::Reflect::get(&window.navigator(), &JsValue::from_str("clipboard")).ok()?;
    if val.is_undefined() || val.is_null() {
        return None;
    }
    let clipboard = val.dyn_into::<Clipboard>().ok()?;
    Some(clipboard.write_text(text))
}
