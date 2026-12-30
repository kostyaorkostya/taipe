//! URL fragment routing (`#/t/<topic>/...`), percent-encoding, and `g` Jump /
//! Paste CLI target detection.

use std::fmt::{self, Write as _};

use taipe_core::index::{HandlePrefix, Kind, RefPrefix};
use taipe_core::log::TopicId;
use taipe_core::search::Order;
use taipe_query_cli::args::DEFAULT_LIMIT;
use taipe_query_cli::{
    Cursor, HexTopicId, ParseError, Position, QueryCommand, SearchCommand, SessionCommand,
    SessionsCommand, ShowCommand, When,
};

/// Topic segment of a hash route: either the identity's single allowed topic
/// (`default`) or a specific 32-hex topic id.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub enum RouteTopic {
    #[default]
    Default,
    Id(HexTopicId),
}

impl RouteTopic {
    pub fn to_segment(self) -> String {
        match self {
            Self::Default => "default".to_owned(),
            Self::Id(id) => id.to_string(),
        }
    }

    pub fn from_segment(segment: &str) -> Result<Self, RouteError> {
        if segment.eq_ignore_ascii_case("default") {
            return Ok(Self::Default);
        }
        segment
            .parse::<HexTopicId>()
            .map(Self::Id)
            .map_err(|_| RouteError::InvalidTopic(segment.to_owned()))
    }

    pub fn topic_id(self) -> Option<TopicId> {
        match self {
            Self::Default => None,
            Self::Id(id) => Some(id.0),
        }
    }

    pub fn hex_topic_id(self) -> Option<HexTopicId> {
        match self {
            Self::Default => None,
            Self::Id(id) => Some(id),
        }
    }
}

impl fmt::Display for RouteTopic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default => f.write_str("default"),
            Self::Id(id) => id.fmt(f),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum RouteError {
    #[error("invalid percent-encoding in route")]
    InvalidPercentEncoding,
    #[error("invalid topic in route: {0}")]
    InvalidTopic(String),
    #[error("unknown route path: {0}")]
    UnknownPath(String),
    #[error("invalid parameter `{name}`: {detail}")]
    InvalidParam { name: &'static str, detail: String },
    #[error("invalid session handle in route: {0}")]
    InvalidSession(String),
    #[error("invalid entry reference in route: {0}")]
    InvalidEntryRef(String),
}

#[derive(Clone, PartialEq, Debug)]
pub enum Route {
    Search(SearchRoute),
    Sessions(SessionsRoute),
    Session(SessionRoute),
    Show(ShowRoute),
}

impl Default for Route {
    fn default() -> Self {
        Self::Search(SearchRoute::default())
    }
}

#[derive(Clone, PartialEq, Debug)]
pub struct SearchRoute {
    pub topic: RouteTopic,
    pub terms: Vec<String>,
    pub exclude: Vec<String>,
    pub order: Order,
    pub collapse: bool,
    pub sessions: Vec<String>,
    pub exclude_sessions: Vec<String>,
    pub kinds: Vec<Kind>,
    pub tools: Vec<String>,
    pub since: Option<When>,
    pub until: Option<When>,
    pub limit: u16,
    pub cursor: Option<Cursor>,
    /// Optional entry reference open in the split-pane `Show` panel.
    pub selected: Option<String>,
}

impl Default for SearchRoute {
    fn default() -> Self {
        Self {
            topic: RouteTopic::Default,
            terms: Vec::new(),
            exclude: Vec::new(),
            order: Order::Relevance,
            collapse: false,
            sessions: Vec::new(),
            exclude_sessions: Vec::new(),
            kinds: Vec::new(),
            tools: Vec::new(),
            since: None,
            until: None,
            limit: DEFAULT_LIMIT,
            cursor: None,
            selected: None,
        }
    }
}

impl SearchRoute {
    fn to_hash(&self) -> String {
        let mut hash = format!("#/t/{}/search", self.topic.to_segment());
        let mut params = QueryBuilder::default();
        for term in &self.terms {
            params.push("q", term);
        }
        for term in &self.exclude {
            params.push("not", term);
        }
        if self.order != Order::Relevance {
            params.push("order", self.order.name());
        }
        if self.collapse {
            params.push("collapse", "1");
        }
        for session in &self.sessions {
            params.push("session", session);
        }
        for session in &self.exclude_sessions {
            params.push("not_session", session);
        }
        for kind in &self.kinds {
            params.push("kind", kind.name());
        }
        for tool in &self.tools {
            params.push("tool", tool);
        }
        if let Some(since) = &self.since {
            params.push("since", &since.to_string());
        }
        if let Some(until) = &self.until {
            params.push("until", &until.to_string());
        }
        if self.limit != DEFAULT_LIMIT {
            params.push("limit", &self.limit.to_string());
        }
        if let Some(cursor) = &self.cursor {
            params.push("cursor", &cursor.to_string());
        }
        if let Some(selected) = &self.selected {
            params.push("show", selected);
        }
        params.append_to(&mut hash);
        hash
    }

    fn from_query(topic: RouteTopic, pairs: Vec<(String, String)>) -> Result<Self, RouteError> {
        let mut route = Self {
            topic,
            ..Self::default()
        };
        for (key, value) in pairs {
            match key.as_str() {
                "q" => route.terms.push(value),
                "not" => route.exclude.push(value),
                "order" => {
                    route.order = value.parse().map_err(|_| RouteError::InvalidParam {
                        name: "order",
                        detail: value,
                    })?;
                }
                "collapse" => {
                    route.collapse = Self::parse_bool_param("collapse", &value)?;
                }
                "session" => route.sessions.push(value),
                "not_session" => route.exclude_sessions.push(value),
                "kind" => {
                    let kind = value.parse().map_err(|_| RouteError::InvalidParam {
                        name: "kind",
                        detail: value,
                    })?;
                    if !route.kinds.contains(&kind) {
                        route.kinds.push(kind);
                    }
                }
                "tool" => route.tools.push(value),
                "since" => {
                    route.since =
                        Some(value.parse().map_err(|detail| RouteError::InvalidParam {
                            name: "since",
                            detail,
                        })?);
                }
                "until" => {
                    route.until =
                        Some(value.parse().map_err(|detail| RouteError::InvalidParam {
                            name: "until",
                            detail,
                        })?);
                }
                "limit" => {
                    route.limit = value.parse().map_err(|_| RouteError::InvalidParam {
                        name: "limit",
                        detail: value,
                    })?;
                }
                "cursor" => {
                    route.cursor =
                        Some(value.parse().map_err(|detail| RouteError::InvalidParam {
                            name: "cursor",
                            detail,
                        })?);
                }
                "show" => {
                    let parsed = value
                        .parse::<RefPrefix>()
                        .map_err(|_| RouteError::InvalidEntryRef(value))?;
                    route.selected = Some(parsed.to_string());
                }
                _ => {}
            }
        }
        Ok(route)
    }

    fn parse_bool_param(name: &'static str, value: &str) -> Result<bool, RouteError> {
        match value {
            "1" | "true" => Ok(true),
            "0" | "false" => Ok(false),
            _ => Err(RouteError::InvalidParam {
                name,
                detail: value.to_owned(),
            }),
        }
    }
}

#[derive(Clone, PartialEq, Debug)]
pub struct SessionsRoute {
    pub topic: RouteTopic,
    pub since: Option<When>,
    pub until: Option<When>,
    pub limit: u16,
    pub cursor: Option<Cursor>,
}

impl Default for SessionsRoute {
    fn default() -> Self {
        Self {
            topic: RouteTopic::Default,
            since: None,
            until: None,
            limit: DEFAULT_LIMIT,
            cursor: None,
        }
    }
}

impl SessionsRoute {
    fn to_hash(&self) -> String {
        let mut hash = format!("#/t/{}/sessions", self.topic.to_segment());
        let mut params = QueryBuilder::default();
        if let Some(since) = &self.since {
            params.push("since", &since.to_string());
        }
        if let Some(until) = &self.until {
            params.push("until", &until.to_string());
        }
        if self.limit != DEFAULT_LIMIT {
            params.push("limit", &self.limit.to_string());
        }
        if let Some(cursor) = &self.cursor {
            params.push("cursor", &cursor.to_string());
        }
        params.append_to(&mut hash);
        hash
    }

    fn from_query(topic: RouteTopic, pairs: Vec<(String, String)>) -> Result<Self, RouteError> {
        let mut route = Self {
            topic,
            ..Self::default()
        };
        for (key, value) in pairs {
            match key.as_str() {
                "since" => {
                    route.since =
                        Some(value.parse().map_err(|detail| RouteError::InvalidParam {
                            name: "since",
                            detail,
                        })?);
                }
                "until" => {
                    route.until =
                        Some(value.parse().map_err(|detail| RouteError::InvalidParam {
                            name: "until",
                            detail,
                        })?);
                }
                "limit" => {
                    route.limit = value.parse().map_err(|_| RouteError::InvalidParam {
                        name: "limit",
                        detail: value,
                    })?;
                }
                "cursor" => {
                    route.cursor =
                        Some(value.parse().map_err(|detail| RouteError::InvalidParam {
                            name: "cursor",
                            detail,
                        })?);
                }
                _ => {}
            }
        }
        Ok(route)
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SessionRoute {
    pub topic: RouteTopic,
    pub handle: String,
    pub kinds: Vec<Kind>,
    pub limit: u16,
    pub cursor: Option<Cursor>,
}

impl SessionRoute {
    pub fn new(topic: RouteTopic, handle: impl Into<String>) -> Self {
        Self {
            topic,
            handle: handle.into(),
            kinds: Vec::new(),
            limit: DEFAULT_LIMIT,
            cursor: None,
        }
    }

    fn to_hash(&self) -> String {
        let mut hash = format!(
            "#/t/{}/session/{}",
            self.topic.to_segment(),
            percent_encode(&self.handle)
        );
        let mut params = QueryBuilder::default();
        for kind in &self.kinds {
            params.push("kind", kind.name());
        }
        if self.limit != DEFAULT_LIMIT {
            params.push("limit", &self.limit.to_string());
        }
        if let Some(cursor) = &self.cursor {
            params.push("cursor", &cursor.to_string());
        }
        params.append_to(&mut hash);
        hash
    }

    fn from_query(
        topic: RouteTopic,
        handle: String,
        pairs: Vec<(String, String)>,
    ) -> Result<Self, RouteError> {
        let mut route = Self::new(topic, handle);
        for (key, value) in pairs {
            match key.as_str() {
                "kind" => {
                    let kind = value.parse().map_err(|_| RouteError::InvalidParam {
                        name: "kind",
                        detail: value,
                    })?;
                    if !route.kinds.contains(&kind) {
                        route.kinds.push(kind);
                    }
                }
                "limit" => {
                    route.limit = value.parse().map_err(|_| RouteError::InvalidParam {
                        name: "limit",
                        detail: value,
                    })?;
                }
                "cursor" => {
                    route.cursor =
                        Some(value.parse().map_err(|detail| RouteError::InvalidParam {
                            name: "cursor",
                            detail,
                        })?);
                }
                _ => {}
            }
        }
        Ok(route)
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ShowRoute {
    pub topic: RouteTopic,
    pub entry: String,
    pub before: Option<u32>,
    pub after: Option<u32>,
    pub from: Option<Position>,
}

impl ShowRoute {
    pub fn new(topic: RouteTopic, entry: impl Into<String>) -> Self {
        Self {
            topic,
            entry: entry.into(),
            before: None,
            after: None,
            from: None,
        }
    }

    fn to_hash(&self) -> String {
        let mut hash = format!(
            "#/t/{}/show/{}",
            self.topic.to_segment(),
            percent_encode(&self.entry)
        );
        let mut params = QueryBuilder::default();
        if let Some(before) = self.before {
            params.push("before", &before.to_string());
        }
        if let Some(after) = self.after {
            params.push("after", &after.to_string());
        }
        if let Some(from) = self.from {
            params.push("from", &from.to_string());
        }
        params.append_to(&mut hash);
        hash
    }

    fn from_query(
        topic: RouteTopic,
        entry: String,
        pairs: Vec<(String, String)>,
    ) -> Result<Self, RouteError> {
        let mut route = Self::new(topic, entry);
        for (key, value) in pairs {
            match key.as_str() {
                "before" => {
                    route.before = Some(value.parse().map_err(|_| RouteError::InvalidParam {
                        name: "before",
                        detail: value,
                    })?);
                }
                "after" => {
                    route.after = Some(value.parse().map_err(|_| RouteError::InvalidParam {
                        name: "after",
                        detail: value,
                    })?);
                }
                "from" => {
                    route.from =
                        Some(value.parse().map_err(|detail| RouteError::InvalidParam {
                            name: "from",
                            detail,
                        })?);
                }
                _ => {}
            }
        }
        Ok(route)
    }
}

#[derive(Clone, PartialEq, Debug)]
pub enum CommandRoute {
    Route(Box<Route>),
    ListTopics { after: Option<HexTopicId> },
}

impl Route {
    pub fn topic(&self) -> RouteTopic {
        match self {
            Self::Search(route) => route.topic,
            Self::Sessions(route) => route.topic,
            Self::Session(route) => route.topic,
            Self::Show(route) => route.topic,
        }
    }

    #[must_use]
    pub fn with_topic(mut self, topic: RouteTopic) -> Self {
        match &mut self {
            Self::Search(route) => route.topic = topic,
            Self::Sessions(route) => route.topic = topic,
            Self::Session(route) => route.topic = topic,
            Self::Show(route) => route.topic = topic,
        }
        self
    }

    /// Encodes the route as a `#/...` URL fragment with RFC 3986 percent-encoding.
    pub fn to_hash(&self) -> String {
        match self {
            Self::Search(route) => route.to_hash(),
            Self::Sessions(route) => route.to_hash(),
            Self::Session(route) => route.to_hash(),
            Self::Show(route) => route.to_hash(),
        }
    }

    /// Decodes a URL fragment (`""`, `"#"`, `"#/"`, or `"#/t/<topic>/..."`).
    pub fn from_hash(hash: &str) -> Result<Self, RouteError> {
        let stripped = hash.strip_prefix('#').unwrap_or(hash);
        if stripped.is_empty() || stripped == "/" {
            return Ok(Self::default());
        }
        let (path, query) = match stripped.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (stripped, None),
        };
        let segments: Vec<&str> = path.strip_prefix('/').unwrap_or(path).split('/').collect();

        match segments.as_slice() {
            ["t", topic_seg, "search"] => {
                let topic = RouteTopic::from_segment(&percent_decode(topic_seg)?)?;
                SearchRoute::from_query(topic, Self::parse_query(query)?).map(Self::Search)
            }
            ["t", topic_seg, "sessions"] => {
                let topic = RouteTopic::from_segment(&percent_decode(topic_seg)?)?;
                SessionsRoute::from_query(topic, Self::parse_query(query)?).map(Self::Sessions)
            }
            ["t", topic_seg, "session", handle_seg] => {
                let topic = RouteTopic::from_segment(&percent_decode(topic_seg)?)?;
                let raw_handle = percent_decode(handle_seg)?;
                let handle = raw_handle
                    .parse::<HandlePrefix>()
                    .map_err(|_| RouteError::InvalidSession(raw_handle))?
                    .to_string();
                SessionRoute::from_query(topic, handle, Self::parse_query(query)?)
                    .map(Self::Session)
            }
            ["t", topic_seg, "show", entry_seg] => {
                let topic = RouteTopic::from_segment(&percent_decode(topic_seg)?)?;
                let raw_entry = percent_decode(entry_seg)?;
                let entry = raw_entry
                    .parse::<RefPrefix>()
                    .map_err(|_| RouteError::InvalidEntryRef(raw_entry))?
                    .to_string();
                ShowRoute::from_query(topic, entry, Self::parse_query(query)?).map(Self::Show)
            }
            _ => Err(RouteError::UnknownPath(path.to_owned())),
        }
    }

    fn parse_query(query: Option<&str>) -> Result<Vec<(String, String)>, RouteError> {
        let Some(query) = query else {
            return Ok(Vec::new());
        };
        if query.is_empty() {
            return Ok(Vec::new());
        }
        let mut pairs = Vec::new();
        for part in query.split('&') {
            if part.is_empty() {
                continue;
            }
            let (k, v) = part.split_once('=').unwrap_or((part, ""));
            pairs.push((percent_decode(k)?, percent_decode(v)?));
        }
        Ok(pairs)
    }

    pub fn to_query_command(&self) -> QueryCommand {
        match self {
            Self::Search(route) => {
                let (since, until) = if route.cursor.is_some() {
                    (None, None)
                } else {
                    (route.since.clone(), route.until.clone())
                };
                QueryCommand::Search(SearchCommand {
                    topic: route.topic.hex_topic_id(),
                    terms: route.terms.clone(),
                    not: route.exclude.clone(),
                    order: route.order,
                    collapse: route.collapse,
                    session: route.sessions.clone(),
                    not_session: route.exclude_sessions.clone(),
                    tool: route.tools.clone(),
                    kind: route.kinds.clone(),
                    since,
                    until,
                    limit: route.limit,
                    cursor: route.cursor.clone(),
                })
            }
            Self::Sessions(route) => {
                let (since, until) = if route.cursor.is_some() {
                    (None, None)
                } else {
                    (route.since.clone(), route.until.clone())
                };
                QueryCommand::Sessions(SessionsCommand {
                    topic: route.topic.hex_topic_id(),
                    since,
                    until,
                    limit: route.limit,
                    cursor: route.cursor.clone(),
                })
            }
            Self::Session(route) => QueryCommand::Session(SessionCommand {
                topic: route.topic.hex_topic_id(),
                handle: route.handle.clone(),
                kind: route.kinds.clone(),
                limit: route.limit,
                cursor: route.cursor.clone(),
            }),
            Self::Show(route) => QueryCommand::Show(ShowCommand {
                topic: route.topic.hex_topic_id(),
                entry: route.entry.clone(),
                before: route.before,
                after: route.after,
                context: None,
                from: route.from,
            }),
        }
    }

    /// Maps a [`QueryCommand`] into a [`CommandRoute`], preserving
    /// `current_topic` when the command omits `--topic`.
    pub fn from_query_command(
        command: QueryCommand,
        current_topic: RouteTopic,
    ) -> Result<CommandRoute, RouteError> {
        let resolve_topic = |topic: Option<HexTopicId>| topic.map_or(current_topic, RouteTopic::Id);
        match command {
            QueryCommand::Topics(topics) => Ok(CommandRoute::ListTopics {
                after: topics.after,
            }),
            QueryCommand::Search(search) => {
                Ok(CommandRoute::Route(Box::new(Self::Search(SearchRoute {
                    topic: resolve_topic(search.topic),
                    terms: search.terms,
                    exclude: search.not,
                    order: search.order,
                    collapse: search.collapse,
                    sessions: search.session,
                    exclude_sessions: search.not_session,
                    kinds: search.kind,
                    tools: search.tool,
                    since: search.since,
                    until: search.until,
                    limit: search.limit,
                    cursor: search.cursor,
                    selected: None,
                }))))
            }
            QueryCommand::Sessions(sessions) => Ok(CommandRoute::Route(Box::new(Self::Sessions(
                SessionsRoute {
                    topic: resolve_topic(sessions.topic),
                    since: sessions.since,
                    until: sessions.until,
                    limit: sessions.limit,
                    cursor: sessions.cursor,
                },
            )))),
            QueryCommand::Session(session) => {
                let handle = session
                    .handle
                    .parse::<HandlePrefix>()
                    .map_err(|_| RouteError::InvalidSession(session.handle))?
                    .to_string();
                Ok(CommandRoute::Route(Box::new(Self::Session(SessionRoute {
                    topic: resolve_topic(session.topic),
                    handle,
                    kinds: session.kind,
                    limit: session.limit,
                    cursor: session.cursor,
                }))))
            }
            QueryCommand::Show(show) => {
                let entry = show
                    .entry
                    .parse::<RefPrefix>()
                    .map_err(|_| RouteError::InvalidEntryRef(show.entry))?
                    .to_string();
                let before = show.before.or(show.context);
                let after = show.after.or(show.context);
                Ok(CommandRoute::Route(Box::new(Self::Show(ShowRoute {
                    topic: resolve_topic(show.topic),
                    entry,
                    before,
                    after,
                    from: show.from,
                }))))
            }
        }
    }
}

/// Auto-detected destination parsed from the `g` Jump / Paste CLI input.
#[derive(Clone, PartialEq, Debug)]
pub enum JumpTarget {
    Command(QueryCommand),
    EntryRef(RefPrefix),
    SessionHandle(HandlePrefix),
    Route(Route),
}

#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum JumpError {
    #[error("enter a taipe command, entry reference, session handle, or route")]
    Empty,
    #[error(transparent)]
    Command(#[from] ParseError),
    #[error(transparent)]
    Route(#[from] RouteError),
}

impl JumpTarget {
    /// Classifies `input` as a `#/...` route, a bare entry reference (`k..=z`),
    /// a bare session handle prefix (`0..=9a..=f`), or a `taipe` query command.
    pub fn parse(input: &str) -> Result<Self, JumpError> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Err(JumpError::Empty);
        }
        if trimmed.starts_with("#/") {
            return Route::from_hash(trimmed)
                .map(Self::Route)
                .map_err(JumpError::Route);
        }
        if !trimmed.contains(char::is_whitespace) {
            // Entry reference (`k..=z`) and session handle (`0..=9a..=f`)
            // alphabets are disjoint from each other and from all query
            // subcommand names (`search`, `show`, `session`, `sessions`,
            // `topics`, `taipe`).
            if let Ok(entry_ref) = trimmed.parse::<RefPrefix>() {
                return Ok(Self::EntryRef(entry_ref));
            }
            if let Ok(handle) = trimmed.parse::<HandlePrefix>() {
                return Ok(Self::SessionHandle(handle));
            }
        }
        QueryCommand::parse_shell_line(trimmed)
            .map(Self::Command)
            .map_err(JumpError::Command)
    }
}

#[derive(Default)]
struct QueryBuilder(String);

impl QueryBuilder {
    fn push(&mut self, key: &str, value: &str) {
        self.0.push(if self.0.is_empty() { '?' } else { '&' });
        self.0.push_str(&percent_encode(key));
        self.0.push('=');
        self.0.push_str(&percent_encode(value));
    }

    fn append_to(self, target: &mut String) {
        target.push_str(&self.0);
    }
}

/// Percent-encodes `input` per RFC 3986, leaving unreserved bytes unencoded.
pub fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// Decodes RFC 3986 percent-encoding without treating `+` as space.
pub fn percent_decode(input: &str) -> Result<String, RouteError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'%' {
            if idx + 2 >= bytes.len() {
                return Err(RouteError::InvalidPercentEncoding);
            }
            let hi = hex_nibble(bytes[idx + 1]).ok_or(RouteError::InvalidPercentEncoding)?;
            let lo = hex_nibble(bytes[idx + 2]).ok_or(RouteError::InvalidPercentEncoding)?;
            out.push((hi << 4) | lo);
            idx += 3;
        } else {
            out.push(bytes[idx]);
            idx += 1;
        }
    }
    String::from_utf8(out).map_err(|_| RouteError::InvalidPercentEncoding)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use taipe_core::search::{SealedCursor, TextPosition};

    use super::*;

    const TOPIC: &str = "00112233445566778899aabbccddeeff";

    fn topic_id() -> RouteTopic {
        RouteTopic::Id(TOPIC.parse().unwrap())
    }

    fn cursor(bytes: &[u8]) -> Cursor {
        Cursor(SealedCursor::new(bytes.to_vec().into()).unwrap())
    }

    #[test]
    fn round_trips_all_route_variants_through_hash() {
        let routes = [
            Route::Search(SearchRoute::default()),
            Route::Search(SearchRoute {
                topic: topic_id(),
                terms: vec![
                    "connection refused".to_owned(),
                    "c++ & 100% #1".to_owned(),
                    "🦀".to_owned(),
                ],
                exclude: vec!["panic".to_owned()],
                order: Order::Newest,
                collapse: true,
                sessions: vec!["0d54".to_owned()],
                exclude_sessions: vec!["ff00".to_owned()],
                kinds: vec![Kind::ToolCall, Kind::Prompt],
                tools: vec!["Bash".to_owned()],
                since: Some("7d".parse().unwrap()),
                until: Some("2026-11-09T14:30:00Z".parse().unwrap()),
                limit: 10,
                cursor: Some(cursor(b"opaque-cursor")),
                selected: Some("zyxwvuts".to_owned()),
            }),
            Route::Sessions(SessionsRoute {
                topic: topic_id(),
                since: Some("24h".parse().unwrap()),
                until: None,
                limit: 30,
                cursor: Some(cursor(b"sess-cursor")),
            }),
            Route::Session(SessionRoute {
                topic: topic_id(),
                handle: "0d54d8fc".to_owned(),
                kinds: vec![Kind::Prompt, Kind::Response],
                limit: 40,
                cursor: Some(cursor(b"session-page")),
            }),
            Route::Show(ShowRoute {
                topic: RouteTopic::Default,
                entry: "zyxwvuts".to_owned(),
                before: Some(0),
                after: Some(10),
                from: Some(Position(TextPosition {
                    doc: 1,
                    offset: 4096,
                })),
            }),
        ];

        for route in routes {
            let hash = route.to_hash();
            assert!(hash.starts_with("#/t/"), "{hash}");
            let parsed = Route::from_hash(&hash).unwrap();
            assert_eq!(parsed, route, "hash: {hash}");
        }

        assert_eq!(
            Route::Search(SearchRoute::default()).to_hash(),
            "#/t/default/search"
        );
        assert_eq!(
            Route::Sessions(SessionsRoute::default()).to_hash(),
            "#/t/default/sessions"
        );
        assert_eq!(
            Route::Session(SessionRoute::new(RouteTopic::Default, "0d54")).to_hash(),
            "#/t/default/session/0d54"
        );
        assert_eq!(
            Route::Show(ShowRoute::new(RouteTopic::Default, "zyxwvuts")).to_hash(),
            "#/t/default/show/zyxwvuts"
        );
        assert_eq!(percent_decode("c++"), Ok("c++".to_owned()));
        assert_eq!(percent_decode("a+b"), Ok("a+b".to_owned()));
        assert_eq!(
            Route::from_hash("#/t/default/search?q=c++"),
            Ok(Route::Search(SearchRoute {
                terms: vec!["c++".to_owned()],
                ..SearchRoute::default()
            }))
        );
        assert_eq!(
            Route::from_hash("#/t/default/search?q=%"),
            Err(RouteError::InvalidPercentEncoding)
        );
        assert_eq!(
            Route::from_hash("#/t/default/search?q=%2"),
            Err(RouteError::InvalidPercentEncoding)
        );
    }

    #[test]
    fn empty_hash_decodes_to_default_search_and_malformed_hashes_fail() {
        for empty in ["", "#", "#/"] {
            assert_eq!(Route::from_hash(empty), Ok(Route::default()));
        }
        assert!(matches!(
            Route::from_hash("#/t/not-a-topic/search"),
            Err(RouteError::InvalidTopic(_))
        ));
        assert!(matches!(
            Route::from_hash("#/t/default/unknown"),
            Err(RouteError::UnknownPath(_))
        ));
        assert!(matches!(
            Route::from_hash("#/t/default/session/nothex!"),
            Err(RouteError::InvalidSession(_))
        ));
        assert!(matches!(
            Route::from_hash("#/t/default/show/0d54"),
            Err(RouteError::InvalidEntryRef(_))
        ));
        assert!(matches!(
            Route::from_hash("#/t/default/search?q=%ZZ"),
            Err(RouteError::InvalidPercentEncoding)
        ));
        assert!(matches!(
            Route::from_hash("#/t/default/search?q=%C0%AF"),
            Err(RouteError::InvalidPercentEncoding)
        ));
        assert!(matches!(
            Route::from_hash("#/t/default/search?order=bogus"),
            Err(RouteError::InvalidParam { name: "order", .. })
        ));
        assert!(matches!(
            Route::from_hash("#/t/default/search?collapse=maybe"),
            Err(RouteError::InvalidParam {
                name: "collapse",
                ..
            })
        ));
        assert!(matches!(
            Route::from_hash("#/t/default/show/zyxwvuts?from=bad"),
            Err(RouteError::InvalidParam { name: "from", .. })
        ));
    }

    #[test]
    fn jump_target_auto_detects_commands_refs_handles_and_routes() {
        assert_eq!(
            JumpTarget::parse("zyxwvuts"),
            Ok(JumpTarget::EntryRef("zyxwvuts".parse().unwrap()))
        );
        assert_eq!(
            JumpTarget::parse("ZYXW"),
            Ok(JumpTarget::EntryRef("zyxw".parse().unwrap()))
        );
        assert_eq!(
            JumpTarget::parse("0d54d8fc"),
            Ok(JumpTarget::SessionHandle("0d54d8fc".parse().unwrap()))
        );
        assert_eq!(
            JumpTarget::parse("ABCDEF01"),
            Ok(JumpTarget::SessionHandle("abcdef01".parse().unwrap()))
        );
        assert!(matches!(
            JumpTarget::parse("taipe search 'connection refused'"),
            Ok(JumpTarget::Command(QueryCommand::Search(_)))
        ));
        assert!(matches!(
            JumpTarget::parse("search error --since 7d"),
            Ok(JumpTarget::Command(QueryCommand::Search(_)))
        ));
        assert!(matches!(
            JumpTarget::parse("sessions"),
            Ok(JumpTarget::Command(QueryCommand::Sessions(_)))
        ));
        assert!(matches!(
            JumpTarget::parse("topics"),
            Ok(JumpTarget::Command(QueryCommand::Topics(_)))
        ));
        assert!(matches!(
            JumpTarget::parse("show zyxwvuts -B 0"),
            Ok(JumpTarget::Command(QueryCommand::Show(_)))
        ));
        assert!(matches!(
            JumpTarget::parse("#/t/default/sessions"),
            Ok(JumpTarget::Route(Route::Sessions(_)))
        ));
        assert_eq!(JumpTarget::parse("   "), Err(JumpError::Empty));
        assert!(matches!(
            JumpTarget::parse("not-a-command"),
            Err(JumpError::Command(_))
        ));
    }

    #[test]
    fn route_round_trips_with_query_command() {
        let route = Route::Search(SearchRoute {
            topic: topic_id(),
            terms: vec!["connection refused".to_owned(), "-rf".to_owned()],
            exclude: vec!["panic".to_owned()],
            order: Order::Oldest,
            collapse: true,
            sessions: vec!["0d54".to_owned()],
            exclude_sessions: vec!["ff".to_owned()],
            kinds: vec![Kind::ToolOutput],
            tools: vec!["Bash".to_owned()],
            since: Some("7d".parse().unwrap()),
            until: Some("1h".parse().unwrap()),
            limit: 15,
            cursor: None,
            selected: None,
        });
        let cli = route.to_query_command().format_cli();
        let reparsed = QueryCommand::parse_shell_line(&cli).unwrap();
        assert_eq!(
            Route::from_query_command(reparsed, RouteTopic::Default),
            Ok(CommandRoute::Route(Box::new(route)))
        );

        let show_cmd = QueryCommand::parse_shell_line("taipe show zyxwvuts -C 5 -B 1").unwrap();
        assert_eq!(
            Route::from_query_command(show_cmd, topic_id()),
            Ok(CommandRoute::Route(Box::new(Route::Show(ShowRoute {
                topic: topic_id(),
                entry: "zyxwvuts".to_owned(),
                before: Some(1),
                after: Some(5),
                from: None,
            }))))
        );

        let list_route = Route::Sessions(SessionsRoute {
            topic: topic_id(),
            since: Some("24h".parse().unwrap()),
            until: Some("1h".parse().unwrap()),
            limit: 12,
            cursor: None,
        });
        let list_cli = list_route.to_query_command().format_cli();
        assert_eq!(
            Route::from_query_command(
                QueryCommand::parse_shell_line(&list_cli).unwrap(),
                RouteTopic::Default,
            ),
            Ok(CommandRoute::Route(Box::new(list_route)))
        );

        let reader_route = Route::Session(SessionRoute {
            topic: topic_id(),
            handle: "0d54d8fc".to_owned(),
            kinds: vec![Kind::Prompt, Kind::Response],
            limit: 30,
            cursor: Some(cursor(b"sess-c")),
        });
        let reader_cli = reader_route.to_query_command().format_cli();
        assert_eq!(
            Route::from_query_command(
                QueryCommand::parse_shell_line(&reader_cli).unwrap(),
                RouteTopic::Default,
            ),
            Ok(CommandRoute::Route(Box::new(reader_route)))
        );

        let show_route = Route::Show(ShowRoute {
            topic: topic_id(),
            entry: "zyxwvuts".to_owned(),
            before: Some(2),
            after: Some(4),
            from: Some(Position(TextPosition { doc: 1, offset: 8 })),
        });
        let show_cli = show_route.to_query_command().format_cli();
        assert_eq!(
            Route::from_query_command(
                QueryCommand::parse_shell_line(&show_cli).unwrap(),
                RouteTopic::Default,
            ),
            Ok(CommandRoute::Route(Box::new(show_route)))
        );

        assert_eq!(
            Route::from_query_command(
                QueryCommand::parse_shell_line("taipe session not-hex").unwrap(),
                RouteTopic::Default,
            ),
            Err(RouteError::InvalidSession("not-hex".to_owned()))
        );
        assert_eq!(
            Route::from_query_command(
                QueryCommand::parse_shell_line("taipe show 0d54").unwrap(),
                RouteTopic::Default,
            ),
            Err(RouteError::InvalidEntryRef("0d54".to_owned()))
        );
    }

    proptest! {
        #[test]
        fn percent_encoding_round_trips_arbitrary_utf8(input in any::<String>()) {
            let encoded = percent_encode(&input);
            prop_assert!(encoded.is_ascii());
            prop_assert_eq!(percent_decode(&encoded), Ok(input));
        }
    }
}
