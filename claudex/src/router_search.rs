//! Connection-scoped search across genuine Codex and the local facades.
use super::*;
use crate::protocol::{RpcError, RpcResult};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const PARTIAL: &str = "thread/search/partial";
const CURSOR: &str = "claudex-search:";
const MAX_SEARCH_BYTES: usize = 65_536;
// Codex's thread search limit. A source can page past runs of tied timestamps.
const SOURCE_PAGE_SIZE: usize = 100;

pub(super) fn is_merged_cursor(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|cursor| cursor.starts_with(CURSOR))
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(super) enum Mode {
    Regular,
    #[default]
    Streaming,
}

impl Mode {
    fn method(self) -> &'static str {
        match self {
            Self::Regular => "thread/search",
            Self::Streaming => "thread/search/stream",
        }
    }

    fn cancel_method(self) -> &'static str {
        match self {
            Self::Regular => "thread/search/cancel",
            Self::Streaming => "thread/search/stream/cancel",
        }
    }

    pub(super) fn from_cancel(method: &Value) -> Option<Self> {
        [Self::Regular, Self::Streaming]
            .into_iter()
            .find(|mode| method == mode.cancel_method())
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct SearchKey {
    time: i64,
    id: String,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    query: Value,
    #[serde(default)]
    mode: Mode,
    descending: bool,
    inclusive: bool,
    key: SearchKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    checkpoints: BTreeMap<String, String>,
}

struct Match {
    key: SearchKey,
    value: Value,
}

#[derive(Default)]
struct Source {
    identity: String,
    matches: Vec<Match>,
    cursor: Option<String>,
    start_cursor: Option<String>,
    checkpoints: Vec<(i64, String)>,
    done: bool,
    legacy_list: bool,
}

pub(super) struct Search {
    id: Value,
    mode: Mode,
    query: Value,
    // Native children start as ordinary sessions. Their public subagent
    // identity exists only in the router's registry.
    extra_sources: BTreeSet<String>,
    descending: bool,
    field: &'static str,
    limit: usize,
    boundary: Option<Cursor>,
    emitted: HashSet<String>,
    sources: HashMap<Side, Source>,
    cancelled: bool,
}

impl Search {
    fn new(
        id: Value,
        mode: Mode,
        mut params: Value,
        facades: Vec<(Side, String)>,
    ) -> RpcResult<Self> {
        let term = params["searchTerm"]
            .as_str()
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .ok_or_else(|| {
                RpcError::new(-32600, "thread/search requires a non-empty searchTerm")
            })?;
        if mode == Mode::Streaming && term.len() > MAX_SEARCH_BYTES {
            return Err(RpcError::invalid(format!(
                "{} searchTerm exceeds {MAX_SEARCH_BYTES} UTF-8 bytes",
                mode.method()
            )));
        }
        params["searchTerm"] = json!(term);
        let descending = descending(&params);
        let field = sort_field(&params);
        let limit = params["limit"]
            .as_u64()
            .unwrap_or(25)
            .clamp(1, SOURCE_PAGE_SIZE as u64) as usize;
        let query = params
            .as_object_mut()
            .expect("searchTerm was read from an object");
        let cursor = query.remove("cursor").unwrap_or(Value::Null);
        query.remove("sortDirection");
        query.remove("limit");
        let (boundary, raw_codex_cursor) = if cursor.is_null() {
            (None, None)
        } else if facades.is_empty() && !is_merged_cursor(&cursor) {
            let raw = cursor
                .as_str()
                .ok_or_else(|| RpcError::invalid("Invalid search cursor"))?;
            (None, Some(raw.to_owned()))
        } else {
            let decoded: Cursor = cursor
                .as_str()
                .and_then(|cursor| cursor.strip_prefix(CURSOR))
                .and_then(|cursor| URL_SAFE_NO_PAD.decode(cursor).ok())
                .and_then(|bytes| serde_json::from_slice(&bytes).ok())
                .ok_or_else(|| RpcError::invalid("Invalid merged search cursor"))?;
            if decoded.query != params || decoded.descending != descending {
                return Err(RpcError::invalid(
                    "Search cursor belongs to a different query or sort direction",
                ));
            }
            (Some(decoded), None)
        };
        let sources = std::iter::once((Side::Codex, "codex".to_owned()))
            .chain(facades)
            .map(|(side, identity)| {
                let start_cursor = boundary
                    .as_ref()
                    .filter(|cursor| cursor.mode == mode)
                    .and_then(|cursor| {
                        cursor.checkpoints.get(&identity).or_else(|| {
                            if side == Side::Codex {
                                cursor.native.as_ref()
                            } else {
                                None
                            }
                        })
                    })
                    .cloned()
                    .or_else(|| {
                        if side == Side::Codex {
                            raw_codex_cursor.clone()
                        } else {
                            None
                        }
                    });
                let source = Source {
                    identity,
                    cursor: start_cursor.clone(),
                    start_cursor,
                    ..Source::default()
                };
                (side, source)
            })
            .collect();
        Ok(Self {
            id,
            mode,
            query: params,
            extra_sources: BTreeSet::new(),
            descending,
            field,
            limit,
            boundary,
            emitted: HashSet::new(),
            sources,
            cancelled: false,
        })
    }

    fn request(&self, side: Side) -> (&'static str, Value) {
        let source = &self.sources[&side];
        let (method, mut params) = match side {
            Side::Codex => (self.mode.method(), self.query.clone()),
            _ if source.legacy_list => ("thread/list", claude_list_query(&self.query, None)),
            _ => ("thread/search", self.query.clone()),
        };
        if let Some(kinds) = params["sourceKinds"].as_array_mut() {
            kinds.extend(self.extra_sources.iter().map(|kind| json!(kind)));
        }
        params["cursor"] = json!(source.cursor);
        params["sortDirection"] = json!(if self.descending { "desc" } else { "asc" });
        params["limit"] = json!(SOURCE_PAGE_SIZE);
        (method, params)
    }

    fn key(&self, item: &Value) -> Option<SearchKey> {
        let thread = list_thread(item);
        Some(SearchKey {
            time: thread[self.field]
                .as_i64()
                .or_else(|| thread["updatedAt"].as_i64())
                .unwrap_or_default(),
            id: thread["id"].as_str()?.to_owned(),
        })
    }

    fn in_window(&self, key: &SearchKey) -> bool {
        self.boundary.as_ref().is_none_or(|cursor| {
            let order = key.cmp(&cursor.key);
            (cursor.inclusive && order.is_eq())
                || if self.descending {
                    order.is_lt()
                } else {
                    order.is_gt()
                }
        })
    }

    fn sort(descending: bool, matches: &mut [Match]) {
        matches.sort_by(|left, right| {
            if descending {
                right.key.cmp(&left.key)
            } else {
                left.key.cmp(&right.key)
            }
        });
    }

    fn add_page(&mut self, side: Side, items: Vec<Value>, next: Option<&str>, end: Option<i64>) {
        let candidates = items
            .into_iter()
            .filter_map(|value| {
                let key = self.key(&value)?;
                self.in_window(&key).then_some(Match { key, value })
            })
            .collect::<Vec<_>>();
        let source = self.sources.get_mut(&side).unwrap();
        if !source.legacy_list
            && let (Some(time), Some(cursor)) = (end, next)
        {
            source.checkpoints.push((time, cursor.to_owned()));
        }
        source.matches.extend(candidates);
        Self::sort(self.descending, &mut source.matches);
        let mut seen = HashSet::new();
        source
            .matches
            .retain(|entry| seen.insert(entry.key.id.clone()));
        source.matches.truncate(self.limit + 1);
        // Native wire timestamps have second precision. Read through the
        // whole boundary second before taking the top results by timestamp + ID.
        let past_window = source
            .matches
            .get(self.limit)
            .zip(end)
            .is_some_and(|(extra, end)| {
                if self.descending {
                    end < extra.key.time
                } else {
                    end > extra.key.time
                }
            });
        source.done = past_window || next.is_none() || source.cursor.as_deref() == next;
        source.cursor = next.map(str::to_owned);
    }

    fn partial(&mut self, items: &[Value]) -> Option<Value> {
        if self.mode == Mode::Regular || self.cancelled || self.emitted.len() >= self.limit {
            return None;
        }
        let mut data = Vec::new();
        for item in items {
            if let Some(key) = self.key(item)
                && self.in_window(&key)
                && self.emitted.insert(key.id)
            {
                data.push(item.clone());
                if self.emitted.len() >= self.limit {
                    break;
                }
            }
        }
        (!data.is_empty()).then(|| {
            crate::protocol::notification(PARTIAL, json!({"requestId":self.id,"data":data}))
        })
    }

    fn cursor(&self, key: &SearchKey, backwards: bool) -> String {
        // Reuse each source's closest checkpoint strictly before the boundary
        // second. Cursors inside that second can skip tied rows on replay.
        let checkpoints = if backwards {
            BTreeMap::new()
        } else {
            self.sources
                .values()
                .filter_map(|source| {
                    let checkpoint = source
                        .checkpoints
                        .iter()
                        .rev()
                        .find(|(time, _)| {
                            if self.descending {
                                *time > key.time
                            } else {
                                *time < key.time
                            }
                        })
                        .map(|(_, cursor)| cursor)
                        .or(source.start_cursor.as_ref())?;
                    Some((source.identity.clone(), checkpoint.clone()))
                })
                .collect()
        };
        let cursor = Cursor {
            query: self.query.clone(),
            mode: self.mode,
            descending: self.descending != backwards,
            inclusive: backwards,
            key: key.clone(),
            native: None,
            checkpoints,
        };
        format!(
            "{CURSOR}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).unwrap())
        )
    }

    fn complete(mut self, owners: &HashMap<String, Side>) -> Value {
        let mut matches: Vec<_> = self
            .sources
            .iter_mut()
            .flat_map(|(&side, source)| {
                std::mem::take(&mut source.matches)
                    .into_iter()
                    .filter(move |entry| {
                        owners.get(&entry.key.id).is_none_or(|owner| *owner == side)
                    })
            })
            .collect();
        Self::sort(self.descending, &mut matches);
        let mut seen = HashSet::new();
        matches.retain(|entry| seen.insert(entry.key.id.clone()));
        let more = matches.len() > self.limit;
        matches.truncate(self.limit);
        let next = more.then(|| self.cursor(&matches.last().unwrap().key, false));
        let backwards = matches.first().map(|first| self.cursor(&first.key, true));
        let data: Vec<_> = matches.into_iter().map(|entry| entry.value).collect();
        crate::protocol::response(
            self.id,
            json!({"data":data,"nextCursor":next,
            "backwardsCursor":backwards}),
        )
    }
}

impl Router {
    fn search_key(&self, id: &Value, mode: Option<Mode>) -> Option<u64> {
        self.searches.iter().find_map(|(&key, search)| {
            (search.id == *id && mode.is_none_or(|mode| mode == search.mode)).then_some(key)
        })
    }

    pub(super) fn has_search(&self, id: &Value, mode: Mode) -> bool {
        self.search_key(id, Some(mode)).is_some()
    }

    pub(super) fn start_search(&mut self, id: Value, mode: Mode, params: Value) {
        if self.search_key(&id, None).is_some() {
            self.send_client(RpcError::invalid("Duplicate search request ID").response(id));
            return;
        }
        let facades = self
            .available_facades()
            .into_iter()
            .filter_map(|side| {
                let identity = match side {
                    Side::Claude => "claude".to_owned(),
                    Side::Acp(_) => format!("acp:{}", self.acp_backend(side)?.agent.provider_id),
                    Side::Codex => return None,
                };
                Some((side, identity))
            })
            .collect();
        let mut search = match Search::new(id.clone(), mode, params, facades) {
            Ok(search) => search,
            Err(error) => {
                self.send_client(error.response(id));
                return;
            }
        };
        self.sync_shared_agents();
        if let Some(kinds) = search.query["sourceKinds"].as_array()
            && kinds
                .iter()
                .any(|kind| kind == "subAgent" || kind == "subAgentThreadSpawn")
        {
            for agent in self.agents.registry.agents.values() {
                let source = agent.thread["source"].as_str().unwrap_or("appServer");
                if !kinds.iter().any(|kind| kind == source) {
                    search.extra_sources.insert(source.to_owned());
                }
            }
        }
        // A client can reuse its request ID after cancelling an earlier
        // search. In-flight backend replies belong to this operation alone.
        let key = self.next_merge;
        self.next_merge += 1;
        let sides: Vec<_> = search.sources.keys().copied().collect();
        self.searches.insert(key, search);
        for side in sides {
            if self.searches.contains_key(&key) {
                self.search_page(key, side);
            }
        }
    }

    fn search_page(&mut self, key: u64, side: Side) {
        let (method, query) = self.searches[&key].request(side);
        self.internal_request(side, method, query, Continuation::Search(key));
    }

    pub(super) fn cancel_search(&mut self, message: &Value, mode: Mode) {
        let target = &message["params"]["requestId"];
        if !target.is_string() && !target.is_i64() {
            self.send_client(
                RpcError::invalid("Expected a search request ID").response(message["id"].clone()),
            );
            return;
        }
        self.send_client(crate::protocol::response(message["id"].clone(), json!({})));
        if let Some(pos) = self.agents.held_queries.iter().position(|query| {
            query["id"] == *target && query["method"].as_str() == Some(mode.method())
        }) {
            let held = self.agents.held_queries.remove(pos);
            self.send_client(
                RpcError::new(-32600, "thread search cancelled").response(held["id"].clone()),
            );
            return;
        }
        let Some(key) = self.search_key(target, Some(mode)) else {
            return;
        };
        let search = self.searches.get_mut(&key).unwrap();
        if std::mem::replace(&mut search.cancelled, true) {
            return;
        }
        if let Some((id, _)) = self.internal.iter().find(|(_, (side, continuation))| {
            *side == Side::Codex
                && matches!(continuation, Continuation::Search(active) if active == &key)
        }) {
            self.internal_request(
                Side::Codex,
                mode.cancel_method(),
                json!({"requestId":id}),
                Continuation::Ignore,
            );
        } else {
            self.finish_cancelled_search(key);
        }
    }

    fn finish_cancelled_search(&mut self, key: u64) {
        if let Some(search) = self.searches.remove(&key) {
            self.send_client(RpcError::new(-32600, "thread search cancelled").response(search.id));
        }
    }

    fn search_items(&mut self, key: u64, side: Side, data: &Value) -> Vec<Value> {
        self.sync_shared_agents();
        let Some(search) = self.searches.get(&key).filter(|search| !search.cancelled) else {
            return Vec::new();
        };
        let include_delegated = search.query["sourceKinds"]
            .as_array()
            .filter(|kinds| !kinds.is_empty())
            .map_or_else(
                || {
                    search.query["parentThreadId"].is_string()
                        || search.query["ancestorThreadId"].is_string()
                },
                |kinds| {
                    kinds
                        .iter()
                        .any(|kind| kind == "subAgent" || kind == "subAgentThreadSpawn")
                },
            );
        let originators = search.query["originators"]
            .as_array()
            .filter(|list| !list.is_empty());
        data.as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| {
                let thread = list_thread(item);
                let id = thread["id"].as_str()?;
                // A native prewarm can retain a stale copy after being adopted.
                if side == Side::Codex && self.threads.get(id).is_some_and(|owner| *owner != side) {
                    return None;
                }
                if self.agents.shared.is_rejected_agent_thread(id) {
                    return None;
                }
                let delegated = self
                    .agents
                    .registry
                    .agents
                    .get(id)
                    .is_some_and(|agent| !agent.is_external());
                if delegated && !include_delegated {
                    return None;
                }
                if !delegated
                    && thread["source"]
                        .as_str()
                        .is_some_and(|source| search.extra_sources.contains(source))
                {
                    return None;
                }
                if side != Side::Codex {
                    if originators.is_some_and(|list| !list.contains(&thread["originator"])) {
                        return None;
                    }
                    self.threads.insert(id.to_owned(), side);
                } else {
                    self.threads.entry(id.to_owned()).or_insert(side);
                }
                let mut row = if item["thread"].is_object() {
                    item.clone()
                } else {
                    let snippet = thread["name"]
                        .as_str()
                        .unwrap_or_else(|| thread["preview"].as_str().unwrap_or(""));
                    json!({"thread":thread,"snippet":snippet})
                };
                self.agents.registry.decorate(&mut row["thread"]);
                Some(row)
            })
            .collect()
    }

    pub(super) fn search_notification(&mut self, side: Side, message: &Value) -> bool {
        if side != Side::Codex || message["method"] != PARTIAL {
            return false;
        }
        let Some(id) = message["params"]["requestId"].as_str() else {
            return false;
        };
        let Some((Side::Codex, Continuation::Search(key))) = self.internal.get(id) else {
            // Suppress a private partial that races the corresponding final response.
            return id.starts_with(INTERNAL_ID);
        };
        let key = *key;
        if !self
            .searches
            .get(&key)
            .is_some_and(|search| search.mode == Mode::Streaming)
        {
            return true;
        }
        let items = self.search_items(key, side, &message["params"]["data"]);
        self.emit_search_partial(key, &items);
        true
    }

    fn emit_search_partial(&mut self, key: u64, items: &[Value]) {
        if self.initialize_params.as_ref().is_some_and(|params| {
            params["capabilities"]["optOutNotificationMethods"]
                .as_array()
                .is_some_and(|methods| methods.iter().any(|method| method == PARTIAL))
        }) {
            return;
        }
        if let Some(reply) = self
            .searches
            .get_mut(&key)
            .and_then(|search| search.partial(items))
        {
            self.send_client(reply);
        }
    }

    pub(super) fn search_response(&mut self, key: u64, side: Side, result: Result<Value, Value>) {
        let Some(search) = self.searches.get(&key) else {
            return;
        };
        if search.cancelled {
            if side == Side::Codex {
                self.finish_cancelled_search(key);
            }
            return;
        }
        match result {
            Ok(page) => {
                let end = page["data"]
                    .as_array()
                    .and_then(|rows| rows.last())
                    .and_then(|item| search.key(item))
                    .map(|key| key.time);
                let items = self.search_items(key, side, &page["data"]);
                self.emit_search_partial(key, &items);
                self.searches.get_mut(&key).unwrap().add_page(
                    side,
                    items,
                    page["nextCursor"].as_str(),
                    end,
                );
            }
            Err(error) if side == Side::Codex => {
                let search = self.searches.remove(&key).unwrap();
                self.send_client(json!({"id":search.id,"error":error}));
                return;
            }
            Err(error) => {
                let source = self
                    .searches
                    .get_mut(&key)
                    .unwrap()
                    .sources
                    .get_mut(&side)
                    .unwrap();
                let fallback_to_list = error["code"] == -32601 && !source.legacy_list;
                // A facade anchor can disappear between client pages. The
                // merged boundary still excludes results already delivered.
                let stale_checkpoint = error["code"] == -32602
                    && source.start_cursor.is_some()
                    && source.cursor == source.start_cursor;
                if fallback_to_list || stale_checkpoint {
                    source.legacy_list |= fallback_to_list;
                    source.cursor = None;
                    source.start_cursor = None;
                    source.checkpoints.clear();
                } else {
                    note!("{} search failed: {error}", side.name());
                    source.done = true;
                }
            }
        }
        let search = &self.searches[&key];
        if !search.sources[&side].done {
            self.search_page(key, side);
        } else if search.sources.values().all(|source| source.done) {
            let search = self.searches.remove(&key).unwrap();
            let reply = search.complete(&self.threads);
            self.send_client(reply);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facades() -> Vec<(Side, String)> {
        vec![
            (Side::Claude, "claude".to_owned()),
            (Side::Acp(0), "acp:fake".to_owned()),
        ]
    }

    #[test]
    fn completed_page_reuses_source_checkpoints_before_the_boundary_second() {
        let query = json!({"searchTerm":"needle","limit":1});
        let search = Search::new(json!(1), Mode::Regular, query.clone(), facades()).unwrap();
        let cursor = search.cursor(
            &SearchKey {
                time: 110,
                id: "previous".to_owned(),
            },
            false,
        );
        let mut params = query.clone();
        params["cursor"] = json!(cursor);
        let mut search = Search::new(json!(2), Mode::Regular, params, facades()).unwrap();
        let sources = [
            (Side::Codex, "codex"),
            (Side::Claude, "claude"),
            (Side::Acp(0), "acp"),
        ];
        for (side, name) in sources {
            let row = |time| json!({"thread":{"id":format!("{name}-{time}"),"createdAt":time}});
            search.add_page(side, vec![row(120)], Some(name), Some(120));
            search.add_page(side, vec![row(100)], Some("same-second"), Some(100));
            search.add_page(side, vec![row(90)], None, Some(90));
        }
        let reply = search.complete(&HashMap::new());
        let result = &reply["result"];
        assert_eq!(result["data"][0]["thread"]["id"], "codex-100");

        let mut next_params = query.clone();
        next_params["cursor"] = result["nextCursor"].clone();
        let next = Search::new(json!(3), Mode::Regular, next_params.clone(), facades()).unwrap();
        for (side, name) in sources {
            assert_eq!(next.request(side).1["cursor"], name);
        }

        let other_mode =
            Search::new(json!(4), Mode::Streaming, next_params.clone(), facades()).unwrap();
        next_params["searchTerm"] = json!("different");
        assert!(Search::new(json!(5), Mode::Regular, next_params, facades()).is_err());

        let mut reverse_params = query;
        reverse_params["sortDirection"] = json!("asc");
        reverse_params["cursor"] = result["backwardsCursor"].clone();
        let reverse = Search::new(json!(6), Mode::Regular, reverse_params, facades()).unwrap();
        for (side, _) in sources {
            assert!(reverse.request(side).1["cursor"].is_null());
            assert!(other_mode.request(side).1["cursor"].is_null());
        }
    }

    #[test]
    fn old_streaming_cursor_retains_its_native_checkpoint() {
        let cursor = json!({
            "query":{"searchTerm":"needle"},
            "descending":true,
            "inclusive":false,
            "key":{"time":100,"id":"previous"},
            "native":"native-checkpoint"
        });
        let cursor = format!("{CURSOR}{}", URL_SAFE_NO_PAD.encode(cursor.to_string()));
        let search = Search::new(
            json!(1),
            Mode::Streaming,
            json!({"searchTerm":"needle","cursor":cursor}),
            facades(),
        )
        .unwrap();
        assert_eq!(search.request(Side::Codex).1["cursor"], "native-checkpoint");
        assert!(search.request(Side::Claude).1["cursor"].is_null());
    }

    #[test]
    fn stale_facade_checkpoint_retries_with_the_merged_boundary() {
        let (client, mut replies) = mpsc::channel(4);
        let (codex, mut codex_requests) = mpsc::channel(4);
        let (claude, mut claude_requests) = mpsc::channel(4);
        let mut router = Router::new(
            client,
            codex,
            HashMap::from([(
                Side::Claude,
                Facade {
                    sender: Some(claude),
                    initialized: true,
                    ..Facade::default()
                },
            )]),
            Vec::new(),
        );
        let cursor = json!({
            "query":{"searchTerm":"needle"},
            "mode":"Regular",
            "descending":true,
            "inclusive":false,
            "key":{"time":100,"id":"previous"},
            "checkpoints":{"claude":"removed-anchor","codex":"native-checkpoint"}
        });
        let cursor = format!("{CURSOR}{}", URL_SAFE_NO_PAD.encode(cursor.to_string()));
        router.start_search(
            json!(1),
            Mode::Regular,
            json!({"searchTerm":"needle","cursor":cursor}),
        );
        let native = codex_requests.try_recv().unwrap();
        assert_eq!(native["params"]["cursor"], "native-checkpoint");
        let facade = claude_requests.try_recv().unwrap();
        assert_eq!(facade["params"]["cursor"], "removed-anchor");
        router.backend_response(
            Side::Claude,
            facade["id"].clone(),
            json!({"error":{"code":-32602,"message":"Cursor anchor is no longer in this list"}}),
        );
        let retry = claude_requests.try_recv().unwrap();
        assert_eq!(retry["method"], "thread/search");
        assert!(retry["params"]["cursor"].is_null());
        assert!(codex_requests.try_recv().is_err());
        router.backend_response(
            Side::Claude,
            retry["id"].clone(),
            json!({"result":{"data":[
                {"thread":{"id":"previous","createdAt":100},"snippet":"needle"},
                {"thread":{"id":"remaining","createdAt":90},"snippet":"needle"}
            ]}}),
        );
        router.backend_response(
            Side::Codex,
            native["id"].clone(),
            json!({"result":{"data":[]}}),
        );
        let reply = replies.try_recv().unwrap();
        assert_eq!(reply["result"]["data"].as_array().unwrap().len(), 1);
        assert_eq!(reply["result"]["data"][0]["thread"]["id"], "remaining");
    }
}
