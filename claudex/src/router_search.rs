//! Connection-scoped streaming search across genuine Codex and the local facades.
use super::*;
use crate::protocol::{RpcError, RpcResult};
use serde::{Deserialize, Serialize};

const STREAM: &str = "thread/search/stream";
const CANCEL: &str = "thread/search/stream/cancel";
const PARTIAL: &str = "thread/search/partial";
const CURSOR: &str = "claudex-search:";
const MAX_SEARCH_BYTES: usize = 65_536;
// 0.174's thread search limit. A source can page past runs of tied timestamps.
const SOURCE_PAGE_SIZE: usize = 100;

pub(super) fn is_merged_cursor(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|cursor| cursor.starts_with(CURSOR))
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct SearchKey {
    time: i64,
    id: String,
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    query: Value,
    descending: bool,
    inclusive: bool,
    key: SearchKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native: Option<String>,
}

struct Match {
    key: SearchKey,
    value: Value,
}

#[derive(Default)]
struct Source {
    matches: Vec<Match>,
    cursor: Option<Value>,
    done: bool,
    legacy_list: bool,
}

pub(super) struct Search {
    id: Value,
    query: Value,
    descending: bool,
    field: &'static str,
    limit: usize,
    boundary: Option<Cursor>,
    emitted: HashSet<String>,
    sources: HashMap<Side, Source>,
    native_checkpoints: Vec<(i64, String)>,
    cancelled: bool,
}

impl Search {
    fn new(id: Value, mut params: Value, facades: Vec<Side>) -> RpcResult<Self> {
        let term = params["searchTerm"]
            .as_str()
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .ok_or_else(|| {
                RpcError::new(-32600, "thread/search requires a non-empty searchTerm")
            })?;
        if term.len() > MAX_SEARCH_BYTES {
            return Err(RpcError::invalid(format!(
                "{STREAM} searchTerm exceeds {MAX_SEARCH_BYTES} UTF-8 bytes"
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
        let boundary = if cursor.is_null() {
            None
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
            Some(decoded)
        };
        let mut sources: HashMap<_, _> = std::iter::once(Side::Codex)
            .chain(facades)
            .map(|side| (side, Source::default()))
            .collect();
        sources.get_mut(&Side::Codex).unwrap().cursor = boundary
            .as_ref()
            .and_then(|cursor| cursor.native.as_ref())
            .map(|cursor| json!(cursor));
        Ok(Self {
            id,
            query: params,
            descending,
            field,
            limit,
            boundary,
            emitted: HashSet::new(),
            sources,
            native_checkpoints: Vec::new(),
            cancelled: false,
        })
    }

    fn request(&self, side: Side) -> (&'static str, Value) {
        let cursor = self.sources[&side].cursor.clone();
        let (method, mut params) = if self.sources[&side].legacy_list {
            ("thread/list", claude_list_query(&self.query, cursor))
        } else {
            let mut params = self.query.clone();
            params["cursor"] = json!(cursor);
            (
                if side == Side::Codex {
                    STREAM
                } else {
                    "thread/search"
                },
                params,
            )
        };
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

    fn add_page(&mut self, side: Side, items: Vec<Value>, next: Value, end: Option<i64>) {
        if side == Side::Codex
            && let (Some(time), Some(cursor)) = (end, next.as_str())
        {
            self.native_checkpoints.push((time, cursor.to_owned()));
        }
        let candidates = items
            .into_iter()
            .filter_map(|value| {
                let key = self.key(&value)?;
                self.in_window(&key).then_some(Match { key, value })
            })
            .collect::<Vec<_>>();
        let source = self.sources.get_mut(&side).unwrap();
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
        source.done = past_window || next.is_null() || source.cursor.as_ref() == Some(&next);
        source.cursor = Some(next);
    }

    fn partial(&mut self, items: &[Value]) -> Option<Value> {
        if self.cancelled || self.emitted.len() >= self.limit {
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
        // Reuse the closest native checkpoint strictly before the boundary
        // second. Cursors inside that second can skip tied rows on replay.
        let native = if backwards {
            None
        } else {
            self.native_checkpoints
                .iter()
                .rev()
                .find(|(time, _)| {
                    if self.descending {
                        *time > key.time
                    } else {
                        *time < key.time
                    }
                })
                .map(|(_, cursor)| cursor.clone())
                .or_else(|| {
                    self.boundary
                        .as_ref()
                        .and_then(|cursor| cursor.native.clone())
                })
        };
        let cursor = Cursor {
            query: self.query.clone(),
            descending: self.descending != backwards,
            inclusive: backwards,
            key: key.clone(),
            native,
        };
        format!(
            "{CURSOR}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).unwrap())
        )
    }

    fn complete(mut self, owners: &HashMap<String, Side>) -> Value {
        let mut matches: Vec<_> = std::mem::take(&mut self.sources)
            .into_iter()
            .flat_map(|(side, source)| {
                source.matches.into_iter().filter(move |entry| {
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
    pub(super) fn search_key(&self, id: &Value) -> Option<u64> {
        self.searches
            .iter()
            .find_map(|(&key, search)| (search.id == *id).then_some(key))
    }

    pub(super) fn start_search(&mut self, id: Value, params: Value) {
        if self.search_key(&id).is_some() {
            self.send_client(RpcError::invalid("Duplicate search request ID").response(id));
            return;
        }
        let search = match Search::new(id.clone(), params, self.available_facades()) {
            Ok(search) => search,
            Err(error) => {
                self.send_client(error.response(id));
                return;
            }
        };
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

    pub(super) fn cancel_search(&mut self, message: &Value) {
        let target = &message["params"]["requestId"];
        if !target.is_string() && !target.is_i64() {
            self.send_client(
                RpcError::invalid("Expected a search request ID").response(message["id"].clone()),
            );
            return;
        }
        self.send_client(crate::protocol::response(message["id"].clone(), json!({})));
        let Some(key) = self.search_key(target) else {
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
                CANCEL,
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
        let Some(search) = self.searches.get(&key).filter(|search| !search.cancelled) else {
            return Vec::new();
        };
        let include_delegated = search.query["sourceKinds"].as_array().is_some_and(|kinds| {
            kinds
                .iter()
                .any(|kind| kind == "subAgent" || kind == "subAgentThreadSpawn")
        });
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
                if !include_delegated && self.agents.registry.agents.contains_key(id) {
                    return None;
                }
                if side != Side::Codex {
                    self.threads.insert(id.to_owned(), side);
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
                    page["nextCursor"].clone(),
                    end,
                );
            }
            Err(error) if side == Side::Codex => {
                let search = self.searches.remove(&key).unwrap();
                self.send_client(json!({"id":search.id,"error":error}));
                return;
            }
            Err(error) if error["code"] == -32601 && !search.sources[&side].legacy_list => {
                self.searches
                    .get_mut(&key)
                    .unwrap()
                    .sources
                    .get_mut(&side)
                    .unwrap()
                    .legacy_list = true;
            }
            Err(error) => {
                note!("{} search failed: {error}", side.name());
                self.searches
                    .get_mut(&key)
                    .unwrap()
                    .sources
                    .get_mut(&side)
                    .unwrap()
                    .done = true;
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
