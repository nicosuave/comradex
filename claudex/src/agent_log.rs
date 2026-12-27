//! Readable record of a delegated agent's work, so its parent can see what it
//! is doing before it finishes. Built from the native item stream while the
//! agent runs, or from its saved transcript when this router did not watch it.
use serde_json::{Value, json};
use std::collections::VecDeque;

const MAX_ENTRIES: usize = 2_000;
const MAX_ENTRY_CHARS: usize = 4_000;
const MAX_RESPONSE_CHARS: usize = 40_000;
const MAX_ACTIVITY_CHARS: usize = 160;
pub const DEFAULT_LIMIT: usize = 20;
pub const MAX_LIMIT: usize = 200;

struct Entry {
    seq: u64,
    value: Value,
}

#[derive(Default)]
pub struct AgentLog {
    entries: VecDeque<Entry>,
    next: u64,
    /// A continuation can discard entries that were already delivered.
    discarded: bool,
    /// The message currently being streamed: its item id and text so far.
    partial: Option<(String, String)>,
    activity: Option<(String, String)>,
    /// Cloud history is read separately. Observe only its current activity.
    activity_only: bool,
    /// Whether this log has seen the agent since it was created.
    pub complete: bool,
}

fn clip(text: &str, limit: usize) -> String {
    let mut chars = text.char_indices();
    match chars.nth(limit) {
        Some((end, _)) => format!("{}… [truncated]", &text[..end]),
        None => text.to_owned(),
    }
}

/// Command output matters most at its end, where errors and summaries are.
fn clip_start(text: &str, limit: usize) -> String {
    let count = text.chars().count();
    if count <= limit {
        return text.to_owned();
    }
    let tail: String = text.chars().skip(count - limit).collect();
    format!("[truncated] …{tail}")
}

fn joined(parts: &Value) -> String {
    parts
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|part| part.as_str().or_else(|| part["text"].as_str()))
        .collect::<Vec<_>>()
        .join("\n")
}

fn describe(item: &Value) -> Option<Value> {
    let kind = item["type"].as_str()?;
    Some(match kind {
        "userMessage" => {
            json!({"type":"input","text":clip(&joined(&item["content"]), MAX_ENTRY_CHARS)})
        }
        "agentMessage" => json!({"type":"message","text":item["text"].as_str()?}),
        "reasoning" => {
            let text = joined(&item["summary"]);
            if text.trim().is_empty() {
                return None;
            }
            json!({"type":"reasoning","text":clip(&text, MAX_ENTRY_CHARS)})
        }
        "plan" => {
            json!({"type":"plan","text":clip(item["text"].as_str().unwrap_or(""), MAX_ENTRY_CHARS)})
        }
        "commandExecution" => json!({
            "type":"command",
            "command":clip(item["command"].as_str().unwrap_or(""), MAX_ENTRY_CHARS),
            "status":item["status"],
            "exit_code":item["exitCode"],
            "output":clip_start(item["aggregatedOutput"].as_str().unwrap_or(""), MAX_ENTRY_CHARS),
        }),
        "fileChange" => json!({
            "type":"file_change",
            "status":item["status"],
            "files":changed_files(item),
        }),
        "mcpToolCall" | "dynamicToolCall" => json!({
            "type":"tool",
            "tool":tool_name(item),
            "status":item["status"],
            "arguments":clip(&item["arguments"].to_string(), 1_000),
        }),
        "webSearch" => json!({"type":"web_search","query":item["query"]}),
        _ => json!({"type":kind,"status":item["status"]}),
    })
}

pub fn changed_files(item: &Value) -> Vec<&str> {
    item["changes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|change| change["path"].as_str())
        .collect()
}

fn tool_name(item: &Value) -> String {
    let scope = item["server"].as_str().or(item["namespace"].as_str());
    let tool = item["tool"].as_str().unwrap_or("tool");
    scope.map_or_else(|| tool.to_owned(), |scope| format!("{scope}/{tool}"))
}

fn activity(item: &Value) -> Option<String> {
    let text = match item["type"].as_str()? {
        "commandExecution" => format!("Running: {}", item["command"].as_str().unwrap_or("")),
        "fileChange" => format!("Editing {}", changed_files(item).join(", ")),
        "mcpToolCall" | "dynamicToolCall" => format!("Using {}", tool_name(item)),
        "webSearch" => "Searching the web".into(),
        "reasoning" => "Thinking".into(),
        "agentMessage" => "Writing".into(),
        "collabAgentToolCall" => "Working with its own agents".into(),
        _ => return None,
    };
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    Some(clip(&line, MAX_ACTIVITY_CHARS))
}

/// Preserve provenance separately from text, including on every message part.
pub fn add_metadata(fields: &mut Value, turn: &str, item: &Value) {
    if !turn.is_empty() {
        fields["turn_id"] = json!(turn);
    }
    if let Some(id) = item["id"].as_str() {
        fields["item_id"] = json!(id);
    }
    for key in ["phase", "source", "truncated", "omittedChars", "formatting"] {
        if !item[key].is_null() && (key != "source" || item["type"] == "agentMessage") {
            fields[key] = item[key].clone();
        }
    }
}

impl AgentLog {
    pub fn watched() -> Self {
        Self {
            complete: true,
            ..Self::default()
        }
    }

    pub fn activity_only() -> Self {
        Self {
            activity_only: true,
            ..Self::default()
        }
    }

    /// Rebuild from a native `thread/read` result.
    pub fn from_thread(thread: &Value) -> Self {
        Self::from_turns(thread["turns"].as_array().map_or(&[], Vec::as_slice), false)
    }

    pub fn from_turns(turns: &[Value], cloud: bool) -> Self {
        let mut log = Self::default();
        for turn in turns {
            let turn_id = turn["id"].as_str().unwrap_or("");
            let Some(items) = turn["items"].as_array() else {
                continue;
            };
            // A snapshot may replay an item. Keep its original position
            // with the last value, and scope identities to this turn.
            let mut ordered = Vec::new();
            let mut positions = std::collections::HashMap::new();
            for item in items {
                if let Some(id) = item["id"].as_str().filter(|id| !id.is_empty()) {
                    let slot = *positions.entry(id).or_insert(ordered.len());
                    if slot < ordered.len() {
                        ordered[slot] = item;
                        continue;
                    }
                }
                ordered.push(item);
            }
            if cloud && turn["status"] == "inProgress" {
                // Neither provider guarantees a completed message in a running
                // snapshot. Its text (and therefore its number of parts) can
                // change. Only advance the cursor through an immutable prefix.
                for item in ordered.iter().take_while(|item| {
                    item["type"] == "userMessage"
                        || (item["type"] != "agentMessage"
                            && matches!(
                                item["status"].as_str(),
                                Some("completed" | "failed" | "declined")
                            ))
                }) {
                    log.push(turn_id, item, false);
                }
                for item in ordered.iter().rev() {
                    let id = item["id"].as_str().unwrap_or("");
                    if item["type"] == "agentMessage"
                        && log.partial.is_none()
                        && let Some(text) = item["text"].as_str()
                    {
                        log.partial = Some((id.into(), text.into()));
                    }
                    if log.activity.is_none()
                        && item["status"] == "inProgress"
                        && let Some(text) = activity(item)
                    {
                        log.activity = Some((id.into(), text));
                    }
                }
                break;
            }
            for item in ordered {
                log.push(turn_id, item, false);
            }
        }
        log
    }

    fn push(&mut self, turn: &str, item: &Value, watched: bool) {
        let Some(mut value) = describe(item) else {
            return;
        };
        add_metadata(&mut value, turn, item);
        let id = item["id"].as_str().unwrap_or("");
        let same_item = |entry: &Entry| {
            entry.value["item_id"] == id && entry.value["turn_id"].as_str().unwrap_or("") == turn
        };
        let text = value["text"].as_str().unwrap_or_default();
        let long = value["type"] == "message" && text.chars().nth(MAX_ENTRY_CHARS).is_some();
        if watched
            && !id.is_empty()
            && let Some(index) = self
                .entries
                .iter()
                .enumerate()
                .rev()
                .take(MAX_ENTRIES)
                .find_map(|(i, e)| same_item(e).then_some(i))
        {
            if !long && self.entries[index].value.get("part").is_none() {
                self.entries[index].value = value;
                return;
            }
            // Completed notifications may be replayed. Keep the cursor for
            // identical messages, but publish a replacement as a new group.
            let previous = &self.entries[index].value;
            let count = previous["parts"].as_u64().unwrap_or(1) as usize;
            if long
                && count <= index + 1
                && self
                    .entries
                    .range(index + 1 - count..=index)
                    .filter(|e| same_item(e))
                    .filter_map(|e| e.value["text"].as_str())
                    .flat_map(str::chars)
                    .eq(text.chars())
            {
                return;
            }
            self.entries.retain(|e| !same_item(e));
        }
        if long {
            // Split only at Unicode scalar boundaries. Each part uses the
            // existing after/next_after protocol, even if one reply spans pages.
            let parts = text.chars().count().div_ceil(MAX_ENTRY_CHARS);
            let group = self.next + 1;
            let full = value["text"].take();
            let mut rest = full.as_str().unwrap();
            for part in 1..=parts {
                let end = rest
                    .char_indices()
                    .nth(MAX_ENTRY_CHARS)
                    .map_or(rest.len(), |(i, _)| i);
                let (chunk, tail) = rest.split_at(end);
                let mut entry = value.clone();
                entry["text"] = json!(chunk);
                entry["message_seq"] = json!(group);
                entry["part"] = json!(part);
                entry["parts"] = json!(parts);
                self.append(entry);
                rest = tail;
            }
        } else {
            self.append(value);
        }
        // Keep the live cache bounded, and reload the full thread after
        // eviction so the first part of a reply is still reachable.
        if watched && self.entries.len() > MAX_ENTRIES {
            self.complete = false;
            self.entries.drain(..self.entries.len() - MAX_ENTRIES);
        }
    }

    fn append(&mut self, value: Value) {
        self.next += 1;
        self.entries.push_back(Entry {
            seq: self.next,
            value,
        });
    }

    pub fn observe(&mut self, method: &str, params: &Value) {
        let item = &params["item"];
        match method {
            "item/started" => {
                if let Some(text) = activity(item) {
                    self.activity = Some((item["id"].as_str().unwrap_or("").into(), text));
                }
            }
            "item/agentMessage/delta" if !self.activity_only => {
                let id = params["itemId"].as_str().unwrap_or("");
                let delta = params["delta"].as_str().unwrap_or("");
                match &mut self.partial {
                    Some((current, text)) if current == id => text.push_str(delta),
                    partial => *partial = Some((id.into(), delta.into())),
                }
            }
            "item/completed" => {
                let id = item["id"].as_str().unwrap_or("");
                if self
                    .partial
                    .as_ref()
                    .is_some_and(|(current, _)| current == id)
                {
                    self.partial = None;
                }
                if self
                    .activity
                    .as_ref()
                    .is_some_and(|(current, _)| current == id)
                {
                    self.activity = None;
                }
                if !self.activity_only {
                    self.push(params["turnId"].as_str().unwrap_or(""), item, true);
                }
            }
            "turn/completed" => {
                self.partial = None;
                self.activity = None;
            }
            _ => {}
        }
    }

    /// A cloud continuation never needs entries already returned to the caller.
    pub fn discard_through(&mut self, after: u64) {
        while self.entries.front().is_some_and(|entry| entry.seq <= after) {
            self.entries.pop_front();
            self.discarded = true;
        }
    }

    pub fn activity(&self) -> Option<&str> {
        self.activity.as_ref().map(|(_, text)| text.as_str())
    }

    /// Entries after `after`, oldest first; without it, the most recent ones.
    pub fn read(&self, after: Option<u64>, limit: usize) -> Value {
        let limit = limit.clamp(1, MAX_LIMIT);
        let mut size = 0;
        let mut fits = |entry: &&Entry| {
            let first = size == 0;
            size += entry.value.to_string().len();
            first || size <= MAX_RESPONSE_CHARS
        };
        let selected: Vec<&Entry> = match after {
            Some(after) => self
                .entries
                .iter()
                .filter(|entry| entry.seq > after)
                .take(limit)
                .take_while(&mut fits)
                .collect(),
            None => {
                let mut latest: Vec<&Entry> = self
                    .entries
                    .iter()
                    .rev()
                    .take(limit)
                    .take_while(&mut fits)
                    .collect();
                latest.reverse();
                latest
            }
        };
        let last = selected
            .last()
            .map_or(after.unwrap_or(0), |entry| entry.seq);
        let first = selected
            .first()
            .map_or(last.saturating_add(1), |entry| entry.seq);
        let mut result = json!({
            "entries": selected.iter().map(|entry| {
                let mut value = entry.value.clone();
                value["seq"] = json!(entry.seq);
                value
            }).collect::<Vec<_>>(),
            "next_after": last,
            "has_more": last < self.next,
            "has_earlier": self.discarded || self.entries.front().is_some_and(|entry| entry.seq < first),
        });
        if let Some((_, text)) = &self.partial
            && last == self.next
        {
            result["writing"] = json!(clip_start(text, MAX_ENTRY_CHARS));
        }
        if let Some(activity) = self.activity() {
            result["activity"] = json!(activity);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(id: &str, text: &str) -> Value {
        json!({"item":{"type":"agentMessage","id":id,"text":text}})
    }

    #[test]
    fn running_work_is_readable_and_pages_without_gaps() {
        let mut log = AgentLog::watched();
        for index in 1..=5 {
            log.observe(
                "item/completed",
                &message(&format!("m{index}"), &format!("step {index}")),
            );
        }
        log.observe(
            "item/started",
            &json!({"item":{"type":"commandExecution","id":"c","command":"cargo   test"}}),
        );
        log.observe(
            "item/agentMessage/delta",
            &json!({"itemId":"m6","delta":"half "}),
        );
        log.observe(
            "item/agentMessage/delta",
            &json!({"itemId":"m6","delta":"done"}),
        );
        let latest = log.read(None, 2);
        assert_eq!(latest["entries"][0]["text"], "step 4");
        assert_eq!(latest["has_earlier"], true);
        assert_eq!(latest["writing"], "half done");
        assert_eq!(latest["activity"], "Running: cargo test");

        let mut after = 0;
        let mut seen = Vec::new();
        loop {
            let page = log.read(Some(after), 2);
            for entry in page["entries"].as_array().unwrap() {
                seen.push(entry["text"].as_str().unwrap().to_owned());
            }
            after = page["next_after"].as_u64().unwrap();
            if page["has_more"] == false {
                break;
            }
            // An unfinished message belongs after the last page only.
            assert!(page.get("writing").is_none());
        }
        assert_eq!(seen, ["step 1", "step 2", "step 3", "step 4", "step 5"]);

        log.observe("item/completed", &message("m6", "half done"));
        log.observe("turn/completed", &json!({}));
        let page = log.read(Some(after), 10);
        assert_eq!(page["entries"][0]["text"], "half done");
        assert!(page.get("writing").is_none() && page.get("activity").is_none());
    }

    #[test]
    fn cloud_cursor_stops_before_mutable_items_and_keeps_all_part_metadata() {
        let first = json!({"id":"t1","status":"completed","items":[
            {"type":"agentMessage","id":"m","text":"first"}
        ]});
        let mut second = json!({"id":"t2","status":"inProgress","items":[
            {"type":"commandExecution","id":"cmd","status":"inProgress","command":"ls","aggregatedOutput":"draft"},
            {"type":"agentMessage","id":"m","text":"draft"}
        ]});
        let log = AgentLog::from_turns(&[first.clone(), second.clone()], true);
        let page = log.read(Some(0), 10);
        assert_eq!(page["entries"][0]["text"], "first");
        assert_eq!(page["entries"].as_array().unwrap().len(), 1);
        assert_eq!(page["activity"], "Running: ls");
        assert_eq!(page["writing"], "draft");
        let after = page["next_after"].as_u64();
        second["status"] = json!("completed");
        second["items"][0]["status"] = json!("completed");
        second["items"][0]["aggregatedOutput"] = json!("done");
        second["items"][1] = json!({"type":"agentMessage","id":"m","text":"λ".repeat(MAX_ENTRY_CHARS + 1),
            "phase":"final_answer","truncated":true,"omittedChars":99,"formatting":"flattened"});
        let log = AgentLog::from_turns(&[first, second], true);
        let page = log.read(after, 10);
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0]["output"], "done");
        for (index, part) in entries[1..].iter().enumerate() {
            assert_eq!(part["part"], index + 1);
            assert_eq!(part["item_id"], "m");
            assert_eq!(part["turn_id"], "t2");
            assert_eq!(part["phase"], "final_answer");
            assert_eq!(part["truncated"], true);
            assert_eq!(part["omittedChars"], 99);
            assert_eq!(part["formatting"], "flattened");
        }
    }

    #[test]
    fn cloud_activity_does_not_cache_a_second_transcript() {
        let mut log = AgentLog::activity_only();
        let item = message("m", "answer");
        log.observe("item/started", &item);
        log.observe(
            "item/agentMessage/delta",
            &json!({"itemId":"m","delta":"answer"}),
        );
        assert_eq!(log.activity(), Some("Writing"));
        assert!(log.read(None, 1).get("writing").is_none());
        log.observe("item/completed", &item);
        assert!(log.activity().is_none());
        assert_eq!(log.read(None, 1)["entries"], json!([]));
    }

    #[test]
    fn long_agent_replies_round_trip_across_pages_and_replay() {
        let reply = "line one\nλ𐐀\t".repeat(6_000) + "END";
        let mut log = AgentLog::watched();
        let item = message("reply", &reply);
        log.observe("item/completed", &item);
        log.observe("item/completed", &item);
        let latest = log.read(None, 1);
        assert_eq!(latest["has_earlier"], true);
        assert!(
            latest["entries"][0]["text"]
                .as_str()
                .unwrap()
                .ends_with("END")
        );
        let mut cursor = 0;
        let mut restored = String::new();
        let mut pages = 0;
        loop {
            let page = log.read(Some(cursor), MAX_LIMIT);
            assert!(page.to_string().len() < MAX_RESPONSE_CHARS + 1024);
            pages += 1;
            for e in page["entries"].as_array().unwrap() {
                assert_eq!(e["message_seq"], 1);
                assert_eq!(e["part"], e["seq"]);
                assert_eq!(e["parts"], reply.chars().count().div_ceil(MAX_ENTRY_CHARS));
                restored.push_str(e["text"].as_str().unwrap());
            }
            cursor = page["next_after"].as_u64().unwrap();
            if page["has_more"] == false {
                break;
            }
        }
        assert!(pages > 1);
        assert_eq!(restored, reply);
        log.observe("item/completed", &message("reply", "new"));
        let replacement = log.read(Some(cursor), 1);
        assert_eq!(replacement["entries"][0]["text"], "new");
        assert_eq!(replacement["has_earlier"], false);
    }

    #[test]
    fn oversized_output_keeps_its_end_and_responses_stay_bounded() {
        let mut log = AgentLog::default();
        for index in 0..60 {
            let output = format!("{}END{index}", "é".repeat(MAX_ENTRY_CHARS * 2));
            log.observe(
                "item/completed",
                &json!({"item":{"type":"commandExecution","id":index.to_string(),
                    "command":"x","aggregatedOutput":output}}),
            );
        }
        let page = log.read(None, MAX_LIMIT);
        assert!(page.to_string().len() < MAX_RESPONSE_CHARS * 2);
        let entries = page["entries"].as_array().unwrap();
        assert!(
            entries.last().unwrap()["output"]
                .as_str()
                .unwrap()
                .ends_with("END59")
        );
        assert_eq!(page["has_earlier"], true);
    }
}
