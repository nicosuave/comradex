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
    item: String,
    value: Value,
}

#[derive(Default)]
pub struct AgentLog {
    entries: VecDeque<Entry>,
    next: u64,
    /// The message currently being streamed: its item id and text so far.
    partial: Option<(String, String)>,
    activity: Option<(String, String)>,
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
        "agentMessage" => {
            json!({"type":"message","text":clip(item["text"].as_str()?, MAX_ENTRY_CHARS)})
        }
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

impl AgentLog {
    pub fn watched() -> Self {
        Self {
            complete: true,
            ..Self::default()
        }
    }

    /// Rebuild from a native `thread/read` result.
    pub fn from_thread(thread: &Value) -> Self {
        let mut log = Self::default();
        for item in thread["turns"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|turn| turn["items"].as_array().into_iter().flatten())
        {
            log.push(item);
        }
        log
    }

    fn push(&mut self, item: &Value) {
        let Some(value) = describe(item) else {
            return;
        };
        let id = item["id"].as_str().unwrap_or("").to_owned();
        if !id.is_empty()
            && let Some(entry) = self.entries.iter_mut().rev().find(|entry| entry.item == id)
        {
            entry.value = value;
            return;
        }
        self.next += 1;
        self.entries.push_back(Entry {
            seq: self.next,
            item: id,
            value,
        });
        if self.entries.len() > MAX_ENTRIES {
            self.entries.pop_front();
        }
    }

    pub fn observe(&mut self, method: &str, params: &Value) {
        let item = &params["item"];
        match method {
            "item/started" => {
                if let Some(text) = activity(item) {
                    self.activity = Some((item["id"].as_str().unwrap_or("").into(), text));
                }
            }
            "item/agentMessage/delta" => {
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
                self.push(item);
            }
            "turn/completed" => {
                self.partial = None;
                self.activity = None;
            }
            _ => {}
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
        let first = selected.first().map_or(last + 1, |entry| entry.seq);
        let mut result = json!({
            "entries": selected.iter().map(|entry| {
                let mut value = entry.value.clone();
                value["seq"] = json!(entry.seq);
                value
            }).collect::<Vec<_>>(),
            "next_after": last,
            "has_more": last < self.next,
            "has_earlier": self.entries.front().is_some_and(|entry| entry.seq < first),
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
