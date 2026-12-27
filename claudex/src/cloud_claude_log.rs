//! Claude Code's signed-in stdio server exposes a condensed, paginated
//! transcript for known cloud sessions. Never start a model or pass user text
//! to the server. Only the session ID and opaque pagination cursor vary.
#[path = "cloud_claude_import.rs"]
mod native;
use super::*;
use futures_util::StreamExt;
use std::collections::VecDeque;
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::time::{Instant as TokioInstant, timeout_at};
use tokio_util::codec::{FramedRead, LinesCodec};

#[cfg(test)]
impl Config {
    // Match the representation in get_run_log without changing what gets
    // submitted. The CLI flattens whitespace and clips to 1000 JS code units.
    pub(in super::super) fn logged_prompt<'a>(
        &self,
        provider: Provider,
        text: &'a str,
    ) -> std::borrow::Cow<'a, str> {
        if provider != Provider::Claude || self.claude.is_some() {
            return text.into();
        }
        condensed(text, 1000).into()
    }
}

fn condensed(text: &str, limit: usize) -> String {
    // ECMAScript \s includes the byte order mark and excludes NEXT LINE.
    let mut flat = String::new();
    for word in text.split(|c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}')) {
        if word.is_empty() {
            continue;
        }
        if !flat.is_empty() {
            flat.push(' ');
        }
        flat.push_str(word);
    }
    let units = flat.encode_utf16().count();
    if units <= limit {
        return flat;
    }
    let prefix = String::from_utf16_lossy(&flat.encode_utf16().take(limit).collect::<Vec<_>>());
    format!("{prefix}… [+{} chars]", units - limit)
}

pub(in super::super) struct Client {
    _child: Child,
    input: ChildStdin,
    output: FramedRead<ChildStdout, LinesCodec>,
    serial: u64,
    remaining: usize,
    imports: native::Imports,
}

pub(super) async fn read(
    cfg: &Config,
    slot: &mut Option<Box<Client>>,
    id: &str,
) -> Result<Vec<Value>> {
    let path = cfg.claude_cli.as_deref().context("Missing Claude CLI")?;
    // Reuse one server while watching. On cancellation, timeout or a bad
    // response discard it so a late reply cannot satisfy a subsequent read.
    let deadline = TokioInstant::now() + Duration::from_secs(90);
    let (mut client, mut turns) = timeout_at(deadline, async {
        let mut client = match slot.take() {
            Some(mut client) => {
                client.remaining = MAX_FRAME * 2;
                client
            }
            None => Box::new(Client::start(path).await?),
        };
        let turns = client.snapshot(id).await?;
        Ok::<_, anyhow::Error>((client, turns))
    })
    .await
    .context("Claude cloud log timed out")??;

    try_import(deadline, async {
        let turns = &mut turns;
        if let Some(repo) = cfg.claude_repo.as_deref()
            && turns
                .iter()
                .flat_map(|turn| turn["items"].as_array().into_iter().flatten())
                .any(|item| item["type"] == "agentMessage")
        {
            client.imports.restore(repo, id, turns).await;
            if cfg.auto_import() {
                client.imports.automate(path, repo, id, turns).await;
            }
        }
    })
    .await;
    *slot = Some(client);
    mark_previews(&mut turns);
    Ok(turns)
}

// Local transcript lookup and teleport are best effort. A slow import must
// never discard an already authorized live snapshot.
async fn try_import(deadline: TokioInstant, restore: impl Future<Output = ()> + Send) {
    let until = deadline.min(TokioInstant::now() + Duration::from_secs(60));
    let _ = timeout_at(until, restore).await;
}

fn mark_previews(turns: &mut [Value]) {
    native::flag_shortened(turns);
    for turn in turns {
        for item in turn["items"].as_array_mut().into_iter().flatten() {
            if item["type"] == "agentMessage" && item["source"] != "claudeImport" {
                item["formatting"] = json!("flattened");
            } else if item["type"] == "userMessage"
                && let Some(text) = item["content"][0]["text"].as_str()
                && let Some(omitted) = native::omitted_chars(text, 1000)
            {
                item["truncated"] = json!(true);
                item["omittedChars"] = json!(omitted);
            }
        }
    }
}

impl Client {
    async fn start(path: &Path) -> Result<Self> {
        let mut command = Command::new(path);
        cli::direct::subscription(&mut command);
        let mut child = command
            .args(["--setting-sources", "user", "mcp", "serve"])
            .env_remove(cli::ROUTINE_TOKEN)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("Cannot start Claude Code MCP server")?;
        let mut this = Self {
            input: child.stdin.take().unwrap(),
            output: FramedRead::new(
                child.stdout.take().unwrap(),
                LinesCodec::new_with_max_length(MAX_FRAME),
            ),
            _child: child,
            serial: 0,
            remaining: MAX_FRAME * 2,
            imports: native::Imports::default(),
        };
        let init = this
            .request(
                "initialize",
                json!({
                    "protocolVersion":"2025-06-18","capabilities":{},
                    "clientInfo":{"name":"comradex","version":env!("CARGO_PKG_VERSION")}
                }),
            )
            .await?;
        ensure!(
            init["capabilities"]["tools"].is_object(),
            "Claude Code did not advertise MCP tools"
        );
        this.send(json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}}))
            .await?;
        Ok(this)
    }

    async fn send(&mut self, message: Value) -> Result<()> {
        let mut bytes = serde_json::to_vec(&message)?;
        bytes.push(b'\n');
        self.input.write_all(&bytes).await?;
        Ok(())
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<Value> {
        self.serial += 1;
        self.send(json!({"jsonrpc":"2.0","id":self.serial,"method":method,"params":params}))
            .await?;
        loop {
            let line = self
                .output
                .next()
                .await
                .context("Claude MCP server disconnected")??;
            self.remaining = self
                .remaining
                .checked_sub(line.len() + 1)
                .context("Claude log exceeds 64 MiB")?;
            let mut reply: Value =
                serde_json::from_str(&line).context("Invalid Claude MCP response")?;
            ensure!(reply["jsonrpc"] == "2.0", "Invalid Claude MCP protocol");
            if reply.get("id").is_none() && reply["method"].is_string() {
                continue;
            }
            ensure!(
                reply["id"] == self.serial && reply.get("method").is_none(),
                "Unexpected Claude MCP response ID"
            );
            ensure!(
                reply.get("error").is_none()
                    && reply["result"].is_object()
                    && reply["result"]["isError"] != true,
                "Claude Code could not read the log. Check sign-in and RemoteTrigger.get_run_log availability"
            );
            return Ok(reply["result"].take());
        }
    }

    async fn snapshot(&mut self, id: &str) -> Result<Vec<Value>> {
        let mut args = json!({"action":"get_run_log","session_id":id});
        let mut cursors = HashSet::new();
        let mut pages = vec![];
        loop {
            let result = self
                .request(
                    "tools/call",
                    json!({"name":"RemoteTrigger","arguments":args}),
                )
                .await?;
            let content = result["content"]
                .as_array()
                .context("Missing Claude log response")?;
            ensure!(
                content.len() == 1 && content[0]["type"] == "text",
                "Unexpected Claude log response"
            );
            let body = log_body(
                content[0]["text"]
                    .as_str()
                    .context("Missing Claude log text")?,
            )?;
            ensure!(
                body["status"] == 200,
                "Claude log unavailable. Check sign-in and session access"
            );
            let header: Value =
                serde_json::from_str(body["json"].as_str().context("Missing Claude log header")?)?;
            ensure!(
                header["session_id"] == id,
                "Claude log belongs to another session"
            );
            ensure!(
                header["truncated"] != true && body["truncated"] != true,
                "Incomplete Claude log"
            );
            let shown = header["events_shown"]
                .as_u64()
                .context("Missing Claude event count")?;
            pages.push(parse_page(
                body["summary"]
                    .as_str()
                    .context("Missing Claude log summary")?,
                shown,
            )?);
            match header.get("next_cursor") {
                Some(Value::Null) if header["has_more"] != true => break,
                Some(Value::String(cursor))
                    if !cursor.is_empty()
                        && cursor.len() <= 4096
                        && cursors.len() < 1024
                        && cursors.insert(cursor.clone()) =>
                {
                    args["cursor"] = json!(cursor)
                }
                _ => bail!("Invalid or repeated Claude log cursor"),
            }
        }
        transcript(pages, id)
    }
}

// JavaScript slice can split an astral character at the clipping boundary.
// JSON.stringify escapes the lone high surrogate, which serde_json rejects.
// Replace just that code unit as in condensed(), leaving literal escapes intact.
fn log_body(text: &str) -> Result<Value> {
    match serde_json::from_str(text) {
        Ok(body) => Ok(body),
        Err(error) => {
            let mut repaired = String::new();
            let mut start = 0;
            for (end, _) in text.match_indices("… [+") {
                let prefix = &text[..end];
                let Some(escape) = prefix.get(end.saturating_sub(6)..) else {
                    continue;
                };
                if let Some(hex) = escape.strip_prefix(r"\u")
                    && hex.len() == 4
                    && matches!(u16::from_str_radix(hex, 16), Ok(0xd800..=0xdbff))
                    && prefix[..end - 6]
                        .bytes()
                        .rev()
                        .take_while(|&b| b == b'\\')
                        .count()
                        .is_multiple_of(2)
                {
                    repaired.push_str(&text[start..end - 6]);
                    repaired.push(char::REPLACEMENT_CHARACTER);
                    start = end;
                }
            }
            if start == 0 {
                return Err(error.into());
            }
            repaired.push_str(&text[start..]);
            Ok(serde_json::from_str(&repaired)?)
        }
    }
}

fn transcript(pages: Vec<Vec<Event>>, id: &str) -> Result<Vec<Value>> {
    // Cursor pages walk backwards, but each page is in display order.
    // Stable sorting preserves that order for ties even across a page break.
    let mut events: Vec<_> = pages.into_iter().rev().flatten().collect();
    events.sort_by_key(|e| e.at);
    let mut raw: Vec<Value> = vec![];
    let mut occurrences = HashMap::new();
    let mut queued = VecDeque::new();
    let mut active = false;
    let mut setup_error = None;
    let mut interrupted = false;
    let mut last_time = None;
    for e in events {
        if last_time != Some(e.at) {
            occurrences.clear();
            last_time = Some(e.at);
        }
        let Some(mut event) = e.message(&mut occurrences)? else {
            continue;
        };
        // If a result immediately follows the interruption marker, it
        // still belongs to the interrupted turn.
        if interrupted && event["type"] == "result" {
            interrupted = false;
            continue;
        }
        interrupted = false;
        match event["type"].as_str() {
            Some("user") if active => {
                if matches!(
                    event["text"].as_str(),
                    Some(
                        "[Request interrupted by user]"
                            | "[Request interrupted by user for tool use]"
                    )
                ) {
                    event["type"] = json!("result");
                    event["interrupted"] = json!(true);
                    interrupted = true;
                    setup_error = None;
                } else {
                    // Claude can acknowledge a queued prompt before the
                    // running turn's final messages. Only a result starts
                    // the next turn. A refresh replays still-pending prompts.
                    queued.push_back(event);
                    continue;
                }
            }
            Some("setup_error") => {
                event["type"] = json!("result");
                if raw.is_empty() || raw.last().is_some_and(|e| e["type"] == "user") {
                    setup_error = Some(event);
                }
                continue;
            }
            Some("assistant" | "result") => setup_error = None,
            _ => {}
        }
        active = event["type"] != "result";
        raw.push(event);
        if !active && let Some(next) = queued.pop_front() {
            raw.push(next);
            active = true;
        }
    }
    if let Some(failed) = setup_error {
        raw.push(failed);
    }
    for (sequence, event) in raw.iter_mut().enumerate() {
        event["sequence_num"] = json!(sequence);
    }
    let mut body = json!({"ok":true,"session_id":id});
    body["raw"] = Value::Array(raw);
    claude_turns(body, id)
}

struct Event {
    at: chrono::DateTime<chrono::FixedOffset>,
    line: String,
}

// Do not interpret a quoted "result:" in a message as completion. Count
// timestamped records against the independent header, including setup events.
fn parse_page(summary: &str, shown: u64) -> Result<Vec<Event>> {
    let mut out = vec![];
    for line in summary.lines() {
        if let Some((stamp, value)) = line.strip_prefix('[').and_then(|s| s.split_once("] "))
            && let Ok(at) = chrono::DateTime::parse_from_rfc3339(stamp)
        {
            out.push(Event {
                at,
                line: value.to_owned(),
            });
        } else if let Some(event) = out.last_mut() {
            event.line.push('\n');
            event.line.push_str(line);
        }
    }
    ensure!(
        out.len() as u64 == shown,
        "Incomplete or ambiguous Claude log page"
    );
    Ok(out)
}

impl Event {
    fn message(self, occurrences: &mut HashMap<[u8; 32], usize>) -> Result<Option<Value>> {
        let stamp = self.at.to_rfc3339();
        let mut msg = if let Some(text) = self.line.strip_prefix("user: ") {
            json!({"type":"user","text":text})
        } else if let Some(text) = self.line.strip_prefix("assistant: ") {
            json!({"type":"assistant","text":text})
        } else if let Some(detail) = self.line.strip_prefix("env[fatal]: ").or_else(|| {
            self.line.strip_prefix("env[error]: ").filter(|detail| {
                [
                    "Setup failed",
                    "Environment setup failed",
                    "Provisioning failed",
                    "Failed to provision",
                ]
                .iter()
                .any(|prefix| detail.starts_with(prefix))
            })
        }) {
            json!({"type":"setup_error","is_error":true,"result":detail})
        } else if let Some(result) = self.line.strip_prefix("result: ") {
            let (state, detail) = result.split_once(" — ").unwrap_or((result, ""));
            let failed = match state.split_ascii_whitespace().nth(1) {
                Some("is_error=true") => true,
                Some("is_error=false") => false,
                _ => bail!("Unrecognized Claude result status"),
            };
            // A successful result repeats an abbreviated copy of the reply.
            let mut value = json!({"type":"result","is_error":failed});
            if failed && !detail.is_empty() {
                value["result"] = json!(detail);
            }
            if let Some(ms) = state
                .split_ascii_whitespace()
                .find_map(|word| {
                    word.strip_prefix("duration=")?
                        .strip_suffix('s')?
                        .parse::<u64>()
                        .ok()
                })
                .and_then(|s| s.checked_mul(1000))
            {
                value["duration_ms"] = json!(ms);
            }
            value
        } else {
            // Provisioning and abbreviated tool traces are not assistant replies.
            return Ok(None);
        };
        msg["created_at"] = json!(stamp);
        // Equal lines at the same instant can be distinct messages. Number
        // them oldest first so the ids survive page boundaries moving.
        let hash = Sha256::digest(self.line.as_bytes());
        let mut key = format!("{stamp}:{hash:x}");
        let count = occurrences.entry(hash.into()).or_default();
        if *count > 0 {
            key.push_str(&format!(":{count}"));
        }
        *count += 1;
        msg["event_id"] = json!(key);
        Ok(Some(msg))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloud_log_matches_multiline_and_clipped_prompts_only_for_mcp() {
        let mut cfg = Config {
            claude_cli: Some("cli".into()),
            ..Default::default()
        };
        let message = format!("first\n\n{}  end", "a".repeat(1000));
        let prefix = "a".repeat(994);
        assert_eq!(
            cfg.logged_prompt(Provider::Claude, &message),
            format!("first {prefix}… [+10 chars]")
        );
        assert_eq!(cfg.logged_prompt(Provider::Codex, &message), message);
        cfg.claude = Some("raw".into());
        assert_eq!(cfg.logged_prompt(Provider::Claude, &message), message);
    }

    fn page(entries: &[&str]) -> Vec<Event> {
        let summary = entries
            .iter()
            .map(|entry| format!("[2026-12-26T01:00:00Z] {entry}"))
            .collect::<Vec<_>>()
            .join("\n");
        parse_page(&summary, entries.len() as u64).unwrap()
    }

    #[test]
    fn cloud_log_keeps_ties_in_display_order_and_repeated_lines_distinct() {
        let first = ["user: go", "assistant: Done."];
        let second = ["assistant: Done.", "result: success is_error=false"];
        let split = transcript(vec![page(&second), page(&first)], "session_test").unwrap();
        let whole = transcript(vec![page(&[first, second].concat())], "session_test").unwrap();
        assert_eq!(split, whole);
        assert_eq!(split.len(), 1);
        assert_eq!(split[0]["status"], "completed");
        let items = split[0]["items"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["type"], "userMessage");
        assert_eq!(items[1]["text"], "Done.");
        assert_eq!(items[2]["text"], "Done.");
        assert_ne!(items[1]["id"], items[2]["id"]);
    }

    #[test]
    fn cloud_log_matches_js_whitespace_and_split_surrogate_at_the_clip() {
        assert_eq!(condensed("\u{feff}a\u{85}b\u{feff}\tc ", 99), "a\u{85}b c");
        let prefix = "a".repeat(999);
        let clipped = condensed(&format!("{prefix}𐐀!"), 1000);
        let text = format!(
            r#"{{"summary":"{prefix}\ud801… [+2 chars]","literal":"\\ud801… [+2 chars]"}}"#
        );
        let body = log_body(&text).unwrap();
        assert_eq!(body["summary"], clipped);
        assert_eq!(body["literal"], r"\ud801… [+2 chars]");
        assert!(log_body(r#"{"summary":"\ud801 unrelated"}"#).is_err());
    }

    #[tokio::test]
    async fn cloud_log_keeps_live_text_and_omissions_after_import_timeout() {
        let user = condensed(&"u".repeat(1024), 1000);
        let reply = condensed(&"a".repeat(2010), 2000);
        let events = page(&[
            &format!("user: {user}"),
            "assistant: One line",
            &format!("assistant: {reply}"),
            "result: success is_error=false",
        ]);
        let mut turns = transcript(vec![events], "session_test").unwrap();
        try_import(TokioInstant::now(), std::future::pending()).await;
        mark_previews(&mut turns);
        let items = &turns[0]["items"];
        assert_eq!(items[0]["truncated"], true);
        assert_eq!(items[0]["omittedChars"], 24);
        assert_eq!(items[0]["content"][0]["text"], user);
        assert_eq!(items[1]["formatting"], "flattened");
        assert!(items[1].get("truncated").is_none());
        assert_eq!(items[2]["formatting"], "flattened");
        assert_eq!(items[2]["text"], reply);
        assert_eq!(items[2]["truncated"], true);
        assert_eq!(items[2]["omittedChars"], 10);
    }

    #[test]
    fn cloud_log_waits_for_results_before_starting_queued_turns() {
        let pending = [
            "user: first",
            "assistant: part",
            "user: second",
            "assistant: rest",
        ];
        let turns = transcript(vec![page(&pending)], "session_test").unwrap();
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0]["status"], "inProgress");
        assert_eq!(turns[0]["items"][2]["text"], "rest");
        let done = page(&[
            "result: success is_error=false",
            "assistant: two",
            "result: error_during_execution is_error=true — failed",
        ]);
        let turns = transcript(vec![done, page(&pending)], "session_test").unwrap();
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0]["status"], "completed");
        assert_eq!(turns[1]["items"][0]["content"][0]["text"], "second");
        assert_eq!(turns[1]["items"][1]["text"], "two");
        assert_eq!(turns[1]["items"].as_array().unwrap().len(), 2);
        assert_eq!(turns[1]["error"]["message"], "failed");
    }

    #[test]
    fn cloud_log_interruption_and_terminal_setup_failures_end_only_the_active_turn() {
        for trailing in [vec![], vec!["result: error_during_execution is_error=true"]] {
            let turn = page(&["user: run", "user: [Request interrupted by user]"]);
            let turns = transcript(vec![page(&trailing), turn], "session_test").unwrap();
            assert_eq!(turns.len(), 1);
            assert_eq!(turns[0]["status"], "interrupted");
            assert_eq!(turns[0]["items"].as_array().unwrap().len(), 1);
        }
        let startup = ["user: run", "env[error]: Setup failed: no environment"];
        let turns = transcript(vec![page(&startup)], "session_test").unwrap();
        assert_eq!(turns[0]["status"], "failed");
        assert_eq!(turns[0]["error"]["message"], "Setup failed: no environment");
        let retry = page(&["assistant: retry worked", "result: success is_error=false"]);
        let turns = transcript(vec![retry, page(&startup)], "session_test").unwrap();
        assert_eq!(turns[0]["status"], "completed");
        assert!(turns[0]["error"].is_null());
    }
}
