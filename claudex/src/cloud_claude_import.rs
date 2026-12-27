//! Restore original reply text from a local Claude Code teleport. The live
//! account must first authorize the cloud read. The log controls ordering,
//! identity and completion. Never publish local follow-ups or attachments.
#[path = "cloud_teleport.rs"]
mod teleport;
use super::*;
use std::{
    fs,
    io::{BufRead, BufReader, Read},
    time::SystemTime,
};

#[derive(Default)]
pub(super) struct Imports {
    manual: Transcript,
    automatic: Transcript,
}

#[derive(Default)]
struct Transcript {
    session: String,
    files: Arc<Vec<Candidate>>,
    messages: Vec<(String, String)>,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Candidate {
    modified: SystemTime,
    size: u64,
    path: PathBuf,
}

impl Imports {
    pub(super) async fn restore(&mut self, repo: &Path, id: &str, turns: &mut [Value]) {
        let Ok(source) = crate::native_profile::Source::current() else {
            return;
        };
        let Ok(repo) = tokio::fs::canonicalize(repo).await else {
            return;
        };
        self.manual.restore(&source.config, &repo, id, turns).await;
    }
}

impl Transcript {
    async fn restore(&mut self, config: &Path, cwd: &Path, id: &str, turns: &mut [Value]) {
        // Appending to a JSONL changes neither directory mtime nor item count.
        // Re-stat files, but only parse headers and bodies on a change.
        let previous = (self.session == id).then(|| self.files.clone());
        let session = id.to_owned();
        let projects = config.join("projects");
        let project = project_key(cwd);
        let scan = tokio::task::spawn_blocking(move || {
            let files = candidates(&projects, &project);
            if previous.as_deref() == Some(&files) {
                return None;
            }
            let messages = find_import(&files, &session);
            Some(Self {
                session,
                files: Arc::new(files),
                messages,
            })
        })
        .await;
        match scan {
            Ok(Some(new)) => *self = new,
            Ok(None) => {}
            Err(_) => return,
        }
        restore_text(turns, &self.messages);
    }
}

fn project_key(cwd: &Path) -> String {
    // Claude replaces each non-ASCII-alphanumeric JS code unit, including
    // both halves of a surrogate pair.
    cwd.to_string_lossy()
        .encode_utf16()
        .map(|unit| {
            u8::try_from(unit)
                .ok()
                .filter(u8::is_ascii_alphanumeric)
                .map_or('-', char::from)
        })
        .collect()
}

fn candidates(projects: &Path, project: &str) -> Vec<Candidate> {
    let mut dirs = vec![projects.join(project)];
    // Long project names carry a runtime-specific hash. Look up the native
    // suffix by prefix and still require an exact remote session URL below.
    if project.len() > 200 {
        let prefix = format!("{}-", &project[..200]);
        for entry in fs::read_dir(projects).into_iter().flatten().flatten() {
            if entry.file_name().to_str().is_some_and(|name| {
                name != project
                    && name.strip_prefix(&prefix).is_some_and(|hash| {
                        !hash.is_empty() && hash.bytes().all(|b| b.is_ascii_alphanumeric())
                    })
            }) {
                dirs.push(entry.path());
            }
        }
    }
    let mut files = vec![];
    for dir in dirs {
        if !fs::symlink_metadata(&dir).is_ok_and(|m| m.is_dir()) {
            continue;
        }
        files.extend(
            fs::read_dir(dir)
                .into_iter()
                .flatten()
                .flatten()
                .filter_map(|entry| {
                    let path = entry.path();
                    let uuid = path.file_stem()?.to_str()?;
                    if path.extension()? != "jsonl" || uuid::Uuid::parse_str(uuid).is_err() {
                        return None;
                    }
                    let meta = entry.metadata().ok()?;
                    if !meta.is_file() {
                        return None;
                    }
                    Some(Candidate {
                        modified: meta.modified().ok()?,
                        size: meta.len(),
                        path,
                    })
                }),
        );
    }
    files.sort_unstable_by(|a, b| b.cmp(a));
    files
}

// The CLI can have many sessions for a project. Inspect only the small
// provenance header until a native import is found, newest files first.
fn find_import(files: &[Candidate], id: &str) -> Vec<(String, String)> {
    let mut budget = MAX_FRAME * 2;
    for file in files {
        if budget < 4096 {
            break;
        }
        if let Some(messages) = imported_messages(&file.path, id, &mut budget) {
            return messages;
        }
    }
    vec![]
}

fn imported_messages(path: &Path, id: &str, budget: &mut usize) -> Option<Vec<(String, String)>> {
    let local = path.file_stem()?.to_str()?;
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path).ok()?;
    let size = usize::try_from(file.metadata().ok()?.len()).ok()?;
    let mut reader = BufReader::with_capacity(4096, file.take(*budget as u64));
    let header = reader.fill_buf().ok()?;
    *budget -= header.len();
    let imported = header
        .split(|c| *c == b'\n')
        .filter_map(|line| serde_json::from_slice::<Value>(line).ok())
        .any(|r| {
            r["type"] == "derived-from"
                && r["sessionId"] == local
                && r["sessions"].as_array().is_some_and(|sources| {
                    sources
                        .iter()
                        .any(|s| s["via"] == "teleport" && s["type"] == "claude_code_session")
                })
        });
    if !imported {
        return None;
    }
    *budget = budget.checked_sub(size.saturating_sub(header.len()))?;
    let url = format!("https://claude.ai/code/{id}");
    let mut matched = false;
    let mut messages = vec![];
    for line in reader.lines() {
        let r: Value = serde_json::from_str(&line.ok()?).ok()?;
        if r["remoteSourced"] != true
            || r["sessionId"] != local
            || r["isSidechain"] == true
            || r["isMeta"] == true
        {
            continue;
        }
        if r["type"] == "attachment" && r["attachment"]["type"] == "remote_session_change" {
            if r["attachment"]["url"] != url {
                return None;
            }
            matched = true;
        }
        if r["type"] != "assistant" || r["message"]["role"] != "assistant" {
            continue;
        }
        for block in r["message"]["content"].as_array()? {
            if block["type"] == "text"
                && let Some(text) = block["text"].as_str().filter(|s| !s.trim().is_empty())
            {
                messages.push((condensed(text, 2000), text.to_owned()));
            }
        }
    }
    (matched && !messages.is_empty()).then_some(messages)
}

fn restore_text(turns: &mut [Value], messages: &[(String, String)]) {
    if messages.is_empty() {
        return;
    }
    // Compaction can remove earlier messages. Only align unique summaries
    // in chronological order. Equal prefixes and omitted lengths do not
    // prove which of two different tails belongs to a given turn.
    let mut native = HashMap::new();
    for (index, (summary, _)) in messages.iter().enumerate() {
        native
            .entry(summary.as_str())
            .and_modify(|v| *v = None)
            .or_insert(Some(index));
    }
    let mut matches = Vec::new();
    let mut repeated = HashSet::new();
    let mut seen = HashSet::new();
    for (t, turn) in turns.iter().enumerate() {
        for (i, item) in turn["items"].as_array().into_iter().flatten().enumerate() {
            if item["type"] != "agentMessage" {
                continue;
            }
            let Some(text) = item["text"].as_str() else {
                continue;
            };
            let summary;
            let key = if item["source"] == "claudeImport" {
                summary = condensed(text, 2000);
                &summary
            } else {
                text
            };
            if let Some(&Some(index)) = native.get(key) {
                if !seen.insert(index) {
                    repeated.insert(index);
                }
                matches.push((t, i, index));
            }
        }
    }
    matches.retain(|(_, _, index)| !repeated.contains(index));
    if matches.windows(2).any(|pair| pair[0].2 >= pair[1].2) {
        return;
    }
    for (t, i, index) in matches {
        let item = &mut turns[t]["items"][i];
        if item["source"] != "claudeImport" {
            item["text"] = json!(messages[index].1);
            item["source"] = json!("claudeImport");
        }
    }
}

pub(super) fn omitted_chars(text: &str, limit: usize) -> Option<u64> {
    let (prefix, n) = text.strip_suffix(" chars]")?.rsplit_once("… [+")?;
    if prefix.encode_utf16().count() != limit
        || n.starts_with('0')
        || !n.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    n.parse().ok()
}

fn omitted(item: &Value) -> Option<u64> {
    if item["type"] != "agentMessage" || item["source"] == "claudeImport" {
        return None;
    }
    omitted_chars(item["text"].as_str()?, 2000)
}

pub(super) fn flag_shortened(turns: &mut [Value]) {
    for turn in turns {
        for item in turn["items"].as_array_mut().into_iter().flatten() {
            if let Some(omitted) = omitted(item) {
                item["truncated"] = json!(true);
                item["omittedChars"] = json!(omitted);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloud_import_only_restores_matching_remote_text_and_marks_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let local = uuid::Uuid::new_v4().to_string();
        let path = dir.path().join(format!("{local}.jsonl"));
        let text = "record 1\n  record 2\n".repeat(500) + "last";
        let summary = condensed(&text, 2000);
        let mut records = vec![
            json!({"type":"derived-from","sessionId":local,"sessions":[{"type":"claude_code_session","via":"teleport"}]}),
            json!({"type":"attachment","sessionId":local,"remoteSourced":true,"attachment":{"type":"remote_session_change","url":"https://claude.ai/code/session_test"}}),
        ];
        for (remote, body) in [(true, text.as_str()), (false, "local secret")] {
            records.push(
                json!({"type":"assistant","sessionId":local,"remoteSourced":remote,
                "message":{"role":"assistant","content":[{"type":"text","text":body}]}}),
            );
        }
        fs::write(
            &path,
            records
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .unwrap();
        let files = candidates(dir.path(), "");
        assert!(find_import(&files, "session_wrong").is_empty());
        let found = find_import(&files, "session_test");
        assert_eq!(found.len(), 1);
        let other = condensed(&"z".repeat(2048), 2000);
        let mut turns = vec![
            json!({"items":[{"type":"agentMessage","text":summary},{"type":"agentMessage","text":other}]}),
        ];
        restore_text(&mut turns, &found);
        flag_shortened(&mut turns);
        assert_eq!(turns[0]["items"][0]["text"], text);
        assert!(turns[0]["items"][0]["truncated"].is_null());
        assert_eq!(turns[0]["items"][1]["truncated"], true);
        assert_eq!(turns[0]["items"][1]["text"], other);
        let mut changed = vec![json!({"items":[{"type":"agentMessage","text":"different"}]})];
        restore_text(&mut changed, &found);
        assert_eq!(changed[0]["items"][0]["text"], "different");
    }

    #[test]
    fn cloud_import_matches_unique_surviving_replies_and_rejects_reordered_or_ambiguous_text() {
        let full = "a".repeat(2000) + "tail";
        let summary = condensed(&full, 2000);
        let item = |text: &str| json!({"type":"agentMessage","text":text});
        let mut turns = vec![
            json!({"status":"failed","items":[item("lost before compaction")]}),
            json!({"status":"completed","items":[item("first"),item(&summary)]}),
        ];
        let messages = vec![
            ("first".to_string(), " first ".to_string()),
            (summary.clone(), full.clone()),
        ];
        let mut reordered = turns.clone();
        restore_text(&mut reordered, &[messages[1].clone(), messages[0].clone()]);
        assert_eq!(reordered, turns);
        restore_text(&mut turns, &messages);
        assert_eq!(turns[1]["items"][1]["text"], full);
        let mut duplicate = vec![json!({"items":[item(&summary),item(&summary)]})];
        let original = duplicate.clone();
        restore_text(&mut duplicate, &messages);
        assert_eq!(duplicate, original);
        let other = "a".repeat(2000) + "next";
        let mut one = vec![json!({"items":[item(&summary)]})];
        let original = one.clone();
        restore_text(&mut one, &[messages[1].clone(), (summary, other)]);
        assert_eq!(one, original);
        assert_eq!(omitted_chars("literal… [+9 chars]", 2000), None);
    }

    #[tokio::test]
    async fn cloud_import_rechecks_growing_native_file_in_long_unicode_project() {
        use std::io::Write;
        let root = tempfile::tempdir().unwrap();
        let cwd = PathBuf::from(format!("/a\u{1d11e}/{}", "x".repeat(240)));
        let project = project_key(&cwd);
        assert!(project.starts_with("-a---x"));
        let dir = root
            .path()
            .join("projects")
            .join(format!("{}-abc123", &project[..200]));
        fs::create_dir_all(&dir).unwrap();
        let local = uuid::Uuid::new_v4().to_string();
        let mut file = fs::File::create(dir.join(format!("{local}.jsonl"))).unwrap();
        writeln!(file,"{}",json!({"type":"derived-from","sessionId":local,"sessions":[{"type":"claude_code_session","via":"teleport"}]})).unwrap();
        writeln!(file,"{}",json!({"type":"attachment","sessionId":local,"remoteSourced":true,"attachment":{"type":"remote_session_change","url":"https://claude.ai/code/session_test"}})).unwrap();
        let mut turns = vec![json!({"items":[{"type":"agentMessage","text":"line two"}]})];
        let mut cache = Transcript::default();
        cache
            .restore(root.path(), &cwd, "session_test", &mut turns)
            .await;
        assert!(turns[0]["items"][0].get("source").is_none());
        writeln!(file,"{}",json!({"type":"assistant","sessionId":local,"remoteSourced":true,"message":{"role":"assistant","content":[{"type":"text","text":"line\n  two"}]}})).unwrap();
        cache
            .restore(root.path(), &cwd, "session_test", &mut turns)
            .await;
        assert_eq!(turns[0]["items"][0]["text"], "line\n  two");
    }
}
