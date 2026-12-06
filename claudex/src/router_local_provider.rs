//! Self-hosted model selection stays on genuine Codex; facade routing is unchanged.
use super::*;
use crate::local_provider::{Config, PROVIDER};
use crate::translate::normalize_visualization;
use serde::Deserialize;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::os::unix::fs::OpenOptionsExt;

pub(super) struct Replacement {
    public_id: String,
    old_native_id: String,
    request: Value,
    fresh: FreshThread,
    pub(super) started: Option<Value>,
}

impl Router {
    pub(super) fn refresh_local_provider_routing(&mut self) {
        if let Some(local_provider) = &mut self.local_provider
            && let Err(e) = local_provider.refresh_threads()
        {
            note!("Could not refresh shared self-hosted thread routing: {e:#}");
        }
    }
    pub(super) fn local_provider_model(&self, id: &str) -> bool {
        self.local_provider
            .as_ref()
            .is_some_and(|local_provider| local_provider.config.model(id).is_some())
            && !self.local_provider_conflicts.contains(id)
            && self.acp_model_side(id).is_none()
    }

    fn saved_local_provider_model(&self, thread: &str) -> Option<&str> {
        self.local_provider
            .as_ref()?
            .threads
            .get(thread)
            .map(|route| route.model.as_str())
            .filter(|model| self.local_provider_model(model))
    }

    pub(super) fn request_local_provider_models(&mut self) {
        let Some(local_provider) = &self.local_provider else {
            return;
        };
        if self.local_provider_refreshing {
            return;
        }
        let Some(events) = self.events.clone() else {
            return;
        };
        let config = local_provider.config.clone();
        self.local_provider_refreshing = true;
        tokio::spawn(async move {
            let result = config.refresh().await.map_err(|e| format!("{e:#}"));
            let _ = events.send(Input::LocalProviderModels(result)).await;
        });
    }

    pub(super) fn local_provider_models_received(&mut self, result: Result<Config, String>) {
        self.local_provider_refreshing = false;
        match (self.local_provider.as_mut(), result) {
            (Some(local_provider), Ok(config)) => match config.write(&local_provider.root) {
                Ok(()) => local_provider.config = config,
                Err(e) => note!("Could not refresh self-hosted model metadata: {e:#}"),
            },
            (_, Err(e)) => {
                note!("self-hosted discovery failed; retaining saved model metadata: {e}")
            }
            _ => {}
        }
        self.finish_merges();
    }

    pub(super) fn apply_local_provider_settings(&self, message: &mut Value) -> Result<()> {
        if !matches!(
            message["method"].as_str(),
            Some("thread/start" | "thread/resume" | "thread/fork")
        ) {
            return Ok(());
        }
        let Some(local_provider) = &self.local_provider else {
            return Ok(());
        };
        let params = &mut message["params"];
        let thread = params["threadId"].as_str();
        let owned = thread.is_some_and(|id| local_provider.owns(id));
        let requested = selected_model(params);
        let selected = requested.is_some_and(|model| self.local_provider_model(model));
        if owned || selected || params["modelProvider"] == PROVIDER {
            if owned
                && requested.is_none()
                && let Some(model) = thread.and_then(|id| self.saved_local_provider_model(id))
            {
                // Native Codex can pick its config's GPT default on resume
                // even though the thread's provider stays local.
                params["model"] = json!(model);
            }
            local_provider.config.apply(&local_provider.root, params)?;
        }
        Ok(())
    }

    /// The native provider is immutable. Only a prewarm known to have no turns
    /// can be recreated; its public id remains stable for the desktop.
    pub(super) fn route_local_provider_selection(&mut self, thread: &str, message: &Value) -> bool {
        let Some(local_provider) = &self.local_provider else {
            return false;
        };
        let owned = local_provider.owns(thread);
        let method = message["method"].as_str().unwrap_or("");
        if matches!(method, "thread/resume" | "thread/fork")
            && !self.local_provider_checked.contains(thread)
            && !self.fresh.contains_key(thread)
            && (!owned || self.saved_local_provider_model(thread).is_none())
        {
            self.block_thread(thread, Block::LocalProvider);
            self.internal_request(
                Side::Codex,
                "thread/read",
                json!({"threadId":thread}),
                Continuation::LocalProviderProbe {
                    thread_id: thread.into(),
                    request: message.clone(),
                },
            );
            return true;
        }
        let Some(model) = selected_model(&message["params"]) else {
            return false;
        };
        // Claude/ACP selections must retain the router's existing adoption path.
        if self.model_side(model) != Some(Side::Codex) {
            return false;
        }
        let selected = self.local_provider_model(model);
        if selected == owned {
            return false;
        }
        if matches!(method, "thread/settings/update" | "turn/start")
            && self.fresh.contains_key(thread)
        {
            let fresh = self.fresh[thread].clone();
            let replacement = Replacement {
                public_id: thread.into(),
                old_native_id: local_provider.native_id(thread).into(),
                request: message.clone(),
                fresh,
                started: None,
            };
            let mut params = replacement.fresh.params.clone();
            params["model"] = json!(model);
            // The saved start payload predates self-hosted provider injection. An explicit
            // provider echoed by the renderer must not pin a GPT selection to a local provider.
            params["modelProvider"] = json!(if selected {
                PROVIDER
            } else {
                &self.codex_provider
            });
            if selected
                && let Err(e) = local_provider
                    .config
                    .apply(&local_provider.root, &mut params)
            {
                self.send_client(error(message["id"].clone(), e.to_string()));
                return true;
            }
            self.block_thread(thread, Block::LocalProvider);
            self.local_provider_replacing += 1;
            self.internal_request(
                Side::Codex,
                "thread/start",
                params,
                Continuation::LocalProviderStart {
                    replacement: Box::new(replacement),
                },
            );
        } else {
            self.send_client(error(message["id"].clone(),
                "This chat keeps its original model provider; start a new chat to switch between self-hosted models and GPT"));
        }
        true
    }

    pub(super) fn local_provider_start_received(
        &mut self,
        mut replacement: Box<Replacement>,
        result: Result<Value, Value>,
    ) {
        match result {
            Ok(result) if result["thread"]["id"].is_string() => {
                let native = result["thread"]["id"].clone();
                replacement.started = Some(result);
                if replacement
                    .fresh
                    .settings
                    .as_object()
                    .is_some_and(|settings| !settings.is_empty())
                {
                    let mut params = replacement.fresh.settings.clone();
                    params["threadId"] = native;
                    params["model"] = json!(selected_model(&replacement.request["params"]));
                    self.internal_request(
                        Side::Codex,
                        "thread/settings/update",
                        params,
                        Continuation::LocalProviderSettings { replacement },
                    );
                } else {
                    self.local_provider_restore_metadata(replacement);
                }
            }
            Ok(_) => self.local_provider_replacement_failed(
                replacement,
                json!({"code":-32603,"message":"Codex returned no replacement thread identity"}),
            ),
            Err(e) => self.local_provider_replacement_failed(replacement, e),
        }
    }

    pub(super) fn local_provider_restore_metadata(&mut self, replacement: Box<Replacement>) {
        let metadata = &replacement.fresh.metadata;
        if metadata.get("projectId").is_some_and(|id| !id.is_null()) {
            let native = &replacement.started.as_ref().unwrap()["thread"]["id"];
            self.internal_request(
                Side::Codex,
                "thread/metadata/update",
                json!({"threadId":native,"projectId":metadata["projectId"]}),
                Continuation::LocalProviderMetadata { replacement },
            );
        } else {
            self.local_provider_replacement_ready(replacement);
        }
    }

    pub(super) fn local_provider_replacement_ready(&mut self, replacement: Box<Replacement>) {
        let result = replacement.started.as_ref().unwrap();
        let native = result["thread"]["id"].as_str().unwrap();
        let provider = result["modelProvider"]
            .as_str()
            .or_else(|| result["thread"]["modelProvider"].as_str())
            .unwrap_or(&self.codex_provider);
        let model = selected_model(&replacement.request["params"]).unwrap();
        if let Err(e) = self.local_provider.as_mut().unwrap().replace(
            &replacement.public_id,
            &replacement.old_native_id,
            native,
            model,
            provider,
        ) {
            self.local_provider_replacement_failed(
                replacement,
                json!({"code":-32603,"message":format!("Could not save self-hosted routing: {e:#}")}),
            );
            return;
        }
        let mut fresh = replacement.fresh;
        fresh.metadata = result["thread"].clone();
        self.local_provider
            .as_ref()
            .unwrap()
            .to_public(&mut fresh.metadata);
        self.fresh.insert(replacement.public_id.clone(), fresh);
        self.threads
            .insert(replacement.public_id.clone(), Side::Codex);
        self.local_provider_checked
            .insert(replacement.public_id.clone());
        self.local_provider_discarded
            .insert(replacement.old_native_id.clone());
        // Use the old native id directly; the public id now names its replacement.
        self.local_provider_unsubscribe_native(&replacement.old_native_id);
        self.local_provider_replacing -= 1;
        self.local_provider_flush_notifications();
        self.forward(Side::Codex, replacement.request);
        self.unblock_thread(&replacement.public_id, Block::LocalProvider);
    }

    pub(super) fn local_provider_replacement_failed(
        &mut self,
        replacement: Box<Replacement>,
        failure: Value,
    ) {
        if let Some(started) = &replacement.started
            && let Some(id) = started["thread"]["id"].as_str()
        {
            self.local_provider_discarded.insert(id.to_owned());
            self.local_provider_unsubscribe_native(id);
        }
        self.local_provider_replacing -= 1;
        self.local_provider_flush_notifications();
        self.send_client(json!({"id":replacement.request["id"],"error":failure}));
        self.unblock_thread(&replacement.public_id, Block::LocalProvider);
    }

    fn local_provider_unsubscribe_native(&mut self, native: &str) {
        let id = format!("{INTERNAL_ID}{}", self.next_internal);
        self.next_internal += 1;
        self.internal
            .insert(id.clone(), (Side::Codex, Continuation::Ignore));
        if self
            .codex
            .try_send(json!({"id":id,"method":"thread/unsubscribe","params":{"threadId":native}}))
            .is_err()
        {
            self.internal.remove(&id);
        }
    }

    /// Buffer starts until their native ids are available for durable aliasing.
    /// Other chats keep running while the one prewarm completes its transaction.
    pub(super) fn local_provider_incoming(&mut self, message: &mut Value) -> bool {
        if self.local_provider.is_none() {
            return true;
        }
        let ids = thread_ids(message);
        if ids
            .iter()
            .any(|id| self.local_provider_discarded.contains(id))
        {
            return false;
        }
        if self.local_provider_replacing > 0 && message["method"] == "thread/started" {
            self.local_provider_notifications.push(message.clone());
            return false;
        }
        if self.local_provider_replacing > 0
            && message["method"].is_string()
            && ids.iter().any(|id| {
                self.local_provider_notifications
                    .iter()
                    .any(|m| thread_ids(m).contains(id))
            })
        {
            self.local_provider_notifications.push(message.clone());
            return false;
        }
        let provider = self.local_provider.as_ref().unwrap();
        provider.to_public(message);
        if message["params"]["threadId"]
            .as_str()
            .is_some_and(|thread| provider.owns(thread))
        {
            // Match the facade's behavior: stream text as received, then
            // repair the complete reference when the Desktop receives the item.
            match message["method"].as_str() {
                Some("item/completed") => {
                    if let Some(item) = message.pointer_mut("/params/item") {
                        normalize_item_visualizations(item);
                    }
                }
                Some("turn/completed") => {
                    normalize_turn_visualizations(&mut message["params"]["turn"])
                }
                Some("thread/settings/updated") => {
                    let params = &message["params"];
                    if let (Some(thread), Some(model)) = (
                        params["threadId"].as_str(),
                        params["threadSettings"]["model"].as_str(),
                    ) && self.local_provider_model(model)
                        && let Err(e) = self.remember_local_provider_model(thread, model)
                    {
                        note!("Could not save self-hosted model selection: {e:#}");
                    }
                }
                _ => {}
            }
        }
        true
    }

    /// Codex persists the model's original answer. Repair the display copy on
    /// historical reads too, including the Desktop's paginated history APIs.
    pub(super) fn normalize_local_provider_history(
        &self,
        forwarded: &Forwarded,
        result: &mut Value,
    ) {
        match forwarded.method.as_str() {
            "thread/read" | "thread/resume" | "thread/fork"
                if result["thread"]["modelProvider"] == PROVIDER
                    || result["modelProvider"] == PROVIDER =>
            {
                for path in ["/thread/turns", "/initialTurnsPage/data"] {
                    for turn in result
                        .pointer_mut(path)
                        .and_then(Value::as_array_mut)
                        .into_iter()
                        .flatten()
                    {
                        normalize_turn_visualizations(turn);
                    }
                }
            }
            "thread/turns/list"
            | "thread/items/list"
            | "thread/items/read"
            | "thread/timeline/list"
                if forwarded.params["threadId"].as_str().is_some_and(|thread| {
                    self.local_provider
                        .as_ref()
                        .is_some_and(|provider| provider.owns(thread))
                }) =>
            {
                for entry in result
                    .get_mut("data")
                    .and_then(Value::as_array_mut)
                    .into_iter()
                    .flatten()
                {
                    match forwarded.method.as_str() {
                        "thread/turns/list" => normalize_turn_visualizations(entry),
                        "thread/timeline/list" if entry["type"] != "item" => {}
                        _ => {
                            if let Some(item) = entry.get_mut("item") {
                                normalize_item_visualizations(item);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn local_provider_flush_notifications(&mut self) {
        if self.local_provider_replacing > 0 {
            return;
        }
        for message in std::mem::take(&mut self.local_provider_notifications) {
            self.backend_message(Side::Codex, message);
        }
    }

    pub(super) fn local_provider_probe_received(
        &mut self,
        thread: String,
        request: Value,
        result: Result<Value, Value>,
    ) {
        if let Ok(result) = &result
            && result["thread"]["modelProvider"] == PROVIDER
            && let Err(e) = self.remember_local_provider_read(&thread, result)
        {
            self.send_client(error(
                request["id"].clone(),
                format!("Could not remember self-hosted routing: {e:#}"),
            ));
            self.unblock_thread(&thread, Block::LocalProvider);
            return;
        }
        self.local_provider_checked.insert(thread.clone());
        self.dispatch(request);
        self.unblock_thread(&thread, Block::LocalProvider);
    }

    pub(super) fn remember_local_provider_result(&mut self, forwarded: &Forwarded, result: &Value) {
        if forwarded.method == "thread/settings/update" {
            // The success response is empty, and the client can opt out of the
            // notification. Persist the model from the successful request.
            if let (Some(thread), Some(model)) = (
                forwarded.params["threadId"].as_str(),
                selected_model(&forwarded.params),
            ) && self
                .local_provider
                .as_ref()
                .is_some_and(|provider| provider.owns(thread))
                && self.local_provider_model(model)
                && let Err(e) = self.remember_local_provider_model(thread, model)
            {
                note!("Could not save self-hosted model selection: {e:#}");
            }
            return;
        }
        if !matches!(
            forwarded.method.as_str(),
            "thread/start" | "thread/resume" | "thread/fork" | "thread/read"
        ) {
            return;
        }
        let Some(public) = result["thread"]["id"].as_str() else {
            return;
        };
        let provider = result["modelProvider"]
            .as_str()
            .or_else(|| result["thread"]["modelProvider"].as_str())
            .unwrap_or("");
        if provider != PROVIDER {
            return;
        }
        let saved = if forwarded.method == "thread/read" {
            self.remember_local_provider_read(public, result)
        } else {
            let model = [
                result["model"].as_str(),
                result["thread"]["model"].as_str(),
                selected_model(&forwarded.params),
            ]
            .into_iter()
            .flatten()
            .find(|model| self.local_provider_model(model))
            .unwrap_or("");
            self.remember_local_provider_model(public, model)
        };
        if let Err(e) = saved {
            note!("Could not remember self-hosted chat: {e:#}");
        }
        self.local_provider_checked.insert(public.into());
    }

    fn remember_local_provider_read(&mut self, public: &str, result: &Value) -> Result<()> {
        let thread = &result["thread"];
        if let Some(model) = thread["model"]
            .as_str()
            .filter(|model| self.local_provider_model(model))
        {
            return self.remember_local_provider_model(public, model);
        }
        // A previous resume could write the GPT default into both stores.
        // Turn contexts record the models that actually ran before that resume.
        let recovered = if self.saved_local_provider_model(public).is_none() {
            thread["path"].as_str().and_then(|path| {
                recent_rollout_model(Path::new(path), |model| self.local_provider_model(model))
            })
        } else {
            None
        };
        self.remember_local_provider_model(public, recovered.as_deref().unwrap_or(""))
    }

    fn remember_local_provider_model(&mut self, public: &str, model: &str) -> Result<()> {
        let model = self.local_provider_model(model).then(|| model.to_owned());
        if let Some(local_provider) = &mut self.local_provider {
            let native = local_provider.native_id(public).to_owned();
            let model = model
                .as_deref()
                .unwrap_or_else(|| {
                    local_provider
                        .threads
                        .get(public)
                        .map_or("", |route| &route.model)
                })
                .to_owned();
            local_provider.remember(public, &native, &model, PROVIDER)?;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct RolloutContext {
    #[serde(rename = "type")]
    kind: String,
    payload: RolloutContextPayload,
}

#[derive(Deserialize)]
struct RolloutContextPayload {
    model: String,
}

fn recent_rollout_model(path: &Path, accepts: impl Fn(&str) -> bool) -> Option<String> {
    const BLOCK_SIZE: usize = 64 * 1024;
    if !path.is_absolute() || path.extension().is_none_or(|ext| ext != "jsonl") {
        return None;
    }
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(path)
        .ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }
    let mut block = vec![0; BLOCK_SIZE];
    let mut block_end = metadata.len();
    let mut record_end = block_end;
    while block_end > 0 {
        let block_start = block_end.saturating_sub(BLOCK_SIZE as u64);
        let bytes = &mut block[..(block_end - block_start) as usize];
        file.seek(SeekFrom::Start(block_start)).ok()?;
        file.read_exact(bytes).ok()?;
        let starts = bytes
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, byte)| **byte == b'\n')
            .map(|(index, _)| block_start + index as u64 + 1)
            .chain((block_start == 0).then_some(0));
        for record_start in starts {
            if record_start < record_end {
                let context = if record_end <= block_end {
                    serde_json::from_slice::<RolloutContext>(
                        &bytes[(record_start - block_start) as usize
                            ..(record_end - block_start) as usize],
                    )
                } else {
                    // Stream records that cross blocks. Deserialize only the
                    // type and model so large tool output and instructions
                    // can be skipped without buffering the whole record.
                    file.seek(SeekFrom::Start(record_start)).ok()?;
                    serde_json::from_reader(BufReader::new(
                        (&mut file).take(record_end - record_start),
                    ))
                };
                if let Ok(context) = context
                    && context.kind == "turn_context"
                    && accepts(&context.payload.model)
                {
                    return Some(context.payload.model);
                }
            }
            record_end = record_start.saturating_sub(1);
        }
        block_end = block_start;
    }
    None
}

fn normalize_turn_visualizations(turn: &mut Value) {
    for item in turn
        .get_mut("items")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        normalize_item_visualizations(item);
    }
}

fn normalize_item_visualizations(item: &mut Value) {
    if item["type"] == "agentMessage"
        && let Some(text) = item["text"].as_str()
        && text.contains("visualize")
    {
        item["text"] = json!(normalize_visualization(text));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn rollout_recovery_uses_the_last_self_hosted_turn_context() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollout.jsonl");
        std::fs::write(
            &path,
            concat!(
                "{\"type\":\"turn_context\",\"payload\":{\"model\":\"mlx-first\"}}\n",
                "{\"type\":\"turn_context\",\"payload\":{\"model\":\"mlx-selected\"}}\n",
                "{\"type\":\"turn_context\",\"payload\":{\"model\":\"gpt-default\"}}\n",
                "{\"type\":\"event_msg\",\"payload\":{\"model\":\"mlx-never-ran\"}}\n",
            ),
        )
        .unwrap();
        assert_eq!(
            recent_rollout_model(&path, |model| model.starts_with("mlx-")).as_deref(),
            Some("mlx-selected")
        );
    }

    #[test]
    fn rollout_recovery_reads_large_records_and_searches_past_the_recent_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollout.jsonl");
        let mut file = std::fs::File::create(&path).unwrap();
        writeln!(
            file,
            "{}",
            json!({"type":"turn_context","payload":{"model":"mlx-first"}})
        )
        .unwrap();
        let large_field = [b'x'; 64 * 1024];
        for (kind, model) in [
            ("turn_context", "mlx-selected"),
            ("event_msg", "mlx-ignored"),
        ] {
            write!(file, "{{\"type\":\"{kind}\",\"payload\":{{\"output\":\"").unwrap();
            for _ in 0..129 {
                file.write_all(&large_field).unwrap();
            }
            writeln!(file, "\",\"model\":\"{model}\"}}}}").unwrap();
        }
        // An incomplete last write should not obscure the accepted context.
        write!(file, "{{\"type\":\"turn_context\",\"payload\":").unwrap();
        drop(file);

        assert_eq!(
            recent_rollout_model(&path, |model| model.starts_with("mlx-")).as_deref(),
            Some("mlx-selected")
        );
    }
}
