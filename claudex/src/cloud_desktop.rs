use super::*;
use std::sync::Mutex;
impl Config {
    // CLI and delegated launches already have a stable public ID. A failed
    // local index write must never turn a confirmed launch into a retry.
    pub(in super::super) async fn remember_claude(&self, receipt: &Value) {
        // An external reader can be removed later. Keep the binding for
        // the built-in reader even while broader discovery is configured.
        let Some(raw) = receipt["sessionId"]
            .as_str()
            .filter(|s| Provider::Claude.valid(s))
        else {
            return;
        };
        if self.aliases.prepare().is_err()
            || self
                .aliases
                .bind(&Provider::Claude.public_id(raw), raw)
                .await
                .is_err()
        {
            eprintln!(
                "comradex: Claude session started but could not be indexed. Keep its session ID for reads"
            );
        }
    }

    pub(super) fn can_send(&self, provider: Provider) -> bool {
        self.writable
            && self.reader(provider).is_some()
            && (provider == Provider::Codex || self.claude_cli.is_some())
    }
}

// Each id gets its own small, atomic binding so concurrent Desktop processes
// never overwrite each other's changes. No prompt or transcript is stored.
#[derive(Clone, Default)]
pub(super) struct Aliases {
    directory: Option<PathBuf>,
    ids: Arc<Mutex<HashMap<String, String>>>,
}

impl Aliases {
    pub(super) fn open(mut config: PathBuf) -> Result<Self> {
        config.as_mut_os_string().push(".sessions");
        let this = Self {
            directory: Some(config.clone()),
            ..Self::default()
        };
        this.load(&config, None)?;
        Ok(this)
    }

    pub(super) async fn refresh(&self, provider: Provider) -> Result<()> {
        if let Some(dir) = self.directory.clone() {
            let aliases = self.clone();
            tokio::task::spawn_blocking(move || aliases.load(&dir, Some(provider))).await??;
        }
        Ok(())
    }

    fn load(&self, config: &Path, scope: Option<Provider>) -> Result<()> {
        if !config.try_exists()? {
            return Ok(());
        }
        ensure!(
            config.symlink_metadata()?.is_dir(),
            "Invalid cloud session directory"
        );
        for file in std::fs::read_dir(config)? {
            let file = file?;
            let Some(alias) = file.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(provider) = Provider::from_params(&json!({"threadId":alias})) else {
                continue;
            };
            if scope.is_none_or(|p| p == provider)
                && let Some(raw) = Self::read_binding(&file.path(), provider)?
            {
                self.ids.lock().unwrap().insert(alias, raw);
            }
        }
        Ok(())
    }

    fn read_binding(path: &Path, provider: Provider) -> Result<Option<String>> {
        let metadata = path.symlink_metadata()?;
        if !metadata.is_file() || metadata.len() > 256 {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(path)?;
        Ok(provider.valid(&raw).then_some(raw))
    }

    fn prepare(&self) -> Result<()> {
        if let Some(path) = &self.directory {
            crate::native_profile::private_directory(path)?;
        }
        Ok(())
    }

    async fn bind(&self, alias: &str, native: &str) -> Result<()> {
        self.ids.lock().unwrap().insert(alias.into(), native.into());
        if let Some(path) = &self.directory {
            let path = path.join(alias);
            let native = native.to_owned();
            tokio::task::spawn_blocking(move || {
                crate::install::atomic_write(&path, native.as_bytes(), 0o600)
            })
            .await??;
        }
        Ok(())
    }

    pub(super) fn public(&self, provider: Provider, native: &str) -> Option<String> {
        self.ids.lock().unwrap().iter().find_map(|(alias, raw)| {
            (raw == native && Provider::from_params(&json!({"threadId":alias})) == Some(provider))
                .then(|| alias.clone())
        })
    }

    // get_run_log reads a known session only.
    pub(super) fn claude_catalog(&self, cfg: &Config) -> Vec<Entry> {
        let ids: Vec<_> = self.ids.lock().unwrap().keys().cloned().collect();
        let mut rows = Vec::new();
        for id in ids {
            if Provider::from_params(&json!({"threadId":id})) != Some(Provider::Claude) {
                continue;
            }
            if let Some(mut entry) = self.entry(cfg, Provider::Claude, &id) {
                entry.row["canAcceptDirectInput"] = json!(cfg.can_send(Provider::Claude));
                if let Some(time) = self
                    .directory
                    .as_ref()
                    .and_then(|dir| std::fs::metadata(dir.join(&id)).ok()?.modified().ok())
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                {
                    for key in ["createdAt", "updatedAt", "recencyAt"] {
                        entry.row[key] = json!(time.as_secs());
                    }
                }
                rows.push(entry);
            }
        }
        rows.sort_by_key(|e| std::cmp::Reverse(e.row["updatedAt"].as_i64()));
        rows
    }

    pub(super) fn entry(&self, cfg: &Config, provider: Provider, id: &str) -> Option<Entry> {
        let cached = self.ids.lock().unwrap().get(id).cloned();
        let native = cached.or_else(|| {
            // A different window may have launched this thread after our
            // last catalog refresh. It may not be listed by the provider yet.
            let dir = self.directory.as_ref()?;
            if !dir.symlink_metadata().ok()?.is_dir()
                || Provider::from_params(&json!({"threadId":id})) != Some(provider)
            {
                return None;
            }
            let raw = Self::read_binding(&dir.join(id), provider).ok()??;
            self.ids.lock().unwrap().insert(id.to_owned(), raw.clone());
            Some(raw)
        })?;
        let mut row = record_for(&cfg.cwd, provider, &native, None).view(false, false);
        row["id"] = json!(id);
        row["sessionId"] = json!(id);
        row["name"] = json!(format!("[{} cloud] {native}", provider.key()));
        Some(Entry {
            claude_checkout: None,
            native,
            row,
            principal: None,
        })
    }
}
