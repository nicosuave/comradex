//! Which chat apps the owner let in. Tokens and the owner key are kept only as
//! hashes, because agents can read files that they may not change.
use std::{
    fs::{self, OpenOptions},
    io::ErrorKind,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::Path,
    sync::{Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

const DATABASE: &str = "remote-agents.sqlite3";
pub(super) const ACCESS_SECONDS: i64 = 3600;
const REFRESH_SECONDS: i64 = 30 * 86_400;
const UNAPPROVED_SECONDS: i64 = 86_400;
const MAX_CLIENTS: i64 = 256;

pub struct Store {
    connection: Mutex<Connection>,
}

pub(super) struct ClientApp {
    pub name: String,
    pub redirects: Vec<String>,
}

pub(super) struct Tokens {
    pub access: String,
    pub refresh: String,
}

pub(super) fn random_token() -> String {
    let mut bytes = [0; 32];
    rand::fill(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

pub(super) fn hash(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64)
}

/// Create a file only this user can read, unless it exists. An existing one
/// must be as private.
fn private_file(path: &Path) -> Result<()> {
    match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error).with_context(|| format!("create {}", path.display())),
    }
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        metadata.is_file()
            // SAFETY: geteuid has no preconditions.
            && metadata.uid() == unsafe { libc::geteuid() }
            && metadata.permissions().mode() & 0o077 == 0,
        "{} must be a file that only you can read (chmod 600)",
        path.display()
    );
    Ok(())
}

impl Store {
    pub fn open(state: &Path) -> Result<Self> {
        fs::create_dir_all(state)?;
        let database = state.join(DATABASE);
        private_file(&database)?;
        let connection = Connection::open(&database)?;
        crate::sqlite_store::configure(&connection, "full")?;
        connection.execute_batch(
            "create table if not exists owner (
                 id integer primary key check (id = 1),
                 key_hash blob not null
             );
             create table if not exists clients (
                 id text primary key,
                 name text not null,
                 redirects text not null,
                 created_at integer not null,
                 approved_at integer
             );
             create table if not exists grants (
                 id integer primary key autoincrement,
                 client_id text not null references clients(id) on delete cascade
             );
             create table if not exists tokens (
                 hash blob primary key,
                 grant_id integer not null references grants(id) on delete cascade,
                 refresh integer not null,
                 expires_at integer not null,
                 used integer not null default 0
             );
             create index if not exists tokens_grant on tokens(grant_id);",
        )?;
        Ok(Self {
            connection: Mutex::new(connection),
        })
    }

    fn connection(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub fn has_key(&self) -> Result<bool> {
        Ok(owner(&self.connection())?.is_some())
    }

    /// Replace the owner key. This is the only time that the new one is known.
    pub fn new_key(&self) -> Result<String> {
        replace_key(&self.connection())
    }

    /// Comparing hashes says nothing useful about the key through timing.
    pub(super) fn is_owner(&self, key: &[u8; 32]) -> Result<bool> {
        Ok(owner(&self.connection())?.as_ref() == Some(key))
    }

    pub(super) fn register(&self, name: &str, redirects: &[String]) -> Result<String> {
        let id = random_token();
        let mut connection = self.connection();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        prune(&transaction)?;
        // Anyone can register, so strangers may only push out each other.
        transaction.execute(
            "delete from clients where id in (
                 select id from clients where approved_at is null
                 order by created_at desc, rowid desc limit -1 offset ?1)",
            params![MAX_CLIENTS - 1],
        )?;
        transaction.execute(
            "insert into clients (id, name, redirects, created_at) values (?1, ?2, ?3, ?4)",
            params![id, name, serde_json::to_string(redirects)?, now()],
        )?;
        transaction.commit()?;
        Ok(id)
    }

    pub(super) fn client(&self, id: &str) -> Result<Option<ClientApp>> {
        self.connection()
            .query_row(
                "select name, redirects from clients where id = ?1",
                params![id],
                |row| Ok((row.get(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?
            .map(|(name, redirects)| {
                Ok(ClientApp {
                    name,
                    redirects: serde_json::from_str(&redirects)?,
                })
            })
            .transpose()
    }

    /// Let in a client that was approved with this key, unless the key has been
    /// replaced since.
    pub(super) fn grant(&self, client: &str, key: &[u8; 32]) -> Result<Option<Tokens>> {
        let mut connection = self.connection();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if owner(&transaction)?.as_ref() != Some(key) {
            return Ok(None);
        }
        prune(&transaction)?;
        transaction.execute(
            "update clients set approved_at = coalesce(approved_at, ?1) where id = ?2",
            params![now(), client],
        )?;
        transaction.execute(
            "insert into grants (client_id) values (?1)",
            params![client],
        )?;
        let tokens = issue(&transaction, transaction.last_insert_rowid())?;
        transaction.commit()?;
        Ok(Some(tokens))
    }

    /// Replace a refresh token. Using one twice means that somebody else has a
    /// copy, so that ends the grant.
    pub(super) fn refresh(&self, client: &str, token: &str) -> Result<Option<Tokens>> {
        let mut connection = self.connection();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        prune(&transaction)?;
        let found: Option<(i64, bool)> = transaction
            .query_row(
                "select t.grant_id, t.used from tokens t join grants g on g.id = t.grant_id
                 where t.hash = ?1 and t.refresh = 1 and g.client_id = ?2",
                params![hash(token).as_slice(), client],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let tokens = match found {
            None => None,
            Some((grant, true)) => {
                transaction.execute("delete from grants where id = ?1", params![grant])?;
                None
            }
            Some((grant, false)) => {
                transaction.execute(
                    "update tokens set used = 1 where hash = ?1",
                    params![hash(token).as_slice()],
                )?;
                Some(issue(&transaction, grant)?)
            }
        };
        transaction.commit()?;
        Ok(tokens)
    }

    pub(super) fn allows(&self, token: &str) -> Result<bool> {
        Ok(self.connection().query_row(
            "select exists(select 1 from tokens where hash = ?1 and refresh = 0
             and expires_at > ?2)",
            params![hash(token).as_slice(), now()],
            |row| row.get(0),
        )?)
    }

    pub(super) fn revoke(&self, client: &str, token: &str) -> Result<()> {
        self.connection().execute(
            "delete from grants where client_id = ?1
             and id in (select grant_id from tokens where hash = ?2)",
            params![client, hash(token).as_slice()],
        )?;
        Ok(())
    }

    /// End every login and replace the owner key, in case either was copied.
    pub fn revoke_all(&self) -> Result<(usize, String)> {
        let mut connection = self.connection();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let ended = transaction.execute("delete from grants", [])?;
        let key = replace_key(&transaction)?;
        transaction.commit()?;
        Ok((ended, key))
    }

    /// Names of the apps that are let in, as they gave them.
    pub fn connected(&self) -> Result<Vec<String>> {
        let connection = self.connection();
        let mut names = connection.prepare(
            "select c.name from grants g join clients c on c.id = g.client_id
             where exists (select 1 from tokens t where t.grant_id = g.id
                           and t.used = 0 and t.expires_at > ?1)
             order by g.id",
        )?;
        let names = names.query_map(params![now()], |row| row.get(0))?;
        Ok(names.collect::<rusqlite::Result<_>>()?)
    }

    #[cfg(test)]
    fn age(&self, seconds: i64) {
        self.connection()
            .execute("update tokens set expires_at = expires_at - ?1", [seconds])
            .unwrap();
    }
}

fn owner(connection: &Connection) -> Result<Option<[u8; 32]>> {
    Ok(connection
        .query_row("select key_hash from owner", [], |row| row.get(0))
        .optional()?)
}

fn replace_key(connection: &Connection) -> Result<String> {
    let key = random_token();
    connection.execute(
        "insert or replace into owner (id, key_hash) values (1, ?1)",
        params![hash(&key).as_slice()],
    )?;
    Ok(key)
}

fn issue(connection: &Connection, grant: i64) -> Result<Tokens> {
    let tokens = Tokens {
        access: random_token(),
        refresh: random_token(),
    };
    for (token, refresh, lifetime) in [
        (&tokens.access, false, ACCESS_SECONDS),
        (&tokens.refresh, true, REFRESH_SECONDS),
    ] {
        connection.execute(
            "insert into tokens (hash, grant_id, refresh, expires_at) values (?1, ?2, ?3, ?4)",
            params![hash(token).as_slice(), grant, refresh, now() + lifetime],
        )?;
    }
    Ok(tokens)
}

/// Used refresh tokens stay until they expire, to notice a second use.
fn prune(connection: &Connection) -> Result<()> {
    connection.execute("delete from tokens where expires_at <= ?1", params![now()])?;
    connection.execute(
        "delete from grants where id not in (select grant_id from tokens)",
        [],
    )?;
    connection.execute(
        "delete from clients where approved_at is null and created_at <= ?1",
        params![now() - UNAPPROVED_SECONDS],
    )?;
    Ok(())
}

pub(super) const CODE_LIFETIME: Duration = Duration::from_secs(300);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refresh_tokens_rotate_and_a_copy_ends_the_grant() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let client = store.register("Claude", &[]).unwrap();
        let key = hash(&store.new_key().unwrap());
        let first = store.grant(&client, &key).unwrap().unwrap();
        assert!(store.allows(&first.access).unwrap());
        assert!(!store.allows(&first.refresh).unwrap());
        assert!(store.refresh("another", &first.refresh).unwrap().is_none());
        assert!(store.refresh(&client, &first.access).unwrap().is_none());

        store.age(ACCESS_SECONDS);
        assert!(!store.allows(&first.access).unwrap());
        // It survives a restart of the service.
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        let second = store.refresh(&client, &first.refresh).unwrap().unwrap();
        assert!(store.allows(&second.access).unwrap());
        assert_eq!(store.connected().unwrap(), ["Claude"]);

        assert!(store.refresh(&client, &first.refresh).unwrap().is_none());
        assert!(!store.allows(&second.access).unwrap());
        assert!(store.refresh(&client, &second.refresh).unwrap().is_none());
        assert!(store.connected().unwrap().is_empty());
    }

    #[test]
    fn strangers_cannot_push_out_an_approved_app() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let approved = store.register("Claude", &[]).unwrap();
        let key = hash(&store.new_key().unwrap());
        store.grant(&approved, &key).unwrap().unwrap();
        for _ in 0..MAX_CLIENTS + 5 {
            store.register("stranger", &[]).unwrap();
        }
        assert!(store.client(&approved).unwrap().is_some());
        let count: i64 = store
            .connection()
            .query_row("select count(*) from clients", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, MAX_CLIENTS + 1);
    }

    #[test]
    fn the_owner_key_is_not_on_disk_and_replacing_it_voids_approvals() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        assert!(!store.has_key().unwrap());
        assert!(!store.is_owner(&hash("")).unwrap());
        let key = store.new_key().unwrap();
        for file in fs::read_dir(dir.path()).unwrap() {
            let content = fs::read(file.unwrap().path()).unwrap();
            assert!(
                !content
                    .windows(key.len())
                    .any(|part| part == key.as_bytes())
            );
        }
        let old = hash(&key);
        assert!(Store::open(dir.path()).unwrap().is_owner(&old).unwrap());

        let client = store.register("Claude", &[]).unwrap();
        let tokens = store.grant(&client, &old).unwrap().unwrap();
        // The command line does this while the service has the store open.
        let (ended, new) = Store::open(dir.path()).unwrap().revoke_all().unwrap();
        assert_eq!(ended, 1);
        assert!(!store.allows(&tokens.access).unwrap());
        assert!(!store.is_owner(&old).unwrap());
        assert!(store.grant(&client, &old).unwrap().is_none());
        assert!(store.grant(&client, &hash(&new)).unwrap().is_some());

        let database = dir.path().join(DATABASE);
        fs::set_permissions(database, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(Store::open(dir.path()).is_err());
    }
}
