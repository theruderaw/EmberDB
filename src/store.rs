//! Thread-safe, in-memory binary key/value storage.

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::codec::{ErrorCode, Request, Response};
use crate::persistence::{SNAPSHOT_VERSION, Snapshot, SnapshotEntry};

#[derive(Debug)]
pub enum StoreError {
    LockPoisoned,
    InvalidExpiration,
    InvalidInteger,
    IntegerOverflow,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RestoreError {
    UnsupportedVersion(u32),
    DuplicateKey,
    InvalidExpiration,
    LockPoisoned,
}

#[derive(Debug, Clone)]
struct Entry {
    value: Vec<u8>,
    expires_at: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    Missing,
    Persistent,
    ExpiresIn(Duration),
}

#[derive(Default)]
pub struct Store {
    entries: RwLock<HashMap<Vec<u8>, Entry>>,
}

/// Absolute time shared by live execution, snapshots and WAL replay.
pub fn unix_timestamp_ms() -> Result<u64, StoreError> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| StoreError::InvalidExpiration)?
        .as_millis();
    u64::try_from(millis).map_err(|_| StoreError::InvalidExpiration)
}

impl Entry {
    fn is_expired_at(&self, timestamp: u64) -> bool {
        self.expires_at
            .is_some_and(|deadline| timestamp >= deadline)
    }
}

impl Store {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&self, key: Vec<u8>, value: Vec<u8>) -> Result<(), StoreError> {
        let mut entries = self.entries.write().map_err(|_| StoreError::LockPoisoned)?;
        entries.insert(
            key,
            Entry {
                value,
                expires_at: None,
            },
        );
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        let entries = self.entries.read().map_err(|_| StoreError::LockPoisoned)?;
        let timestamp = unix_timestamp_ms()?;

        // Reads must not introduce unlogged changes to replayable state.
        Ok(entries
            .get(key)
            .filter(|entry| !entry.is_expired_at(timestamp))
            .map(|entry| entry.value.clone()))
    }

    pub fn ttl(&self, key: &[u8]) -> Result<Ttl, StoreError> {
        let entries = self.entries.read().map_err(|_| StoreError::LockPoisoned)?;

        let now = unix_timestamp_ms()?;

        let Some(entry) = entries.get(key) else {
            return Ok(Ttl::Missing);
        };

        let expires_at = entry.expires_at;

        match expires_at {
            None => Ok(Ttl::Persistent),

            Some(deadline) if deadline <= now => Ok(Ttl::Missing),

            Some(deadline) => Ok(Ttl::ExpiresIn(Duration::from_millis(deadline - now))),
        }
    }

    pub fn delete(&self, key: &[u8]) -> Result<bool, StoreError> {
        let mut entries = self.entries.write().map_err(|_| StoreError::LockPoisoned)?;
        let timestamp = unix_timestamp_ms()?;
        Ok(entries
            .remove(key)
            .is_some_and(|entry| !entry.is_expired_at(timestamp)))
    }

    pub fn exists(&self, key: &[u8]) -> Result<bool, StoreError> {
        let entries = self.entries.read().map_err(|_| StoreError::LockPoisoned)?;
        let timestamp = unix_timestamp_ms()?;

        Ok(entries
            .get(key)
            .is_some_and(|entry| !entry.is_expired_at(timestamp)))
    }

    pub fn expire(&self, key: &[u8], ttl: Duration) -> Result<bool, StoreError> {
        let mut entries = self.entries.write().map_err(|_| StoreError::LockPoisoned)?;

        let timestamp = unix_timestamp_ms()?;
        let Some(entry) = entries.get_mut(key) else {
            return Ok(false);
        };

        if entry.is_expired_at(timestamp) {
            entries.remove(key);
            return Ok(false);
        }

        if ttl.is_zero() {
            entries.remove(key);
            return Ok(true);
        }

        let duration_ms =
            u64::try_from(ttl.as_millis()).map_err(|_| StoreError::InvalidExpiration)?;
        let deadline = timestamp
            .checked_add(duration_ms)
            .ok_or(StoreError::InvalidExpiration)?;
        entry.expires_at = Some(deadline);
        Ok(true)
    }

    pub fn increment(&self, key: &[u8]) -> Result<i64, StoreError> {
        self.change_by(key, 1)
    }

    pub fn decrement(&self, key: &[u8]) -> Result<i64, StoreError> {
        self.change_by(key, -1)
    }

    /// Validate and stage a mutation under the store lock. The persistence
    /// callback receives the exact execution timestamp before publication.
    pub(crate) fn mutate_logged(
        &self,
        request: &Request,
        persist: impl FnOnce(u64) -> std::io::Result<()>,
    ) -> Response {
        self.mutate_logged_batch(std::slice::from_ref(request), |records| {
            persist(records[0].1)
        })
        .pop()
        .expect("one request must produce one response")
    }

    /// Stage independent edits in sequence, using earlier staged values when
    /// validating later requests. No edit is published before persistence.
    pub(crate) fn mutate_logged_batch(
        &self,
        requests: &[Request],
        persist: impl FnOnce(&[(usize, u64)]) -> std::io::Result<()>,
    ) -> Vec<Response> {
        let Ok(mut entries) = self.entries.write() else {
            return vec![Response::Error(ErrorCode::InternalServerError); requests.len()];
        };
        let mut staged: HashMap<&[u8], Option<Entry>> = HashMap::new();
        let mut recorded = Vec::with_capacity(requests.len());
        let mut responses = Vec::with_capacity(requests.len());

        for (index, request) in requests.iter().enumerate() {
            let Ok(timestamp) = unix_timestamp_ms() else {
                responses.push(Response::Error(ErrorCode::InternalServerError));
                continue;
            };
            let key = match request {
                Request::Set { key, .. }
                | Request::Delete { key }
                | Request::Expire { key, .. }
                | Request::Increment { key }
                | Request::Decrement { key } => key.as_slice(),
                _ => {
                    responses.push(Response::Error(ErrorCode::InternalServerError));
                    continue;
                }
            };
            let current = match staged.get(key) {
                Some(entry) => entry.as_ref(),
                None => entries.get(key),
            }
            .filter(|entry| !entry.is_expired_at(timestamp));

            match Self::prepare_mutation(request, current, timestamp) {
                Ok((replacement, response)) => {
                    staged.insert(key, replacement);
                    recorded.push((index, timestamp));
                    responses.push(response);
                }
                Err(response) => responses.push(response),
            }
        }

        if recorded.is_empty() {
            return responses;
        }
        if let Err(error) = persist(&recorded) {
            eprintln!("WAL mutation persistence failed: {error}");
            for (index, _) in recorded {
                responses[index] = Response::Error(ErrorCode::ServiceUnavailable);
            }
            return responses;
        }

        for (key, replacement) in staged {
            match replacement {
                Some(entry) => {
                    entries.insert(key.to_vec(), entry);
                }
                None => {
                    entries.remove(key);
                }
            }
        }
        responses
    }

    fn prepare_mutation(
        request: &Request,
        current: Option<&Entry>,
        timestamp: u64,
    ) -> Result<(Option<Entry>, Response), Response> {
        match request {
            Request::Set { value, .. } => Ok((
                Some(Entry {
                    value: value.clone(),
                    expires_at: None,
                }),
                Response::Ok,
            )),
            Request::Delete { .. } => Ok((None, Response::Integer(i64::from(current.is_some())))),
            Request::Expire { seconds, .. } => match current {
                None => Ok((None, Response::Integer(0))),
                Some(_) if *seconds <= 0 => Ok((None, Response::Integer(1))),
                Some(entry) => {
                    let deadline = (*seconds as u64)
                        .checked_mul(1000)
                        .and_then(|duration| timestamp.checked_add(duration))
                        .ok_or(Response::Error(ErrorCode::BadRequest))?;
                    Ok((
                        Some(Entry {
                            value: entry.value.clone(),
                            expires_at: Some(deadline),
                        }),
                        Response::Integer(1),
                    ))
                }
            },
            Request::Increment { .. } | Request::Decrement { .. } => {
                let (number, expires_at) = match current {
                    Some(entry) => {
                        let text = std::str::from_utf8(&entry.value)
                            .map_err(|_| Response::Error(ErrorCode::BadRequest))?;
                        let number = text
                            .parse::<i64>()
                            .map_err(|_| Response::Error(ErrorCode::BadRequest))?;
                        (number, entry.expires_at)
                    }
                    None => (0, None),
                };
                let delta = if matches!(request, Request::Increment { .. }) {
                    1
                } else {
                    -1
                };
                let next = number
                    .checked_add(delta)
                    .ok_or(Response::Error(ErrorCode::BadRequest))?;
                Ok((
                    Some(Entry {
                        value: next.to_string().into_bytes(),
                        expires_at,
                    }),
                    Response::Integer(next),
                ))
            }
            _ => Err(Response::Error(ErrorCode::InternalServerError)),
        }
    }

    pub fn snapshot(&self) -> Result<Snapshot, StoreError> {
        self.snapshot_at_sequence(0)
    }

    pub fn snapshot_at_sequence(&self, last_sequence: u64) -> Result<Snapshot, StoreError> {
        let entries = self.entries.read().map_err(|_| StoreError::LockPoisoned)?;

        let timestamp = unix_timestamp_ms()?;
        Ok(Self::snapshot_entries(&entries, last_sequence, timestamp))
    }

    /// A durable checkpoint can prune expired values from replayable state.
    /// Use the same timestamp for the persisted snapshot and live state.
    pub(crate) fn checkpoint_logged(
        &self,
        last_sequence: u64,
        persist: impl FnOnce(&Snapshot) -> std::io::Result<()>,
    ) -> std::io::Result<usize> {
        let mut entries = self
            .entries
            .write()
            .map_err(|_| std::io::Error::other("store lock poisoned"))?;
        let timestamp = unix_timestamp_ms()
            .map_err(|error| std::io::Error::other(format!("invalid clock: {error:?}")))?;
        let snapshot = Self::snapshot_entries(&entries, last_sequence, timestamp);
        persist(&snapshot)?;
        entries.retain(|_, entry| !entry.is_expired_at(timestamp));
        Ok(snapshot.entries.len())
    }

    fn snapshot_entries(
        entries: &HashMap<Vec<u8>, Entry>,
        last_sequence: u64,
        timestamp: u64,
    ) -> Snapshot {
        let mut snapshot_entries = Vec::with_capacity(entries.len());

        for (key, entry) in entries.iter() {
            if entry.is_expired_at(timestamp) {
                continue;
            }
            let expires_at_unix_ms = entry.expires_at;

            snapshot_entries.push(SnapshotEntry {
                key: key.clone(),
                value: entry.value.clone(),
                expires_at_unix_ms,
            });
        }

        Snapshot {
            version: SNAPSHOT_VERSION,
            last_sequence,
            entries: snapshot_entries,
        }
    }

    pub fn restore(&self, snapshot: &Snapshot) -> Result<(), RestoreError> {
        let timestamp = unix_timestamp_ms().map_err(|_| RestoreError::InvalidExpiration)?;
        self.restore_at(snapshot, timestamp)
    }

    pub fn restore_at(&self, snapshot: &Snapshot, timestamp: u64) -> Result<(), RestoreError> {
        // 1. Check snapshot compatibility.
        if snapshot.version != SNAPSHOT_VERSION {
            return Err(RestoreError::UnsupportedVersion(snapshot.version));
        }

        // 2. Build the replacement database independently.
        let mut restored = HashMap::with_capacity(snapshot.entries.len());
        let mut seen = HashSet::with_capacity(snapshot.entries.len());

        for item in &snapshot.entries {
            if !seen.insert(item.key.clone()) {
                return Err(RestoreError::DuplicateKey);
            }

            let expires_at = item.expires_at_unix_ms;
            if expires_at.is_some_and(|deadline| deadline <= timestamp) {
                continue;
            }

            restored.insert(
                item.key.clone(),
                Entry {
                    value: item.value.clone(),
                    expires_at,
                },
            );
        }

        let mut entries = self
            .entries
            .write()
            .map_err(|_| RestoreError::LockPoisoned)?;

        *entries = restored;

        Ok(())
    }

    fn change_by(&self, key: &[u8], delta: i64) -> Result<i64, StoreError> {
        let mut entries = self.entries.write().map_err(|_| StoreError::LockPoisoned)?;

        let timestamp = unix_timestamp_ms()?;
        let (current, expires_at) = match entries
            .get(key)
            .filter(|entry| !entry.is_expired_at(timestamp))
        {
            Some(entry) => {
                let text =
                    std::str::from_utf8(&entry.value).map_err(|_| StoreError::InvalidInteger)?;

                let number = text
                    .parse::<i64>()
                    .map_err(|_| StoreError::InvalidInteger)?;

                (number, entry.expires_at)
            }

            None => (0, None),
        };

        let next = current
            .checked_add(delta)
            .ok_or(StoreError::IntegerOverflow)?;

        entries.insert(
            key.to_vec(),
            Entry {
                value: next.to_string().into_bytes(),
                expires_at,
            },
        );

        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn basic_operations() {
        let store = Store::new();
        assert_eq!(store.get(b"name").unwrap(), None);
        store.set(b"name".to_vec(), b"rudra".to_vec()).unwrap();
        assert_eq!(store.get(b"name").unwrap(), Some(b"rudra".to_vec()));
        assert!(store.exists(b"name").unwrap());
        assert!(store.delete(b"name").unwrap());
        assert!(!store.delete(b"name").unwrap());
        assert!(!store.exists(b"name").unwrap());
    }

    #[test]
    fn overwrite_existing_key() {
        let store = Store::new();
        store.set(b"key".to_vec(), b"old".to_vec()).unwrap();
        store.set(b"key".to_vec(), b"new".to_vec()).unwrap();
        assert_eq!(store.get(b"key").unwrap(), Some(b"new".to_vec()));
    }

    #[test]
    fn binary_values_and_keys() {
        let store = Store::new();
        let key = vec![0, 255];
        let value = vec![0, 255, 10, 128];
        store.set(key.clone(), value.clone()).unwrap();
        assert_eq!(store.get(&key).unwrap(), Some(value));
    }

    #[test]
    fn expire_sets_and_removes_ttl() {
        let store = Store::new();

        store.set(b"session".to_vec(), b"active".to_vec()).unwrap();

        // Assign a future deadline.
        assert!(store.expire(b"session", Duration::from_secs(60)).unwrap());

        assert_eq!(store.get(b"session").unwrap(), Some(b"active".to_vec()));

        // Zero TTL expires the key immediately.
        assert!(store.expire(b"session", Duration::ZERO).unwrap());

        assert_eq!(store.get(b"session").unwrap(), None);

        // The key no longer exists.
        assert!(!store.expire(b"session", Duration::from_secs(60)).unwrap());
    }
    #[test]
    fn expired_entries_are_hidden_from_get() {
        let store = Store::new();

        {
            let mut entries = store.entries.write().unwrap();

            entries.insert(
                b"expired".to_vec(),
                Entry {
                    value: b"old".to_vec(),
                    expires_at: Some(unix_timestamp_ms().unwrap() - 1000),
                },
            );

            entries.insert(
                b"active".to_vec(),
                Entry {
                    value: b"new".to_vec(),
                    expires_at: Some(unix_timestamp_ms().unwrap() + 60_000),
                },
            );
        }

        assert_eq!(store.get(b"expired").unwrap(), None);

        assert_eq!(store.get(b"active").unwrap(), Some(b"new".to_vec()));
        let entries = store.entries.read().unwrap();

        assert!(entries.contains_key(b"expired".as_slice()));
        assert!(entries.contains_key(b"active".as_slice()));
    }

    #[test]
    fn concurrent_writes() {
        let store = Arc::new(Store::new());
        let mut handles = Vec::new();

        for worker in 0..8 {
            let store = Arc::clone(&store);
            handles.push(thread::spawn(move || {
                for index in 0..100 {
                    let key = format!("key:{worker}:{index}");
                    store.set(key.into_bytes(), b"value".to_vec()).unwrap();
                }
            }));
        }

        for handle in handles {
            handle.join().unwrap();
        }

        for worker in 0..8 {
            for index in 0..100 {
                let key = format!("key:{worker}:{index}");
                assert_eq!(store.get(key.as_bytes()).unwrap(), Some(b"value".to_vec()));
            }
        }
    }

    #[test]
    fn expired_entries_are_missing_for_exists_and_delete() {
        let store = Store::new();

        {
            let mut entries = store.entries.write().unwrap();

            entries.insert(
                b"expired".to_vec(),
                Entry {
                    value: b"old".to_vec(),
                    expires_at: Some(unix_timestamp_ms().unwrap() - 1000),
                },
            );
        }

        // Expired keys are logically absent.
        assert!(!store.exists(b"expired").unwrap());

        // DELETE removes the stale entry but reports false.
        assert!(!store.delete(b"expired").unwrap());

        // Confirm physical cleanup.
        let entries = store.entries.read().unwrap();
        assert!(!entries.contains_key(b"expired".as_slice()));
    }

    #[test]
    fn exists_hides_expired_entries_without_unlogged_removal() {
        let store = Store::new();

        store.set(b"temporary".to_vec(), b"data".to_vec()).unwrap();

        // Give the key a zero-duration expiration.
        // Our expire() implementation deletes it immediately.
        assert!(store.expire(b"temporary", Duration::ZERO).unwrap());
        assert!(!store.exists(b"temporary").unwrap());

        // Insert an already-expired entry to test logical expiration.
        {
            let mut entries = store.entries.write().unwrap();

            entries.insert(
                b"stale".to_vec(),
                Entry {
                    value: b"old".to_vec(),
                    expires_at: Some(unix_timestamp_ms().unwrap() - 1000),
                },
            );
        }

        assert!(!store.exists(b"stale").unwrap());

        // EXISTS must not physically remove a replayable entry.
        let entries = store.entries.read().unwrap();
        assert!(entries.contains_key(b"stale".as_slice()));
    }

    #[test]
    fn ttl_reports_key_lifetime() {
        let store = Store::new();

        // Missing key.
        assert_eq!(store.ttl(b"session").unwrap(), Ttl::Missing);

        store.set(b"session".to_vec(), b"active".to_vec()).unwrap();

        // Key without expiration.
        assert_eq!(store.ttl(b"session").unwrap(), Ttl::Persistent);

        // Assign a 60-second expiration.
        assert!(store.expire(b"session", Duration::from_secs(60),).unwrap());

        match store.ttl(b"session").unwrap() {
            Ttl::ExpiresIn(remaining) => {
                assert!(remaining > Duration::ZERO);
                assert!(remaining <= Duration::from_secs(60));
            }
            other => panic!("Expected expiring key, got {other:?}"),
        }

        // Expire immediately.
        assert!(store.expire(b"session", Duration::ZERO,).unwrap());

        assert_eq!(store.ttl(b"session").unwrap(), Ttl::Missing);
    }

    #[test]
    fn ttl_hides_expired_entries_without_unlogged_removal() {
        let store = Store::new();

        // Insert an entry that expired one second ago.
        {
            let mut entries = store.entries.write().unwrap();

            entries.insert(
                b"expired".to_vec(),
                Entry {
                    value: b"old".to_vec(),
                    expires_at: Some(unix_timestamp_ms().unwrap() - 1000),
                },
            );
        }

        // An expired key must behave like a missing key.
        assert_eq!(store.ttl(b"expired").unwrap(), Ttl::Missing);

        // TTL must not introduce an unlogged state change.
        let entries = store.entries.read().unwrap();

        assert!(entries.contains_key(b"expired".as_slice()));
    }

    #[test]
    fn expire_does_not_revive_expired_keys() {
        let store = Store::new();

        // Insert an already-expired entry.
        {
            let mut entries = store.entries.write().unwrap();

            entries.insert(
                b"stale".to_vec(),
                Entry {
                    value: b"old".to_vec(),
                    expires_at: Some(unix_timestamp_ms().unwrap() - 1000),
                },
            );
        }

        // EXPIRE must not revive it.
        assert!(!store.expire(b"stale", Duration::from_secs(60)).unwrap());

        assert_eq!(store.get(b"stale").unwrap(), None);

        // Verify physical cleanup.
        let entries = store.entries.read().unwrap();
        assert!(!entries.contains_key(b"stale".as_slice()));
    }

    #[test]
    fn increment_updates_integer_atomically() {
        let store = Store::new();

        assert_eq!(store.increment(b"counter").unwrap(), 1);
        assert_eq!(store.increment(b"counter").unwrap(), 2);

        assert_eq!(store.get(b"counter").unwrap(), Some(b"2".to_vec()));

        store.set(b"counter".to_vec(), b"100".to_vec()).unwrap();

        assert_eq!(store.increment(b"counter").unwrap(), 101);

        store.set(b"counter".to_vec(), b"hello".to_vec()).unwrap();

        assert!(matches!(
            store.increment(b"counter"),
            Err(StoreError::InvalidInteger)
        ));

        // Invalid increments must not overwrite the original value.
        assert_eq!(store.get(b"counter").unwrap(), Some(b"hello".to_vec()));
    }

    #[test]
    fn decrement_and_integer_boundaries() {
        let store = Store::new();

        // A missing key starts at zero.
        assert_eq!(store.decrement(b"counter").unwrap(), -1);
        assert_eq!(store.decrement(b"counter").unwrap(), -2);
        assert_eq!(store.increment(b"counter").unwrap(), -1);

        // Maximum integer cannot be incremented.
        store
            .set(b"counter".to_vec(), i64::MAX.to_string().into_bytes())
            .unwrap();

        assert!(matches!(
            store.increment(b"counter"),
            Err(StoreError::IntegerOverflow)
        ));

        assert_eq!(
            store.get(b"counter").unwrap(),
            Some(i64::MAX.to_string().into_bytes())
        );

        // Minimum integer cannot be decremented.
        store
            .set(b"counter".to_vec(), i64::MIN.to_string().into_bytes())
            .unwrap();

        assert!(matches!(
            store.decrement(b"counter"),
            Err(StoreError::IntegerOverflow)
        ));

        assert_eq!(
            store.get(b"counter").unwrap(),
            Some(i64::MIN.to_string().into_bytes())
        );
    }

    #[test]
    fn snapshot_exports_live_entries() {
        let store = Store::new();

        store
            .set(b"persistent".to_vec(), b"hello".to_vec())
            .unwrap();

        store.set(b"temporary".to_vec(), b"world".to_vec()).unwrap();

        store.expire(b"temporary", Duration::from_secs(60)).unwrap();

        // Insert an already-expired entry.
        {
            let mut entries = store.entries.write().unwrap();

            entries.insert(
                b"stale".to_vec(),
                Entry {
                    value: b"old".to_vec(),
                    expires_at: Some(unix_timestamp_ms().unwrap() - 1000),
                },
            );
        }

        let snapshot = store.snapshot().unwrap();

        assert_eq!(snapshot.version, SNAPSHOT_VERSION);
        assert_eq!(snapshot.entries.len(), 2);

        let persistent = snapshot
            .entries
            .iter()
            .find(|entry| entry.key == b"persistent")
            .unwrap();

        assert_eq!(persistent.value, b"hello");
        assert_eq!(persistent.expires_at_unix_ms, None);

        let temporary = snapshot
            .entries
            .iter()
            .find(|entry| entry.key == b"temporary")
            .unwrap();

        assert_eq!(temporary.value, b"world");
        assert!(temporary.expires_at_unix_ms.is_some());

        // Expired entries must not enter the snapshot.
        assert!(!snapshot.entries.iter().any(|entry| entry.key == b"stale"));
    }

    #[test]
    fn restore_preserves_remaining_ttl() {
        let store = Store::new();

        // Create an expiration timestamp 60 seconds
        // into the future, expressed as Unix milliseconds.
        let expires_at = SystemTime::now()
            .checked_add(Duration::from_secs(60))
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();

        let snapshot = Snapshot {
            version: SNAPSHOT_VERSION,
            entries: vec![SnapshotEntry {
                key: b"temporary".to_vec(),
                value: b"hello".to_vec(),
                expires_at_unix_ms: Some(u64::try_from(expires_at).unwrap()),
            }],

            last_sequence: 0,
        };

        store.restore(&snapshot).unwrap();

        assert_eq!(store.get(b"temporary").unwrap(), Some(b"hello".to_vec()));

        match store.ttl(b"temporary").unwrap() {
            Ttl::ExpiresIn(remaining) => {
                assert!(remaining > Duration::from_secs(55));
                assert!(remaining <= Duration::from_secs(60));
            }
            other => panic!("Expected an expiring key, got {other:?}"),
        }
    }

    #[test]
    fn invalid_snapshot_preserves_existing_data() {
        let store = Store::new();

        store.set(b"original".to_vec(), b"safe".to_vec()).unwrap();

        let snapshot = Snapshot {
            version: SNAPSHOT_VERSION,
            entries: vec![
                SnapshotEntry {
                    key: b"duplicate".to_vec(),
                    value: b"first".to_vec(),
                    expires_at_unix_ms: None,
                },
                SnapshotEntry {
                    key: b"duplicate".to_vec(),
                    value: b"second".to_vec(),
                    expires_at_unix_ms: None,
                },
            ],
            last_sequence: 0,
        };

        assert_eq!(store.restore(&snapshot), Err(RestoreError::DuplicateKey));

        // The original database must remain unchanged.
        assert_eq!(store.get(b"original").unwrap(), Some(b"safe".to_vec()));

        assert_eq!(store.get(b"duplicate").unwrap(), None);
    }
    #[test]
    fn restore_replaces_existing_data() {
        let store = Store::new();

        store.set(b"old".to_vec(), b"previous".to_vec()).unwrap();

        let snapshot = Snapshot {
            version: SNAPSHOT_VERSION,
            entries: vec![
                SnapshotEntry {
                    key: b"counter".to_vec(),
                    value: b"42".to_vec(),
                    expires_at_unix_ms: None,
                },
                SnapshotEntry {
                    key: b"expired".to_vec(),
                    value: b"stale".to_vec(),
                    expires_at_unix_ms: Some(1),
                },
            ],
            last_sequence: 0,
        };

        store.restore(&snapshot).unwrap();

        // The snapshot replaces the old database.
        assert_eq!(store.get(b"old").unwrap(), None);

        // Persistent entries are restored.
        assert_eq!(store.get(b"counter").unwrap(), Some(b"42".to_vec()));

        // Expired entries are skipped.
        assert_eq!(store.get(b"expired").unwrap(), None);
    }
    #[test]
    fn snapshot_captures_wal_sequence() {
        let store = Store::new();

        store.set(b"counter".to_vec(), b"100".to_vec()).unwrap();

        let snapshot = store.snapshot_at_sequence(42).unwrap();

        assert_eq!(snapshot.version, SNAPSHOT_VERSION);
        assert_eq!(snapshot.last_sequence, 42);
        assert_eq!(snapshot.entries.len(), 1);
    }

    #[test]
    fn logged_mutation_uses_the_persisted_timestamp() {
        let store = Store::new();
        store.set(b"key".to_vec(), b"value".to_vec()).unwrap();
        let mut recorded = None;
        let response = store.mutate_logged(
            &Request::Expire {
                key: b"key".to_vec(),
                seconds: 60,
            },
            |timestamp| {
                recorded = Some(timestamp);
                Ok(())
            },
        );

        assert_eq!(response, Response::Integer(1));
        let snapshot = store.snapshot().unwrap();
        assert_eq!(
            snapshot.entries[0].expires_at_unix_ms,
            Some(recorded.unwrap() + 60_000)
        );
    }

    #[test]
    fn failed_persistence_does_not_publish_mutation() {
        let store = Store::new();
        store.set(b"key".to_vec(), b"10".to_vec()).unwrap();

        let response = store.mutate_logged(
            &Request::Increment {
                key: b"key".to_vec(),
            },
            |_| Err(std::io::Error::other("simulated WAL failure")),
        );

        assert_eq!(response, Response::Error(ErrorCode::ServiceUnavailable));
        assert_eq!(store.get(b"key").unwrap(), Some(b"10".to_vec()));
    }

    #[test]
    fn invalid_mutation_does_not_call_persistence() {
        let store = Store::new();
        store.set(b"key".to_vec(), b"invalid".to_vec()).unwrap();

        let response = store.mutate_logged(
            &Request::Increment {
                key: b"key".to_vec(),
            },
            |_| panic!("invalid mutation must not enter WAL"),
        );

        assert_eq!(response, Response::Error(ErrorCode::BadRequest));
        assert_eq!(store.get(b"key").unwrap(), Some(b"invalid".to_vec()));
    }

    #[test]
    fn grouped_mutations_validate_against_staged_state() {
        let store = Store::new();
        let requests = [
            Request::Set {
                key: b"counter".to_vec(),
                value: b"10".to_vec(),
            },
            Request::Increment {
                key: b"counter".to_vec(),
            },
            Request::Expire {
                key: b"counter".to_vec(),
                seconds: i64::MAX,
            },
            Request::Increment {
                key: b"counter".to_vec(),
            },
        ];
        let responses = store.mutate_logged_batch(&requests, |records| {
            let indexes: Vec<_> = records.iter().map(|(index, _)| *index).collect();
            assert_eq!(indexes, [0, 1, 3]);
            Ok(())
        });

        assert_eq!(
            responses,
            [
                Response::Ok,
                Response::Integer(11),
                Response::Error(ErrorCode::BadRequest),
                Response::Integer(12),
            ]
        );
        assert_eq!(store.get(b"counter").unwrap(), Some(b"12".to_vec()));
    }

    #[test]
    fn failed_group_persistence_discards_all_staged_edits() {
        let store = Store::new();
        store.set(b"counter".to_vec(), b"10".to_vec()).unwrap();
        let requests = [
            Request::Increment {
                key: b"counter".to_vec(),
            },
            Request::Increment {
                key: b"counter".to_vec(),
            },
        ];

        let responses = store.mutate_logged_batch(&requests, |_| {
            Err(std::io::Error::other("simulated group sync failure"))
        });

        assert_eq!(
            responses,
            [
                Response::Error(ErrorCode::ServiceUnavailable),
                Response::Error(ErrorCode::ServiceUnavailable),
            ]
        );
        assert_eq!(store.get(b"counter").unwrap(), Some(b"10".to_vec()));
    }

    #[test]
    fn read_expiration_must_not_diverge_from_replay_after_clock_rollback() {
        use crate::codec::encode_request;
        use crate::wal::replay::ReplayState;

        // Simulate a forward clock observation by GET, followed by a mutation
        // whose authoritative timestamp is earlier than that observation.
        // No system clock changes or sleeps are required.
        let observed = unix_timestamp_ms().unwrap();
        let deadline = observed - 1000;
        let edit_timestamp = deadline - 1;
        let snapshot = Snapshot {
            version: SNAPSHOT_VERSION,
            last_sequence: 0,
            entries: vec![SnapshotEntry {
                key: b"counter".to_vec(),
                value: b"10".to_vec(),
                expires_at_unix_ms: Some(deadline),
            }],
        };

        let store = Store::new();
        store.restore_at(&snapshot, edit_timestamp).unwrap();
        assert_eq!(store.get(b"counter").unwrap(), None);

        let request = Request::Increment {
            key: b"counter".to_vec(),
        };
        let entries = store.entries.read().unwrap();
        let current = entries
            .get(b"counter".as_slice())
            .filter(|entry| !entry.is_expired_at(edit_timestamp));
        let (_, live_response) =
            Store::prepare_mutation(&request, current, edit_timestamp).unwrap();

        let mut replay = ReplayState::from_snapshot(snapshot).unwrap();
        replay
            .apply(&encode_request(&request).unwrap(), edit_timestamp)
            .unwrap();
        let recovered = replay.into_snapshot(1, edit_timestamp);
        let replayed_value = std::str::from_utf8(&recovered.entries[0].value)
            .unwrap()
            .parse::<i64>()
            .unwrap();

        assert_eq!(live_response, Response::Integer(replayed_value));
    }

    #[test]
    fn failed_acknowledgement_does_not_guarantee_wal_rollback() {
        use crate::codec::encode_request;
        use crate::wal::record::{RecordKind, WalRecord};
        use crate::wal::recovery::recover;
        use crate::wal::writer::WalWriter;

        let directory = tempfile::tempdir().unwrap();
        let wal_path = directory.path().join("wal.log");
        let snapshot_path = directory.path().join("snapshot.json");
        let store = Store::new();
        let mut writer = WalWriter::open(&wal_path, 0, 0).unwrap();
        let request = Request::Increment {
            key: b"counter".to_vec(),
        };

        // A complete record can reach stable storage even if the operation
        // later reports an I/O failure. Simulate that ambiguous outcome.
        let response = store.mutate_logged(&request, |timestamp| {
            writer.append(WalRecord {
                kind: RecordKind::Command,
                sequence: 1,
                timestamp_unix_ms: timestamp,
                transaction_id: 0,
                payload: encode_request(&request).unwrap(),
            })?;
            writer.sync()?;
            Err(std::io::Error::other("simulated ambiguous sync failure"))
        });

        assert_eq!(response, Response::Error(ErrorCode::ServiceUnavailable));
        assert_eq!(store.get(b"counter").unwrap(), None);
        drop(writer);

        let recovered = recover(&snapshot_path, &wal_path, unix_timestamp_ms().unwrap()).unwrap();
        assert_eq!(recovered.snapshot.last_sequence, 1);
        assert_eq!(recovered.snapshot.entries[0].value, b"1");
    }

    #[test]
    fn durable_checkpoint_prunes_the_same_entries_from_live_state() {
        let store = Store::new();
        let observed = unix_timestamp_ms().unwrap();
        let snapshot = Snapshot {
            version: SNAPSHOT_VERSION,
            last_sequence: 0,
            entries: vec![SnapshotEntry {
                key: b"expired".to_vec(),
                value: b"10".to_vec(),
                expires_at_unix_ms: Some(observed - 1000),
            }],
        };
        store.restore_at(&snapshot, observed - 2000).unwrap();

        assert_eq!(store.get(b"expired").unwrap(), None);
        assert!(
            store
                .checkpoint_logged(1, |_| {
                    Err(std::io::Error::other("simulated checkpoint failure"))
                })
                .is_err()
        );
        assert!(
            store
                .entries
                .read()
                .unwrap()
                .contains_key(b"expired".as_slice())
        );

        let count = store
            .checkpoint_logged(1, |checkpoint| {
                assert!(checkpoint.entries.is_empty());
                assert_eq!(checkpoint.last_sequence, 1);
                Ok(())
            })
            .unwrap();
        assert_eq!(count, 0);
        assert!(
            !store
                .entries
                .read()
                .unwrap()
                .contains_key(b"expired".as_slice())
        );
    }
}
