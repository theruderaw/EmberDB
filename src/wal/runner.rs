//! Serialize WAL-backed mutations and publish only after persistence succeeds.

use std::io;
use std::path::PathBuf;
use std::sync::Mutex;

use crate::codec::{ErrorCode, Request, Response, encode_request};
use crate::command::execute;
use crate::store::Store;
use crate::wal::record::{RecordKind, WalRecord};
use crate::wal::writer::WalWriter;

pub struct WalRunner {
    writer: Mutex<WalWriter>,
    snapshot_path: PathBuf,
}

impl WalRunner {
    pub fn new(writer: WalWriter, snapshot_path: PathBuf) -> Self {
        Self {
            writer: Mutex::new(writer),
            snapshot_path,
        }
    }

    pub fn execute(&self, store: &Store, request: Request) -> Response {
        if !matches!(
            request,
            Request::Set { .. }
                | Request::Delete { .. }
                | Request::Expire { .. }
                | Request::Increment { .. }
                | Request::Decrement { .. }
        ) {
            return execute(store, request);
        }

        let Ok(mut writer) = self.writer.lock() else {
            return Response::Error(ErrorCode::ServiceUnavailable);
        };
        if writer.is_failed() {
            return Response::Error(ErrorCode::ServiceUnavailable);
        }

        let response = store.mutate_logged(&request, |timestamp| {
            let sequence = writer
                .last_sequence()
                .checked_add(1)
                .ok_or_else(|| io::Error::other("WAL sequence exhausted"))?;
            let payload = encode_request(&request)
                .map_err(|error| io::Error::other(format!("WAL encoding failed: {error:?}")))?;
            writer.append(WalRecord {
                kind: RecordKind::Command,
                sequence,
                timestamp_unix_ms: timestamp,
                transaction_id: 0,
                payload,
            })?;
            writer.sync()
        });

        // A successful edit is already committed. If checkpointing fails,
        // suspend subsequent writes without changing its response.
        if !matches!(response, Response::Error(_))
            && writer.checkpoint_required()
            && let Err(error) = self.checkpoint_locked(store, &mut writer)
        {
            eprintln!("Automatic WAL checkpoint failed: {error}");
        }

        response
    }

    pub fn checkpoint(&self, store: &Store) -> io::Result<usize> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| io::Error::other("WAL runner lock poisoned"))?;
        self.checkpoint_locked(store, &mut writer)
    }

    fn checkpoint_locked(&self, store: &Store, writer: &mut WalWriter) -> io::Result<usize> {
        if writer.is_failed() {
            return Err(io::Error::other("WAL writer requires recovery"));
        }
        let snapshot = match store.snapshot_at_sequence(writer.last_sequence()) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                writer.suspend();
                return Err(io::Error::other(format!(
                    "snapshot creation failed: {error:?}"
                )));
            }
        };

        writer.checkpoint(&self.snapshot_path, &snapshot)?;
        Ok(snapshot.entries.len())
    }

    pub fn last_sequence(&self) -> io::Result<u64> {
        let writer = self
            .writer
            .lock()
            .map_err(|_| io::Error::other("WAL runner lock poisoned"))?;
        if writer.is_failed() {
            return Err(io::Error::other("WAL writer requires recovery"));
        }
        Ok(writer.last_sequence())
    }
}
