//! Serialize WAL-backed mutations and publish only after persistence succeeds.

use std::io;
use std::sync::Mutex;

use crate::codec::{ErrorCode, Request, Response, encode_request};
use crate::command::execute;
use crate::store::Store;
use crate::wal::record::{RecordKind, WalRecord};
use crate::wal::writer::WalWriter;

pub struct WalRunner {
    writer: Mutex<WalWriter>,
}

impl WalRunner {
    pub fn new(writer: WalWriter) -> Self {
        Self {
            writer: Mutex::new(writer),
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

        store.mutate_logged(&request, |timestamp| {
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
        })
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
