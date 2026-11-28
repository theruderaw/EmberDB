//! Dedicated mutation runner with configurable WAL synchronization.

use std::io::{self, ErrorKind};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use crate::codec::{ErrorCode, Request, Response, encode_request};
use crate::command::execute;
use crate::config::{WAL_MAX_SIZE_BYTES, WalConfig, WalSyncMode};
use crate::store::Store;
use crate::wal::record::{RECORD_OVERHEAD, RecordKind, WalRecord};
use crate::wal::writer::WalWriter;

struct Job {
    request: Request,
    mode: WalSyncMode,
    reply: Sender<Response>,
}

enum Message {
    Mutation(Job),
    Checkpoint(Sender<io::Result<usize>>),
    Stop,
}

pub struct WalRunner {
    sender: Sender<Message>,
    worker: Option<JoinHandle<()>>,
    store: Arc<Store>,
    default_mode: WalSyncMode,
}

impl WalRunner {
    pub fn new(
        store: Arc<Store>,
        writer: WalWriter,
        snapshot_path: PathBuf,
        config: WalConfig,
    ) -> io::Result<Self> {
        let (sender, receiver) = mpsc::channel();
        let default_mode = config.sync_mode;
        let worker_store = Arc::clone(&store);
        let worker = thread::Builder::new()
            .name("ember-wal".into())
            .spawn(move || {
                Worker {
                    store: worker_store,
                    writer,
                    snapshot_path,
                    config,
                    dirty_since: None,
                }
                .run(receiver);
            })?;

        Ok(Self {
            sender,
            worker: Some(worker),
            store,
            default_mode,
        })
    }

    pub fn execute(&self, request: Request) -> Response {
        self.execute_with_policy(request, None, false)
    }

    /// Internal callers may override the default. Atomic execution pathways
    /// must set require_always, and cannot explicitly request weaker durability.
    pub fn execute_with_policy(
        &self,
        request: Request,
        override_mode: Option<WalSyncMode>,
        require_always: bool,
    ) -> Response {
        let mode = override_mode.unwrap_or(if require_always {
            WalSyncMode::Always
        } else {
            self.default_mode
        });
        if require_always && mode != WalSyncMode::Always {
            return Response::Error(ErrorCode::BadRequest);
        }

        if !matches!(
            request,
            Request::Set { .. }
                | Request::Delete { .. }
                | Request::Expire { .. }
                | Request::Increment { .. }
                | Request::Decrement { .. }
        ) {
            return execute(&self.store, request);
        }

        let (reply, receiver) = mpsc::channel();
        if self
            .sender
            .send(Message::Mutation(Job {
                request,
                mode,
                reply,
            }))
            .is_err()
        {
            return Response::Error(ErrorCode::ServiceUnavailable);
        }
        receiver
            .recv()
            .unwrap_or(Response::Error(ErrorCode::ServiceUnavailable))
    }

    pub fn checkpoint(&self) -> io::Result<usize> {
        let (reply, receiver) = mpsc::channel();
        self.sender
            .send(Message::Checkpoint(reply))
            .map_err(|_| io::Error::other("WAL runner stopped"))?;
        receiver
            .recv()
            .map_err(|_| io::Error::other("WAL runner stopped"))?
    }
}

impl Drop for WalRunner {
    fn drop(&mut self) {
        let _ = self.sender.send(Message::Stop);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

struct Worker {
    store: Arc<Store>,
    writer: WalWriter,
    snapshot_path: PathBuf,
    config: WalConfig,
    dirty_since: Option<Instant>,
}

impl Worker {
    fn run(&mut self, receiver: Receiver<Message>) {
        let mut pending = None;

        loop {
            self.sync_if_due();
            let message = if let Some(message) = pending.take() {
                message
            } else if let Some(since) = self.dirty_since {
                match receiver
                    .recv_timeout(self.config.sync_interval.saturating_sub(since.elapsed()))
                {
                    Ok(message) => message,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            } else {
                match receiver.recv() {
                    Ok(message) => message,
                    Err(_) => break,
                }
            };

            match message {
                Message::Stop => break,
                Message::Checkpoint(reply) => {
                    let _ = reply.send(self.checkpoint());
                }
                Message::Mutation(job) if job.mode == WalSyncMode::Group => {
                    let mut jobs = vec![job];
                    let started = Instant::now();

                    while jobs.len() < self.config.group_commit.max_batch_size {
                        let remaining = self
                            .config
                            .group_commit
                            .max_wait
                            .saturating_sub(started.elapsed());
                        if remaining.is_zero() {
                            break;
                        }
                        match receiver.recv_timeout(remaining) {
                            Ok(Message::Mutation(job)) if job.mode == WalSyncMode::Group => {
                                jobs.push(job);
                            }
                            Ok(message) => {
                                pending = Some(message);
                                break;
                            }
                            Err(_) => break,
                        }
                    }

                    self.process(jobs, WalSyncMode::Group);
                }
                Message::Mutation(job) => {
                    let mode = job.mode;
                    self.process(vec![job], mode);
                }
            }
        }

        if self.dirty_since.is_some() {
            self.sync_pending();
        }
    }

    fn process(&mut self, jobs: Vec<Job>, mode: WalSyncMode) {
        if self.writer.is_failed() {
            for job in jobs {
                let _ = job
                    .reply
                    .send(Response::Error(ErrorCode::ServiceUnavailable));
            }
            return;
        }

        let (requests, replies): (Vec<_>, Vec<_>) =
            jobs.into_iter().map(|job| (job.request, job.reply)).unzip();
        let sync = matches!(mode, WalSyncMode::Always | WalSyncMode::Group);
        let started = Instant::now();
        let mut appended = false;
        let mut persist = |records: &[(usize, u64)]| {
            let result = Self::persist(&mut self.writer, &requests, records, sync);
            if result.is_ok() {
                appended = true;
            } else {
                self.writer.suspend();
            }
            result
        };
        let responses = if requests.len() == 1 {
            vec![
                self.store
                    .mutate_logged(&requests[0], |timestamp| persist(&[(0, timestamp)])),
            ]
        } else {
            self.store.mutate_logged_batch(&requests, persist)
        };

        if appended {
            if sync {
                self.dirty_since = None;
            } else if mode == WalSyncMode::Periodic && self.dirty_since.is_none() {
                self.dirty_since = Some(started);
            }

            // Checkpoint failure suspends future edits. Do not change the
            // response for a command already published at its chosen durability.
            if self.writer.checkpoint_required()
                && let Err(error) = self.checkpoint()
            {
                eprintln!("Automatic WAL checkpoint failed: {error}");
            }
        }

        for (reply, response) in replies.into_iter().zip(responses) {
            let _ = reply.send(response);
        }
    }

    fn persist(
        writer: &mut WalWriter,
        requests: &[Request],
        records: &[(usize, u64)],
        sync: bool,
    ) -> io::Result<()> {
        // Validate capacity and sequence for the whole batch before appending.
        let mut sequence = writer.last_sequence();
        let mut size = writer.size();
        let mut batch = Vec::with_capacity(records.len());
        for &(index, timestamp) in records {
            sequence = sequence
                .checked_add(1)
                .ok_or_else(|| io::Error::other("WAL sequence exhausted"))?;
            let payload = encode_request(&requests[index])
                .map_err(|error| io::Error::other(format!("WAL encoding failed: {error:?}")))?;
            size = size
                .checked_add((RECORD_OVERHEAD + payload.len()) as u64)
                .ok_or_else(|| io::Error::other("WAL size overflow"))?;
            if size > WAL_MAX_SIZE_BYTES {
                return Err(io::Error::new(
                    ErrorKind::StorageFull,
                    "WAL maximum capacity exceeded",
                ));
            }
            batch.push(WalRecord {
                kind: RecordKind::Command,
                sequence,
                timestamp_unix_ms: timestamp,
                transaction_id: 0,
                payload,
            });
        }

        for record in batch {
            writer.append(record)?;
        }
        if sync {
            writer.sync()?;
        }
        Ok(())
    }

    fn sync_if_due(&mut self) {
        if self
            .dirty_since
            .is_some_and(|since| since.elapsed() >= self.config.sync_interval)
        {
            self.sync_pending();
        }
    }

    fn sync_pending(&mut self) {
        self.dirty_since = None;
        if let Err(error) = self.writer.sync() {
            self.writer.suspend();
            eprintln!("Periodic WAL synchronization failed: {error}");
        }
    }

    fn checkpoint(&mut self) -> io::Result<usize> {
        if self.writer.is_failed() {
            return Err(io::Error::other("WAL writer requires recovery"));
        }
        let snapshot = match self.store.snapshot_at_sequence(self.writer.last_sequence()) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.writer.suspend();
                return Err(io::Error::other(format!(
                    "snapshot creation failed: {error:?}"
                )));
            }
        };

        self.writer.checkpoint(&self.snapshot_path, &snapshot)?;
        self.dirty_since = None;
        Ok(snapshot.entries.len())
    }
}
