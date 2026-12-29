//! One-use send tickets. Only the current worker can own a job. Another
//! process can recover its outcome, but never reconstruct the send from disk.
mod storage;
#[cfg(test)]
mod tests;

use super::{Activity, Command, Kind};
use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    path::Path,
};
use tdl_rust::user::delivery::{Publication, Send, Sent};

const INVALID: &str = "invalid_publish_ticket";
const STORAGE: &str = "publish_storage";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Ticket {
    ticket: String,
    operation_id: String,
}

impl Ticket {
    fn check(&self) -> Result<()> {
        for value in [&self.ticket, &self.operation_id] {
            if value.len() != 64
                || !value
                    .bytes()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            {
                return Err(INVALID);
            }
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Run {
    key: Ticket,
    account: i64,
    binding: String,
    nonce: u64,
    count: usize,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum State {
    Prepared,
    Armed,
    Result { ids: Vec<Option<i32>> },
    Error { started: bool, error: String },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    run: Run,
    outcome: State,
}

impl Record {
    fn check(&self) -> Result<()> {
        let count = self.run.count;
        if !(1..=10).contains(&count) {
            return Err(STORAGE);
        }
        match &self.outcome {
            State::Result { ids } => {
                if ids.len() != count
                    || ids
                        .iter()
                        .enumerate()
                        .any(|(n, id)| id.is_some_and(|i| i <= 0 || ids[..n].contains(id)))
                {
                    return Err(STORAGE);
                }
            }
            State::Error { error, .. }
                if !(1..=64).contains(&error.len())
                    || !error
                        .bytes()
                        .all(|b| b == b'_' || b.is_ascii_lowercase() || b.is_ascii_digit()) =>
            {
                return Err(STORAGE);
            }
            _ => {}
        }
        Ok(())
    }
}

pub(super) struct Tickets {
    files: storage::Files,
    account: i64,
    binding: String,
    epoch: String,
    job: RefCell<Option<(Run, Send)>>,
    // One strictly increasing sequence per worker. ACK never makes an old
    // token reusable, and a different epoch can only read or retire it.
    last_ticket: Cell<u128>,
}

impl Tickets {
    pub fn new(profile: &Path, account: i64, binding: &str, epoch: &str) -> Result<Self> {
        Ok(Self {
            files: storage::Files::new(profile)?,
            account,
            binding: binding.into(),
            epoch: epoch.into(),
            job: RefCell::default(),
            last_ticket: Cell::default(),
        })
    }

    pub fn waiting(&self) -> bool {
        self.job.borrow().is_some()
    }

    pub fn control(&self, command: Command, activity: &Activity) -> Result<Value> {
        if activity
            .active
            .values()
            .any(|(kind, _)| *kind == Kind::Write)
        {
            return Err("busy");
        }
        match command {
            Command::SendPrepare { ticket, job } => self.prepare(ticket, job),
            Command::SendStatus(key) => self.recover(key, false),
            Command::SendAck(key) => self.recover(key, true),
            _ => Err("invalid_command"),
        }
    }

    fn prepare(&self, ticket: String, job: Send) -> Result<Value> {
        let key = Ticket {
            ticket,
            operation_id: job.operation_id.clone(),
        };
        key.check()?;
        let serial = u128::from_str_radix(key.ticket.strip_prefix(&self.epoch).ok_or(INVALID)?, 16)
            .map_err(|_| INVALID)?;
        if serial <= self.last_ticket.get() {
            return Err(INVALID);
        }
        if self.waiting() {
            return Err("busy");
        }
        if !(1..=10).contains(&job.members.len()) {
            return Err("invalid_delivery");
        }
        let run = Run {
            key,
            account: self.account,
            binding: self.binding.clone(),
            nonce: getrandom::u64().map_err(|_| STORAGE)?,
            count: job.members.len(),
        };
        let record = Record {
            run,
            outcome: State::Prepared,
        };
        self.last_ticket.set(serial);
        self.files.write(&record, None)?;
        self.job.replace(Some((record.run, job)));
        Ok(json!(true))
    }

    fn recover(&self, key: Ticket, ack: bool) -> Result<Value> {
        key.check()?;
        // Status is a settlement operation. Once we report a prepared job as
        // unsent, even a delayed send frame on this same pipe must fail.
        self.job.borrow_mut().take_if(|(run, _)| run.key == key);
        let Some((record, file)) = self.files.read(&key, ack)? else {
            return Ok(if ack {
                json!(true)
            } else {
                json!({"ticket":key.ticket,"operation_id":key.operation_id,
                    "state":"absent","started":false})
            });
        };
        if record.run.account != self.account || record.run.binding != self.binding {
            return Err(INVALID);
        }
        if ack {
            self.files.remove(&key, file)?;
            return Ok(json!(true));
        }
        let mut reply = json!(record.outcome);
        reply["ticket"] = json!(key.ticket);
        reply["operation_id"] = json!(key.operation_id);
        reply["started"] = json!(match record.outcome {
            State::Prepared => false,
            State::Armed | State::Result { .. } => true,
            State::Error { started, .. } => started,
        });
        Ok(reply)
    }

    /// All paths, including a cancelled transfer drained after a broken pipe,
    /// persist the terminal state before returning to the IPC writer.
    pub async fn execute(
        &self,
        key: Ticket,
        send: impl AsyncFnOnce(&Send, &Publication<'_>) -> Result<Sent>,
    ) -> Result<Value> {
        let (run, job) = self.take(key)?;
        let arm = || self.arm(&run);
        let publication = Publication::new(&arm);
        let sent = send(&job, &publication).await;
        // Never replace a record after an unsuccessful durable arm. Depending
        // on the failed barrier the previous or next version may be visible.
        if matches!(sent, Err(STORAGE)) {
            return Err(STORAGE);
        }
        let started = publication.started();
        self.finish(run, started, sent)
    }

    fn take(&self, key: Ticket) -> Result<(Run, Send)> {
        let (run, job) = self
            .job
            .borrow_mut()
            .take_if(|(run, _)| run.key == key)
            .ok_or(INVALID)?;
        self.files.expect(&run, State::Prepared)?;
        Ok((run, job))
    }

    fn arm(&self, run: &Run) -> Result<()> {
        let previous = self.files.expect(run, State::Prepared)?;
        self.files.write(
            &Record {
                run: run.clone(),
                outcome: State::Armed,
            },
            Some(previous),
        )
    }

    fn finish(&self, run: Run, started: bool, sent: Result<Sent>) -> Result<Value> {
        let expected = if started {
            State::Armed
        } else {
            State::Prepared
        };
        let previous = self.files.expect(&run, expected)?;
        let outcome = match &sent {
            Ok(sent) if started => State::Result {
                ids: sent.ids.clone(),
            },
            Ok(_) => return Err(STORAGE),
            Err(error) => State::Error {
                started,
                error: (*error).into(),
            },
        };
        self.files.write(&Record { run, outcome }, Some(previous))?;
        sent.map(|value| json!(value))
    }
}
