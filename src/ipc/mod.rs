//! IPC v2. One authenticated account, one reader, an independent writer,
//! bounded metadata queries, and bounded DC-priority file transfers.
mod delivery;
mod download;
mod engine;
mod paths;
pub(super) mod probe;
mod publish;
#[cfg(windows)]
pub(crate) mod repair;
mod wire;
use crate::{Request, Result, dc_cache, queue};
use futures_util::{StreamExt, future::LocalBoxFuture, stream::FuturesUnordered};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};
use tdl_rust::user::{Account, History, TopicRequest};
use tokio::sync::oneshot;
pub(crate) use wire::Setup;
pub(super) use wire::handshake;

#[derive(Deserialize)]
#[serde(tag = "method", rename_all = "snake_case", deny_unknown_fields)]
enum Query {
    Identity,
    ResolveChat {
        peer: String,
        #[serde(default)]
        linked: bool,
    },
    Messages {
        peer: String,
        ids: Vec<i32>,
    },
    History {
        peer: String,
        page: History,
    },
    ForumTopics {
        peer: String,
        page: TopicRequest,
    },
    Album {
        peer: String,
        message_id: i32,
    },
    Discussion {
        peer: String,
        message_id: i32,
    },
    Permissions {
        peer: String,
        member: String,
    },
}

#[derive(Deserialize)]
#[serde(
    tag = "op",
    content = "args",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Command {
    Ping,
    Status,
    Shutdown,
    Cancel {
        target: u64,
    },
    Read(Query),
    Download(download::Item),
    SendPrepare {
        ticket: String,
        job: tdl_rust::user::delivery::Send,
    },
    Send(publish::Ticket),
    SendStatus(publish::Ticket),
    SendAck(publish::Ticket),
}

struct Service<'a> {
    backend: engine::Backend,
    user: Account<'a>,
    root: paths::Root,
    tickets: publish::Tickets,
    out: wire::Output,
    part_size: usize,
    workers: usize,
    schedule: crate::cli::Schedule,
    cache: Option<&'a dc_cache::Cache>,
    peer_cache_error: std::cell::Cell<bool>,
    budget: queue::RetryBudget,
    paths: download::Reservations,
    hints: download::Hints,
    cleanup_pending: std::cell::Cell<u64>,
}

impl Service<'_> {
    async fn read(&self, query: Query) -> Result<Value> {
        let user = &self.user;
        Ok(match query {
            Query::Identity => json!(user.me.chat),
            Query::ResolveChat { peer, linked } => {
                let chat = user.chat(&peer, linked).await?;
                if let Some(cache) = self.cache {
                    let peers = std::iter::once(&chat.id)
                        .chain(chat.linked_id.as_ref())
                        .filter_map(|id| user.reference(id));
                    if cache.save_peers(peers).is_err() {
                        self.peer_cache_error.set(true);
                    }
                }
                json!(chat)
            }
            Query::Messages { peer, ids } => {
                let d = user.resolve(&peer).await?;
                let rows = user.messages(&d, &ids).await?;
                // Only a lookup of one message comes right before its download.
                if let [Some(row)] = &rows[..]
                    && let Some(media) = &row.media
                {
                    self.hints.observe(media);
                }
                json!(rows)
            }
            Query::History { peer, page } => json!(user.history(&peer, page).await?),
            Query::ForumTopics { peer, page } => json!(user.forum_topics(&peer, page).await?),
            Query::Album { peer, message_id } => json!(user.album(&peer, message_id).await?),
            Query::Discussion { peer, message_id } => {
                json!(user.discussion(&peer, message_id).await?)
            }
            Query::Permissions { peer, member } => json!(user.permissions(&peer, &member).await?),
        })
    }

    async fn operation(
        &self,
        id: u64,
        cmd: Command,
        cancel: oneshot::Receiver<()>,
    ) -> (u64, Result<Value>) {
        let result = match cmd {
            Command::Read(q) => tokio::select! {
                biased;
                result=self.read(q)=>result,
                _=cancel=>Err("cancelled"),
            },
            Command::Download(job) => self.download(id, job, cancel).await,
            Command::Send(ticket) => self.send(id, ticket, cancel).await,
            _ => Err("invalid_command"),
        };
        (id, result)
    }

    async fn dispatch(&self, epoch: &str, binding: &str) -> Result<()> {
        let mut input = wire::input();
        let mut last = 0u64;
        let mut activity = Activity {
            schedule: self.schedule,
            workers: Some(self.workers),
            ..Default::default()
        };
        let mut running = FuturesUnordered::<LocalBoxFuture<'_, (u64, Result<Value>)>>::new();
        let mut idle = tokio::time::interval(Duration::from_secs(20));
        idle.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut closing = None;
        self.out.ready(&self.user.me.chat, binding)?;
        // On a broken pipe, cancel and drain the futures before dropping
        // directory guards or the profile lock. Writes are never replayed.
        let outcome = async {
            loop {
                if let Some(id) = closing
                    && running.is_empty()
                {
                    return self.out.finish(id, Ok(json!(true))).await;
                }
                tokio::select! {
                    biased;
                    Some((id,result))=running.next(),if !running.is_empty()=>{
                        activity.active.remove(&id);
                        self.out.finish(id,result).await?;
                    }
                    incoming=input.recv(),if closing.is_none()=>{
                        let Some(frame)=incoming.transpose()? else{return Ok(())};
                        frame.check(epoch,last)?;
                        last=frame.id;
                        let id=frame.id;
                        match frame.request {
                            Command::Ping=>self.out.finish(id,Ok(json!(true))).await?,
                            Command::Status=>{
                                if let Err(reason)=self.user.pool.check_session() {
                                    self.out.finish(id,Err(reason)).await?;
                                    continue;
                                }
                                let mut status=activity.status();
                                status.as_object_mut().unwrap().extend(self.user.pool.report().as_object().unwrap().clone());
                                status["schedule"]=json!(self.schedule);
                                status["slots"]=json!(activity.slots());
                                self.backend.report(&mut status, self.part_size);
                                status["workers"]=json!(self.workers);
                                status["job_retries"]=json!(self.budget.total());
                                status["cleanup_pending"]=json!(self.cleanup_pending.get());
                                status["peer_cache_error"]=json!(self.peer_cache_error.get());
                                self.out.finish(id,Ok(status)).await?;
                            },
                            Command::Cancel{target}=>{
                                let accepted=activity.cancel(target);
                                self.out.finish(id,Ok(json!({"accepted":accepted}))).await?;
                            }
                            Command::Shutdown=>{closing=Some(id);activity.stop();}
                            cmd @ (Command::SendPrepare{..}|Command::SendStatus(_)|Command::SendAck(_))=>{
                                let result = self.tickets.control(cmd, &activity);
                                self.out.finish(id,result).await?;
                            }
                            cmd=>{
                                let Some(cancel)=activity.admit(id,&cmd) else{
                                    self.out.finish(id,Err("busy")).await?;
                                    continue
                                };
                                running.push(Box::pin(self.operation(id,cmd,cancel)));
                            }
                        }
                    }
                    _=idle.tick()=>{
                        self.user.pool.check_session()?;
                    }
                }
            }
        }
        .await;
        activity.stop();
        while running.next().await.is_some() {}
        outcome
    }
}

/// The SDK uses the same number. A lookup may wait for the chat list, and must
/// not keep other links out. Pacing, not this number, limits the request rate.
/// The SDK holds sixteen requests at most: these, four transfers, one send and
/// four controls.
const QUERIES: usize = 7;

#[derive(Copy, Clone, PartialEq, Eq)]
enum Kind {
    Read,
    Write,
    Download,
}

#[derive(Default)]
struct Activity {
    workers: Option<usize>,
    schedule: crate::cli::Schedule,
    active: HashMap<u64, (Kind, Option<oneshot::Sender<()>>)>,
}

impl Activity {
    fn slots(&self) -> usize {
        self.schedule
            .slots()
            .min(self.workers.unwrap_or(usize::MAX).max(1))
    }

    fn admit(&mut self, id: u64, cmd: &Command) -> Option<oneshot::Receiver<()>> {
        let (kind, limit) = match cmd {
            Command::Read(_) => (Kind::Read, QUERIES),
            Command::Download(_) => (Kind::Download, self.slots()),
            Command::Send(_) => (Kind::Write, 1),
            _ => return None,
        };
        if self.active.values().filter(|(k, _)| *k == kind).count() >= limit {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        self.active.insert(id, (kind, Some(tx)));
        Some(rx)
    }

    fn cancel(&mut self, id: u64) -> bool {
        self.active
            .get_mut(&id)
            .and_then(|(_, tx)| tx.take())
            .is_some_and(|tx| tx.send(()).is_ok())
    }

    fn stop(&mut self) {
        for (_, tx) in self.active.values_mut() {
            if let Some(s) = tx.take() {
                let _ = s.send(());
            }
        }
    }

    fn status(&self) -> Value {
        let mut downloads: Vec<_> = self
            .active
            .iter()
            .filter_map(|(id, (kind, _))| (*kind == Kind::Download).then_some(*id))
            .collect();
        downloads.sort_unstable();
        json!({"download":downloads.first(),"downloads":downloads,"active_downloads":downloads.len(),"pending":self.active.len()})
    }
}

pub(super) async fn serve(
    user: Account<'_>,
    setup: wire::Setup,
    req: &Request,
    cache: Option<&dc_cache::Cache>,
) -> Result<()> {
    let (out, done) = wire::Output::new(setup.epoch.clone());
    let part_size = req.part_kib * 1024;
    let workers = req.workers;
    let backend = engine::Backend::new(req, user.pool, workers)?;
    let service = Service {
        backend,
        tickets: publish::Tickets::new(&req.workdir, user.id, &setup.binding, &setup.epoch)?,
        user,
        root: setup.root,
        out,
        workers,
        schedule: req.schedule,
        part_size,
        budget: queue::RetryBudget::default(),
        paths: Default::default(),
        hints: Default::default(),
        cleanup_pending: Default::default(),
        peer_cache_error: std::cell::Cell::new(false),
        cache,
    };
    let outcome = service.dispatch(&setup.epoch, &setup.binding).await;
    drop(service);
    tokio::time::timeout(Duration::from_secs(5), done)
        .await
        .map_err(|_| "output")?
        .map_err(|_| "output")??;
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn send_requires_a_ticket_and_cannot_take_a_second_payload() {
        let op = "a".repeat(64);
        let ticket = "b".repeat(64);
        let job = json!({"operation_id":op,"source":"1","target":"2","mode":"copy",
            "members":[{"message_id":1,"random_id":"9","text":"test","entities":[]}]});
        let parse = |op, args| serde_json::from_value::<Command>(json!({"op":op,"args":args}));
        assert!(parse("send", job.clone()).is_err());
        assert!(parse("send_prepare", json!({"ticket":ticket,"job":job})).is_ok());
        for cmd in ["send", "send_status", "send_ack"] {
            assert!(parse(cmd, json!({"ticket":ticket,"operation_id":op})).is_ok());
            assert!(parse(cmd, json!({"ticket":ticket,"operation_id":op,"job":job})).is_err());
        }
        assert!(wire::CAPS.contains(&"publish_ticket"));
    }

    #[test]
    fn forum_topics_is_advertised_as_a_read_query() {
        let wire = json!({"op":"read", "args":{
            "method":"forum_topics","peer":"-1000000000042",
            "page":{"ids":null,"cursor":null,"limit":50,"query":"书籍"}
        }});
        let cmd = serde_json::from_value::<Command>(wire).unwrap();
        assert!(matches!(cmd, Command::Read(Query::ForumTopics { .. })));
        assert!(wire::CAPS.contains(&"forum_topics"));
    }

    #[tokio::test]
    async fn desktop_admission_is_bounded_and_status_tracks_cancelled_until_terminal() {
        let mut a = Activity {
            schedule: crate::cli::Schedule::Priority,
            ..Default::default()
        };
        let job = Command::Download(download::Item {
            peer: "9".into(),
            message_id: 7,
            media_id: "document:8".into(),
            size: 10,
            path: "b".into(),
        });
        a.workers = Some(1);
        assert_eq!(a.slots(), 1);
        a.workers = Some(32);
        let mut pending = vec![];
        for id in [8, 1, 6, 2] {
            pending.push(a.admit(id, &job).unwrap());
        }
        assert_eq!(a.status()["downloads"], json!([1, 2, 6, 8]));
        assert_eq!(a.status()["download"], 1);
        assert!(a.cancel(2) && a.admit(9, &job).is_none());
        pending.pop().unwrap().await.unwrap();
        a.active.remove(&2);
        assert!(a.admit(9, &job).is_some());
        assert_eq!(a.status()["active_downloads"], 4);
    }

    #[tokio::test]
    async fn queries_have_no_claim_on_the_transfer_or_control_slots() {
        let mut active = Activity {
            schedule: crate::cli::Schedule::Single,
            ..Default::default()
        };
        let q = Command::Read(Query::Identity);
        let mut reads = vec![];
        for id in 101..101 + QUERIES as u64 {
            reads.push(active.admit(id, &q).unwrap())
        }
        assert!(active.admit(5, &q).is_none());
        let job = Command::Download(download::Item {
            peer: "9".into(),
            message_id: 3,
            media_id: "photo:5".into(),
            path: "a.jpg".into(),
            size: 7,
        });
        let task = active.admit(6, &job).unwrap();
        assert!(active.admit(7, &job).is_none());
        assert!(active.cancel(6));
        assert!(!active.cancel(6));
        task.await.unwrap();
        assert!(active.admit(8, &job).is_none());
        active.active.remove(&6);
        assert!(active.admit(9, &job).is_some());
        assert_eq!(active.status()["download"], 9);
        active.stop();
        for read in reads {
            read.await.unwrap()
        }
    }
}
