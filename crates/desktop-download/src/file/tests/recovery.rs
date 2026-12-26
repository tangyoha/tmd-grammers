//! Synthetic media with the same length as MiniOS 354. The bytes come
//! exclusively from loopback and have no relationship to the public ISO.
use super::*;
use futures_util::{StreamExt, stream};
use std::collections::HashSet;
use tokio::task::JoinSet;

const BYTES: u64 = 1_185_804_288;
const SHA256: &str = "f69758ea11dacceb0b96927444a40965e9787f91f6da7f0752d1e474e0a708c6";

fn pattern(offset: u64, n: usize) -> Vec<u8> {
    assert!(n.is_multiple_of(8));
    (offset / 8..(offset + n as u64) / 8)
        .flat_map(|i| i.wrapping_mul(0x9e3779b97f4a7c15).to_le_bytes())
        .collect()
}

async fn serve(listener: TcpListener) -> HashSet<i64> {
    // One of four initial sessions suffers an ACK + disconnect followed by
    // a silent reconnect. The other three must continue making progress.
    let mut a = Peer::accept(&listener, true).await;
    let initial = a.batch(8).await;
    let mut others = Vec::new();
    for _ in 1..4 {
        others.push(Peer::accept(&listener, true).await);
    }
    let last = a.ack_and_disconnect(&initial).await;

    let mut b = Peer::accept(&listener, true).await;
    let replay = b.batch(8).await;
    assert_eq!(replay, initial);
    let silent = tokio::spawn(async move {
        tokio::io::copy(&mut b.io, &mut tokio::io::sink())
            .await
            .unwrap();
    });

    let mut peers = JoinSet::new();
    let initial = Arc::new(initial);
    for _ in 0..crate::MAX_SESSIONS {
        let mut peer = match others.pop() {
            Some(peer) => peer,
            None => Peer::accept(&listener, true).await,
        };
        let initial = initial.clone();
        peers.spawn(async move {
            let mut session = None;
            let mut repeated = HashSet::new();
            peer.continue_after(last);
            while let Some(mut requests) = peer.requests().await {
                requests.reverse();
                for r in requests {
                    assert_eq!(*session.get_or_insert(r.session), r.session);
                    if initial.iter().any(|p| p.offset == r.offset) {
                        assert!(initial.contains(&r));
                        assert!(repeated.insert(r.offset));
                    }
                    let n = expected(BYTES, r.offset).unwrap();
                    peer.respond(r.id, pattern(r.offset, n)).await;
                }
            }
            if session == Some(initial[0].session) {
                assert_eq!(repeated.len(), 8);
            }
            session.unwrap()
        });
    }
    let mut ids = HashSet::new();
    while let Some(res) = peers.join_next().await {
        assert!(ids.insert(res.unwrap()));
    }
    assert!(ids.contains(&initial[0].session));
    silent.await.unwrap();
    ids
}

#[tokio::test]
#[ignore = "1.19 GB encrypted loopback, run with --release --ignored"]
async fn whole_354_length_with_ack_disconnect_and_silent_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = Local(listener.local_addr().unwrap());
    let engine = Engine::new(Config::new(1, None), guard()).unwrap();
    seed(&engine.hub.keys, &plan(host.0));
    let server = tokio::spawn(serve(listener));
    let file = engine.open(&host, 77, 0, description(BYTES)).await.unwrap();
    let mut checked = 0;
    let mut hash = Sha256::new();
    let count = BYTES.div_ceil(PART as u64);
    let mut reads = stream::iter(0..count)
        .map(|i| {
            let off = i * PART as u64;
            file.read(off, expected(BYTES, off).unwrap())
        })
        .buffered(file.workers(PART));
    timeout(Duration::from_secs(180), async {
        while let Some(result) = reads.next().await {
            let data = result.unwrap();
            assert_eq!(data.len(), expected(BYTES, checked).unwrap());
            assert_eq!(data, pattern(checked, data.len()));
            hash.update(&data);
            checked += data.len() as u64;
        }
    })
    .await
    .expect("loopback did not complete");
    drop(reads);
    assert_eq!(file.fetched(), BYTES);
    assert_eq!(checked, BYTES);
    // Python hashlib over little-endian NumPy uint64 arange(0,BYTES/8)
    // multiplied by 0x9e3779b97f4a7c15 with unsigned wrapping.
    let digest = hex::encode(hash.finalize());
    assert_eq!(digest, SHA256);
    assert_eq!(file.retries(), 0);
    assert_eq!(engine.active_requests(), 0);
    let stats = engine.snapshot();
    assert_eq!(stats.peak_sessions, 8);
    assert_eq!(stats.media_eof + stats.media_io, 1);
    assert_eq!(stats.receive_timeouts, 1);
    assert_eq!(stats.socket_reconnects, 2);
    assert_eq!(stats.session_replays, 16);
    assert_eq!(stats.file_requests, count + stats.session_replays);
    assert_eq!(stats.verified_bytes, checked);
    assert_eq!(
        stats.unhandled_disconnects + stats.data_errors + stats.part_retries,
        0
    );
    drop((file, engine));
    let ids = timeout(Duration::from_secs(8), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ids.len(), 8);
    println!(
        "checked={checked} parts={count} sha256={digest} active_sessions={} replays={} reconnects={} part_retries={} receive_timeouts={}",
        ids.len(),
        stats.session_replays,
        stats.socket_reconnects,
        stats.part_retries,
        stats.receive_timeouts
    );
}
