//! Sentinel ingest data-plane: OTLP/HTTP in, batched Kafka out.
//! Hot path: bytes pass-through, bounded queue + semaphore backpressure,
//! background batcher (500 msgs / 20ms) publishing with required_acks=1.
use axum::{extract::State, http::StatusCode, routing::post, Router};
use bytes::Bytes;
use flume::{Receiver, Sender};
use kafka::producer::{Compression, Producer, Record, RequiredAcks};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

const QUEUE_CAP: usize = 8192;
const BATCH_MAX: usize = 500;
const BATCH_WINDOW: Duration = Duration::from_millis(20);

#[derive(Clone)]
struct AppState {
    permits: Arc<tokio::sync::Semaphore>,
    tx: Sender<Bytes>,
    accepted: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

async fn logs(State(s): State<AppState>, body: Bytes) -> StatusCode {
    let Ok(_p) = s.permits.try_acquire_owned() else {
        s.dropped.fetch_add(1, Ordering::Relaxed);
        return StatusCode::TOO_MANY_REQUESTS; // backpressure: shed load, never OOM
    };
    if s.tx.try_send(body).is_err() {
        s.dropped.fetch_add(1, Ordering::Relaxed);
        return StatusCode::TOO_MANY_REQUESTS;
    }
    s.accepted.fetch_add(1, Ordering::Relaxed);
    StatusCode::ACCEPTED
}

/// Drain rx into Vec batches; pure function over the channel — unit testable.
fn drain_batch(rx: &Receiver<Bytes>) -> Vec<Bytes> {
    let mut out = Vec::with_capacity(BATCH_MAX);
    let deadline = Instant::now() + BATCH_WINDOW;
    while out.len() < BATCH_MAX {
        let timeout = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(timeout) {
            Ok(b) => out.push(b),
            Err(_) => break,
        }
    }
    out
}

fn publish_batch(brokers: &[String], batch: Vec<Bytes>) -> Result<usize, String> {
    let mut producer = Producer::from_hosts(brokers.to_vec())
        .with_required_acks(RequiredAcks::One)
        .with_compression(Compression::GZIP)
        .create()
        .map_err(|e| e.to_string())?;
    let records: Vec<Record<'_, (), &[u8]>> = batch
        .iter()
        .map(|b| Record::from_value("telemetry.logs.raw", b.as_ref()))
        .collect();
    producer.send_all(&records).map_err(|e| format!("{e:?}"))?;
    Ok(records.len())
}

fn spawn_batcher(rx: Receiver<Bytes>, brokers: Vec<String>) {
    std::thread::spawn(move || loop {
        let batch = drain_batch(&rx);
        if batch.is_empty() {
            continue;
        }
        let n = batch.len();
        if let Err(e) = publish_batch(&brokers, batch) {
            eprintln!("ingest publish failed ({n} msgs): {e}");
        }
    });
}

#[tokio::main]
async fn main() {
    let brokers = std::env::var("KAFKA_BOOTSTRAP")
        .unwrap_or_else(|_| "kafka:9092".into())
        .split(',')
        .map(|s| s.trim().to_owned())
        .collect::<Vec<_>>();
    let (tx, rx) = flume::bounded::<Bytes>(QUEUE_CAP);
    spawn_batcher(rx, brokers);
    let app = Router::new().route("/v1/logs", post(logs)).with_state(AppState {
        permits: Arc::new(tokio::sync::Semaphore::new(QUEUE_CAP)),
        tx,
        accepted: Arc::new(AtomicU64::new(0)),
        dropped: Arc::new(AtomicU64::new(0)),
    });
    let l = tokio::net::TcpListener::bind("0.0.0.0:4318").await.unwrap();
    axum::serve(l, app).await.unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn batching_groups_messages() {
        let (tx, rx) = flume::bounded(QUEUE_CAP);
        for i in 0..10 {
            tx.send(Bytes::from(format!("msg-{i}"))).unwrap();
        }
        let b = drain_batch(&rx);
        assert_eq!(b.len(), 10);
        assert!(rx.is_empty());
    }
    #[test]
    fn batch_window_bounds_wait() {
        let (_tx, rx) = flume::bounded::<Bytes>(QUEUE_CAP);
        let t = Instant::now();
        assert!(drain_batch(&rx).is_empty());
        assert!(t.elapsed() < BATCH_WINDOW + Duration::from_millis(500));
    }
    /// Live roundtrip against a reachable broker (ignored unless KAFKA_LIVE=1).
    /// Skips gracefully when the broker hostname does not resolve here
    /// (e.g. `kafka` only exists inside the compose network — runs in CI/docker).
    #[test]
    #[ignore]
    fn live_publish_roundtrip() {
        let boot = std::env::var("KAFKA_BOOTSTRAP").unwrap_or("localhost:9092".into());
        let host = boot.split(':').next().unwrap_or("localhost");
        if std::net::ToSocketAddrs::to_socket_addrs(&(host, 9092)).is_err() {
            eprintln!("skip: broker {host} unresolvable here");
            return;
        }
        let brokers = vec![boot];
        let n = publish_batch(&brokers, vec![Bytes::from(r#"{"smoke":"rust"}"#)]).unwrap();
        assert_eq!(n, 1);
    }
}
