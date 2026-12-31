//! AC16 — the metrics stream: `text/event-stream`, one frame immediately and one per interval,
//! each carrying live relay counters when wired or D5's `unavailable` snapshot otherwise.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Fixture, TestServer};
use nostream_admin::PrometheusMetrics;
use nostream_relay::connection_cap::ConnectionCap;
use nostream_relay::metrics::RelayMetrics;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Reads one `data: …\n\n` frame from the stream.
async fn read_frame(stream: &mut TcpStream) -> String {
    let mut frame = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let read = stream.read(&mut byte).await.expect("a frame byte");
        if read == 0 {
            break;
        }
        frame.push(byte[0]);
        if frame.ends_with(b"\n\n") {
            break;
        }
    }
    String::from_utf8_lossy(&frame).into_owned()
}

fn payload(frame: &str) -> serde_json::Value {
    let line = frame
        .lines()
        .find(|line| line.starts_with("data: "))
        .unwrap_or_else(|| panic!("a data frame: {frame:?}"));
    serde_json::from_str(&line["data: ".len()..]).expect("the frame parses as JSON")
}

#[tokio::test]
async fn the_stream_opens_with_the_unavailable_snapshot_and_repeats_it() {
    let interval = Duration::from_millis(1_000);
    let fixture = Fixture {
        metrics_interval: interval,
        ..Fixture::default()
    };
    let server = TestServer::start_with(fixture).await;
    let cookie = server.login().await;

    let mut stream = TcpStream::connect(server.addr).await.expect("connect");
    let request =
        format!("GET /admin/metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nCookie: {cookie}\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();

    let head = common::read_head(&mut stream).await;
    let (status, headers) = common::parse_head(&head);
    assert_eq!(status, 200);
    let header = |name: &str| {
        headers
            .iter()
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    };
    assert_eq!(
        header("content-type"),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(header("cache-control"), Some("no-cache, no-transform"));
    assert!(
        header("connection").is_some_and(|value| value.starts_with("keep-alive")),
        "{:?}",
        header("connection")
    );

    let first = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut stream))
        .await
        .expect("the first frame within a second");
    let snapshot = payload(&first);
    assert_eq!(snapshot["status"], "unavailable");
    let metrics = snapshot["metrics"].as_object().expect("metrics");
    assert_eq!(metrics.len(), 7);
    for key in [
        "eventsPerSecond",
        "eventsRejectedPerSecond",
        "eventsAcceptedTotal",
        "eventsRejectedTotal",
        "activeConnections",
        "cpuLoadPercent",
        "memoryUsedMb",
    ] {
        assert!(metrics[key].is_number(), "{key} is numeric");
    }
    assert_eq!(snapshot["prometheus"]["available"], false);
    assert!(snapshot["prometheus"]["error"].is_string());
    assert!(snapshot["health"]["database"]["ok"].is_boolean());
    assert!(snapshot["health"].get("redis").is_none(), "{snapshot}");
    assert!(snapshot["timestamp"].as_u64().unwrap() >= common::NOW_MS);

    let second = tokio::time::timeout(interval + Duration::from_secs(1), read_frame(&mut stream))
        .await
        .expect("a second frame within the interval");
    assert_eq!(payload(&second)["status"], "unavailable");
}

#[tokio::test]
async fn the_stream_carries_the_counters_when_the_scrape_endpoint_is_wired() {
    let counters = Arc::new(RelayMetrics::default());
    counters.event_accepted();
    counters.event_accepted();
    counters.event_rejected("invalid: bad event");

    let connections = Arc::new(ConnectionCap::new(usize::MAX));
    let _slot = connections.acquire("127.0.0.1").expect("a connection slot");

    let fixture = Fixture {
        metrics_interval: Duration::from_millis(1_000),
        metrics: Some(Arc::new(PrometheusMetrics {
            token: None,
            counters,
            connections: Arc::clone(&connections),
        })),
        ..Fixture::default()
    };
    let server = TestServer::start_with(fixture).await;
    let cookie = server.login().await;

    let mut stream = TcpStream::connect(server.addr).await.expect("connect");
    let request =
        format!("GET /admin/metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nCookie: {cookie}\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();

    let head = common::read_head(&mut stream).await;
    let (status, _) = common::parse_head(&head);
    assert_eq!(status, 200);

    let first = tokio::time::timeout(Duration::from_secs(1), read_frame(&mut stream))
        .await
        .expect("the first frame within a second");
    let snapshot = payload(&first);
    assert_ne!(snapshot["status"], "unavailable", "{snapshot}");
    assert!(
        matches!(snapshot["status"].as_str(), Some("ok" | "degraded")),
        "{snapshot}"
    );
    assert_eq!(snapshot["metrics"]["eventsAcceptedTotal"], 2);
    assert_eq!(snapshot["metrics"]["eventsRejectedTotal"], 1);
    assert_eq!(snapshot["metrics"]["activeConnections"], 1);
    assert_eq!(snapshot["metrics"].as_object().expect("metrics").len(), 7);
    assert_eq!(snapshot["prometheus"]["available"], false);
}
