//! The `/admin/metrics` SSE snapshot. Mirrors `src/utils/admin-metrics.ts`.
//!
//! When [`PrometheusMetrics`] is wired (ADR 0021), the snapshot fills `eventsAcceptedTotal`,
//! `eventsRejectedTotal` (summed across [`REJECT_LABELS`]) and `activeConnections` from the
//! relay's in-process counters and reports `health.status` instead of `"unavailable"`. The rate
//! and host-resource fields (`eventsPerSecond`, `eventsRejectedPerSecond`, `cpuLoadPercent`,
//! `memoryUsedMb`) stay `0` and `prometheus.available` stays `false` because no query runs.
//! When no counters are wired, it emits the capture's unavailable shape.

use std::time::Duration;

use nostream_relay::metrics::REJECT_LABELS;
use serde_json::{Value, json};

use crate::state::PrometheusMetrics;
use crate::utils::health::HealthSnapshot;

/// `DEFAULT_ADMIN_METRICS_SSE_INTERVAL_MS` (`src/utils/admin-metrics.ts:163-171`).
pub const DEFAULT_INTERVAL_MS: u64 = 5_000;

/// The floor a configured interval must reach; anything under it falls back.
pub const MIN_INTERVAL_MS: u64 = 1_000;

/// The prometheus error the snapshot carries: the capture's own message for a query that
/// returned nothing, which is the honest one here because no query is issued.
pub const PROMETHEUS_ERROR: &str = "Prometheus query returned no data";

/// `getAdminMetricsSseIntervalMs`: a value under the floor, or a non-number, is 5,000 ms.
pub fn resolve_interval(configured: Option<&str>) -> Duration {
    let Some(value) = configured.map(str::trim).filter(|value| !value.is_empty()) else {
        return Duration::from_millis(DEFAULT_INTERVAL_MS);
    };
    match value.parse::<u64>() {
        Ok(interval) if interval >= MIN_INTERVAL_MS => Duration::from_millis(interval),
        _ => Duration::from_millis(DEFAULT_INTERVAL_MS),
    }
}

/// The seven numeric keys the console reads, all zero without a source for them.
fn empty_metrics() -> Value {
    json!({
        "eventsPerSecond": 0,
        "eventsRejectedPerSecond": 0,
        "eventsAcceptedTotal": 0,
        "eventsRejectedTotal": 0,
        "activeConnections": 0,
        "cpuLoadPercent": 0,
        "memoryUsedMb": 0,
    })
}

/// The snapshot one SSE frame carries when no relay counters are wired
/// (`createUnavailableAdminMetricsSnapshot`).
pub fn unavailable_snapshot(now_ms: u64, health: &HealthSnapshot) -> Value {
    snapshot(now_ms, health, None)
}

/// The snapshot one SSE frame carries: live accepted/rejected/connection counts and
/// `health.status` when [`PrometheusMetrics`] is wired, or the capture's unavailable shape when
/// it is not.
pub fn snapshot(
    now_ms: u64,
    health: &HealthSnapshot,
    metrics: Option<&PrometheusMetrics>,
) -> Value {
    let Some(metrics) = metrics else {
        return json!({
            "timestamp": now_ms,
            "status": "unavailable",
            "metrics": empty_metrics(),
            "health": {
                "database": health.database,
            },
            "prometheus": {
                "available": false,
                "error": PROMETHEUS_ERROR,
            },
        });
    };

    let events_accepted_total = metrics.counters.events_accepted();
    let events_rejected_total = REJECT_LABELS
        .iter()
        .map(|label| metrics.counters.events_rejected(label))
        .fold(0u64, u64::saturating_add);
    let active_connections = metrics.connections.live_total();

    json!({
        "timestamp": now_ms,
        "status": health.status,
        "metrics": {
            "eventsPerSecond": 0,
            "eventsRejectedPerSecond": 0,
            "eventsAcceptedTotal": events_accepted_total,
            "eventsRejectedTotal": events_rejected_total,
            "activeConnections": active_connections,
            "cpuLoadPercent": 0,
            "memoryUsedMb": 0,
        },
        "health": {
            "database": health.database,
        },
        "prometheus": {
            "available": false,
            "error": PROMETHEUS_ERROR,
        },
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::utils::health::{DependencyHealth, WorkerIdentity};

    #[test]
    fn an_interval_under_the_floor_falls_back() {
        assert_eq!(resolve_interval(Some("999")), Duration::from_millis(5_000));
        assert_eq!(resolve_interval(Some("1000")), Duration::from_millis(1_000));
        assert_eq!(resolve_interval(Some("2500")), Duration::from_millis(2_500));
        assert_eq!(resolve_interval(Some("soon")), Duration::from_millis(5_000));
        assert_eq!(resolve_interval(None), Duration::from_millis(5_000));
        assert_eq!(resolve_interval(Some(" ")), Duration::from_millis(5_000));
    }

    #[test]
    fn the_snapshot_carries_the_seven_keys_and_the_real_health() {
        let health = HealthSnapshot {
            status: "ok",
            uptime_seconds: 3,
            worker: WorkerIdentity {
                r#type: "primary".to_owned(),
                index: None,
            },
            database: DependencyHealth { ok: true },
        };
        let snapshot = unavailable_snapshot(1_700_000_000_000, &health);
        assert_eq!(snapshot["timestamp"], json!(1_700_000_000_000u64));
        assert_eq!(snapshot["status"], json!("unavailable"));
        for key in [
            "eventsPerSecond",
            "eventsRejectedPerSecond",
            "eventsAcceptedTotal",
            "eventsRejectedTotal",
            "activeConnections",
            "cpuLoadPercent",
            "memoryUsedMb",
        ] {
            assert!(snapshot["metrics"][key].is_number(), "{key} is numeric");
        }
        assert_eq!(snapshot["metrics"].as_object().unwrap().len(), 7);
        assert_eq!(snapshot["health"]["database"]["ok"], json!(true));
        assert!(snapshot["health"].get("redis").is_none());
        assert_eq!(snapshot["prometheus"]["available"], json!(false));
        assert!(snapshot["prometheus"]["error"].is_string());
    }

    #[test]
    fn the_snapshot_carries_live_counters_and_health_status() {
        use std::sync::Arc;

        use nostream_relay::connection_cap::ConnectionCap;
        use nostream_relay::metrics::RelayMetrics;

        let counters = Arc::new(RelayMetrics::default());
        counters.event_accepted();
        counters.event_accepted();
        counters.event_rejected("invalid: bad event");
        counters.event_rejected("blocked: pubkey banned");

        let connections = Arc::new(ConnectionCap::new(usize::MAX));
        let _slot = connections.acquire("127.0.0.1").expect("a connection slot");

        let wired = PrometheusMetrics {
            token: None,
            counters,
            connections,
        };

        let ok_health = HealthSnapshot {
            status: "ok",
            uptime_seconds: 3,
            worker: WorkerIdentity {
                r#type: "primary".to_owned(),
                index: None,
            },
            database: DependencyHealth { ok: true },
        };
        let live = snapshot(1_700_000_000_000, &ok_health, Some(&wired));
        assert_eq!(live["status"], json!("ok"));
        assert_eq!(live["metrics"]["eventsAcceptedTotal"], json!(2));
        assert_eq!(live["metrics"]["eventsRejectedTotal"], json!(2));
        assert_eq!(live["metrics"]["activeConnections"], json!(1));
        assert_eq!(live["metrics"].as_object().unwrap().len(), 7);
        assert_eq!(live["health"]["database"]["ok"], json!(true));
        assert_eq!(live["prometheus"]["available"], json!(false));

        let degraded_health = HealthSnapshot {
            status: "degraded",
            uptime_seconds: 3,
            worker: WorkerIdentity {
                r#type: "primary".to_owned(),
                index: None,
            },
            database: DependencyHealth { ok: false },
        };
        let degraded = snapshot(1_700_000_000_000, &degraded_health, Some(&wired));
        assert_eq!(degraded["status"], json!("degraded"));
        assert_eq!(degraded["health"]["database"]["ok"], json!(false));
    }
}
