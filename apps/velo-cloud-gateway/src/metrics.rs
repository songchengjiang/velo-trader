// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
use bytes::Bytes;
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode, body::Incoming, server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    fmt::Write,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{net::TcpStream, time::timeout};

#[derive(Clone, Copy)]
pub(crate) enum Rejection {
    Unauthorized,
    TenantMismatch,
    TenantDisabled,
    ForbiddenEnvironment,
    TooManySessions,
    UnsupportedVersion,
}
const REASONS: [&str; 6] = [
    "unauthorized",
    "tenant_mismatch",
    "tenant_disabled",
    "forbidden_environment",
    "too_many_sessions",
    "unsupported_version",
];
const INJECTIONS: [&str; 6] = [
    "succeeded",
    "master_forbidden",
    "agent_unauthorized",
    "agent_expired",
    "envelope_invalid",
    "verifier_error",
];
const BOUNDS: [f64; 7] = [0.05, 0.1, 0.25, 0.5, 1., 3., 5.];

#[derive(Default)]
pub struct GatewayMetrics {
    pub(crate) ready: AtomicBool,
    pub(crate) active_connections: AtomicU64,
    pub(crate) active_sandboxes: AtomicU64,
    pub(crate) active_tenants: AtomicU64,
    pub(crate) idle_sleeps: AtomicU64,
    pub(crate) unexpected_exits: AtomicU64,
    pub(crate) forced_stops: AtomicU64,
    pub(crate) probe_errors: AtomicU64,
    rejections: [AtomicU64; REASONS.len()],
    injections: [AtomicU64; INJECTIONS.len()],
    wakes: [AtomicU64; 3],
    wake_buckets: [AtomicU64; BOUNDS.len() + 1],
    wake_micros: AtomicU64,
}
#[derive(Clone, Copy)]
pub(crate) enum Wake {
    Succeeded,
    Timeout,
    Failed,
}

impl GatewayMetrics {
    pub(crate) fn reject(&self, reason: Rejection) {
        self.rejections[reason as usize].fetch_add(1, Relaxed);
    }
    pub(crate) fn injection(&self, error: Option<crate::secrets::SecretInjectionError>) {
        use crate::secrets::SecretInjectionError::*;
        let idx = match error {
            None => 0,
            Some(MasterWalletForbidden) => 1,
            Some(AgentWalletUnauthorized) => 2,
            Some(AgentWalletExpired) => 3,
            Some(EnvelopeTamperedOrMissing) => 4,
            Some(VerifierUnavailable) => 5,
        };
        self.injections[idx].fetch_add(1, Relaxed);
    }
    pub(crate) fn wake(&self, outcome: Wake, elapsed: Duration) {
        self.wakes[outcome as usize].fetch_add(1, Relaxed);
        let i = BOUNDS.partition_point(|&bound| bound < elapsed.as_secs_f64());
        self.wake_buckets[i].fetch_add(1, Relaxed);
        self.wake_micros
            .fetch_add(elapsed.as_micros() as u64, Relaxed);
    }
    pub fn render(&self) -> String {
        let mut s = String::new();
        for (name, value, kind) in [
            ("active_tenants", &self.active_tenants, "gauge"),
            ("active_connections", &self.active_connections, "gauge"),
            ("active_sandboxes", &self.active_sandboxes, "gauge"),
            ("sandbox_idle_sleeps_total", &self.idle_sleeps, "counter"),
            (
                "sandbox_unexpected_exits_total",
                &self.unexpected_exits,
                "counter",
            ),
            ("sandbox_forced_stops_total", &self.forced_stops, "counter"),
            ("sandbox_probe_errors_total", &self.probe_errors, "counter"),
        ] {
            writeln!(
                s,
                "# TYPE velo_gateway_{name} {kind}\nvelo_gateway_{name} {}",
                value.load(Relaxed)
            )
            .unwrap();
        }
        s.push_str("# TYPE velo_gateway_secret_injections_total counter\n");
        for (name, count) in INJECTIONS.iter().zip(&self.injections) {
            writeln!(
                s,
                "velo_gateway_secret_injections_total{{outcome=\"{name}\"}} {}",
                count.load(Relaxed)
            )
            .unwrap();
        }
        s.push_str("# TYPE velo_gateway_auth_rejections_total counter\n");
        for (name, count) in REASONS.into_iter().zip(&self.rejections) {
            writeln!(
                s,
                "velo_gateway_auth_rejections_total{{reason=\"{name}\"}} {}",
                count.load(Relaxed)
            )
            .unwrap();
        }
        s.push_str("# TYPE velo_gateway_sandbox_wakes_total counter\n");
        for (name, count) in ["succeeded", "timeout", "failed"]
            .into_iter()
            .zip(&self.wakes)
        {
            writeln!(
                s,
                "velo_gateway_sandbox_wakes_total{{outcome=\"{name}\"}} {}",
                count.load(Relaxed)
            )
            .unwrap();
        }
        let name = "velo_gateway_sandbox_wake_duration_seconds";
        writeln!(s, "# TYPE {name} histogram").unwrap();
        let mut count = 0;
        for (i, bucket) in self.wake_buckets.iter().enumerate() {
            count += bucket.load(Relaxed);
            let bound = BOUNDS
                .get(i)
                .map_or_else(|| "+Inf".to_owned(), ToString::to_string);
            writeln!(s, "{name}_bucket{{le=\"{bound}\"}} {count}").unwrap();
        }
        writeln!(
            s,
            "{name}_sum {}\n{name}_count {count}",
            self.wake_micros.load(Relaxed) as f64 / 1e6
        )
        .unwrap();
        s
    }
    pub(crate) async fn serve(self: Arc<Self>, tcp: TcpStream) {
        let service = service_fn(move |request: Request<Incoming>| {
            let (status, body) = match (request.method(), request.uri().path()) {
                (&Method::GET, "/readyz") if !self.ready.load(Relaxed) => {
                    (StatusCode::SERVICE_UNAVAILABLE, "draining\n".into())
                }
                (&Method::GET, "/healthz" | "/readyz") => (StatusCode::OK, "ok\n".into()),
                (&Method::GET, "/metrics") => (StatusCode::OK, self.render()),
                (&Method::GET, _) => (StatusCode::NOT_FOUND, String::new()),
                _ => (StatusCode::METHOD_NOT_ALLOWED, String::new()),
            };
            async move {
                Ok::<_, Infallible>(
                    Response::builder()
                        .status(status)
                        .header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                        .body(Full::new(Bytes::from(body)))
                        .unwrap(),
                )
            }
        });
        let _ = timeout(
            Duration::from_secs(5),
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(tcp), service),
        )
        .await;
    }
}
