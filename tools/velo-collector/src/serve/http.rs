//! Lock-free, bounded-concurrency read-only HTTP v1 server for `velo data ls|pull` & CDN origin.

use std::{
    collections::HashMap,
    io::{SeekFrom, Write},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::Ordering},
    time::Instant,
};

use anyhow::{Context, Result};
use bytes::Bytes;
use flate2::{Compression, write::GzEncoder};
use futures_util::stream;
use http_body_util::{BodyExt, Full, StreamBody, combinators::BoxBody};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Frame, Incoming},
    header,
    service::service_fn,
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt},
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
};
use tracing::{info, warn};

use crate::{
    config::HttpConfig,
    index::{DailyIndex, sha256_bytes_hex, sha256_file_hex, validate_relative_posix_path},
    metrics::Metrics,
    validate::coin_from_instrument_id,
};

const STREAM_CHUNK_BYTES: usize = 64 * 1024;
const MAX_ETAG_CACHE_ENTRIES: usize = 32_768;
const MAX_IP_TRACKER_ENTRIES: usize = 16_384;

type RespBody = BoxBody<Bytes, std::io::Error>;

struct IpBucket {
    active_conns: usize,
    tokens: f64,
    last_refill: Instant,
}

struct IpLimiter {
    max_conns: usize,
    rps: f64,
    buckets: Mutex<HashMap<IpAddr, IpBucket>>,
}

impl IpLimiter {
    fn new(max_conns: usize, rps: u32) -> Self {
        Self {
            max_conns: max_conns.max(1),
            rps: f64::from(rps.max(1)),
            buckets: Mutex::new(HashMap::new()),
        }
    }

    fn try_admit(&self, ip: IpAddr) -> bool {
        let mut map = self.buckets.lock().expect("ip limiter poisoned");
        let now = Instant::now();
        if map.len() >= MAX_IP_TRACKER_ENTRIES && !map.contains_key(&ip) {
            map.retain(|_, b| {
                b.active_conns > 0 || now.duration_since(b.last_refill).as_secs() < 60
            });
        }
        let entry = map.entry(ip).or_insert(IpBucket {
            active_conns: 0,
            tokens: self.rps,
            last_refill: now,
        });
        let dt = now.duration_since(entry.last_refill).as_secs_f64();
        if dt > 0.0 {
            entry.tokens = (entry.tokens + dt * self.rps).min(self.rps);
            entry.last_refill = now;
        }
        if entry.active_conns >= self.max_conns || entry.tokens < 1.0 {
            return false;
        }
        entry.tokens -= 1.0;
        entry.active_conns += 1;
        true
    }

    fn release(&self, ip: IpAddr) {
        let mut map = self.buckets.lock().expect("ip limiter poisoned");
        if let Some(entry) = map.get_mut(&ip) {
            entry.active_conns = entry.active_conns.saturating_sub(1);
        }
    }
}

struct IpGuard {
    limiter: Arc<IpLimiter>,
    ip: IpAddr,
}

impl Drop for IpGuard {
    fn drop(&mut self) {
        self.limiter.release(self.ip);
    }
}

struct ConnGuard {
    _permit: OwnedSemaphorePermit,
    metrics: Arc<Metrics>,
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.metrics
            .http_active_conns
            .fetch_sub(1, Ordering::Relaxed);
    }
}

struct DownloadGuard {
    _permit: OwnedSemaphorePermit,
    metrics: Arc<Metrics>,
}

impl Drop for DownloadGuard {
    fn drop(&mut self) {
        self.metrics
            .http_active_downloads
            .fetch_sub(1, Ordering::Relaxed);
    }
}

struct ServerState {
    out_dir: PathBuf,
    cfg: HttpConfig,
    bearer_token: Option<String>,
    metrics: Arc<Metrics>,
    download_sem: Arc<Semaphore>,
    ip_limiter: Arc<IpLimiter>,
    immutable_etags: Mutex<HashMap<String, String>>,
}

impl ServerState {
    fn get_or_compute_immutable_etag(&self, rel: &str, abs: &Path) -> Result<String> {
        if let Ok(cache) = self.immutable_etags.lock()
            && let Some(tag) = cache.get(rel)
        {
            return Ok(tag.clone());
        }
        let sha = sha256_file_hex(abs)?;
        if let Ok(mut cache) = self.immutable_etags.lock() {
            if cache.len() >= MAX_ETAG_CACHE_ENTRIES {
                cache.clear();
            }
            cache.insert(rel.to_owned(), sha.clone());
        }
        Ok(sha)
    }
}

pub struct BoundHttpServer {
    pub local_addr: SocketAddr,
    pub task: tokio::task::JoinHandle<()>,
}

/// Binds and starts the read-only Data Pull HTTP v1 server.
pub async fn spawn_http_server(
    out_dir: PathBuf,
    cfg: HttpConfig,
    bearer_token: Option<String>,
    metrics: Arc<Metrics>,
    shutdown: watch::Receiver<bool>,
) -> Result<BoundHttpServer> {
    let bind_addr = cfg
        .listen
        .context("http.listen must be configured to start HTTP server")?;
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind HTTP server on {bind_addr}"))?;
    let local_addr = listener.local_addr()?;
    info!(addr = %local_addr, "read-only HTTP v1 distribution server listening");

    let conn_sem = Arc::new(Semaphore::new(cfg.max_connections));
    let state = Arc::new(ServerState {
        out_dir,
        download_sem: Arc::new(Semaphore::new(cfg.max_concurrent_downloads)),
        ip_limiter: Arc::new(IpLimiter::new(cfg.per_ip_max_conns, cfg.per_ip_rps)),
        cfg,
        bearer_token,
        metrics,
        immutable_etags: Mutex::new(HashMap::new()),
    });

    let task = tokio::spawn(async move {
        let mut shutdown = shutdown;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                accept = listener.accept() => {
                    let (stream, peer) = match accept {
                        Ok(pair) => pair,
                        Err(err) => {
                            warn!(error = %err, "HTTP accept error");
                            continue;
                        }
                    };
                    let Ok(conn_permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                        state.metrics.http_rate_limited.fetch_add(1, Ordering::Relaxed);
                        drop(stream);
                        continue;
                    };
                    let st = Arc::clone(&state);
                    st.metrics.http_active_conns.fetch_add(1, Ordering::Relaxed);
                    let guard = ConnGuard {
                        _permit: conn_permit,
                        metrics: Arc::clone(&st.metrics),
                    };
                    tokio::spawn(async move {
                        let _guard = guard;
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req| {
                            let st = Arc::clone(&st);
                            let ip = peer.ip();
                            async move { Ok::<_, hyper::Error>(handle_request(st, ip, req).await) }
                        });
                        let builder = auto::Builder::new(TokioExecutor::new());
                        let _ = builder.serve_connection(io, svc).await;
                    });
                }
            }
        }
    });
    Ok(BoundHttpServer { local_addr, task })
}

fn effective_client_ip(
    peer_ip: IpAddr,
    headers: &hyper::HeaderMap,
    trust_loopback: bool,
) -> IpAddr {
    let peer = peer_ip.to_canonical();
    if !trust_loopback || !peer.is_loopback() {
        return peer;
    }

    // A malformed proxy-supplied X-Real-IP must never expose a client-supplied XFF.
    let forwarded = match headers.get("x-real-ip") {
        Some(value) => value.to_str().ok(),
        None => headers
            .get("x-forwarded-for")
            .and_then(|value| value.to_str().ok())
            .and_then(|chain| chain.split(',').next()),
    };
    forwarded
        .and_then(|s| s.trim().parse::<IpAddr>().ok())
        .map(|ip| ip.to_canonical())
        .unwrap_or(peer)
}

async fn handle_request(
    state: Arc<ServerState>,
    peer_ip: IpAddr,
    req: Request<Incoming>,
) -> Response<RespBody> {
    state.metrics.http_requests.fetch_add(1, Ordering::Relaxed);
    let method = req.method().clone();
    if method != Method::GET && method != Method::HEAD {
        return text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n", None);
    }
    let is_head = method == Method::HEAD;
    let path = req.uri().path();

    if path == "/healthz" {
        let m = &state.metrics;
        let ok = m.is_healthy();
        let body = serde_json::json!({"status":if ok {"ok"}else{"degraded"},
            "degraded_redundancy":m.degraded_groups()>0,
            "ws_active":m.ws_active_conns.load(Ordering::Acquire),
            "ws_expected":m.ws_expected_conns.load(Ordering::Acquire)})
        .to_string();
        return json_simple_response(
            if ok {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            },
            &body,
            is_head,
            "no-store",
        );
    }

    if let Some(expected) = state.bearer_token.as_deref() {
        let authorized = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .is_some_and(|tok| constant_time_eq(tok.as_bytes(), expected.as_bytes()));
        if !authorized {
            return text_response(StatusCode::UNAUTHORIZED, "unauthorized\n", None);
        }
    }

    if path == "/metrics" {
        if !state.cfg.expose_metrics {
            return text_response(StatusCode::NOT_FOUND, "not found\n", None);
        }
        let rendered = state.metrics.render_prometheus();
        let bytes = Bytes::from(rendered);
        let len = bytes.len();
        let body = if is_head {
            empty_body()
        } else {
            full_body(bytes)
        };
        return Response::builder()
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )
            .header(header::CACHE_CONTROL, "no-store")
            .header(header::CONTENT_LENGTH, len)
            .body(body)
            .unwrap();
    }

    let client_ip = effective_client_ip(
        peer_ip,
        req.headers(),
        state.cfg.trust_loopback_forwarded_ip,
    );
    if !state.ip_limiter.try_admit(client_ip) {
        state
            .metrics
            .http_rate_limited
            .fetch_add(1, Ordering::Relaxed);
        return text_response(
            StatusCode::TOO_MANY_REQUESTS,
            "rate limit exceeded\n",
            Some(("Retry-After", "1")),
        );
    }
    let ip_guard = IpGuard {
        limiter: Arc::clone(&state.ip_limiter),
        ip: client_ip,
    };

    let wants_gzip = req
        .headers()
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|s| {
            s.split(',')
                .any(|enc| enc.trim().eq_ignore_ascii_case("gzip"))
        });
    let if_none_match = req
        .headers()
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let range_hdr = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let if_range_hdr = req
        .headers()
        .get(header::IF_RANGE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    if path == "/v1/manifest.json" {
        let abs = state.out_dir.join("manifest.json");
        return serve_json_file(
            &abs,
            is_head,
            wants_gzip,
            if_none_match.as_deref(),
            "public, max-age=15, stale-while-revalidate=60",
            &state.metrics,
        )
        .await;
    }

    if let Some(rest) = path.strip_prefix("/v1/index/") {
        let Some((inst_id, day_file)) = rest.split_once('/') else {
            return text_response(StatusCode::NOT_FOUND, "not found\n", None);
        };
        let Some(day) = day_file.strip_suffix(".json") else {
            return text_response(StatusCode::NOT_FOUND, "not found\n", None);
        };
        if coin_from_instrument_id(inst_id).is_err() || !is_valid_utc_day(day) {
            return text_response(StatusCode::BAD_REQUEST, "invalid index path\n", None);
        }
        let revision = match req.uri().query() {
            None => None,
            Some(q) => match q
                .strip_prefix("rev=")
                .filter(|v| v.bytes().all(|c| c.is_ascii_digit()))
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|n| *n > 0)
            {
                Some(n) => Some(n),
                None => {
                    return json_simple_response(
                        StatusCode::BAD_REQUEST,
                        "{}",
                        is_head,
                        "no-store",
                    );
                }
            },
        };
        let rel = format!("index/{inst_id}/{day}.json");
        if validate_relative_posix_path(&rel).is_err() {
            return text_response(StatusCode::BAD_REQUEST, "invalid index path\n", None);
        }
        let abs = state.out_dir.join(&rel);
        let bytes = match tokio::fs::read(&abs).await {
            Ok(b) => b,
            Err(_) => return text_response(StatusCode::NOT_FOUND, "not found\n", None),
        };
        let Ok(d) = serde_json::from_slice::<DailyIndex>(&bytes) else {
            return json_simple_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "{}",
                is_head,
                "no-store",
            );
        };
        let cache = match revision {
            Some(n) if d.sealed && n == d.revision => "public, max-age=31536000, immutable",
            Some(_) => "no-store",
            None if d.sealed => "public, max-age=60, stale-while-revalidate=300",
            None => "public, max-age=15, stale-while-revalidate=60",
        };
        return serve_json_bytes(
            bytes,
            is_head,
            wants_gzip,
            if cache == "no-store" {
                None
            } else {
                if_none_match.as_deref()
            },
            cache,
            &state.metrics,
        );
    }

    if let Some(rest) = path.strip_prefix("/v1/data/") {
        let parts: Vec<&str> = rest.split('/').collect();
        if parts.len() != 3 {
            return text_response(StatusCode::BAD_REQUEST, "invalid data path\n", None);
        }
        let (stream, inst_id, filename) = (parts[0], parts[1], parts[2]);
        if !matches!(stream, "order_book_depths" | "trades" | "funding")
            || coin_from_instrument_id(inst_id).is_err()
            || !is_valid_data_filename(filename)
        {
            return text_response(StatusCode::BAD_REQUEST, "invalid data path\n", None);
        }
        let rel = format!("data/{stream}/{inst_id}/{filename}");
        if validate_relative_posix_path(&rel).is_err() {
            return text_response(StatusCode::BAD_REQUEST, "invalid data path\n", None);
        }
        let abs = state.out_dir.join(&rel);
        return serve_immutable_data_file(
            state,
            ip_guard,
            rel,
            abs,
            is_head,
            if_none_match.as_deref(),
            range_hdr.as_deref(),
            if_range_hdr.as_deref(),
        )
        .await;
    }

    text_response(StatusCode::NOT_FOUND, "not found\n", None)
}

async fn serve_json_file(
    abs: &Path,
    is_head: bool,
    wants_gzip: bool,
    if_none_match: Option<&str>,
    cache_control: &str,
    metrics: &Metrics,
) -> Response<RespBody> {
    let bytes = match tokio::fs::read(abs).await {
        Ok(b) => b,
        Err(_) => return text_response(StatusCode::NOT_FOUND, "not found\n", None),
    };
    serve_json_bytes(
        bytes,
        is_head,
        wants_gzip,
        if_none_match,
        cache_control,
        metrics,
    )
}

fn serve_json_bytes(
    raw: Vec<u8>,
    is_head: bool,
    wants_gzip: bool,
    if_none_match: Option<&str>,
    cache_control: &str,
    metrics: &Metrics,
) -> Response<RespBody> {
    let etag = format!("\"{}\"", sha256_bytes_hex(&raw));
    if etag_matches(if_none_match, &etag) {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, &etag)
            .header(header::CACHE_CONTROL, cache_control)
            .body(empty_body())
            .unwrap();
    }

    let (payload, encoded_gzip) = if wants_gzip && raw.len() >= 256 {
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        if enc.write_all(&raw).is_ok()
            && let Ok(gz) = enc.finish()
        {
            (Bytes::from(gz), true)
        } else {
            (Bytes::from(raw), false)
        }
    } else {
        (Bytes::from(raw), false)
    };
    let len = payload.len();
    if !is_head {
        metrics
            .http_bytes_sent
            .fetch_add(len as u64, Ordering::Relaxed);
    }
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, cache_control)
        .header(header::ETAG, &etag)
        .header(header::VARY, "Accept-Encoding")
        .header(header::CONTENT_LENGTH, len);
    if encoded_gzip {
        builder = builder.header(header::CONTENT_ENCODING, "gzip");
    }
    let body = if is_head {
        empty_body()
    } else {
        full_body(payload)
    };
    builder.body(body).unwrap()
}

#[allow(clippy::too_many_arguments)]
async fn serve_immutable_data_file(
    state: Arc<ServerState>,
    ip_guard: IpGuard,
    rel: String,
    abs: PathBuf,
    is_head: bool,
    if_none_match: Option<&str>,
    range_hdr: Option<&str>,
    if_range_hdr: Option<&str>,
) -> Response<RespBody> {
    let Ok(dl_permit) = Arc::clone(&state.download_sem).try_acquire_owned() else {
        state
            .metrics
            .http_rate_limited
            .fetch_add(1, Ordering::Relaxed);
        return text_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "server download capacity reached\n",
            Some(("Retry-After", "2")),
        );
    };
    state
        .metrics
        .http_active_downloads
        .fetch_add(1, Ordering::Relaxed);
    let dl_guard = DownloadGuard {
        _permit: dl_permit,
        metrics: Arc::clone(&state.metrics),
    };

    let meta = match tokio::fs::metadata(&abs).await {
        Ok(m) if m.is_file() => m,
        _ => return text_response(StatusCode::NOT_FOUND, "not found\n", None),
    };
    let total_len = meta.len();

    let st_for_etag = Arc::clone(&state);
    let rel_clone = rel.clone();
    let abs_clone = abs.clone();
    let sha = match tokio::task::spawn_blocking(move || {
        st_for_etag.get_or_compute_immutable_etag(&rel_clone, &abs_clone)
    })
    .await
    {
        Ok(Ok(s)) => s,
        _ => return text_response(StatusCode::INTERNAL_SERVER_ERROR, "etag error\n", None),
    };
    let etag = format!("\"{sha}\"");

    if etag_matches(if_none_match, &etag) {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, &etag)
            .header(header::CACHE_CONTROL, "public, max-age=31536000, immutable")
            .body(empty_body())
            .unwrap();
    }

    let content_type = if rel.ends_with(".json") {
        "application/json"
    } else {
        "application/octet-stream"
    };

    // Honor `If-Range` before applying `Range`.
    let apply_range = match (range_hdr, if_range_hdr) {
        (Some(r), Some(ir)) if !etag_matches(Some(ir), &etag) => {
            let _ = r;
            None
        }
        (Some(r), _) => Some(r),
        (None, _) => None,
    };

    let (status, start, end_inclusive) = if let Some(spec) = apply_range {
        match parse_byte_range(spec, total_len) {
            Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
            None => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{total_len}"))
                    .body(empty_body())
                    .unwrap();
            }
        }
    } else if total_len == 0 {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .header(header::CACHE_CONTROL, "public, max-age=31536000, immutable")
            .header(header::ETAG, &etag)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_LENGTH, 0)
            .body(empty_body())
            .unwrap();
    } else {
        (StatusCode::OK, 0, total_len - 1)
    };

    let send_len = end_inclusive - start + 1;
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "public, max-age=31536000, immutable")
        .header(header::ETAG, &etag)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, send_len);
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end_inclusive}/{total_len}"),
        );
    }

    if is_head {
        return builder.body(empty_body()).unwrap();
    }

    let mut file = match File::open(&abs).await {
        Ok(f) => f,
        Err(_) => return text_response(StatusCode::NOT_FOUND, "not found\n", None),
    };
    if start > 0 && file.seek(SeekFrom::Start(start)).await.is_err() {
        return text_response(StatusCode::INTERNAL_SERVER_ERROR, "seek error\n", None);
    }

    let metrics = Arc::clone(&state.metrics);
    let stream = stream::unfold(
        (file, send_len, metrics, dl_guard, ip_guard),
        |(mut file, mut remaining, metrics, dl_guard, ip_guard)| async move {
            if remaining == 0 {
                return None;
            }
            let to_read = (remaining as usize).min(STREAM_CHUNK_BYTES);
            let mut buf = vec![0u8; to_read];
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    remaining -= n as u64;
                    metrics
                        .http_bytes_sent
                        .fetch_add(n as u64, Ordering::Relaxed);
                    Some((
                        Ok::<Frame<Bytes>, std::io::Error>(Frame::data(Bytes::from(buf))),
                        (file, remaining, metrics, dl_guard, ip_guard),
                    ))
                }
                Err(err) => Some((Err(err), (file, 0, metrics, dl_guard, ip_guard))),
            }
        },
    );
    let body = BodyExt::boxed(StreamBody::new(stream));
    builder.body(body).unwrap()
}

fn parse_byte_range(spec: &str, total_len: u64) -> Option<(u64, u64)> {
    if total_len == 0 {
        return None;
    }
    let rest = spec.trim().strip_prefix("bytes=")?;
    if rest.contains(',') {
        return None; // single range only
    }
    let (s_str, e_str) = rest.split_once('-')?;
    if s_str.is_empty() {
        // Suffix range `bytes=-N`
        let suffix: u64 = e_str.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_len.saturating_sub(suffix);
        return Some((start, total_len - 1));
    }
    let start: u64 = s_str.parse().ok()?;
    if start >= total_len {
        return None;
    }
    let end = if e_str.is_empty() {
        total_len - 1
    } else {
        e_str.parse::<u64>().ok()?.min(total_len - 1)
    };
    (start <= end).then_some((start, end))
}

fn is_valid_utc_day(day: &str) -> bool {
    let b = day.as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit)
}

fn is_valid_data_filename(name: &str) -> bool {
    !name.is_empty()
        && !name.contains(['/', '\\', ':'])
        && !name.contains("..")
        && (name.ends_with(".parquet") || name.ends_with(".json"))
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn etag_matches(header_val: Option<&str>, etag: &str) -> bool {
    let Some(val) = header_val else {
        return false;
    };
    val.split(',').any(|item| {
        let trimmed = item.trim().trim_start_matches("W/");
        trimmed == "*" || trimmed == etag
    })
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn empty_body() -> RespBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed()
}

fn full_body(bytes: Bytes) -> RespBody {
    Full::new(bytes).map_err(|never| match never {}).boxed()
}

fn text_response(
    status: StatusCode,
    msg: &'static str,
    extra_header: Option<(&'static str, &'static str)>,
) -> Response<RespBody> {
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store");
    if let Some((k, v)) = extra_header {
        builder = builder.header(k, v);
    }
    builder
        .body(full_body(Bytes::from_static(msg.as_bytes())))
        .unwrap()
}

fn json_simple_response(
    status: StatusCode,
    body: &str,
    is_head: bool,
    cache: &str,
) -> Response<RespBody> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, cache)
        .header(header::CONTENT_LENGTH, body.len())
        .body(if is_head {
            empty_body()
        } else {
            full_body(Bytes::copy_from_slice(body.as_bytes()))
        })
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::{HeaderMap, header::HeaderValue};

    #[test]
    fn loopback_prefers_real_ip_and_normalizes_mapped_addresses() {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "192.0.2.1".parse().unwrap());
        for peer in ["127.0.0.1", "127.0.0.2", "::1", "::ffff:127.0.0.1"] {
            for (value, expected) in [
                (" 198.51.100.7 ", "198.51.100.7"),
                ("::ffff:198.51.100.7", "198.51.100.7"),
                ("2001:db8::1", "2001:db8::1"),
            ] {
                headers.insert("x-real-ip", value.parse().unwrap());
                assert_eq!(
                    effective_client_ip(peer.parse().unwrap(), &headers, true),
                    expected.parse::<IpAddr>().unwrap()
                );
            }
        }
    }

    #[test]
    fn only_missing_real_ip_allows_the_first_forwarded_address() {
        let peer = "::ffff:127.0.0.1".parse().unwrap();
        let local = "127.0.0.1".parse::<IpAddr>().unwrap();
        let mut headers = HeaderMap::new();
        assert_eq!(effective_client_ip(peer, &headers, true), local);
        for (chain, expected) in [
            (" 198.51.100.7 , 192.0.2.1", "198.51.100.7"),
            ("::ffff:198.51.100.7, 192.0.2.1", "198.51.100.7"),
            ("bad, 198.51.100.7", "127.0.0.1"),
            (", 198.51.100.7", "127.0.0.1"),
        ] {
            headers.insert("x-forwarded-for", chain.parse().unwrap());
            assert_eq!(
                effective_client_ip(peer, &headers, true),
                expected.parse::<IpAddr>().unwrap()
            );
        }

        headers.insert("x-forwarded-for", "198.51.100.7".parse().unwrap());
        for invalid in [b"".as_slice(), b" ", b"bad", b"192.0.2.1:80", b"\xff"] {
            headers.insert("x-real-ip", HeaderValue::from_bytes(invalid).unwrap());
            assert_eq!(effective_client_ip(peer, &headers, true), local);
        }
    }

    #[test]
    fn untrusted_peers_cannot_choose_a_bucket() {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "198.51.100.7".parse().unwrap());
        for real_ip in [false, true] {
            if real_ip {
                headers.insert("x-real-ip", "198.51.100.8".parse().unwrap());
            }
            for (peer, trust) in [
                ("127.0.0.1", false),
                ("::1", false),
                ("::ffff:127.0.0.1", false),
                ("203.0.113.9", true),
                ("::ffff:203.0.113.9", true),
                ("2001:db8::9", true),
            ] {
                let peer: IpAddr = peer.parse().unwrap();
                assert_eq!(
                    effective_client_ip(peer, &headers, trust),
                    peer.to_canonical()
                );
            }
        }
    }
}
