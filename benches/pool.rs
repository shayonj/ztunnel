// Copyright Istio Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::BufMut;
use criterion::{Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use futures_util::StreamExt;
use http_body_util::Empty;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::Barrier;

use ztunnel::config::{Config, ConfigSource};
use ztunnel::identity::{self, Identity};
use ztunnel::signal::Shutdown;
use ztunnel::state::workload::{InboundProtocol, Workload};
use ztunnel::test_helpers;
use ztunnel::test_helpers::app::{DestinationAddr, TestApp};
use ztunnel::xds::{LocalConfig, LocalWorkload};
use ztunnel::{app, strng};

const DST_PRIMARY: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 3));
const DST_ISOLATED: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 4));
const DST_FAILING: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 5));

fn case_src_ip(case_id: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(127, 0, 2, case_id))
}

const ECHO_PORT: u16 = 8080;
const SINK_PORT: u16 = 8081;

struct ServerCounters {
    opens: AtomicU64,
    closes: AtomicU64,
}

impl ServerCounters {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            opens: AtomicU64::new(0),
            closes: AtomicU64::new(0),
        })
    }

    fn snapshot(&self) -> (u64, u64) {
        (
            self.opens.load(Ordering::SeqCst),
            self.closes.load(Ordering::SeqCst),
        )
    }
}

struct FailCounters {
    accepted: AtomicU64,
    inflight: AtomicU64,
    max_inflight: AtomicU64,
}

impl FailCounters {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            accepted: AtomicU64::new(0),
            inflight: AtomicU64::new(0),
            max_inflight: AtomicU64::new(0),
        })
    }
}

fn is_bench_mode() -> bool {
    std::env::args().any(|a| a == "--bench")
}

fn raise_nofile_limit() {
    if let Ok((soft, hard)) =
        nix::sys::resource::getrlimit(nix::sys::resource::Resource::RLIMIT_NOFILE)
    {
        let target = 16384u64.min(hard);
        if soft < target {
            let _ = nix::sys::resource::setrlimit(
                nix::sys::resource::Resource::RLIMIT_NOFILE,
                target,
                hard,
            );
        }
    }
}

fn build_rt() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn local_xds_config() -> ConfigSource {
    let mut workloads = Vec::new();
    for (name, ip) in [
        ("dst-primary", DST_PRIMARY),
        ("dst-isolated", DST_ISOLATED),
        ("dst-failing", DST_FAILING),
    ] {
        workloads.push(LocalWorkload {
            workload: Workload {
                workload_ips: vec![ip],
                protocol: InboundProtocol::HBONE,
                uid: strng::format!("cluster1//v1/Pod/default/{name}"),
                name: name.into(),
                namespace: "default".into(),
                service_account: "default".into(),
                ..test_helpers::test_default_workload()
            },
            services: Default::default(),
        });
    }
    workloads.push(LocalWorkload {
        workload: Workload {
            workload_ips: vec![],
            protocol: InboundProtocol::HBONE,
            uid: "cluster1//v1/Pod/default/local-source".into(),
            name: "local-source".into(),
            namespace: "default".into(),
            service_account: "default".into(),
            ..test_helpers::test_default_workload()
        },
        services: Default::default(),
    });
    let lc = LocalConfig {
        workloads,
        policies: vec![],
        services: vec![],
    };
    let mut buf = bytes::BytesMut::new().writer();
    serde_yaml::to_writer(&mut buf, &lc).unwrap();
    ConfigSource::Static(buf.into_inner().freeze())
}

async fn spawn_hbone_server(
    bind_addr: SocketAddr,
    cfg: &Config,
) -> (Arc<ServerCounters>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(bind_addr).await.unwrap();
    let dst_identity = Identity::Spiffe {
        trust_domain: "cluster.local".into(),
        namespace: "default".into(),
        service_account: "default".into(),
    };
    let certs = ztunnel::tls::mock::generate_test_certs(
        &dst_identity.into(),
        Duration::from_secs(0),
        Duration::from_secs(3600),
    );
    let acceptor = ztunnel::tls::mock::MockServerCertProvider::new(certs);
    let mut tls_stream = ztunnel::hyper_util::tls_server(acceptor, listener);
    let counters = ServerCounters::new();
    let counters_srv = counters.clone();
    let window_size = cfg.window_size;
    let connection_window_size = cfg.connection_window_size;
    let frame_size = cfg.frame_size;

    let task = tokio::spawn(async move {
        while let Some(stream) = tls_stream.next().await {
            counters_srv.opens.fetch_add(1, Ordering::SeqCst);
            let counters_conn = counters_srv.clone();
            let server = ztunnel::hyper_util::http2_server()
                .initial_stream_window_size(window_size)
                .initial_connection_window_size(connection_window_size)
                .max_frame_size(frame_size)
                .max_header_list_size(65536)
                .serve_connection(
                    hyper_util::rt::TokioIo::new(stream),
                    service_fn(|req: Request<Incoming>| async move {
                        let is_sink = req.uri().to_string().ends_with(&format!(":{SINK_PORT}"));
                        tokio::spawn(async move {
                            if let Ok(upgraded) = hyper::upgrade::on(req).await {
                                let mut io = hyper_util::rt::TokioIo::new(upgraded);
                                if is_sink {
                                    let mut total = 0u64;
                                    let mut buf = vec![0u8; 64 * 1024];
                                    loop {
                                        match io.read(&mut buf).await {
                                            Ok(0) | Err(_) => break,
                                            Ok(n) => total += n as u64,
                                        }
                                    }
                                    let _ = io.write_all(&total.to_be_bytes()).await;
                                    let _ = io.shutdown().await;
                                } else {
                                    let mut buf = [0u8; 64];
                                    loop {
                                        match io.read(&mut buf).await {
                                            Ok(0) | Err(_) => break,
                                            Ok(n) => {
                                                if io.write_all(&buf[..n]).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    let _ = io.shutdown().await;
                                }
                            }
                        });
                        Ok::<_, Infallible>(Response::new(Empty::<bytes::Bytes>::new()))
                    }),
                );
            tokio::spawn(async move {
                let _ = server.await;
                counters_conn.closes.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    (counters, task)
}

async fn spawn_delayed_hbone_server(
    bind_addr: SocketAddr,
    cfg: &Config,
    handshake_delay: Duration,
) -> (Arc<ServerCounters>, tokio::task::JoinHandle<()>) {
    use ztunnel::tls::ServerCertProvider;
    let listener = TcpListener::bind(bind_addr).await.unwrap();
    let dst_identity = Identity::Spiffe {
        trust_domain: "cluster.local".into(),
        namespace: "default".into(),
        service_account: "default".into(),
    };
    let certs = ztunnel::tls::mock::generate_test_certs(
        &dst_identity.into(),
        Duration::from_secs(0),
        Duration::from_secs(3600),
    );
    let mut cert_provider = ztunnel::tls::mock::MockServerCertProvider::new(certs);
    let tls_cfg = cert_provider.fetch_cert().await.unwrap();
    let tls_acceptor = tokio_rustls::TlsAcceptor::from(tls_cfg);
    let counters = ServerCounters::new();
    let counters_srv = counters.clone();
    let window_size = cfg.window_size;
    let connection_window_size = cfg.connection_window_size;
    let frame_size = cfg.frame_size;

    let task = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let _ = tcp.set_nodelay(true);
            let acceptor = tls_acceptor.clone();
            let counters_conn = counters_srv.clone();
            tokio::spawn(async move {
                if !handshake_delay.is_zero() {
                    tokio::time::sleep(handshake_delay).await;
                }
                let Ok(stream) = acceptor.accept(tcp).await else {
                    return;
                };
                counters_conn.opens.fetch_add(1, Ordering::SeqCst);
                let server = ztunnel::hyper_util::http2_server()
                    .initial_stream_window_size(window_size)
                    .initial_connection_window_size(connection_window_size)
                    .max_frame_size(frame_size)
                    .max_header_list_size(65536)
                    .serve_connection(
                        hyper_util::rt::TokioIo::new(stream),
                        service_fn(|req: Request<Incoming>| async move {
                            tokio::spawn(async move {
                                if let Ok(upgraded) = hyper::upgrade::on(req).await {
                                    let mut io = hyper_util::rt::TokioIo::new(upgraded);
                                    let mut buf = [0u8; 64];
                                    loop {
                                        match io.read(&mut buf).await {
                                            Ok(0) | Err(_) => break,
                                            Ok(n) => {
                                                if io.write_all(&buf[..n]).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    let _ = io.shutdown().await;
                                }
                            });
                            Ok::<_, Infallible>(Response::new(Empty::<bytes::Bytes>::new()))
                        }),
                    );
                let _ = server.await;
                counters_conn.closes.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    (counters, task)
}

async fn spawn_failing_server(
    bind_addr: SocketAddr,
    hold: Duration,
) -> (Arc<FailCounters>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(bind_addr).await.unwrap();
    let counters = FailCounters::new();
    let counters_srv = counters.clone();
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            counters_srv.accepted.fetch_add(1, Ordering::SeqCst);
            let cur = counters_srv.inflight.fetch_add(1, Ordering::SeqCst) + 1;
            counters_srv.max_inflight.fetch_max(cur, Ordering::SeqCst);
            let c = counters_srv.clone();
            tokio::spawn(async move {
                tokio::time::sleep(hold).await;
                drop(stream);
                c.inflight.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    (counters, task)
}

struct BenchEnv {
    ta: TestApp,
    hbone_port: u16,
    cfg: Config,
    shutdown: ztunnel::signal::ShutdownTrigger,
    app_task: tokio::task::JoinHandle<()>,
}

impl BenchEnv {
    async fn start(max_streams: u16, idle_timeout: Duration) -> Self {
        let cert_manager = identity::mock::new_secret_manager(Duration::from_secs(3600));
        let mut cfg = test_helpers::test_config_with_port_xds_addr_and_root_cert(
            ECHO_PORT,
            None,
            None,
            Some(local_xds_config()),
        );
        cfg.inbound_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        cfg.pool_max_streams_per_conn = max_streams;
        cfg.pool_unused_release_timeout = idle_timeout;
        cfg.outbound_connect_max_retries = 0;

        let bound =
            app::build_with_cert(Arc::new(cfg.clone()), cert_manager.clone(), Shutdown::new())
                .await
                .unwrap();
        let ta = TestApp::from((&bound, cert_manager));
        let shutdown = bound.shutdown.trigger().clone();
        let hbone_port = ta.proxy_addresses.inbound.port();
        let app_task = tokio::spawn(async move {
            let _ = bound.wait_termination().await;
        });
        ta.ready().await;
        Self {
            ta,
            hbone_port,
            cfg,
            shutdown,
            app_task,
        }
    }

    async fn stop(self) {
        self.shutdown.shutdown_now().await;
        let _ = tokio::time::timeout(Duration::from_secs(2), self.app_task).await;
    }
}

async fn run_echo_burst(ta: &TestApp, src: IpAddr, dst: IpAddr, concurrency: usize) {
    let target = DestinationAddr::Ip(SocketAddr::new(dst, ECHO_PORT));
    let barrier = Arc::new(Barrier::new(concurrency));
    let mut handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let ta = ta.clone();
        let target = target.clone();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            let mut stream = ta.socks5_connect(target, src).await;
            stream.write_all(b"p").await.unwrap();
            let mut resp = [0u8; 1];
            stream.read_exact(&mut resp).await.unwrap();
            assert_eq!(&resp, b"p");
            barrier.wait().await;
            let _ = stream.shutdown().await;
            let mut eof = [0u8; 1];
            let _ = stream.read(&mut eof).await;
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
}

async fn run_bulk_wave(
    ta: &TestApp,
    src: IpAddr,
    dst: IpAddr,
    streams: usize,
    bytes_per_stream: usize,
) {
    let target = DestinationAddr::Ip(SocketAddr::new(dst, SINK_PORT));
    let payload = Arc::new(vec![0x5au8; 64 * 1024]);
    let mut handles = Vec::with_capacity(streams);
    for _ in 0..streams {
        let ta = ta.clone();
        let target = target.clone();
        let payload = payload.clone();
        handles.push(tokio::spawn(async move {
            let mut stream = ta.socks5_connect(target, src).await;
            let mut remaining = bytes_per_stream;
            while remaining > 0 {
                let n = remaining.min(payload.len());
                stream.write_all(&payload[..n]).await.unwrap();
                remaining -= n;
            }
            stream.shutdown().await.unwrap();
            let mut ack = [0u8; 8];
            stream.read_exact(&mut ack).await.unwrap();
            assert_eq!(u64::from_be_bytes(ack) as usize, bytes_per_stream);
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
}

fn read_rss_mib() -> (f64, f64) {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return (0.0, 0.0);
    };
    let mut rss_kb = 0u64;
    let mut hwm_kb = 0u64;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            rss_kb = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            hwm_kb = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
        }
    }
    (rss_kb as f64 / 1024.0, hwm_kb as f64 / 1024.0)
}

fn burst_reuse(c: &mut Criterion) {
    let rt = build_rt();
    let mut group = c.benchmark_group("pool_burst_reuse");
    group.sample_size(25);
    group.sampling_mode(SamplingMode::Flat);
    group.warm_up_time(Duration::from_millis(50));
    group.measurement_time(Duration::from_millis(150));

    for (idx, (cap, conc)) in [(2u16, 8usize), (4, 8), (1, 4), (100, 8)]
        .into_iter()
        .enumerate()
    {
        let src = case_src_ip(1 + idx as u8);
        let (env, counters, srv_task) = rt.block_on(async {
            let env = BenchEnv::start(cap, Duration::from_secs(60)).await;
            let (counters, srv_task) =
                spawn_hbone_server(SocketAddr::new(DST_PRIMARY, env.hbone_port), &env.cfg).await;
            run_echo_burst(&env.ta, src, DST_PRIMARY, conc).await;
            (env, counters, srv_task)
        });
        let (pre_opens, pre_closes) = counters.snapshot();
        let ta = env.ta.clone();
        group.throughput(Throughput::Elements(conc as u64));
        group.bench_function(format!("cap{cap}_conc{conc}"), |b| {
            b.to_async(&rt)
                .iter(|| run_echo_burst(&ta, src, DST_PRIMARY, conc))
        });
        let (post_opens, post_closes) = counters.snapshot();
        if is_bench_mode() {
            println!(
                "[pool_burst_reuse/cap{cap}_conc{conc}] cold_opens={pre_opens} warm_opens={} warm_closes={}",
                post_opens - pre_opens,
                post_closes - pre_closes,
            );
        }
        rt.block_on(async {
            srv_task.abort();
            env.stop().await;
        });
    }
    group.finish();
}

fn bulk_transfer(c: &mut Criterion) {
    let rt = build_rt();
    let mut group = c.benchmark_group("pool_bulk_transfer");
    group.sample_size(15);
    group.sampling_mode(SamplingMode::Flat);
    group.measurement_time(Duration::from_secs(2));

    let mib = if is_bench_mode() { 12usize } else { 1usize };
    for (idx, (cap, streams)) in [(2u16, 6usize), (1, 4), (100, 6)].into_iter().enumerate() {
        let src = case_src_ip(10 + idx as u8);
        let bytes = mib * 1024 * 1024;
        let (env, counters, srv_task) = rt.block_on(async {
            let env = BenchEnv::start(cap, Duration::from_secs(60)).await;
            let (counters, srv_task) =
                spawn_hbone_server(SocketAddr::new(DST_PRIMARY, env.hbone_port), &env.cfg).await;
            run_bulk_wave(&env.ta, src, DST_PRIMARY, streams, bytes).await;
            (env, counters, srv_task)
        });
        let (pre_opens, pre_closes) = counters.snapshot();
        let ta = env.ta.clone();
        group.throughput(Throughput::Bytes((streams * bytes) as u64));
        group.bench_function(format!("cap{cap}_{streams}x{mib}MiB"), |b| {
            b.to_async(&rt)
                .iter(|| run_bulk_wave(&ta, src, DST_PRIMARY, streams, bytes))
        });
        let (post_opens, post_closes) = counters.snapshot();
        if is_bench_mode() {
            println!(
                "[pool_bulk_transfer/cap{cap}_{streams}x{mib}MiB] total_opens={post_opens} warm_opens={} warm_closes={}",
                post_opens - pre_opens,
                post_closes - pre_closes,
            );
        }
        rt.block_on(async {
            srv_task.abort();
            env.stop().await;
        });
    }
    group.finish();
}

fn unrelated_destination(c: &mut Criterion) {
    if is_bench_mode() {
        raise_nofile_limit();
    }
    let rt = build_rt();
    let mut group = c.benchmark_group("pool_unrelated_destination");
    group.sample_size(25);
    group.sampling_mode(SamplingMode::Flat);
    group.warm_up_time(Duration::from_millis(50));
    group.measurement_time(Duration::from_millis(200));
    let src_b = case_src_ip(20);

    let (env, primary_counters, primary_task, isolated_counters, isolated_task) =
        rt.block_on(async {
            let env = BenchEnv::start(100, Duration::from_secs(60)).await;
            let (primary_counters, primary_task) =
                spawn_hbone_server(SocketAddr::new(DST_PRIMARY, env.hbone_port), &env.cfg).await;
            let (isolated_counters, isolated_task) =
                spawn_hbone_server(SocketAddr::new(DST_ISOLATED, env.hbone_port), &env.cfg).await;
            run_echo_burst(&env.ta, src_b, DST_ISOLATED, 4).await;
            (
                env,
                primary_counters,
                primary_task,
                isolated_counters,
                isolated_task,
            )
        });

    let ta = env.ta.clone();
    group.bench_function("dst_b_alone", |b| {
        b.to_async(&rt)
            .iter(|| run_echo_burst(&ta, src_b, DST_ISOLATED, 4))
    });

    let stop = Arc::new(AtomicBool::new(false));
    let churn_tasks = rt.block_on(async {
        let workers = if is_bench_mode() { 2u8 } else { 1u8 };
        let keys_per_worker = if is_bench_mode() { 275u16 } else { 8u16 };
        let ramp_target = if is_bench_mode() { 520u64 } else { 4u64 };
        let mut tasks = Vec::new();
        for worker in 0..workers {
            let ta = env.ta.clone();
            let stop = stop.clone();
            tasks.push(tokio::spawn(async move {
                let mut idx = 0u16;
                while !stop.load(Ordering::Relaxed) {
                    let key_id = (idx % keys_per_worker) + (worker as u16) * keys_per_worker;
                    let src = IpAddr::V4(Ipv4Addr::new(
                        127,
                        10,
                        (key_id / 250) as u8,
                        (key_id % 250 + 1) as u8,
                    ));
                    let mut s = ta
                        .socks5_connect(
                            DestinationAddr::Ip(SocketAddr::new(DST_PRIMARY, ECHO_PORT)),
                            src,
                        )
                        .await;
                    let _ = s.write_all(b"x").await;
                    let mut b = [0u8; 1];
                    let _ = s.read_exact(&mut b).await;
                    let _ = s.shutdown().await;
                    let _ = s.read(&mut b).await;
                    idx = idx.wrapping_add(1);
                }
            }));
        }
        let ramp_start = Instant::now();
        while primary_counters.opens.load(Ordering::Relaxed) < ramp_target
            && ramp_start.elapsed() < Duration::from_secs(10)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Re-warm destination B once in case it was evicted during the initial 500+ ramp.
        run_echo_burst(&env.ta, src_b, DST_ISOLATED, 4).await;
        tasks
    });

    let (b_opens_before, _) = isolated_counters.snapshot();
    group.bench_function("dst_b_under_churn", |b| {
        b.to_async(&rt)
            .iter(|| run_echo_burst(&ta, src_b, DST_ISOLATED, 4))
    });
    let (b_opens_after, b_closes) = isolated_counters.snapshot();

    rt.block_on(async {
        stop.store(true, Ordering::Relaxed);
        for t in churn_tasks {
            let _ = t.await;
        }
        let (a_opens, a_closes) = primary_counters.snapshot();
        if is_bench_mode() {
            println!(
                "[pool_unrelated_destination] dst_a_opens={a_opens} dst_a_closes={a_closes} dst_b_warm_opens={} dst_b_closes={b_closes}",
                b_opens_after - b_opens_before,
            );
        }
        primary_task.abort();
        isolated_task.abort();
        env.stop().await;
    });
    group.finish();
}

fn failed_destination(c: &mut Criterion) {
    let rt = build_rt();
    let mut group = c.benchmark_group("pool_failed_destination");
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);
    group.measurement_time(Duration::from_secs(3));
    let src = case_src_ip(30);

    let callers = if is_bench_mode() { 16usize } else { 4usize };
    let hold = if is_bench_mode() {
        Duration::from_millis(15)
    } else {
        Duration::from_millis(5)
    };
    let (env, counters, srv_task) = rt.block_on(async {
        let env = BenchEnv::start(2, Duration::from_secs(60)).await;
        let (counters, srv_task) =
            spawn_failing_server(SocketAddr::new(DST_FAILING, env.hbone_port), hold).await;
        (env, counters, srv_task)
    });

    let ta = env.ta.clone();
    group.bench_function(format!("backpressure_{callers}_callers"), |b| {
        b.to_async(&rt).iter(|| async {
            let barrier = Arc::new(Barrier::new(callers));
            let mut handles = Vec::with_capacity(callers);
            for _ in 0..callers {
                let ta = ta.clone();
                let barrier = barrier.clone();
                handles.push(tokio::spawn(async move {
                    barrier.wait().await;
                    let mut stream = ta
                        .socks5_connect(
                            DestinationAddr::Ip(SocketAddr::new(DST_FAILING, ECHO_PORT)),
                            src,
                        )
                        .await;
                    let _ = stream.write_all(b"p").await;
                    let mut buf = [0u8; 1];
                    let _ = stream.read_exact(&mut buf).await;
                }));
            }
            for h in handles {
                h.await.unwrap();
            }
        })
    });

    if is_bench_mode() {
        println!(
            "[pool_failed_destination/backpressure_{callers}_callers] total_accepted={} max_inflight_handshakes={}",
            counters.accepted.load(Ordering::SeqCst),
            counters.max_inflight.load(Ordering::SeqCst),
        );
    }

    rt.block_on(async {
        srv_task.abort();
        env.stop().await;
    });
    group.finish();
}

fn churn_10x32(c: &mut Criterion) {
    let rt = build_rt();
    let mut group = c.benchmark_group("pool_churn");
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);
    group.warm_up_time(Duration::from_millis(50));
    group.measurement_time(Duration::from_millis(200));
    let src = case_src_ip(40);

    let waves = if is_bench_mode() { 10usize } else { 2usize };
    let conc = if is_bench_mode() { 32usize } else { 4usize };
    let (env, counters, srv_task) = rt.block_on(async {
        let env = BenchEnv::start(4, Duration::from_millis(200)).await;
        let (counters, srv_task) =
            spawn_hbone_server(SocketAddr::new(DST_PRIMARY, env.hbone_port), &env.cfg).await;
        (env, counters, srv_task)
    });

    let (rss_before, _) = read_rss_mib();
    let ta = env.ta.clone();
    group.bench_function(format!("cap4_{waves}x{conc}"), |b| {
        b.to_async(&rt).iter(|| async {
            for _ in 0..waves {
                run_echo_burst(&ta, src, DST_PRIMARY, conc).await;
            }
        })
    });

    rt.block_on(async {
        let (opens, closes_during) = counters.snapshot();
        let active_after_bursts = opens.saturating_sub(closes_during);
        let (rss_after, hwm) = read_rss_mib();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (opens_reaped, closes_reaped) = counters.snapshot();
        let active_after_reap = opens_reaped.saturating_sub(closes_reaped);
        if is_bench_mode() {
            println!(
                "[pool_churn/cap4_{waves}x{conc}] opens={opens} closes_during={closes_during} active_after_bursts={active_after_bursts} active_after_reap={active_after_reap} rss_before={rss_before:.1}MiB rss_after={rss_after:.1}MiB hwm={hwm:.1}MiB",
            );
        }
        srv_task.abort();
        env.stop().await;
    });
    group.finish();
}

fn cold_burst(c: &mut Criterion) {
    if is_bench_mode() {
        raise_nofile_limit();
    }
    let rt = build_rt();
    let mut group = c.benchmark_group("pool_cold_burst");
    group.sample_size(10);
    group.sampling_mode(SamplingMode::Flat);
    group.warm_up_time(Duration::from_millis(50));
    group.measurement_time(Duration::from_millis(300));

    let conc = if is_bench_mode() { 32usize } else { 4usize };
    let cases = [
        ("cap2_loopback", 2u16, Duration::ZERO),
        ("cap4_loopback", 4, Duration::ZERO),
        ("cap100_loopback", 100, Duration::ZERO),
        ("cap2_2ms_handshake_delay", 2, Duration::from_millis(2)),
        ("cap4_2ms_handshake_delay", 4, Duration::from_millis(2)),
    ];

    for (idx, (name, cap, delay)) in cases.into_iter().enumerate() {
        let src = case_src_ip(60 + idx as u8);
        let total_opens = Arc::new(AtomicU64::new(0));
        let total_iters = Arc::new(AtomicU64::new(0));
        let opens_ref = total_opens.clone();
        let iters_ref = total_iters.clone();
        group.throughput(Throughput::Elements(conc as u64));
        group.bench_function(format!("{name}_conc{conc}"), |b| {
            b.to_async(&rt).iter_custom(|iters| {
                let opens_ref = opens_ref.clone();
                let iters_ref = iters_ref.clone();
                async move {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iters {
                        let env = BenchEnv::start(cap, Duration::from_secs(60)).await;
                        let (counters, srv_task) = spawn_delayed_hbone_server(
                            SocketAddr::new(DST_PRIMARY, env.hbone_port),
                            &env.cfg,
                            delay,
                        )
                        .await;
                        let start = Instant::now();
                        run_echo_burst(&env.ta, src, DST_PRIMARY, conc).await;
                        elapsed += start.elapsed();
                        opens_ref
                            .fetch_add(counters.opens.load(Ordering::SeqCst), Ordering::SeqCst);
                        iters_ref.fetch_add(1, Ordering::SeqCst);
                        srv_task.abort();
                        env.stop().await;
                    }
                    elapsed
                }
            })
        });
        if is_bench_mode() {
            let opens = total_opens.load(Ordering::SeqCst);
            let iters = total_iters.load(Ordering::SeqCst).max(1);
            println!(
                "[pool_cold_burst/{name}_conc{conc}] opens_per_iter={} total_opens={opens} iters={iters}",
                opens / iters,
            );
        }
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().warm_up_time(Duration::from_millis(200));
    targets = burst_reuse, cold_burst, bulk_transfer, unrelated_destination, failed_destination, churn_10x32
}

criterion_main!(benches);
