//! A permanently dropped UDP flow must not strand a reconnecting client, and neither must a
//! GOAWAY behind a load balancer that pins flows by five-tuple.

use std::{
	collections::{HashMap, HashSet},
	net::SocketAddr,
	sync::{
		Arc, Mutex,
		atomic::{AtomicBool, AtomicUsize, Ordering},
	},
	time::Duration,
};

use moq_tokio::{Client, Connecting, Connection};
use tokio::{net::UdpSocket, sync::mpsc};

const DIAL: Duration = Duration::from_secs(1);

/// Resume only around real I/O; failed dials expire on the paused clock.
async fn socket_step<T>(future: impl IntoFuture<Output = T>) -> T {
	tokio::time::resume();
	let result = kio::clock::timeout(Duration::from_secs(10), future)
		.await
		.expect("socket operation stalled");
	tokio::time::pause();
	result
}

async fn peer() -> (SocketAddr, mpsc::UnboundedReceiver<(SocketAddr, moq_net::Session)>) {
	let mut config = moq_tokio::listen::Config::default();
	config.bind = Some("127.0.0.1:0".parse().unwrap());
	config.tls.generate = vec!["localhost".into()];
	let mut listener = config.init(Default::default()).unwrap().listen().await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (send, recv) = mpsc::unbounded_channel();
	tokio::spawn(async move {
		while let Ok(request) = listener.accept().await {
			let remote = request.remote_addr().unwrap();
			let session = request.ok().await.unwrap();
			send.send((remote, session)).unwrap();
		}
	});
	(addr, recv)
}

/// Each source gets an independent upstream socket, as in the relay's cluster_fresh_port
/// test, and a blocked source is black-holed. Report each source only once.
struct Proxy {
	addr: SocketAddr,
	sources: mpsc::UnboundedReceiver<SocketAddr>,
	blocked: Arc<Mutex<HashSet<SocketAddr>>>,
}

async fn proxy(upstream: SocketAddr) -> Proxy {
	let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
	let addr = front.local_addr().unwrap();
	let (send, recv) = mpsc::unbounded_channel();
	let blocked = Arc::new(Mutex::new(HashSet::new()));
	let drop_sources = blocked.clone();
	tokio::spawn(async move {
		let mut heard = HashSet::new();
		let mut flows = HashMap::<SocketAddr, Arc<UdpSocket>>::new();
		let mut buf = vec![0; 65536];
		loop {
			let (len, source) = front.recv_from(&mut buf).await.unwrap();
			if heard.insert(source) {
				send.send(source).unwrap();
			}
			if drop_sources.lock().unwrap().contains(&source) {
				continue;
			}
			let back = match flows.get(&source) {
				Some(back) => back.clone(),
				None => {
					let back = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
					back.connect(upstream).await.unwrap();
					let (front, reply) = (front.clone(), back.clone());
					tokio::spawn(async move {
						let mut buf = vec![0; 65536];
						loop {
							let len = reply.recv(&mut buf).await.unwrap();
							front.send_to(&buf[..len], source).await.unwrap();
						}
					});
					flows.insert(source, back.clone());
					back
				}
			};
			back.send(&buf[..len]).await.unwrap();
		}
	});
	Proxy {
		addr,
		sources: recv,
		blocked,
	}
}

fn client(bind: SocketAddr) -> Client {
	let mut config = moq_tokio::connect::Config::default();
	config.bind = Some(bind);
	config.tls.insecure = Some(true);
	config.timeout = Some(DIAL.into());
	config.backoff.initial = Some(Duration::ZERO.into());
	config.backoff.timeout = Some(moq_tokio::cli::Bound::NONE);
	config.websocket.enabled = Some(false);
	config.init(Default::default()).unwrap()
}

fn connect(client: &Client, addr: SocketAddr) -> Connecting {
	client.connect(format!("moqt://{addr}/").parse::<url::Url>().unwrap())
}

/// Black-hole `source` and end the session it carried, waiting until `connection` sees it go.
///
/// Until a session has been healthy, a failure ends the loop rather than retrying, so a test
/// of how the loop redials holds a session past the default healthy bar and drops its flow
/// with this.
async fn drop_flow(proxy: &Proxy, source: SocketAddr, session: moq_net::Session, connection: &Connection) {
	tokio::time::advance(Duration::from_secs(1)).await;
	proxy.blocked.lock().unwrap().insert(source);
	let monitor = connection.monitor();
	let revision = monitor.state().revision;
	drop(session);
	socket_step(monitor.state_changed(revision)).await.unwrap();
}

/// Wait until `connection` serves on a session again.
async fn reconnected(connection: &Connection) {
	let monitor = connection.monitor();
	let mut state = monitor.state();
	while !matches!(state.phase, moq_tokio::connection::Phase::Connected { .. }) {
		state = monitor.state_changed(state.revision).await.unwrap();
	}
}

/// Advance one failed dial and wait until the reconnect loop observes it.
async fn fail(connection: &Connection) {
	let monitor = connection.monitor();
	let before = monitor.state().revision;
	tokio::time::advance(DIAL).await;
	let state = monitor.state_changed(before).await.unwrap();
	assert!(matches!(
		state.phase,
		moq_tokio::connection::Phase::Connecting { failure: Some(_) }
			| moq_tokio::connection::Phase::Disconnected { failure: Some(_) }
	));
}

#[tokio::test(start_paused = true)]
async fn a_dropped_flow_recovers_without_moving_a_healthy_connection() {
	let (peer, mut sessions) = peer().await;
	let client = client("127.0.0.1:0".parse().unwrap());
	let healthy = socket_step(connect(&client, peer)).await.unwrap();
	let (healthy_addr, healthy_session) = socket_step(sessions.recv()).await.unwrap();
	let mut proxy = proxy(peer).await;
	let reconnect = socket_step(connect(&client, proxy.addr)).await.unwrap();
	let first = socket_step(proxy.sources.recv()).await.unwrap();
	assert_eq!(first, healthy_addr);
	let (_, session) = socket_step(sessions.recv()).await.unwrap();
	drop_flow(&proxy, first, session, &reconnect).await;

	fail(&reconnect).await;
	assert!(proxy.sources.try_recv().is_err(), "one failed dial changed the port");
	fail(&reconnect).await;
	let second = socket_step(proxy.sources.recv()).await.unwrap();
	assert_ne!(first.port(), second.port());
	socket_step(reconnected(&reconnect)).await;
	let (_, recovered_session) = socket_step(sessions.recv()).await.unwrap();
	assert_eq!(healthy.connects(), 1);
	assert_eq!(reconnect.connects(), 2);
	assert!(matches!(
		healthy.monitor().state().phase,
		moq_tokio::connection::Phase::Connected { .. }
	));

	// The original client still owns and closes endpoints created by its reconnect loops.
	socket_step(client.close()).await;
	socket_step(healthy_session.closed()).await;
	socket_step(recovered_session.closed()).await;
	socket_step(healthy.closed())
		.await
		.expect_err("a closed endpoint redialed");
	socket_step(reconnect.closed())
		.await
		.expect_err("a fresh endpoint redialed after shutdown");
	drop((healthy, reconnect));
}

#[tokio::test(start_paused = true)]
async fn a_successful_dial_resets_the_failure_count() {
	let (peer, mut sessions) = peer().await;
	let client = client("127.0.0.1:0".parse().unwrap());
	let mut proxy = proxy(peer).await;
	let reconnect = socket_step(connect(&client, proxy.addr)).await.unwrap();
	let first = socket_step(proxy.sources.recv()).await.unwrap();
	let (_, mut session) = socket_step(sessions.recv()).await.unwrap();

	// One failed walk each time, so only a count the session in between failed to reset
	// reaches the second failure that moves to a fresh port.
	for _ in 0..2 {
		drop_flow(&proxy, first, session, &reconnect).await;
		fail(&reconnect).await;
		proxy.blocked.lock().unwrap().remove(&first);
		socket_step(reconnected(&reconnect)).await;
		(_, session) = socket_step(sessions.recv()).await.unwrap();
	}
	assert!(
		proxy.sources.try_recv().is_err(),
		"success did not reset the failed-dial count"
	);
	assert_eq!(reconnect.connects(), 3);
	drop(session);
	socket_step(client.close()).await;
}

/// Exhaust descriptors in a child so the limit never affects another test or runner.
#[cfg(unix)]
#[test]
fn a_failed_socket_allocation_keeps_the_old_port_available_for_redial() {
	const CHILD: &str = "MOQ_FRESH_PORT_FD_CHILD";
	if std::env::var_os(CHILD).is_none() {
		let output = std::process::Command::new(std::env::current_exe().unwrap())
			.args([
				"--exact",
				"fresh_port::a_failed_socket_allocation_keeps_the_old_port_available_for_redial",
				"--nocapture",
			])
			.env(CHILD, "1")
			.output()
			.unwrap();
		assert!(
			output.status.success(),
			"descriptor-limited child failed:\n{}\n{}",
			String::from_utf8_lossy(&output.stdout),
			String::from_utf8_lossy(&output.stderr),
		);
		return;
	}

	tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()
		.unwrap()
		.block_on(async {
			tokio::time::pause();
			let (peer, mut sessions) = peer().await;
			let client = client("127.0.0.1:0".parse().unwrap());
			let mut proxy = proxy(peer).await;
			let reconnect = socket_step(connect(&client, proxy.addr)).await.unwrap();
			let first = socket_step(proxy.sources.recv()).await.unwrap();
			let (_, session) = socket_step(sessions.recv()).await.unwrap();
			drop_flow(&proxy, first, session, &reconnect).await;

			let mut limit = libc::rlimit {
				rlim_cur: 0,
				rlim_max: 0,
			};
			// SAFETY: these pointers address initialized limits in this isolated child.
			assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) }, 0);
			let exhausted = libc::rlimit { rlim_cur: 0, ..limit };
			// SAFETY: only the soft limit changes, so restoring it needs no privileges.
			assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &exhausted) }, 0);
			fail(&reconnect).await;
			fail(&reconnect).await;
			// SAFETY: restore the limits read above before the peer allocates its flow socket.
			assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);

			proxy.blocked.lock().unwrap().remove(&first);
			socket_step(reconnected(&reconnect)).await;
			let (_, _session) = socket_step(sessions.recv()).await.unwrap();
			assert!(proxy.sources.try_recv().is_err(), "the old socket was replaced");
			assert_eq!(reconnect.connects(), 2);
			socket_step(client.close()).await;
		});
}

#[tokio::test(start_paused = true)]
async fn a_fixed_bind_port_survives_consecutive_failed_dials() {
	let (peer, mut sessions) = peer().await;
	let reserved = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
	let bind = reserved.local_addr().unwrap();
	drop(reserved);
	let client = client(bind);
	let mut proxy = proxy(peer).await;
	let reconnect = socket_step(connect(&client, proxy.addr)).await.unwrap();
	assert_eq!(socket_step(proxy.sources.recv()).await.unwrap(), bind);
	let (_, session) = socket_step(sessions.recv()).await.unwrap();
	drop_flow(&proxy, bind, session, &reconnect).await;
	for _ in 0..4 {
		fail(&reconnect).await;
	}
	assert!(proxy.sources.try_recv().is_err(), "a fixed bind port changed");
	assert_eq!(reconnect.connects(), 1);
	drop(reconnect);
	socket_step(client.close()).await;
}

/// A QUIC server publishing `origin`, reporting each session and where it came from.
///
/// Once `draining` is set it sends every new session a GOAWAY naming no URI as soon as it is
/// accepted, as a draining server does to anything that still reaches it.
async fn serve(
	origin: moq_net::origin::Producer,
	draining: Arc<AtomicBool>,
) -> (SocketAddr, mpsc::UnboundedReceiver<(SocketAddr, moq_net::Session)>) {
	let mut config = moq_tokio::listen::Config::default();
	config.bind = Some("127.0.0.1:0".parse().unwrap());
	config.tls.generate = vec!["localhost".into()];
	let mut listener = config.init(Default::default()).unwrap().listen().await.unwrap();
	let addr = listener.local_addr().unwrap();
	let (send, recv) = mpsc::unbounded_channel();
	tokio::spawn(async move {
		while let Ok(request) = listener.accept().await {
			let remote = request.remote_addr().unwrap();
			let Ok(session) = request.with_publisher(&origin).ok().await else {
				continue;
			};
			if draining.load(Ordering::SeqCst) {
				session.goaway(moq_net::goaway::Goaway::new()).unwrap();
			}
			let _ = send.send((remote, session));
		}
	});
	(addr, recv)
}

/// A load balancer stand-in: it pins each source to a backend on its first packet and keeps it
/// there, sending only new flows to the backend `steer` names.
async fn pin_flows(backends: [SocketAddr; 2]) -> (SocketAddr, Arc<AtomicUsize>) {
	let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
	let addr = front.local_addr().unwrap();
	let steer = Arc::new(AtomicUsize::new(0));
	let pick = steer.clone();
	tokio::spawn(async move {
		let mut flows = HashMap::<SocketAddr, Arc<UdpSocket>>::new();
		let mut buf = vec![0; 65536];
		while let Ok((len, source)) = front.recv_from(&mut buf).await {
			let back = match flows.get(&source) {
				Some(back) => back.clone(),
				None => {
					let back = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
					back.connect(backends[pick.load(Ordering::SeqCst)]).await.unwrap();
					let (front, reply) = (front.clone(), back.clone());
					tokio::spawn(async move {
						let mut buf = vec![0; 65536];
						while let Ok(len) = reply.recv(&mut buf).await {
							let _ = front.send_to(&buf[..len], source).await;
						}
					});
					flows.insert(source, back.clone());
					back
				}
			};
			let _ = back.send(&buf[..len]).await;
		}
	});
	(addr, steer)
}

async fn next<T>(recv: &mut mpsc::UnboundedReceiver<T>) -> T {
	kio::clock::timeout(Duration::from_secs(5), recv.recv())
		.await
		.expect("nothing arrived")
		.expect("the sender stopped")
}

/// An empty-URI GOAWAY redials from another source port.
#[tokio::test]
async fn a_goaway_redials_from_a_fresh_port() {
	kio::clock::host_time(); // real UDP sockets
	let (peer, mut sessions) = serve(moq_tokio::origin::spawn(), Default::default()).await;
	let client = client("127.0.0.1:0".parse().unwrap());
	let _connection = connect(&client, peer);

	let (first, drained) = next(&mut sessions).await;
	drained.goaway(moq_net::goaway::Goaway::new()).unwrap();
	let (second, _replacement) = next(&mut sessions).await;
	assert_ne!(
		first.port(),
		second.port(),
		"the redial reused the drained session's port"
	);
}

/// A configured nonzero bind port is the only port the client sends from, GOAWAY or not.
#[tokio::test]
async fn a_fixed_bind_port_survives_a_goaway() {
	kio::clock::host_time(); // real UDP sockets
	let origin = moq_tokio::origin::spawn();
	let (peer, mut sessions) = serve(origin, Default::default()).await;
	let reserved = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
	let bind = reserved.local_addr().unwrap();
	drop(reserved);
	let client = client(bind);
	let _connection = connect(&client, peer);

	let (first, drained) = next(&mut sessions).await;
	assert_eq!(first, bind);
	drained.goaway(moq_net::goaway::Goaway::new()).unwrap();
	let (second, _replacement) = next(&mut sessions).await;
	assert_eq!(second, bind, "a fixed bind port changed");
}

/// Behind a balancer that pins flows, a drained server that keeps accepting would drain every
/// redial from the old port. A fresh port is a new flow, which reaches the other server, while
/// the drained session keeps its own flow to the old one until the handover.
#[tokio::test]
async fn a_drain_behind_a_flow_pinning_balancer_reaches_another_server() {
	const WAIT: Duration = Duration::from_secs(5);
	kio::clock::host_time(); // real UDP sockets

	// A broadcast only A serves, so a subscription to it stays on the drained session.
	let origin_a = moq_tokio::origin::spawn();
	let route = origin_a.route("cam", moq_net::origin::RouteOptions::default()).unwrap();
	let info = moq_net::track::Info::default().with_timescale(moq_net::Timescale::MILLI);
	let track = route.broadcast().create_track("video", info).unwrap();

	let draining_a = Arc::new(AtomicBool::new(false));
	let (peer_a, mut sessions_a) = serve(origin_a, draining_a.clone()).await;
	let (peer_b, mut sessions_b) = serve(moq_tokio::origin::spawn(), Default::default()).await;
	let (front, steer) = pin_flows([peer_a, peer_b]).await;
	let subscriber = moq_tokio::origin::spawn();
	let client = client("127.0.0.1:0".parse().unwrap()).with_subscriber(subscriber.clone());
	let _connection = connect(&client, front);
	let (_, drained) = next(&mut sessions_a).await;

	let cam = kio::clock::timeout(WAIT, subscriber.consume().request("cam", None))
		.await
		.expect("never announced")
		.unwrap();
	let mut video = cam.track("video").unwrap().subscribe(None).await.unwrap();

	// Drain A: the balancer sends it no new flows, and it drains whatever still arrives.
	steer.store(1, Ordering::SeqCst);
	draining_a.store(true, Ordering::SeqCst);
	drained.goaway(moq_net::goaway::Goaway::new()).unwrap();

	let _replacement = next(&mut sessions_b).await;
	assert!(sessions_a.try_recv().is_err(), "a redial reached the draining server");

	// Written after the replacement connected, so it can only arrive over the drained
	// session's old flow.
	let group = track
		.append_group(moq_net::frame::Frame::new(moq_net::Timestamp::ZERO, b"after".as_ref()))
		.unwrap();
	group.finish().unwrap();
	let mut group = kio::clock::timeout(WAIT, video.recv_group())
		.await
		.expect("the drained session lost its flow")
		.unwrap()
		.expect("the track ended");
	let frame = group.read_frame().await.unwrap().expect("the group ended");
	assert_eq!(&frame.payload[..], b"after");
}
