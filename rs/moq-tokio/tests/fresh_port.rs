//! A GOAWAY moves a reconnecting connection's QUIC dials to a fresh UDP port.
//!
//! A load balancer that pins each flow by five-tuple sends a redial from the old socket
//! straight back to the draining server, which still accepts and drains it at once. These
//! dial raw QUIC on loopback, straight to a server and through a flow-pinning forwarder.

#![cfg(feature = "noq")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use moq_tokio::moq_net;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;

const WAIT: Duration = Duration::from_secs(5);

/// An accepted session and the address it came from.
type Accepted = (SocketAddr, moq_net::Session);

/// A QUIC server on loopback publishing `origin`.
///
/// Once `draining` is set it sends every new session a GOAWAY naming no URI as soon as it
/// is accepted, as a draining server does to anything that still reaches it.
async fn serve(
	origin: moq_net::origin::Producer,
	draining: Arc<AtomicBool>,
) -> (
	SocketAddr,
	mpsc::UnboundedReceiver<Accepted>,
	tokio::task::JoinHandle<()>,
) {
	let mut config = moq_tokio::listen::Config::default();
	config.bind = Some("127.0.0.1:0".parse().unwrap());
	config.tls.generate = vec!["localhost".into()];
	let mut server = config.init(Default::default()).unwrap().listen().await.unwrap();
	let addr = server.local_addr().unwrap();

	let (accepted, sessions) = mpsc::unbounded_channel();
	let task = tokio::spawn(async move {
		while let Some(request) = server.accept().await {
			let remote = request.remote_addr().expect("a QUIC request has a remote address");
			let Ok(session) = request.with_publisher(&origin).ok().await else {
				continue;
			};
			if draining.load(Ordering::SeqCst) {
				session.drain().send(moq_net::goaway::Goaway::new()).unwrap();
			}
			let _ = accepted.send((remote, session));
		}
	});
	(addr, sessions, task)
}

/// A load balancer stand-in: it pins each client address to a backend on its first packet
/// and keeps it there, sending only new flows to the backend `steer` names.
async fn pin_flows(backends: [SocketAddr; 2]) -> (SocketAddr, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
	let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
	let addr = front.local_addr().unwrap();
	let steer = Arc::new(AtomicUsize::new(0));

	let task = tokio::spawn({
		let steer = steer.clone();
		async move {
			let mut flows: HashMap<SocketAddr, Arc<UdpSocket>> = HashMap::new();
			let mut buf = vec![0; u16::MAX as usize];
			while let Ok((len, client)) = front.recv_from(&mut buf).await {
				let upstream = match flows.get(&client) {
					Some(upstream) => upstream.clone(),
					None => {
						let upstream = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
						upstream.connect(backends[steer.load(Ordering::SeqCst)]).await.unwrap();
						// Replies reach the client from the front address, as through a balancer.
						tokio::spawn({
							let (front, upstream) = (front.clone(), upstream.clone());
							async move {
								let mut buf = vec![0; u16::MAX as usize];
								while let Ok(len) = upstream.recv(&mut buf).await {
									let _ = front.send_to(&buf[..len], client).await;
								}
							}
						});
						flows.insert(client, upstream.clone());
						upstream
					}
				};
				let _ = upstream.send(&buf[..len]).await;
			}
		}
	});
	(addr, steer, task)
}

/// A reconnecting client trusting the servers above, sending from `bind`.
fn client(subscriber: &moq_net::origin::Producer, bind: &str) -> moq_tokio::Client {
	let mut config = moq_tokio::connect::Config::default();
	config.tls.insecure = Some(true);
	config.bind = Some(bind.parse().unwrap());
	// A session younger than the initial delay counts as drained immediately and waits out
	// a backoff, which these tests are not about.
	config.backoff.initial = Duration::from_millis(50);
	config
		.init(Default::default())
		.unwrap()
		.with_subscriber(subscriber.clone())
}

fn url(addr: SocketAddr) -> url::Url {
	format!("moqt://{addr}/").parse().unwrap()
}

async fn recv(accepted: &mut mpsc::UnboundedReceiver<Accepted>) -> Accepted {
	tokio::time::timeout(WAIT, accepted.recv())
		.await
		.expect("no session arrived")
		.expect("the server stopped")
}

/// An empty-URI GOAWAY redials from another source port.
#[tokio::test]
async fn a_goaway_redials_from_a_fresh_port() {
	let (addr, mut accepted, _task) = serve(moq_tokio::origin::spawn(), Default::default()).await;

	let subscriber = moq_tokio::origin::spawn();
	let _connection = client(&subscriber, "127.0.0.1:0").connect(url(addr));

	let (first, drained) = recv(&mut accepted).await;
	drained.drain().send(moq_net::goaway::Goaway::new()).unwrap();
	let (second, _replacement) = recv(&mut accepted).await;
	assert_ne!(
		first.port(),
		second.port(),
		"the redial reused the drained session's port"
	);
}

/// A configured nonzero bind port is the only port the client sends from.
#[tokio::test]
async fn a_fixed_bind_port_never_moves() {
	let (addr, mut accepted, _task) = serve(moq_tokio::origin::spawn(), Default::default()).await;

	// Reserve a free port, then hand it to the client.
	let port = std::net::UdpSocket::bind("127.0.0.1:0")
		.unwrap()
		.local_addr()
		.unwrap()
		.port();
	let subscriber = moq_tokio::origin::spawn();
	let _connection = client(&subscriber, &format!("127.0.0.1:{port}")).connect(url(addr));

	let (first, drained) = recv(&mut accepted).await;
	assert_eq!(first.port(), port);
	drained.drain().send(moq_net::goaway::Goaway::new()).unwrap();
	let (second, _replacement) = recv(&mut accepted).await;
	assert_eq!(second.port(), port, "the redial left the configured port");
}

/// Behind a balancer that pins flows, a drained server that keeps accepting would drain
/// every redial from the old port. A fresh port is a new flow, which reaches the other one,
/// while the drained session keeps its own flow to the old server until the handover.
#[tokio::test]
async fn a_drain_behind_a_flow_pinning_balancer_reaches_another_server() {
	let origin_a = moq_tokio::origin::spawn();
	let origin_b = moq_tokio::origin::spawn();
	let draining_a = Arc::new(AtomicBool::new(false));
	let (addr_a, mut accepted_a, _task_a) = serve(origin_a.clone(), draining_a.clone()).await;
	let (addr_b, mut accepted_b, _task_b) = serve(origin_b.clone(), Default::default()).await;
	let (front, steer, _balancer) = pin_flows([addr_a, addr_b]).await;

	let subscriber = moq_tokio::origin::spawn();
	let _connection = client(&subscriber, "127.0.0.1:0").connect(url(front));
	let (_, drained) = recv(&mut accepted_a).await;

	// Drain A: the balancer sends it no new flows, and it drains whatever still arrives.
	steer.store(1, Ordering::SeqCst);
	draining_a.store(true, Ordering::SeqCst);
	drained.drain().send(moq_net::goaway::Goaway::new()).unwrap();

	let _replacement = recv(&mut accepted_b).await;
	assert!(accepted_a.try_recv().is_err(), "a redial reached the draining server");

	// Announced only on A, so it can only arrive over the drained session's old flow.
	let late = origin_a.create_broadcast("late").unwrap();
	late.announce(Default::default()).unwrap();
	tokio::time::timeout(WAIT, subscriber.consume().routed("late"))
		.await
		.expect("the drained session lost its flow")
		.unwrap();
}
