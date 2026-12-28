//! Asking a remapper on the host which of the client's pads it has.
//!
//! A remapper reads the session's client pads on the host and makes a pad of its own for the
//! session (see [`super::is_client_pad`]). With `remapper` set in the `[sandbox]` table, the
//! device task connects to that socket, which the remapper listens on, and asks of each client
//! pad whether to keep it out of the sandbox. A pad is held back until the answer comes. With no
//! remapper there, or once it has gone, the sandbox gets the client's pads as without one.
//!
//! The remapper is a Varlink service with this interface:
//!
//! ```varlink
//! interface io.github.ctrlassist.Remapper
//!
//! # A session, and the tag its devices carry. It lasts as long as the connection it was begun on,
//! # which the three calls below are made on. sound is the socket of the session's PipeWire, which
//! # its applications play to.
//! method Begin(tag: string, sound: ?string) -> ()
//! # A client's pad has come, and is held back until `Watch` says whose it is.
//! method Pad(index: int, address: string) -> ()
//! # A node of that pad, with an open descriptor on it beside the call, the `fd`th.
//! method Node(index: int, path: string, fd: int) -> ()
//! # That pad has gone.
//! method Gone(index: int) -> ()
//! # What changes for the session with that tag, a reply for each change: a client's pad, by its
//! # index in the session, that the remapper has or has no more, or a node of a pad it made for
//! # the session, which the sandbox gets.
//! # [Supports 'more' flag]
//! method Watch(tag: string) -> (pad: ?(index: int, claimed: bool), output: ?string)
//!
//! error NoSession ()
//! ```
//!
//! A connection that streams replies takes no further calls, so there are two: one that `Pad`,
//! `Node` and `Gone` are called on, one way, and one for `Watch`. The device task is a thread
//! that waits in `poll`, so a task on the runtime holds both and passes what is said either way:
//! the calls over a channel, and the changes over another, with a pipe to wake the thread.

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use futures_util::{Stream, StreamExt};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use zlink::tokio::unix;

#[zlink::proxy("io.github.ctrlassist.Remapper")]
trait RemapperProxy {
	#[zlink(oneway)]
	async fn pad(&mut self, index: u32, address: &str) -> zlink::Result<()>;
	#[zlink(oneway)]
	async fn node(&mut self, index: u32, path: &str, fd: u32, #[zlink(fds)] fds: Vec<OwnedFd>) -> zlink::Result<()>;
	#[zlink(oneway)]
	async fn gone(&mut self, index: u32) -> zlink::Result<()>;
	#[zlink(more)]
	async fn watch(
		&mut self,
		tag: &str,
	) -> zlink::Result<impl Stream<Item = zlink::Result<Result<Change, RemapperError>>>>;
}

/// `Begin`, called without the proxy: its reply says nothing, and is taken however that is said,
/// with an object of no fields, as systemd's services answer, or with no parameters at all, as
/// zlink's do. The proxy takes only the second.
#[derive(Debug, serde::Serialize)]
#[serde(tag = "method", content = "parameters")]
enum Begin<'a> {
	#[serde(rename = "io.github.ctrlassist.Remapper.Begin")]
	Begin {
		tag: &'a str,
		/// Left out where the session has no PipeWire of its own.
		#[serde(skip_serializing_if = "Option::is_none")]
		sound: Option<&'a str>,
	},
}

/// What the remapper refuses a call with.
#[derive(Debug, zlink::ReplyError)]
#[zlink(interface = "io.github.ctrlassist.Remapper")]
enum RemapperError {
	NoSession,
}

/// A reply of `Watch`: one change for the session.
#[derive(Debug, serde::Deserialize)]
struct Change {
	pad: Option<PadChange>,
	output: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
struct PadChange {
	/// Any number the interface's `int` has: one that is no pad's index names no pad.
	index: i64,
	claimed: bool,
}

/// What the device task asks the remapper, for the task that holds the connections to call.
enum Call {
	Pad { index: u32, address: String },
	Node { index: u32, path: String, file: OwnedFd },
	Gone { index: u32 },
}

/// What the task that holds the connections passes back.
enum Said {
	Change(Change),
	/// The remapper has gone, or refused the session.
	Gone,
}

/// The device task's end of a remapper that is connected.
struct Link {
	calls: UnboundedSender<Call>,
	said: std::sync::mpsc::Receiver<Said>,
	/// Readable when `said` has something.
	woken: OwnedFd,
	/// The task that holds the connections.
	attending: tokio::task::AbortHandle,
	/// Set by the task as it ends, when the remapper was there and took no session.
	refusal: Arc<AtomicBool>,
}

impl Drop for Link {
	/// The task ends with the link, wherever it waits: for a remapper that has not answered
	/// `Begin` too, which would else keep the connections, and the nodes handed over on them.
	fn drop(&mut self) {
		self.attending.abort();
	}
}

/// Holds the connections to a remapper for one session: makes the calls asked for, and passes on
/// what changes. Ends when the device task drops its [`Link`], or the remapper goes.
#[allow(clippy::too_many_arguments)]
async fn attend(
	mut calls: unix::Connection,
	mut watch: unix::Connection,
	tag: String,
	sound: Option<String>,
	mut asked: UnboundedReceiver<Call>,
	said: std::sync::mpsc::Sender<Said>,
	wake: OwnedFd,
	refusal: Arc<AtomicBool>,
) {
	let pass = |what: Said| {
		let _ = said.send(what);
		let _ = rustix::io::write(&wake, &[1]);
	};
	let attended = async {
		// Begun and answered before `Watch`, which names the session by its tag.
		let begin = zlink::Call::new(Begin::Begin {
			tag: &tag,
			sound: sound.as_deref(),
		});
		let (begun, _) = calls
			.call_method::<_, serde::de::IgnoredAny, RemapperError>(&begin, std::iter::empty())
			.await?;
		if let Err(refused) = begun {
			tracing::warn!(?refused, "The remapper refused the session.");
			refusal.store(true, Ordering::Relaxed);
			return Ok(());
		}
		let changes = watch.watch(&tag).await?;
		let mut changes = pin!(changes);
		loop {
			tokio::select! {
				call = asked.recv() => match call {
					Some(Call::Pad { index, address }) => calls.pad(index, &address).await?,
					Some(Call::Node { index, path, file }) => calls.node(index, &path, 0, vec![file]).await?,
					Some(Call::Gone { index }) => calls.gone(index).await?,
					None => return Ok(()),
				},
				change = changes.next() => match change {
					Some(Ok(Ok(change))) => pass(Said::Change(change)),
					Some(Ok(Err(refused))) => {
						tracing::warn!(?refused, "The remapper refused to say what changes.");
						refusal.store(true, Ordering::Relaxed);
						return Ok(());
					},
					// A reply that says nothing says no change.
					Some(Err(zlink::Error::MissingParameters)) => {},
					Some(Err(error)) => return Err(error),
					None => return Ok(()),
				},
				// The session lasts as long as the connection it was begun on, and nothing is replied
				// on that one after `Begin`: a reply is passed over, and its end is the remapper's going.
				ended = calls.receive_reply::<serde::de::IgnoredAny, RemapperError>() => {
					let _reply = ended?;
				},
			}
		}
	};
	let attended: zlink::Result<()> = attended.await;
	if let Err(error) = attended {
		// A remapper that closed its connections went, as `gone` says: nothing failed.
		let closed = match &error {
			zlink::Error::UnexpectedEof => true,
			zlink::Error::Io(error) => matches!(error.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionReset),
			_ => false,
		};
		if closed {
			tracing::debug!(%error, "The remapper closed the connection.");
		} else {
			tracing::warn!(%error, "The connection to the remapper failed.");
		}
		// A failure that is not the connection's is an answer: an error, as a service that is no
		// remapper gives, or what this interface does not say.
		let broke = closed
			|| matches!(
				error,
				zlink::Error::Io(_) | zlink::Error::SocketRead | zlink::Error::SocketWrite
			);
		refusal.store(!broke, Ordering::Relaxed);
	}
	pass(Said::Gone);
}

/// One of the client's pads.
#[derive(Default)]
pub(super) struct ClientPad {
	/// Its nodes that exist now.
	pub nodes: BTreeSet<String>,
	/// Whether the remapper has it, once it answered.
	pub claimed: Option<bool>,
	/// When the remapper was asked.
	asked: Option<Instant>,
	/// Since when a node of it has been held back for an answer that has not come.
	held: Option<Instant>,
}

/// How long a pad is held back for the remapper's answer. A remapper that works answers in a few
/// milliseconds; one that does not must not cost the client its pad.
const ANSWER_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

/// How long a remapper that was there and took no session is left before it is asked again. One
/// that refuses, or is no remapper, would else be asked each second, as often as one that is not
/// there is tried.
const REFUSED_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// What the remapper said of a pad.
pub(super) struct Answer {
	pub index: String,
	pub claimed: bool,
}

pub(super) struct Remapper {
	path: PathBuf,
	tag: String,
	/// The socket of the session's PipeWire, said with the session.
	sound: Option<String>,
	/// An inotify descriptor on the socket's folder, to connect when the socket is made.
	watch: Option<OwnedFd>,
	/// The runtime the connections are held on.
	runtime: tokio::runtime::Handle,
	link: Option<Link>,
	/// When the remapper last took no session, though it was there.
	refused: Option<Instant>,
	/// Nodes the remapper named since they were last taken: its own pads, for the sandbox.
	pub outputs: Vec<String>,
	/// The client's pads, by index.
	pub pads: BTreeMap<String, ClientPad>,
	/// The nodes that could not be opened to hand over, with their pad's index: udevd had not
	/// finished with them. Each is tried again when udevd reports it.
	unhanded: BTreeMap<String, String>,
	/// How a pad's address is read from one of its nodes: [`address_of`].
	address: fn(&str) -> Option<String>,
}

impl Remapper {
	pub fn new(path: PathBuf, tag: String, sound: Option<String>, runtime: tokio::runtime::Handle) -> Self {
		Self::with_address(path, tag, sound, runtime, address_of)
	}

	fn with_address(
		path: PathBuf,
		tag: String,
		sound: Option<String>,
		runtime: tokio::runtime::Handle,
		address: fn(&str) -> Option<String>,
	) -> Self {
		let mut remapper = Self {
			watch: watch(&path),
			path,
			tag,
			sound,
			runtime,
			link: None,
			refused: None,
			outputs: Vec::new(),
			pads: BTreeMap::new(),
			unhanded: BTreeMap::new(),
			address,
		};
		remapper.connect();
		remapper
	}

	pub fn connected(&self) -> bool {
		self.link.is_some()
	}

	/// The descriptors to wait on: what wakes for the remapper's word, and the watch for the
	/// socket.
	pub fn fds(&self) -> (Option<RawFd>, Option<RawFd>) {
		(
			self.link.as_ref().map(|link| link.woken.as_raw_fd()),
			self.watch.as_ref().map(AsRawFd::as_raw_fd),
		)
	}

	/// Connect, if not connected, and ask about every pad there is.
	pub fn connect(&mut self) {
		if self.link.is_some() || self.refused.is_some_and(|at| at.elapsed() < REFUSED_WAIT) {
			return;
		}
		// Connected from this thread, so that a pad that comes next is held back for a remapper
		// that is there.
		let Ok((calls, changes)) = self.connection().and_then(|calls| Ok((calls, self.connection()?))) else {
			return;
		};
		let Ok((woken, wake)) =
			rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC | rustix::pipe::PipeFlags::NONBLOCK)
		else {
			return;
		};
		tracing::info!(path = %self.path.display(), "Connected to the remapper.");
		let (ask, asked) = unbounded_channel();
		let (say, said) = std::sync::mpsc::channel();
		let refusal = Arc::new(AtomicBool::new(false));
		let attending = self
			.runtime
			.spawn(attend(
				calls,
				changes,
				self.tag.clone(),
				self.sound.clone(),
				asked,
				say,
				wake,
				refusal.clone(),
			))
			.abort_handle();
		self.link = Some(Link {
			calls: ask,
			said,
			woken,
			attending,
			refusal,
		});
		let indexes: Vec<String> = self.pads.keys().cloned().collect();
		for index in indexes {
			let nodes: Vec<String> = self.pads[&index].nodes.iter().cloned().collect();
			for node in nodes {
				self.hand(&index, &node);
			}
			self.ask(&index);
		}
	}

	/// A connection to the remapper's socket, for the runtime to read and write. A socket that
	/// does not block connects or fails at once, one whose listener has no room for it too: none
	/// of the runtime's threads is waited for, which may itself be waiting for the device task.
	fn connection(&self) -> zlink::Result<unix::Connection> {
		let stream = mio::net::UnixStream::connect(&self.path)?;
		let _runtime = self.runtime.enter();
		Ok(unix::Stream::try_from(std::os::unix::net::UnixStream::from(stream))?.into())
	}

	/// The socket's folder changed: the socket may be there now, or made anew by another remapper
	/// than the one that refused.
	pub fn watched(&mut self) {
		if let Some(watch) = &self.watch {
			let mut drain = [0u8; 4096];
			while matches!(rustix::io::read(watch, &mut drain), Ok(n) if n > 0) {}
		}
		self.refused = None;
		self.connect();
	}

	/// Note a node of a client pad, and ask about the pad if it is new. Returns whether the
	/// sandbox gets the node now.
	pub fn arrived(&mut self, index: &str, node: &str) -> bool {
		let pad = self.pads.entry(index.to_string()).or_default();
		pad.nodes.insert(node.to_string());
		// Asked once the pad has a node its address can be read from.
		let unasked = pad.claimed.is_none() && pad.asked.is_none();
		if !self.connected() {
			return true;
		}
		self.hand(index, node);
		if unasked {
			self.ask(index);
		}
		let pad = self.pads.get_mut(index).expect("inserted above");
		// Held back only for an answer that was asked for: a pad that says no address, which the
		// remapper cannot be asked about, is the sandbox's at once.
		if pad.asked.is_none() && pad.claimed.is_none() {
			return true;
		}
		if pad.claimed.is_none() {
			pad.held.get_or_insert_with(Instant::now);
		}
		pad.claimed == Some(false)
	}

	/// Whether a pad is held back for an answer: then [`Self::overdue`] is to be asked again soon.
	pub fn waiting(&self) -> bool {
		self.pads.values().any(|pad| pad.held.is_some())
	}

	/// The nodes of each pad held back longer than a remapper may take to answer: the sandbox
	/// gets them, as it would with no remapper. A remapper that claims such a pad later still
	/// has it taken out again.
	pub fn overdue(&mut self) -> Vec<String> {
		let mut nodes = Vec::new();
		for (index, pad) in &mut self.pads {
			if pad.held.is_some_and(|since| since.elapsed() >= ANSWER_WAIT) {
				tracing::warn!(index, "The remapper has not answered for a pad: the sandbox gets it.");
				pad.held = None;
				pad.asked = None;
				pad.claimed = Some(false);
				nodes.extend(pad.nodes.iter().cloned());
			}
		}
		nodes
	}

	/// udevd reported `node`: hand it over now, if it could not be opened before.
	pub fn reported(&mut self, node: &str) {
		if let Some(index) = self.unhanded.get(node).cloned() {
			self.hand(&index, node);
		}
	}

	/// Hand the remapper an open descriptor on a client pad's node, which is closed to the user
	/// it runs as.
	fn hand(&mut self, index: &str, node: &str) {
		if self.link.is_none() {
			return;
		}
		let Ok(file) = std::fs::OpenOptions::new()
			.read(true)
			.write(true)
			.custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC)
			.open(node)
		else {
			// A node is the user's Moonshine's to open only once udevd has run the rule's helper,
			// which is after the node is in its database.
			tracing::debug!(
				node,
				"A client pad's node is not open to Moonshine yet: handed over when udevd reports it."
			);
			self.unhanded.insert(node.to_string(), index.to_string());
			return;
		};
		self.unhanded.remove(node);
		self.call(Call::Node {
			index: number(index),
			path: node.to_string(),
			file: file.into(),
		});
	}

	/// A node has gone. Says so when it was a pad's last.
	pub fn removed(&mut self, node: &str) {
		self.unhanded.remove(node);
		let Some(index) = self
			.pads
			.iter()
			.find_map(|(index, pad)| pad.nodes.contains(node).then(|| index.clone()))
		else {
			return;
		};
		let pad = self.pads.get_mut(&index).expect("found above");
		pad.nodes.remove(node);
		if pad.nodes.is_empty() {
			self.pads.remove(&index);
			self.call(Call::Gone { index: number(&index) });
		}
	}

	/// Take what the remapper said. `Err` when it has gone: then no pad is claimed.
	pub fn read(&mut self) -> Result<Vec<Answer>, ()> {
		let Some(link) = &self.link else {
			return Ok(Vec::new());
		};
		let mut drain = [0u8; 256];
		while matches!(rustix::io::read(&link.woken, &mut drain), Ok(n) if n > 0) {}
		let mut changes = Vec::new();
		let mut gone = false;
		loop {
			match link.said.try_recv() {
				Ok(Said::Change(change)) => changes.push(change),
				Ok(Said::Gone) | Err(std::sync::mpsc::TryRecvError::Disconnected) => {
					gone = true;
					break;
				},
				Err(std::sync::mpsc::TryRecvError::Empty) => break,
			}
		}
		let mut answers = Vec::new();
		for change in changes {
			// A node of a pad the remapper made for the session.
			if let Some(path) = change.output {
				self.outputs.push(path);
			}
			let Some(PadChange { index, claimed }) = change.pad else {
				continue;
			};
			let index = index.to_string();
			let Some(pad) = self.pads.get_mut(&index) else {
				continue;
			};
			if let Some(asked) = pad.asked.take() {
				tracing::info!(
					index,
					claimed,
					waited_us = asked.elapsed().as_micros() as u64,
					"The remapper answered for a pad."
				);
			}
			pad.claimed = Some(claimed);
			pad.held = None;
			answers.push(Answer { index, claimed });
		}
		if gone {
			self.gone();
			return Err(());
		}
		Ok(answers)
	}

	fn gone(&mut self) {
		self.unhanded.clear();
		// What it named and was not taken is no pad of the next remapper's: the kernel gives a
		// node's name to the next device.
		self.outputs.clear();
		tracing::info!("The remapper has gone: the sandbox gets the client's pads.");
		let refused = self
			.link
			.take()
			.is_some_and(|link| link.refusal.load(Ordering::Relaxed));
		self.refused = refused.then(Instant::now);
		for pad in self.pads.values_mut() {
			pad.claimed = None;
			pad.asked = None;
			pad.held = None;
		}
	}

	/// Ask about a pad, once one of its nodes says its address.
	fn ask(&mut self, index: &str) {
		// Nothing is asked of a remapper that went as the pad's node was handed to it: a pad
		// marked as asked about would be held back for an answer that cannot come.
		if self.link.is_none() {
			return;
		}
		let read = self.address;
		let Some(address) = self
			.pads
			.get(index)
			.and_then(|pad| pad.nodes.iter().find_map(|node| read(node)))
		else {
			return;
		};
		if let Some(pad) = self.pads.get_mut(index) {
			pad.claimed = None;
			pad.asked = Some(Instant::now());
		}
		self.call(Call::Pad {
			index: number(index),
			address,
		});
	}

	fn call(&mut self, call: Call) {
		if let Some(link) = &self.link
			&& link.calls.send(call).is_err()
		{
			self.gone();
		}
	}
}

/// A pad's address (its `uniq`), as an input device of it has it: what a program on the host
/// that reads the pad knows it by. Its raw node has none to read.
fn address_of(node: &str) -> Option<String> {
	let uniq = match node.strip_prefix("/dev/input/") {
		Some(name) => std::fs::read_to_string(Path::new("/sys/class/input").join(name).join("device/uniq")).ok()?,
		// A raw node, the first of a pad's to come: its HID device says the address.
		None => {
			let name = node.strip_prefix("/dev/")?;
			let uevent =
				std::fs::read_to_string(Path::new("/sys/class/hidraw").join(name).join("device/uevent")).ok()?;
			uevent
				.lines()
				.find_map(|line| line.strip_prefix("HID_UNIQ="))?
				.to_string()
		},
	};
	let uniq = uniq.trim();
	(!uniq.is_empty()).then(|| uniq.to_string())
}

/// Watch the folder the socket is in, when there is one.
fn watch(path: &Path) -> Option<OwnedFd> {
	let folder = std::ffi::CString::new(path.parent()?.as_os_str().as_encoded_bytes()).ok()?;
	// SAFETY: plain syscalls with a valid, NUL-terminated path.
	unsafe {
		let fd = libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK);
		if fd < 0 {
			return None;
		}
		let fd = OwnedFd::from_raw_fd(fd);
		if libc::inotify_add_watch(fd.as_raw_fd(), folder.as_ptr(), libc::IN_CREATE | libc::IN_MOVED_TO) < 0 {
			return None;
		}
		Some(fd)
	}
}

/// A pad's index as the interface has it, a number.
fn number(index: &str) -> u32 {
	index.parse().unwrap_or_default()
}

#[cfg(test)]
mod tests {
	use std::io::{Read, Write};
	use std::os::unix::net::{UnixListener, UnixStream};

	use super::*;

	const TAG: &str = "moonshine/1000/test/";
	const BEGIN: &str = "io.github.ctrlassist.Remapper.Begin";
	const SOUND: &str = "/run/user/1000/moonshine/pipewire-0";
	const WATCH: &str = "io.github.ctrlassist.Remapper.Watch";
	const PAD: &str = "io.github.ctrlassist.Remapper.Pad";
	const NODE: &str = "io.github.ctrlassist.Remapper.Node";
	const GONE: &str = "io.github.ctrlassist.Remapper.Gone";

	/// A folder with a remapper's socket in it, two files to stand for a pad's nodes, and the
	/// runtime Moonshine's connections are held on.
	struct Host {
		_folder: tempfile::TempDir,
		socket: PathBuf,
		listener: UnixListener,
		nodes: [String; 2],
		runtime: tokio::runtime::Runtime,
	}

	fn host() -> Host {
		let folder = tempfile::tempdir().unwrap();
		let socket = folder.path().join("remapper.sock");
		let listener = UnixListener::bind(&socket).unwrap();
		let nodes = ["event7", "event8"].map(|name| {
			let node = folder.path().join(name);
			std::fs::write(&node, b"").unwrap();
			node.to_str().unwrap().to_string()
		});
		let runtime = tokio::runtime::Builder::new_multi_thread()
			.worker_threads(1)
			.enable_io()
			.build()
			.unwrap();
		Host {
			_folder: folder,
			socket,
			listener,
			nodes,
			runtime,
		}
	}

	impl Host {
		fn remapper(&self, address: fn(&str) -> Option<String>) -> Remapper {
			Remapper::with_address(
				self.socket.clone(),
				TAG.to_string(),
				Some(SOUND.to_string()),
				self.runtime.handle().clone(),
				address,
			)
		}
	}

	/// Every node says this address.
	fn addressed(_node: &str) -> Option<String> {
		Some("00:11:03:e8:00:00".to_string())
	}

	/// No node says one.
	fn unaddressed(_node: &str) -> Option<String> {
		None
	}

	/// The remapper's ends of the two connections Moonshine made.
	struct Ends {
		calls: UnixStream,
		watch: UnixStream,
		/// What `Begin` and `Watch` were called with.
		began: [serde_json::Value; 2],
	}

	/// The remapper's end of the next connection Moonshine made. A test that reads from it and is
	/// sent nothing fails, and does not wait for ever.
	fn take(host: &Host) -> UnixStream {
		let (stream, _) = host.listener.accept().unwrap();
		stream
			.set_read_timeout(Some(std::time::Duration::from_secs(10)))
			.unwrap();
		stream
	}

	/// Takes the two connections, answers `Begin` and reads `Watch`.
	fn accept(host: &Host) -> Ends {
		let (mut calls, mut watch) = (take(host), take(host));
		let begin = next(&mut calls);
		say(&mut calls, "{}\0");
		let watching = next(&mut watch);
		Ends {
			calls,
			watch,
			began: [begin, watching],
		}
	}

	/// The next message on a connection: Varlink ends each with a NUL.
	fn next(end: &mut UnixStream) -> serde_json::Value {
		let mut message = Vec::new();
		let mut byte = [0u8];
		loop {
			end.read_exact(&mut byte).unwrap();
			if byte[0] == 0 {
				return serde_json::from_slice(&message).unwrap();
			}
			message.push(byte[0]);
		}
	}

	fn say(end: &mut UnixStream, text: &str) {
		end.write_all(text.as_bytes()).unwrap();
	}

	/// A reply of `Watch` that says whose a pad is.
	fn pad(index: u32, claimed: bool) -> String {
		format!("{{\"parameters\":{{\"pad\":{{\"index\":{index},\"claimed\":{claimed}}}}},\"continues\":true}}\0")
	}

	/// What Moonshine reads next of the remapper's word: its answers, once there are some, or
	/// that it has gone.
	fn answers(remapper: &mut Remapper) -> Result<Vec<Answer>, ()> {
		for _ in 0..100 {
			let Some(fd) = remapper.fds().0 else {
				return remapper.read();
			};
			let mut poll = libc::pollfd {
				fd,
				events: libc::POLLIN,
				revents: 0,
			};
			// SAFETY: one valid pollfd.
			unsafe { libc::poll(&mut poll, 1, 100) };
			match remapper.read() {
				Ok(answers) if answers.is_empty() => {},
				read => return read,
			}
		}
		Ok(Vec::new())
	}

	#[test]
	fn a_session_is_begun_as_it_connects_and_watched_by_its_tag() {
		let host = host();
		let remapper = host.remapper(addressed);
		assert!(remapper.connected());
		let ends = accept(&host);
		assert_eq!(
			ends.began,
			[
				serde_json::json!({"method": BEGIN, "parameters": {"tag": TAG, "sound": SOUND}}),
				serde_json::json!({"method": WATCH, "parameters": {"tag": TAG}, "more": true}),
			]
		);
	}

	#[test]
	fn a_remapper_is_connected_to_while_none_of_the_runtimes_threads_is_free() {
		let host = host();
		// The runtime's one thread is kept, as one that waits for the device task to end is.
		let (free, kept) = std::sync::mpsc::channel::<()>();
		let (keeping, keeps) = std::sync::mpsc::channel();
		host.runtime.spawn(async move {
			let _ = keeping.send(());
			let _ = kept.recv_timeout(std::time::Duration::from_secs(5));
		});
		keeps.recv().unwrap();

		let since = Instant::now();
		let remapper = host.remapper(addressed);
		assert!(remapper.connected());
		assert!(
			since.elapsed() < std::time::Duration::from_secs(1),
			"waited for the runtime"
		);
		drop(free);
	}

	#[test]
	fn with_no_remapper_listening_a_pad_is_the_sandboxs_at_once() {
		let host = host();
		let mut remapper = Remapper::with_address(
			host.socket.with_file_name("none.sock"),
			TAG.to_string(),
			None,
			host.runtime.handle().clone(),
			addressed,
		);
		assert!(!remapper.connected());
		assert!(remapper.arrived("0", "/dev/input/event7"));
		assert!(!remapper.waiting());
		assert!(remapper.overdue().is_empty());
	}

	#[test]
	fn a_pad_is_handed_over_asked_about_and_held_until_answered() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let mut ends = accept(&host);

		assert!(!remapper.arrived("0", &host.nodes[0]), "held for an answer");
		assert!(remapper.waiting());
		assert_eq!(
			next(&mut ends.calls),
			serde_json::json!({"method": NODE, "parameters": {"index": 0, "path": host.nodes[0], "fd": 0}, "oneway": true})
		);
		assert_eq!(
			next(&mut ends.calls),
			serde_json::json!({"method": PAD, "parameters": {"index": 0, "address": "00:11:03:e8:00:00"}, "oneway": true})
		);
		// A second node of the same pad is handed over, and the pad is not asked about again.
		assert!(!remapper.arrived("0", &host.nodes[1]));
		assert_eq!(next(&mut ends.calls)["parameters"]["path"], host.nodes[1].as_str());

		say(&mut ends.watch, &pad(0, true));
		let said = answers(&mut remapper).unwrap();
		assert_eq!(said.len(), 1);
		assert!(said[0].claimed && said[0].index == "0");
		assert!(!remapper.waiting());
		assert!(!remapper.arrived("0", &host.nodes[0]), "claimed: kept out");

		// It may change its mind while the session runs.
		say(&mut ends.watch, &pad(0, false));
		let said = answers(&mut remapper).unwrap();
		assert!(!said[0].claimed);
		assert!(remapper.arrived("0", &host.nodes[0]), "kept: the sandbox's");
	}

	#[test]
	fn a_descriptor_on_the_node_comes_beside_its_call() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let ends = accept(&host);
		remapper.arrived("0", &host.nodes[0]);

		let mut bytes = [0u8; 4096];
		let mut iov = libc::iovec {
			iov_base: bytes.as_mut_ptr().cast(),
			iov_len: bytes.len(),
		};
		// Aligned as the header read from it is.
		let mut control = [0u64; 8];
		// SAFETY: a zeroed msghdr is valid, and the buffers outlive the call.
		let passed = unsafe {
			let mut message: libc::msghdr = std::mem::zeroed();
			message.msg_iov = &mut iov;
			message.msg_iovlen = 1;
			message.msg_control = control.as_mut_ptr().cast();
			message.msg_controllen = size_of_val(&control) as _;
			assert!(libc::recvmsg(ends.calls.as_raw_fd(), &mut message, 0) > 0);
			let header = libc::CMSG_FIRSTHDR(&message);
			assert!(!header.is_null(), "a descriptor came with the call");
			assert_eq!((*header).cmsg_type, libc::SCM_RIGHTS);
			OwnedFd::from_raw_fd(std::ptr::read_unaligned(libc::CMSG_DATA(header).cast::<RawFd>()))
		};
		// It is open on the node itself.
		let (theirs, ours) = (
			rustix::fs::fstat(&passed).unwrap(),
			rustix::fs::stat(host.nodes[0].as_str()).unwrap(),
		);
		assert_eq!((theirs.st_dev, theirs.st_ino), (ours.st_dev, ours.st_ino));
	}

	#[test]
	fn a_pad_with_no_address_is_not_asked_about_nor_held() {
		let host = host();
		let mut remapper = host.remapper(unaddressed);
		let mut ends = accept(&host);
		assert!(remapper.arrived("0", &host.nodes[0]));
		assert!(!remapper.waiting());
		// Its node is handed over all the same, and nothing is asked: the next call is of the
		// pad's going.
		assert_eq!(next(&mut ends.calls)["method"], NODE);
		remapper.removed(&host.nodes[0]);
		assert_eq!(
			next(&mut ends.calls),
			serde_json::json!({"method": GONE, "parameters": {"index": 0}, "oneway": true})
		);
	}

	#[test]
	fn a_pad_not_answered_for_in_time_goes_to_the_sandbox_and_is_still_the_remappers_to_claim() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let mut ends = accept(&host);
		assert!(!remapper.arrived("0", &host.nodes[0]));
		assert!(remapper.overdue().is_empty(), "not yet");

		// As if asked longer ago than a remapper may take.
		remapper.pads.get_mut("0").unwrap().held = Instant::now().checked_sub(ANSWER_WAIT);
		assert_eq!(remapper.overdue(), [host.nodes[0].clone()]);
		assert!(!remapper.waiting());
		assert!(remapper.arrived("0", &host.nodes[0]), "the sandbox's now");

		say(&mut ends.watch, &pad(0, true));
		let said = answers(&mut remapper).unwrap();
		assert!(said[0].claimed);
		assert_eq!(remapper.pads["0"].claimed, Some(true));
	}

	#[test]
	fn what_is_not_known_is_skipped_and_a_reply_may_come_in_parts() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let mut ends = accept(&host);
		remapper.arrived("0", &host.nodes[0]);

		// A field not known, a pad not known, and the start of a reply.
		let whole = pad(0, true);
		let (start, rest) = whole.split_at(20);
		say(
			&mut ends.watch,
			&format!(
				"{{\"parameters\":{{\"output\":\"/dev/input/event9\",\"later\":1}},\"continues\":true}}\0{}{start}",
				pad(9, true)
			),
		);
		for _ in 0..100 {
			if !remapper.outputs.is_empty() {
				break;
			}
			std::thread::sleep(std::time::Duration::from_millis(20));
			assert!(remapper.read().unwrap().is_empty());
		}
		assert_eq!(remapper.outputs, ["/dev/input/event9"]);
		assert!(remapper.waiting(), "still held");

		say(&mut ends.watch, rest);
		let said = answers(&mut remapper).unwrap();
		assert!(said.len() == 1 && said[0].claimed);
	}

	#[test]
	fn a_remapper_that_goes_leaves_every_pad_to_the_sandbox_and_is_asked_again_when_back() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let mut ends = accept(&host);
		remapper.arrived("0", &host.nodes[0]);
		say(&mut ends.watch, &pad(0, true));
		assert!(answers(&mut remapper).unwrap()[0].claimed);

		drop(ends);
		assert!(answers(&mut remapper).is_err());
		assert!(!remapper.connected() && !remapper.waiting());
		assert_eq!(remapper.pads["0"].claimed, None);
		assert!(remapper.arrived("0", &host.nodes[0]), "the sandbox's with no remapper");

		// Back on the same socket: the session, the pad's node and the pad are said again.
		remapper.connect();
		assert!(remapper.connected());
		let mut ends = accept(&host);
		assert_eq!(ends.began[0]["method"], BEGIN);
		assert_eq!(
			ends.began[0]["parameters"],
			serde_json::json!({"tag": TAG, "sound": SOUND}),
			"the session with its sound"
		);
		assert_eq!(next(&mut ends.calls)["method"], NODE);
		assert_eq!(next(&mut ends.calls)["method"], PAD);
	}

	/// A session with no PipeWire of its own is begun with its tag alone, as a remapper that takes
	/// no sound is asked.
	#[test]
	fn a_session_with_no_sound_of_its_own_is_begun_with_its_tag_alone() {
		let begin = Begin::Begin { tag: TAG, sound: None };
		assert_eq!(
			serde_json::to_value(&begin).unwrap(),
			serde_json::json!({"method": BEGIN, "parameters": {"tag": TAG}})
		);
	}

	#[test]
	fn a_reply_to_begin_with_an_empty_object_is_taken_as_one_with_none() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let (mut calls, mut watch) = (take(&host), take(&host));
		next(&mut calls);
		say(&mut calls, "{\"parameters\":{}}\0");
		assert_eq!(next(&mut watch)["method"], WATCH);
		remapper.arrived("0", &host.nodes[0]);
		say(&mut watch, &pad(0, true));
		assert!(answers(&mut remapper).unwrap()[0].claimed);
	}

	#[test]
	fn a_remapper_that_refuses_the_session_is_one_that_has_gone() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let (mut calls, _watch) = (take(&host), take(&host));
		next(&mut calls);
		// As a service that has no such interface answers.
		say(
			&mut calls,
			"{\"error\":\"org.varlink.service.InterfaceNotFound\",\"parameters\":{\"interface\":\"io.github.ctrlassist.Remapper\"}}\0",
		);
		assert!(answers(&mut remapper).is_err());
		assert!(!remapper.connected());
	}

	#[test]
	fn a_node_not_open_to_moonshine_yet_is_handed_over_when_udevd_reports_it() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let mut ends = accept(&host);
		let late = format!("{}-late", host.nodes[0]);
		remapper.arrived("0", &late);
		// Asked about, with nothing to hand over yet.
		assert_eq!(next(&mut ends.calls)["method"], PAD);

		std::fs::write(&late, b"").unwrap();
		remapper.reported(&late);
		assert_eq!(next(&mut ends.calls)["parameters"]["path"], late.as_str());
	}

	#[test]
	fn what_a_remapper_named_as_it_went_is_not_kept() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let Ends {
			calls: _calls,
			mut watch,
			..
		} = accept(&host);
		say(
			&mut watch,
			"{\"parameters\":{\"output\":\"/dev/input/event9\"},\"continues\":true}\0",
		);
		drop(watch);
		assert!(answers(&mut remapper).is_err());
		// The node is the next device's to be named by, and no pad of the remapper that comes back.
		assert!(remapper.outputs.is_empty());
	}

	#[test]
	fn a_session_that_ends_before_begin_is_answered_leaves_no_connection() {
		let host = host();
		let remapper = host.remapper(addressed);
		let (mut calls, _watch) = (take(&host), take(&host));
		assert_eq!(next(&mut calls)["method"], BEGIN);
		// Not answered: the device task goes all the same, and its connections with it.
		drop(remapper);
		assert_eq!(calls.read_to_end(&mut Vec::new()).ok(), Some(0));
	}

	#[test]
	fn a_remapper_that_closes_the_connection_the_session_was_begun_on_has_gone() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let mut ends = accept(&host);
		remapper.arrived("0", &host.nodes[0]);
		say(&mut ends.watch, &pad(0, true));
		assert!(answers(&mut remapper).unwrap()[0].claimed);

		// The connection `Watch` streams on stays.
		let Ends {
			calls, watch: _watch, ..
		} = ends;
		drop(calls);
		assert!(answers(&mut remapper).is_err());
		assert_eq!(remapper.pads["0"].claimed, None);
	}

	#[test]
	fn a_reply_that_says_nothing_or_names_no_pad_is_skipped() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let mut ends = accept(&host);
		remapper.arrived("0", &host.nodes[0]);
		say(
			&mut ends.watch,
			&format!(
				"{{\"continues\":true}}\0{{\"parameters\":{{\"pad\":{{\"index\":-1,\"claimed\":true}}}},\"continues\":true}}\0{}",
				pad(0, true)
			),
		);
		let said = answers(&mut remapper).unwrap();
		assert!(said.len() == 1 && said[0].claimed);
	}

	#[test]
	fn a_node_that_comes_as_the_remapper_goes_is_the_sandboxs_at_once() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		drop(accept(&host));
		// Gone, and not yet read to be: the task that held the connections has ended.
		let ended = |remapper: &Remapper| remapper.link.as_ref().is_some_and(|link| link.calls.is_closed());
		for _ in 0..1000 {
			if ended(&remapper) {
				break;
			}
			std::thread::sleep(std::time::Duration::from_millis(10));
		}
		assert!(ended(&remapper));
		assert!(remapper.arrived("0", &host.nodes[0]));
		assert!(!remapper.connected() && !remapper.waiting());
	}

	#[test]
	fn a_remapper_that_refused_is_left_a_while_and_asked_at_once_when_its_socket_is_made_anew() {
		let host = host();
		let mut remapper = host.remapper(addressed);
		let refuse = |remapper: &mut Remapper, with: &str| {
			let (mut calls, _watch) = (take(&host), take(&host));
			next(&mut calls);
			say(&mut calls, with);
			assert!(answers(remapper).is_err());
		};
		// As a service that has no such interface answers.
		refuse(
			&mut remapper,
			"{\"error\":\"org.varlink.service.InterfaceNotFound\",\"parameters\":{\"interface\":\"io.github.ctrlassist.Remapper\"}}\0",
		);
		// Not asked again at once, as one that is not there is tried.
		remapper.connect();
		assert!(!remapper.connected());

		// Asked again once it was left long enough, and left again when it refuses the session itself.
		remapper.refused = Instant::now().checked_sub(REFUSED_WAIT);
		remapper.connect();
		assert!(remapper.connected());
		refuse(
			&mut remapper,
			"{\"error\":\"io.github.ctrlassist.Remapper.NoSession\"}\0",
		);
		remapper.connect();
		assert!(!remapper.connected());

		// And at once when the socket's folder changes: another remapper may have made it anew.
		remapper.watched();
		assert!(remapper.connected());
	}
}
