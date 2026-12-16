//! Asking a remapper on the host which of the client's pads it has.
//!
//! A remapper reads the session's client pads on the host and makes a pad of its own for the
//! session (see [`super::is_client_pad`]). With `remapper` set in the `[sandbox]` table, the
//! device task connects to that socket, which the remapper listens on, and asks of each client
//! pad whether to keep it out of the sandbox. A pad is held back until the answer comes. With no
//! remapper there, or once it has gone, the sandbox gets the client's pads as without one.
//!
//! One line is one message, a JSON object whose `type` says which. A message of a type not known,
//! and a field not known, is skipped:
//!
//! | From | Message | Says |
//! |---|---|---|
//! | Moonshine | `{"type":"hello","version":1,"tag":"<tag>"}` | A session, and the tag its devices carry. |
//! | Moonshine | `{"type":"pad","index":0,"address":"<address>"}` | A client's pad has come, and is held back until answered. |
//! | Moonshine | `{"type":"node","index":0,"path":"<path>"}` | A node of that pad, with an open descriptor on it beside the line. |
//! | Moonshine | `{"type":"gone","index":0}` | That pad has gone. |
//! | remapper | `{"type":"claim","index":0}` | It has the pad: keep it out of the sandbox. |
//! | remapper | `{"type":"keep","index":0}` | It does not: the sandbox gets it. |
//! | remapper | `{"type":"output","path":"<path>"}` | A node of a pad it made for the session: the sandbox gets that device. |
//! | remapper | `{"type":"unsupported","version":1}` | It speaks that version and not the one said. |

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Instant;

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

/// What the remapper said of a pad.
pub(super) struct Answer {
	pub index: String,
	pub claimed: bool,
}

pub(super) struct Remapper {
	path: PathBuf,
	tag: String,
	/// An inotify descriptor on the socket's folder, to connect when the socket is made.
	watch: Option<OwnedFd>,
	stream: Option<UnixStream>,
	buffer: Vec<u8>,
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
	pub fn new(path: PathBuf, tag: String) -> Self {
		Self::with_address(path, tag, address_of)
	}

	fn with_address(path: PathBuf, tag: String, address: fn(&str) -> Option<String>) -> Self {
		let mut remapper = Self {
			watch: watch(&path),
			path,
			tag,
			stream: None,
			buffer: Vec::new(),
			outputs: Vec::new(),
			pads: BTreeMap::new(),
			unhanded: BTreeMap::new(),
			address,
		};
		remapper.connect();
		remapper
	}

	pub fn connected(&self) -> bool {
		self.stream.is_some()
	}

	/// The descriptors to wait on: the connection, and the watch for the socket.
	pub fn fds(&self) -> (Option<RawFd>, Option<RawFd>) {
		(
			self.stream.as_ref().map(AsRawFd::as_raw_fd),
			self.watch.as_ref().map(AsRawFd::as_raw_fd),
		)
	}

	/// Connect, if not connected, and ask about every pad there is.
	pub fn connect(&mut self) {
		if self.stream.is_some() {
			return;
		}
		let Ok(stream) = UnixStream::connect(&self.path) else {
			return;
		};
		if stream.set_nonblocking(true).is_err() {
			return;
		}
		tracing::info!(path = %self.path.display(), "Connected to the remapper.");
		self.stream = Some(stream);
		self.send(&message(
			serde_json::json!({"type": "hello", "version": 1, "tag": self.tag}),
		));
		let indexes: Vec<String> = self.pads.keys().cloned().collect();
		for index in indexes {
			let nodes: Vec<String> = self.pads[&index].nodes.iter().cloned().collect();
			for node in nodes {
				self.hand(&index, &node);
			}
			self.ask(&index);
		}
	}

	/// The socket's folder changed: the socket may be there now.
	pub fn watched(&mut self) {
		if let Some(watch) = &self.watch {
			let mut drain = [0u8; 4096];
			while matches!(rustix::io::read(watch, &mut drain), Ok(n) if n > 0) {}
		}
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
	/// it runs as: the `node` message, and the descriptor beside its line.
	fn hand(&mut self, index: &str, node: &str) {
		let Some(stream) = &self.stream else {
			return;
		};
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
		let line = message(serde_json::json!({"type": "node", "index": number(index), "path": node}));
		let mut iov = libc::iovec {
			iov_base: line.as_ptr() as *mut libc::c_void,
			iov_len: line.len(),
		};
		// Room for one descriptor's control message.
		let mut control = [0u8; 32];
		// SAFETY: a zeroed msghdr is valid; the buffers outlive the call; CMSG_* are given the
		// control buffer they were sized for, which is large enough for one descriptor.
		let sent = unsafe {
			let mut message: libc::msghdr = std::mem::zeroed();
			message.msg_iov = &mut iov;
			message.msg_iovlen = 1;
			message.msg_control = control.as_mut_ptr().cast();
			message.msg_controllen = libc::CMSG_SPACE(size_of::<RawFd>() as u32) as _;
			let header = libc::CMSG_FIRSTHDR(&message);
			(*header).cmsg_level = libc::SOL_SOCKET;
			(*header).cmsg_type = libc::SCM_RIGHTS;
			(*header).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as _;
			std::ptr::write_unaligned(libc::CMSG_DATA(header).cast::<RawFd>(), file.as_raw_fd());
			libc::sendmsg(stream.as_raw_fd(), &message, libc::MSG_NOSIGNAL)
		};
		if sent != line.len() as isize {
			tracing::warn!(node, "Handing a client pad's node to the remapper failed.");
			self.gone();
		}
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
			self.send(&message(serde_json::json!({"type": "gone", "index": number(&index)})));
		}
	}

	/// Read what the remapper said. `Err` when it has gone: then no pad is claimed.
	pub fn read(&mut self) -> Result<Vec<Answer>, ()> {
		let Some(stream) = &mut self.stream else {
			return Ok(Vec::new());
		};
		let mut chunk = [0u8; 1024];
		loop {
			match stream.read(&mut chunk) {
				Ok(0) => {
					self.gone();
					return Err(());
				},
				Ok(n) => self.buffer.extend_from_slice(&chunk[..n]),
				Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
				Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {},
				Err(_) => {
					self.gone();
					return Err(());
				},
			}
		}
		let mut answers = Vec::new();
		while let Some(end) = self.buffer.iter().position(|&b| b == b'\n') {
			let line: Vec<u8> = self.buffer.drain(..=end).collect();
			let line = String::from_utf8_lossy(&line);
			// One JSON object a line, its `type` saying which message it is; one not known is
			// skipped, as a later version of the protocol may say more.
			let Ok(said) = serde_json::from_str::<serde_json::Value>(line.trim()) else {
				continue;
			};
			let word = said["type"].as_str().unwrap_or_default();
			if word == "output" {
				// A node of a pad the remapper made for the session.
				if let Some(path) = said["path"].as_str() {
					self.outputs.push(path.to_string());
				}
				continue;
			}
			if word == "unsupported" {
				tracing::warn!(version = %said["version"], "The remapper speaks another version of the protocol.");
				continue;
			}
			let claimed = match word {
				"claim" => true,
				"keep" => false,
				_ => continue,
			};
			let Some(index) = said["index"].as_u64().map(|index| index.to_string()) else {
				continue;
			};
			let index = index.as_str();
			let Some(pad) = self.pads.get_mut(index) else {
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
			answers.push(Answer {
				index: index.to_string(),
				claimed,
			});
		}
		Ok(answers)
	}

	fn gone(&mut self) {
		self.unhanded.clear();
		tracing::info!("The remapper has gone: the sandbox gets the client's pads.");
		self.stream = None;
		self.buffer.clear();
		for pad in self.pads.values_mut() {
			pad.claimed = None;
			pad.asked = None;
			pad.held = None;
		}
	}

	/// Ask about a pad, once one of its nodes says its address.
	fn ask(&mut self, index: &str) {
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
		self.send(&message(
			serde_json::json!({"type": "pad", "index": number(index), "address": address}),
		));
	}

	fn send(&mut self, line: &str) {
		if let Some(stream) = &mut self.stream
			&& stream.write_all(line.as_bytes()).is_err()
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

/// A message as its line: one JSON object, and the newline.
fn message(said: serde_json::Value) -> String {
	format!("{said}\n")
}

/// A pad's index as the protocol has it, a number.
fn number(index: &str) -> u64 {
	index.parse().unwrap_or_default()
}

#[cfg(test)]
mod tests {
	use std::io::BufRead;
	use std::os::unix::net::{UnixListener, UnixStream};

	use super::*;

	const TAG: &str = "moonshine/1000/test/";

	/// A folder with a remapper's socket in it, and two files to stand for a pad's nodes.
	struct Host {
		_folder: tempfile::TempDir,
		socket: PathBuf,
		listener: UnixListener,
		nodes: [String; 2],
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
		Host {
			_folder: folder,
			socket,
			listener,
			nodes,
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

	/// The remapper's end of the connection Moonshine made.
	fn accept(host: &Host) -> std::io::BufReader<UnixStream> {
		let (stream, _) = host.listener.accept().unwrap();
		stream
			.set_read_timeout(Some(std::time::Duration::from_secs(10)))
			.unwrap();
		std::io::BufReader::new(stream)
	}

	/// The next message Moonshine sent.
	fn next(remapper_end: &mut std::io::BufReader<UnixStream>) -> serde_json::Value {
		let mut line = String::new();
		remapper_end.read_line(&mut line).unwrap();
		serde_json::from_str(&line).unwrap()
	}

	fn say(remapper_end: &mut std::io::BufReader<UnixStream>, text: &str) {
		remapper_end.get_mut().write_all(text.as_bytes()).unwrap();
	}

	/// What Moonshine reads next, waiting for the remapper's bytes to arrive.
	fn answers(remapper: &mut Remapper) -> Result<Vec<Answer>, ()> {
		let fd = remapper.fds().0.expect("connected");
		let mut poll = libc::pollfd {
			fd,
			events: libc::POLLIN,
			revents: 0,
		};
		// SAFETY: one valid pollfd.
		unsafe { libc::poll(&mut poll, 1, 10_000) };
		remapper.read()
	}

	#[test]
	fn a_session_is_said_as_it_connects_with_its_tag() {
		let host = host();
		let remapper = Remapper::with_address(host.socket.clone(), TAG.to_string(), addressed);
		assert!(remapper.connected());
		let mut remapper_end = accept(&host);
		assert_eq!(
			next(&mut remapper_end),
			serde_json::json!({"type": "hello", "version": 1, "tag": TAG})
		);
	}

	#[test]
	fn with_no_remapper_listening_a_pad_is_the_sandboxs_at_once() {
		let folder = tempfile::tempdir().unwrap();
		let mut remapper = Remapper::with_address(folder.path().join("none.sock"), TAG.to_string(), addressed);
		assert!(!remapper.connected());
		assert!(remapper.arrived("0", "/dev/input/event7"));
		assert!(!remapper.waiting());
		assert!(remapper.overdue().is_empty());
	}

	#[test]
	fn a_pad_is_handed_over_asked_about_and_held_until_answered() {
		let host = host();
		let mut remapper = Remapper::with_address(host.socket.clone(), TAG.to_string(), addressed);
		let mut remapper_end = accept(&host);
		next(&mut remapper_end);

		assert!(!remapper.arrived("0", &host.nodes[0]), "held for an answer");
		assert!(remapper.waiting());
		assert_eq!(
			next(&mut remapper_end),
			serde_json::json!({"type": "node", "index": 0, "path": host.nodes[0]})
		);
		assert_eq!(
			next(&mut remapper_end),
			serde_json::json!({"type": "pad", "index": 0, "address": "00:11:03:e8:00:00"})
		);
		// A second node of the same pad is handed over, and the pad is not asked about again.
		assert!(!remapper.arrived("0", &host.nodes[1]));
		assert_eq!(
			next(&mut remapper_end),
			serde_json::json!({"type": "node", "index": 0, "path": host.nodes[1]})
		);

		say(&mut remapper_end, "{\"type\":\"claim\",\"index\":0}\n");
		let said = answers(&mut remapper).unwrap();
		assert_eq!(said.len(), 1);
		assert!(said[0].claimed && said[0].index == "0");
		assert!(!remapper.waiting());
		assert!(!remapper.arrived("0", &host.nodes[0]), "claimed: kept out");

		// It may change its mind while the session runs.
		say(&mut remapper_end, "{\"type\":\"keep\",\"index\":0}\n");
		let said = answers(&mut remapper).unwrap();
		assert!(!said[0].claimed);
		assert!(remapper.arrived("0", &host.nodes[0]), "kept: the sandbox's");
	}

	#[test]
	fn a_descriptor_on_the_node_comes_beside_its_line() {
		let host = host();
		let mut remapper = Remapper::with_address(host.socket.clone(), TAG.to_string(), addressed);
		let mut remapper_end = accept(&host);
		next(&mut remapper_end);
		remapper.arrived("0", &host.nodes[0]);

		let stream = remapper_end.get_ref();
		let mut bytes = [0u8; 4096];
		let mut iov = libc::iovec {
			iov_base: bytes.as_mut_ptr().cast(),
			iov_len: bytes.len(),
		};
		let mut control = [0u8; 64];
		// SAFETY: a zeroed msghdr is valid, and the buffers outlive the call.
		let passed = unsafe {
			let mut message: libc::msghdr = std::mem::zeroed();
			message.msg_iov = &mut iov;
			message.msg_iovlen = 1;
			message.msg_control = control.as_mut_ptr().cast();
			message.msg_controllen = control.len() as _;
			assert!(libc::recvmsg(stream.as_raw_fd(), &mut message, 0) > 0);
			let header = libc::CMSG_FIRSTHDR(&message);
			assert!(!header.is_null(), "a descriptor came with the line");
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
		let mut remapper = Remapper::with_address(host.socket.clone(), TAG.to_string(), unaddressed);
		let mut remapper_end = accept(&host);
		next(&mut remapper_end);
		assert!(remapper.arrived("0", &host.nodes[0]));
		assert!(!remapper.waiting());
		// Its node is handed over all the same, and nothing is asked: the next message is of
		// the pad's going.
		assert_eq!(next(&mut remapper_end)["type"], "node");
		remapper.removed(&host.nodes[0]);
		assert_eq!(next(&mut remapper_end), serde_json::json!({"type": "gone", "index": 0}));
	}

	#[test]
	fn a_pad_not_answered_for_in_time_goes_to_the_sandbox_and_is_still_the_remappers_to_claim() {
		let host = host();
		let mut remapper = Remapper::with_address(host.socket.clone(), TAG.to_string(), addressed);
		let mut remapper_end = accept(&host);
		assert!(!remapper.arrived("0", &host.nodes[0]));
		assert!(remapper.overdue().is_empty(), "not yet");

		// As if asked longer ago than a remapper may take.
		remapper.pads.get_mut("0").unwrap().held = Instant::now().checked_sub(ANSWER_WAIT);
		assert_eq!(remapper.overdue(), [host.nodes[0].clone()]);
		assert!(!remapper.waiting());
		assert!(remapper.arrived("0", &host.nodes[0]), "the sandbox's now");

		say(&mut remapper_end, "{\"type\":\"claim\",\"index\":0}\n");
		let said = answers(&mut remapper).unwrap();
		assert!(said[0].claimed);
		assert_eq!(remapper.pads["0"].claimed, Some(true));
	}

	#[test]
	fn what_is_not_understood_is_skipped_and_a_line_may_come_in_parts() {
		let host = host();
		let mut remapper = Remapper::with_address(host.socket.clone(), TAG.to_string(), addressed);
		let mut remapper_end = accept(&host);
		remapper.arrived("0", &host.nodes[0]);

		say(
			&mut remapper_end,
			"not json\n{\"type\":\"later\",\"index\":0}\n{\"type\":\"claim\",\"index\":9}\n{\"type\":\"unsupported\",\"version\":1}\n{\"type\":\"output\",\"path\":\"/dev/input/event9\",\"more\":1}\n{\"type\":\"cla",
		);
		assert!(answers(&mut remapper).unwrap().is_empty());
		assert_eq!(remapper.outputs, ["/dev/input/event9"]);
		assert!(remapper.waiting(), "still held");

		say(&mut remapper_end, "im\",\"index\":0}\n");
		let said = answers(&mut remapper).unwrap();
		assert!(said.len() == 1 && said[0].claimed);
	}

	#[test]
	fn a_remapper_that_goes_leaves_every_pad_to_the_sandbox_and_is_asked_again_when_back() {
		let host = host();
		let mut remapper = Remapper::with_address(host.socket.clone(), TAG.to_string(), addressed);
		let mut remapper_end = accept(&host);
		remapper.arrived("0", &host.nodes[0]);
		say(&mut remapper_end, "{\"type\":\"claim\",\"index\":0}\n");
		assert!(answers(&mut remapper).unwrap()[0].claimed);

		drop(remapper_end);
		assert!(answers(&mut remapper).is_err());
		assert!(!remapper.connected() && !remapper.waiting());
		assert_eq!(remapper.pads["0"].claimed, None);
		assert!(remapper.arrived("0", &host.nodes[0]), "the sandbox's with no remapper");

		// Back on the same socket: the session, the pad's node and the pad are said again.
		remapper.connect();
		assert!(remapper.connected());
		let mut remapper_end = accept(&host);
		assert_eq!(next(&mut remapper_end)["type"], "hello");
		assert_eq!(next(&mut remapper_end)["type"], "node");
		assert_eq!(next(&mut remapper_end)["type"], "pad");
	}

	#[test]
	fn a_node_not_open_to_moonshine_yet_is_handed_over_when_udevd_reports_it() {
		let host = host();
		let mut remapper = Remapper::with_address(host.socket.clone(), TAG.to_string(), addressed);
		let mut remapper_end = accept(&host);
		next(&mut remapper_end);
		let late = format!("{}-late", host.nodes[0]);
		remapper.arrived("0", &late);
		// Asked about, with nothing to hand over yet.
		assert_eq!(next(&mut remapper_end)["type"], "pad");

		std::fs::write(&late, b"").unwrap();
		remapper.reported(&late);
		assert_eq!(
			next(&mut remapper_end),
			serde_json::json!({"type": "node", "index": 0, "path": late})
		);
	}
}
