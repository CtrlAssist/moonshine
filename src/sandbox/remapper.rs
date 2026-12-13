//! Spike: asking a remapper on the host which of the client's pads it has.
//!
//! A remapper reads the session's client pads on the host and makes a pad of its own for the
//! session (see [`super::is_client_pad`]). With `remapper` set in the `[sandbox]` table, the
//! device task connects to that socket, which the remapper listens on, and asks of each client
//! pad whether to keep it out of the sandbox. A pad is held back until the answer comes. With no
//! remapper there, or once it has gone, the sandbox gets the client's pads as without one.
//!
//! One line is one message:
//!
//! | From | Line | Says |
//! |---|---|---|
//! | Moonshine | `hello 1 <tag>` | A session, and the tag its devices carry. |
//! | Moonshine | `pad <index> <address>` | A client's pad has come, and is held back until answered. |
//! | Moonshine | `gone <index>` | That pad has gone. |
//! | remapper | `claim <index>` | It has the pad: keep it out of the sandbox. |
//! | remapper | `keep <index>` | It does not: the sandbox gets it. |

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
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
}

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
	/// The client's pads, by index.
	pub pads: BTreeMap<String, ClientPad>,
}

impl Remapper {
	pub fn new(path: PathBuf, tag: String) -> Self {
		let mut remapper = Self {
			watch: watch(&path),
			path,
			tag,
			stream: None,
			buffer: Vec::new(),
			pads: BTreeMap::new(),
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
		self.send(&format!("hello 1 {}\n", self.tag));
		let indexes: Vec<String> = self.pads.keys().cloned().collect();
		for index in indexes {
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
		// Asked once the pad has a node its address can be read from, which its raw node, the
		// first to come, is not.
		let unasked = pad.claimed.is_none() && pad.asked.is_none();
		if !self.connected() {
			return true;
		}
		if unasked {
			self.ask(index);
		}
		self.pads[index].claimed == Some(false)
	}

	/// A node has gone. Says so when it was a pad's last.
	pub fn removed(&mut self, node: &str) {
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
			self.send(&format!("gone {index}\n"));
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
				Ok(0) => return Err(self.gone()),
				Ok(n) => self.buffer.extend_from_slice(&chunk[..n]),
				Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
				Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {},
				Err(_) => return Err(self.gone()),
			}
		}
		let mut answers = Vec::new();
		while let Some(end) = self.buffer.iter().position(|&b| b == b'\n') {
			let line: Vec<u8> = self.buffer.drain(..=end).collect();
			let line = String::from_utf8_lossy(&line);
			let mut words = line.split_whitespace();
			let (Some(word), Some(index)) = (words.next(), words.next()) else {
				continue;
			};
			let claimed = match word {
				"claim" => true,
				"keep" => false,
				_ => continue,
			};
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
			answers.push(Answer {
				index: index.to_string(),
				claimed,
			});
		}
		Ok(answers)
	}

	fn gone(&mut self) {
		tracing::info!("The remapper has gone: the sandbox gets the client's pads.");
		self.stream = None;
		self.buffer.clear();
		for pad in self.pads.values_mut() {
			pad.claimed = None;
			pad.asked = None;
		}
	}

	/// Ask about a pad, once one of its nodes says its address.
	fn ask(&mut self, index: &str) {
		let Some(address) = self
			.pads
			.get(index)
			.and_then(|pad| pad.nodes.iter().find_map(|node| address_of(node)))
		else {
			return;
		};
		if let Some(pad) = self.pads.get_mut(index) {
			pad.claimed = None;
			pad.asked = Some(Instant::now());
		}
		self.send(&format!("pad {index} {address}\n"));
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
	let name = node.strip_prefix("/dev/input/")?;
	let uniq = std::fs::read_to_string(Path::new("/sys/class/input").join(name).join("device/uniq")).ok()?;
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
