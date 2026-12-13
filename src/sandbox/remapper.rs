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
//! | Moonshine | `node <index> <path>` | A node of that pad, with an open descriptor on it beside the line. |
//! | remapper | `output <path>` | A node of a pad it made for the session: the sandbox gets that device. |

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
	/// Nodes the remapper named since they were last taken: its own pads, for the sandbox.
	pub outputs: Vec<String>,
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
			outputs: Vec::new(),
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
		// Asked once the pad has a node its address can be read from, which its raw node, the
		// first to come, is not.
		let unasked = pad.claimed.is_none() && pad.asked.is_none();
		if !self.connected() {
			return true;
		}
		self.hand(index, node);
		if unasked {
			self.ask(index);
		}
		self.pads[index].claimed == Some(false)
	}

	/// Hand the remapper an open descriptor on a client pad's node, which is closed to the user
	/// it runs as: one line, `node <index> <path>`, and the descriptor beside it.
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
			tracing::warn!(node, "Cannot open a client pad's node to hand it to the remapper.");
			return;
		};
		let line = format!("node {index} {node}\n");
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
			if word == "output" {
				// A node of a pad the remapper made for the session: `index` is its path.
				self.outputs.push(index.to_string());
				continue;
			}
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
