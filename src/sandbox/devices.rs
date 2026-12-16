//! The device task: finds the session's pads and tells the device helper to add or remove them.
//! It also adds and removes the host's nodes directly in `/dev` that come and go while the
//! application runs (see [`super::hostdev`]), and with `host_gamepads`, the computer's own
//! controllers.
//!
//! It reads udevd's events from netlink (multicast group 2, the format of the `libudev` monitor),
//! so it needs no `libudev`. udevd sends an event after it has run its rules, so the node's group
//! and mode are final when the device helper mounts it.
//!
//! A pad belongs to the session when its `phys` starts with the session's tag (see
//! [`super::device_tag`]). The session's pads are uhid devices: their HID device carries the
//! `phys`. `Gamepad::new` announces their nodes with [`announce`], and the task takes each node of
//! a device announced, those that come late too. It adds an announced node when udevd has processed
//! it and the node is open to Moonshine, which the rule's helper makes it after udevd's database has it.
//!
//! On `remove`, sysfs is already gone, so the task keeps the nodes it added and matches `remove`
//! events on the node name.

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::{device_helper, hostdev};

/// udevd's multicast group for processed events.
const UDEV_GROUP: u32 = 2;

/// The magic number in a `libudev` monitor message header (big-endian).
const UDEV_MAGIC: u32 = 0xfeed_cafe;

/// How long an announced node waits for udevd before it is added anyway.
const ANNOUNCE_TIMEOUT: Duration = Duration::from_secs(2);

/// Nodes announced for a tag, and a pipe that wakes the tag's task.
struct Announcements {
	nodes: Mutex<Vec<String>>,
	/// Devices made through the session's uinput proxy, by their place in sysfs.
	devices: Mutex<Vec<std::path::PathBuf>>,
	wake: OwnedFd,
}

/// The running device tasks, by tag.
static REGISTRY: Mutex<Vec<(String, Arc<Announcements>)>> = Mutex::new(Vec::new());

/// Every pad Moonshine made itself and announced, by tag and by its device's place in sysfs: a
/// sandbox takes each node of it, one that comes late and one there before the sandbox was. By
/// the device and not by its nodes' names, which the kernel gives to the next device once one has
/// gone. A device that has gone is left out as the list is read.
static OWN: Mutex<Vec<(String, std::path::PathBuf)>> = Mutex::new(Vec::new());

/// Every device made through a session's uinput proxy, by tag and by its place in sysfs. One that
/// has gone is left out as the list is read.
static PROXIED: Mutex<Vec<(String, std::path::PathBuf)>> = Mutex::new(Vec::new());

/// Announce a device an application made through the uinput proxy of the session with `tag`, by
/// the name the kernel gave it (`input<N>`): the session's sandbox gets its nodes.
pub(crate) fn announce_device(tag: &str, name: &str) {
	let root = Path::new("/sys/devices/virtual/input").join(name);
	{
		let mut proxied = PROXIED.lock().unwrap_or_else(|e| e.into_inner());
		proxied.retain(|(_, root)| root.exists());
		proxied.push((tag.to_string(), root.clone()));
	}
	let registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
	for (registered, announcements) in registry.iter() {
		if registered == tag {
			announcements
				.devices
				.lock()
				.unwrap_or_else(|e| e.into_inner())
				.push(root.clone());
			let _ = rustix::io::write(&announcements.wake, &[1]);
		}
	}
}

/// Announce the nodes of a pad, for when the task cannot read its `phys`. Does nothing if no
/// sandbox runs for `tag`.
pub(crate) fn announce(tag: &str, nodes: &[String]) {
	{
		let mut own = OWN.lock().unwrap_or_else(|e| e.into_inner());
		own.retain(|(_, root)| root.exists());
		for root in nodes.iter().filter_map(|node| device_of(node)) {
			if !own.iter().any(|(_, known)| *known == root) {
				own.push((tag.to_string(), root));
			}
		}
	}
	let registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
	for (registered, announcements) in registry.iter() {
		if registered == tag {
			announcements
				.nodes
				.lock()
				.unwrap_or_else(|e| e.into_inner())
				.extend(nodes.iter().cloned());
			let _ = rustix::io::write(&announcements.wake, &[1]);
		}
	}
}

/// Runs on its own thread until it is dropped.
pub(super) struct DeviceTask {
	/// Closing this wakes the thread, which then stops.
	stop: Option<OwnedFd>,
	thread: Option<std::thread::JoinHandle<()>>,
	announcements: Arc<Announcements>,
}

impl DeviceTask {
	/// Start the task. `helper` is the device helper's socket, after its `ready`. `bound` are the
	/// nodes directly in `/dev` that bwrap bound when the sandbox started.
	pub fn start(
		tag: String,
		helper: OwnedFd,
		host_gamepads: bool,
		remapper: Option<std::path::PathBuf>,
		bound: Vec<String>,
	) -> Result<Self, ()> {
		let monitor = open_monitor().map_err(|e| tracing::error!("Failed to listen to udev events: {e}"))?;
		let pipe = || {
			rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC | rustix::pipe::PipeFlags::NONBLOCK)
				.map_err(|e| tracing::error!("Failed to create a pipe: {e}"))
		};
		let (stop_rx, stop_tx) = pipe()?;
		let (wake_rx, wake_tx) = pipe()?;
		let announcements = Arc::new(Announcements {
			nodes: Mutex::new(Vec::new()),
			devices: Mutex::new(Vec::new()),
			wake: wake_tx,
		});
		REGISTRY
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.push((tag.clone(), announcements.clone()));

		let runtime = tokio::runtime::Handle::current();
		let thread_announcements = announcements.clone();
		let thread = std::thread::Builder::new()
			.name("sandbox-devices".to_string())
			.spawn(move || {
				Task {
					outputs: BTreeSet::new(),
					remapper: remapper.map(|path| super::remapper::Remapper::new(path, tag.clone(), runtime)),
					tag,
					helper,
					host_gamepads,
					bound: bound.into_iter().collect(),
					added: BTreeSet::new(),
					expected: HashMap::new(),
					announcements: thread_announcements,
				}
				.run(&monitor, &stop_rx, &wake_rx)
			})
			.map_err(|e| tracing::error!("Failed to start the device thread: {e}"))?;
		Ok(Self {
			stop: Some(stop_tx),
			thread: Some(thread),
			announcements,
		})
	}
}

impl Drop for DeviceTask {
	fn drop(&mut self) {
		REGISTRY
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.retain(|(_, a)| !Arc::ptr_eq(a, &self.announcements));
		// Closing the write end makes the read end readable (end of file).
		self.stop.take();
		if let Some(thread) = self.thread.take() {
			let _ = thread.join();
		}
	}
}

struct Task {
	tag: String,
	helper: OwnedFd,
	/// Whether the sandbox also gets the computer's own controllers.
	host_gamepads: bool,
	/// The devices the remapper named as its own pads for the session, by their place in sysfs.
	outputs: BTreeSet<std::path::PathBuf>,
	/// A remapper on the host, asked which of the client's pads it has.
	remapper: Option<super::remapper::Remapper>,
	/// The nodes that bwrap bound when the sandbox started.
	bound: BTreeSet<String>,
	/// The nodes that the device helper added.
	added: BTreeSet<String>,
	/// Announced nodes that wait for udevd, with the time they were announced.
	expected: HashMap<String, Instant>,
	announcements: Arc<Announcements>,
}

impl Task {
	fn run(mut self, monitor: &OwnedFd, stop: &OwnedFd, wake: &OwnedFd) {
		// Pads that exist already.
		for node in existing_nodes(&self.tag) {
			self.admit(&node);
		}
		let proxied: Vec<_> = PROXIED
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.iter()
			.filter(|(tag, root)| *tag == self.tag && root.exists())
			.map(|(_, root)| root.clone())
			.collect();
		for root in proxied {
			self.take(root);
		}
		if self.host_gamepads {
			for node in hostdev::host_gamepad_nodes() {
				self.admit(&node);
			}
		}

		let mut buffer = vec![0u8; 16 * 1024];
		loop {
			// What wakes for the remapper's word and the watch for its socket come last: a descriptor
			// of -1 is one poll leaves alone.
			let (said, watched) = self.remapper.as_ref().map_or((None, None), |remapper| remapper.fds());
			let mut fds = [
				monitor.as_raw_fd(),
				stop.as_raw_fd(),
				wake.as_raw_fd(),
				said.unwrap_or(-1),
				watched.unwrap_or(-1),
			]
			.map(|fd| libc::pollfd {
				fd,
				events: libc::POLLIN,
				revents: 0,
			});
			// Woken without an event while something is waited for: an announced node udevd has
			// not reported, or a remapper's answer for a pad.
			let waiting = self.remapper.as_ref().is_some_and(|remapper| remapper.waiting());
			// And with a remapper configured and none connected, to try it again: its socket's
			// folder may not have been there to watch, or the socket may have stayed as the
			// connection went.
			let apart = self.remapper.as_ref().is_some_and(|remapper| !remapper.connected());
			let timeout = if !self.expected.is_empty() || waiting {
				200
			} else if apart {
				1000
			} else {
				-1
			};
			// SAFETY: valid array.
			let result = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout) };
			if result < 0 {
				if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
					continue;
				}
				tracing::warn!("Device task: poll failed: {}", io::Error::last_os_error());
				return;
			}
			if fds[1].revents != 0 {
				return;
			}
			if apart && let Some(remapper) = &mut self.remapper {
				remapper.connect();
			}
			if fds[2].revents != 0 {
				self.take_announcements(wake);
			}
			self.add_expired();
			if fds[0].revents & libc::POLLIN != 0 {
				self.handle_event(monitor, &mut buffer);
			}
			if fds[3].revents != 0 {
				self.remapper_said();
			}
			if fds[4].revents != 0
				&& let Some(remapper) = &mut self.remapper
			{
				remapper.watched();
			}
			self.settle();
		}
	}

	/// Add a node the sandbox is to get, unless it is a client pad's that the remapper has, or
	/// has not answered for yet.
	fn admit(&mut self, node: &str) {
		if let Some(remapper) = &mut self.remapper
			&& let Some(index) = client_index(node, &self.tag)
			&& !remapper.arrived(&index, node)
		{
			tracing::debug!(node, index, "Held a client pad's node back for the remapper.");
			return;
		}
		self.add(node);
	}

	/// Take what the remapper said: a pad it has leaves the sandbox, and one it does not comes in.
	fn remapper_said(&mut self) {
		let Some(remapper) = &mut self.remapper else {
			return;
		};
		let Ok(answers) = remapper.read() else {
			return;
		};
		let outputs = std::mem::take(&mut remapper.outputs);
		let changes: Vec<(bool, Vec<String>)> = answers
			.iter()
			.map(|answer| {
				let nodes = remapper
					.pads
					.get(&answer.index)
					.map(|pad| pad.nodes.iter().cloned().collect())
					.unwrap_or_default();
				(answer.claimed, nodes)
			})
			.collect();
		for node in outputs {
			self.output(&node);
		}
		for (claimed, nodes) in changes {
			for node in nodes {
				if claimed {
					if self.added.remove(&node) {
						request(&self.helper, &format!("remove {node}"));
						tracing::debug!(
							node,
							"Removed a client pad's node from the sandbox: the remapper has the pad."
						);
					}
				} else {
					self.add(&node);
				}
			}
		}
	}

	/// Whether a device, by its place in sysfs, is one the remapper named, or under one.
	fn is_output(&self, sysfs: &Path) -> bool {
		if self.outputs.is_empty() {
			return false;
		}
		let Ok(place) = std::fs::canonicalize(sysfs) else {
			return false;
		};
		self.outputs.iter().any(|root| place.starts_with(root))
	}

	/// Take a node the remapper named for a pad of its own: the sandbox gets every node of that
	/// device, those there now and those that come.
	fn output(&mut self, node: &str) {
		let Some(root) = device_of(node) else {
			tracing::warn!(node, "The remapper named a node that is no device's.");
			return;
		};
		tracing::debug!(node, root = %root.display(), "The remapper named a pad of its own.");
		self.take(root);
	}

	/// Take a device by its place in sysfs: the sandbox gets every node of it, those there now
	/// and those that come.
	fn take(&mut self, root: std::path::PathBuf) {
		let root = std::fs::canonicalize(&root).unwrap_or(root);
		self.outputs.retain(|root| root.exists());
		self.outputs.insert(root.clone());
		for (class, prefix) in [("/sys/class/input", "/dev/input/"), ("/sys/class/hidraw", "/dev/")] {
			let Ok(entries) = std::fs::read_dir(class) else {
				continue;
			};
			for entry in entries.filter_map(Result::ok) {
				let name = entry.file_name().to_string_lossy().into_owned();
				let a_node = name.starts_with("event") || name.starts_with("js") || name.starts_with("hidraw");
				// A node udevd has not finished with comes by its event, with its access set.
				if a_node
					&& std::fs::canonicalize(entry.path()).is_ok_and(|place| place.starts_with(&root))
					&& processed_by_udev(&format!("{prefix}{name}"))
				{
					self.add(&format!("{prefix}{name}"));
				}
			}
		}
	}

	/// With no remapper connected, the sandbox has every client pad there is; with one that has
	/// not answered for a pad in time, it has that pad.
	fn settle(&mut self) {
		let Some(remapper) = &mut self.remapper else {
			return;
		};
		if remapper.connected() {
			for node in remapper.overdue() {
				self.add(&node);
			}
			return;
		}
		let nodes: Vec<String> = remapper
			.pads
			.values()
			.flat_map(|pad| pad.nodes.iter().cloned())
			.collect();
		for node in nodes {
			self.add(&node);
		}
	}

	fn take_announcements(&mut self, wake: &OwnedFd) {
		let mut drain = [0u8; 64];
		while matches!(rustix::io::read(wake, &mut drain), Ok(n) if n > 0) {}
		let devices = std::mem::take(&mut *self.announcements.devices.lock().unwrap_or_else(|e| e.into_inner()));
		for root in devices {
			tracing::debug!(root = %root.display(), "An application in the sandbox made a device.");
			self.take(root);
		}
		let nodes = std::mem::take(&mut *self.announcements.nodes.lock().unwrap_or_else(|e| e.into_inner()));
		for node in nodes {
			// Only the client's own pads are announced.
			if !device_helper::is_allowed_node(&node) {
				continue;
			}
			// udevd writes a node to its database before it runs the rule's helper, which is what
			// opens the node to this user's Moonshine: one not open yet waits for udevd's event,
			// which comes after. A node mounted while closed would be found and not opened.
			if processed_by_udev(&node) && opens(&node) {
				self.admit(&node);
			} else {
				self.expected.insert(node, Instant::now());
			}
		}
	}

	/// Announced nodes that udevd did not report in time: add them anyway.
	fn add_expired(&mut self) {
		let expired: Vec<String> = self
			.expected
			.iter()
			.filter(|(_, at)| at.elapsed() >= ANNOUNCE_TIMEOUT)
			.map(|(node, _)| node.clone())
			.collect();
		for node in expired {
			self.expected.remove(&node);
			self.admit(&node);
		}
	}

	fn handle_event(&mut self, monitor: &OwnedFd, buffer: &mut [u8]) {
		// SAFETY: valid buffer.
		let n = unsafe {
			libc::recv(
				monitor.as_raw_fd(),
				buffer.as_mut_ptr().cast(),
				buffer.len(),
				libc::MSG_DONTWAIT,
			)
		};
		if n <= 0 {
			return;
		}
		let Some(event) = parse_message(&buffer[..n as usize]) else {
			return;
		};
		let Some(node) = node_of(&event) else {
			return;
		};
		if matches!(event.action.as_str(), "add" | "change")
			&& let Some(remapper) = &mut self.remapper
		{
			remapper.reported(&node);
		}
		match event.action.as_str() {
			"add" => {
				if self.expected.remove(&node).is_some() || self.wants(&event, &node) {
					self.admit(&node);
				}
			},
			"remove" => {
				self.expected.remove(&node);
				if let Some(remapper) = &mut self.remapper {
					remapper.removed(&node);
				}
				// `|`, not `||`: remove it from both sets.
				if self.added.remove(&node) | self.bound.remove(&node) {
					request(&self.helper, &format!("remove {node}"));
					tracing::debug!(node, "Removed a device node from the sandbox.");
				}
			},
			_ => {},
		}
	}

	/// Whether the sandbox gets a node that appeared: the session's pads, the host's nodes directly
	/// in `/dev` that are not hidden, and with `host_gamepads` the computer's own controllers.
	fn wants(&self, event: &Event, node: &str) -> bool {
		let sysfs = Path::new("/sys").join(event.devpath.trim_start_matches('/'));
		if self.is_output(&sysfs) || is_own(&sysfs, &self.tag) {
			return true;
		}
		if session_phys(event, &self.tag).is_some() {
			// A tag is whatever a device's maker wrote, so nothing is taken for it. The client's
			// pads come by Moonshine's own word (the devices it announced), a remapper's by the
			// remapper's, and
			// what an application made through the uinput proxy by the proxy's.
			return false;
		}
		match node.strip_prefix("/dev/input/") {
			Some(_) => self.host_gamepads && hostdev::is_host_gamepad(&sysfs),
			None => node
				.strip_prefix("/dev/")
				.is_some_and(|name| !hostdev::is_hidden(name, self.host_gamepads)),
		}
	}

	fn add(&mut self, node: &str) {
		if self.added.contains(node) || self.bound.contains(node) {
			return;
		}
		if request(&self.helper, &format!("add {node}")) {
			tracing::debug!(node, "Added a device node to the sandbox.");
			self.added.insert(node.to_string());
		}
	}
}

/// Whether udevd has processed a node: its database entry (`/run/udev/data/c<major>:<minor>`)
/// exists.
pub(super) fn processed_by_udev(node: &str) -> bool {
	let Ok(stat) = rustix::fs::stat(node) else {
		return false;
	};
	let (major, minor) = (rustix::fs::major(stat.st_rdev), rustix::fs::minor(stat.st_rdev));
	Path::new(&format!("/run/udev/data/c{major}:{minor}")).exists()
}

/// Send one request to the device helper and wait for its reply. Returns whether it succeeded.
fn request(helper: &OwnedFd, request: &str) -> bool {
	// SAFETY: valid buffer.
	let sent = unsafe {
		libc::send(
			helper.as_raw_fd(),
			request.as_ptr().cast(),
			request.len(),
			libc::MSG_NOSIGNAL,
		)
	};
	if sent < 0 {
		tracing::warn!("The sandbox-devices helper is gone: {}", io::Error::last_os_error());
		return false;
	}
	let mut reply = [0u8; 512];
	// SAFETY: valid buffer.
	let n = unsafe { libc::recv(helper.as_raw_fd(), reply.as_mut_ptr().cast(), reply.len(), 0) };
	if n <= 0 {
		tracing::warn!("The sandbox-devices helper did not answer \"{request}\".");
		return false;
	}
	let reply = String::from_utf8_lossy(&reply[..n as usize]);
	if reply == "ok" {
		true
	} else {
		tracing::warn!(
			"The sandbox-devices helper could not do \"{request}\": {}",
			reply.trim_start_matches("error ")
		);
		false
	}
}

/// One udev event.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Event {
	pub action: String,
	pub subsystem: String,
	pub devpath: String,
	pub devname: Option<String>,
	pub hid_phys: Option<String>,
}

/// Parse a message in the `libudev` monitor format: a header, then `KEY=value` properties
/// separated by NUL bytes.
pub(super) fn parse_message(message: &[u8]) -> Option<Event> {
	if message.len() < 40 || &message[..8] != b"libudev\0" {
		return None;
	}
	let word = |offset: usize| u32::from_ne_bytes(message[offset..offset + 4].try_into().unwrap());
	if u32::from_be_bytes(message[8..12].try_into().unwrap()) != UDEV_MAGIC {
		return None;
	}
	let properties_offset = word(16) as usize;
	let properties_length = word(20) as usize;
	let properties = message.get(properties_offset..properties_offset.checked_add(properties_length)?)?;

	let mut event = Event::default();
	for property in properties.split(|&b| b == 0) {
		let Some(eq) = property.iter().position(|&b| b == b'=') else {
			continue;
		};
		let (key, value) = (
			&property[..eq],
			String::from_utf8_lossy(&property[eq + 1..]).into_owned(),
		);
		match key {
			b"ACTION" => event.action = value,
			b"SUBSYSTEM" => event.subsystem = value,
			b"DEVPATH" => event.devpath = value,
			b"DEVNAME" => event.devname = Some(value),
			b"HID_PHYS" => event.hid_phys = Some(value),
			_ => {},
		}
	}
	Some(event)
}

/// The device node of an event, as an absolute path: an `input` node (`event*`, `js*`), or any
/// node directly in `/dev`. Nodes in other folders (`/dev/dri`, `/dev/bus/usb`, ...) need nothing:
/// the sandbox has those folders.
pub(super) fn node_of(event: &Event) -> Option<String> {
	let devname = event.devname.as_deref()?;
	let node = if devname.starts_with('/') {
		devname.to_string()
	} else {
		format!("/dev/{devname}")
	};
	let wanted = match node.strip_prefix("/dev/input/") {
		Some(name) => event.subsystem == "input" && (name.starts_with("event") || name.starts_with("js")),
		None => true,
	};
	(wanted && device_helper::is_allowed_node(&node)).then_some(node)
}

/// Whether the device's `phys` starts with the session's tag.
fn session_phys(event: &Event, tag: &str) -> Option<String> {
	let phys = match event.subsystem.as_str() {
		"hidraw" => event
			.hid_phys
			.clone()
			.or_else(|| hid_phys(&Path::new("/sys").join(event.devpath.trim_start_matches('/')))),
		_ => input_phys(&Path::new("/sys").join(event.devpath.trim_start_matches('/'))),
	};
	phys.filter(|phys| phys.starts_with(tag))
}

/// `phys` of an input node's device (`<sysfs node>/device/phys`). The input devices of a HID pad
/// (the DualSense's `hid-playstation` driver) have an empty `phys`: then the HID device's
/// `HID_PHYS`.
fn input_phys(node: &Path) -> Option<String> {
	let phys = std::fs::read_to_string(node.join("device/phys"))
		.ok()
		.map(|phys| phys.trim().to_string())
		.filter(|phys| !phys.is_empty());
	phys.or_else(|| hid_phys(&node.join("device")))
}

/// `HID_PHYS` of a `hidraw` node's HID device (`<sysfs node>/device/uevent`).
fn hid_phys(node: &Path) -> Option<String> {
	let uevent = std::fs::read_to_string(node.join("device/uevent")).ok()?;
	uevent
		.lines()
		.find_map(|line| line.strip_prefix("HID_PHYS="))
		.map(str::to_string)
}

/// The index of the client pad a node is of, when it is one of the session's: what follows the
/// tag in its `phys`.
fn client_index(node: &str, tag: &str) -> Option<String> {
	let name = node.rsplit('/').next()?;
	let phys = if name.starts_with("hidraw") {
		hid_phys(&Path::new("/sys/class/hidraw").join(name))
	} else {
		input_phys(&Path::new("/sys/class/input").join(name))
	}?;
	if !super::is_client_pad(&phys, tag) {
		return None;
	}
	phys.strip_prefix(tag)?.split('/').next().map(str::to_string)
}

/// The device a node is of, by its place in sysfs: the HID device of a HID pad's node, which every
/// node of the pad is under, and the input device of any other's.
fn device_of(node: &str) -> Option<std::path::PathBuf> {
	let name = node.rsplit('/').next()?;
	let device = if name.starts_with("hidraw") {
		Path::new("/sys/class/hidraw").join(name).join("device")
	} else {
		let input = Path::new("/sys/class/input").join(name).join("device");
		let hid = input.join("device");
		if hid.join("uevent").exists() { hid } else { input }
	};
	std::fs::canonicalize(device).ok()
}

/// Whether a device, by its place in sysfs, is a pad Moonshine made for the session with `tag`,
/// or under one.
fn is_own(sysfs: &Path, tag: &str) -> bool {
	let Ok(place) = std::fs::canonicalize(sysfs) else {
		return false;
	};
	OWN.lock()
		.unwrap_or_else(|e| e.into_inner())
		.iter()
		.any(|(own, root)| own == tag && place.starts_with(root))
}

/// The nodes that exist now of the pads Moonshine made for the session: each node of each device
/// it announced.
fn existing_nodes(tag: &str) -> Vec<String> {
	let roots: Vec<std::path::PathBuf> = OWN
		.lock()
		.unwrap_or_else(|e| e.into_inner())
		.iter()
		.filter(|(own, root)| own == tag && root.exists())
		.map(|(_, root)| root.clone())
		.collect();
	let mut nodes = Vec::new();
	for (class, prefix) in [("/sys/class/input", "/dev/input/"), ("/sys/class/hidraw", "/dev/")] {
		let Ok(entries) = std::fs::read_dir(class) else {
			continue;
		};
		for entry in entries.filter_map(Result::ok) {
			let name = entry.file_name().to_string_lossy().into_owned();
			let a_node = name.starts_with("event") || name.starts_with("js") || name.starts_with("hidraw");
			if a_node
				&& std::fs::canonicalize(entry.path())
					.is_ok_and(|place| roots.iter().any(|root| place.starts_with(root)))
			{
				nodes.push(format!("{prefix}{name}"));
			}
		}
	}
	nodes
}

/// Whether Moonshine may open a node now, to read and to write.
fn opens(node: &str) -> bool {
	rustix::fs::access(node, rustix::fs::Access::READ_OK | rustix::fs::Access::WRITE_OK).is_ok()
}

fn open_monitor() -> io::Result<OwnedFd> {
	// SAFETY: plain syscalls; the address is fully initialized.
	unsafe {
		let fd = libc::socket(
			libc::AF_NETLINK,
			libc::SOCK_DGRAM | libc::SOCK_CLOEXEC,
			libc::NETLINK_KOBJECT_UEVENT,
		);
		if fd < 0 {
			return Err(io::Error::last_os_error());
		}
		let fd = OwnedFd::from_raw_fd(fd);
		let size: libc::c_int = 1024 * 1024;
		libc::setsockopt(
			fd.as_raw_fd(),
			libc::SOL_SOCKET,
			libc::SO_RCVBUF,
			(&size as *const libc::c_int).cast(),
			std::mem::size_of::<libc::c_int>() as libc::socklen_t,
		);
		let mut address: libc::sockaddr_nl = std::mem::zeroed();
		address.nl_family = libc::AF_NETLINK as libc::sa_family_t;
		address.nl_groups = UDEV_GROUP;
		if libc::bind(
			fd.as_raw_fd(),
			(&address as *const libc::sockaddr_nl).cast(),
			std::mem::size_of::<libc::sockaddr_nl>() as libc::socklen_t,
		) < 0
		{
			return Err(io::Error::last_os_error());
		}
		Ok(fd)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn message(properties: &[&str]) -> Vec<u8> {
		let mut body = Vec::new();
		for p in properties {
			body.extend_from_slice(p.as_bytes());
			body.push(0);
		}
		let mut m = Vec::new();
		m.extend_from_slice(b"libudev\0");
		m.extend_from_slice(&UDEV_MAGIC.to_be_bytes());
		m.extend_from_slice(&40u32.to_ne_bytes()); // header size
		m.extend_from_slice(&40u32.to_ne_bytes()); // properties offset
		m.extend_from_slice(&(body.len() as u32).to_ne_bytes());
		m.extend_from_slice(&[0u8; 16]); // filter hashes and tag bloom
		m.extend_from_slice(&body);
		m
	}

	#[test]
	fn parses_a_udev_message() {
		let event = parse_message(&message(&[
			"ACTION=add",
			"DEVPATH=/devices/virtual/misc/uhid/0003:054C:0CE6.0001/hidraw/hidraw1",
			"SUBSYSTEM=hidraw",
			"DEVNAME=/dev/hidraw1",
			"HID_PHYS=moonshine/moonshine/0",
		]))
		.unwrap();
		assert_eq!(event.action, "add");
		assert_eq!(event.subsystem, "hidraw");
		assert_eq!(node_of(&event).as_deref(), Some("/dev/hidraw1"));
		assert!(session_phys(&event, "moonshine/moonshine/").is_some());
		assert!(session_phys(&event, "moonshine/bench/").is_none());
	}

	#[test]
	fn ignores_kernel_messages_and_garbage() {
		assert_eq!(parse_message(b"add@/devices/virtual/input/input5\0ACTION=add\0"), None);
		assert_eq!(parse_message(b"short"), None);
		let mut bad = message(&["ACTION=add"]);
		bad[8] = 0;
		assert_eq!(parse_message(&bad), None);
	}

	#[test]
	fn only_input_nodes_and_nodes_directly_in_dev() {
		let event = |subsystem: &str, devname: &str| Event {
			subsystem: subsystem.into(),
			devname: Some(devname.into()),
			..Default::default()
		};
		assert_eq!(
			node_of(&event("input", "/dev/input/event16")).as_deref(),
			Some("/dev/input/event16")
		);
		assert_eq!(node_of(&event("input", "input/js0")).as_deref(), Some("/dev/input/js0"));
		assert_eq!(node_of(&event("input", "/dev/input/mouse0")), None);
		assert_eq!(
			node_of(&event("hidraw", "/dev/hidraw3")).as_deref(),
			Some("/dev/hidraw3")
		);
		assert_eq!(node_of(&event("tty", "ttyACM0")).as_deref(), Some("/dev/ttyACM0"));
		assert_eq!(node_of(&event("usb", "/dev/bus/usb/001/002")), None);
		assert_eq!(node_of(&event("misc", "/dev/uinput")), None);
		assert_eq!(
			node_of(&Event {
				subsystem: "input".into(),
				..Default::default()
			}),
			None
		);
	}
}
