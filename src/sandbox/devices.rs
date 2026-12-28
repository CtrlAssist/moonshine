//! The device task: finds the session's pads and tells the device helper to add or remove them.
//! It also adds and removes the host's nodes directly in `/dev` that come and go while the
//! application runs (see [`super::hostdev`]), and with `host_gamepads`, the computer's own
//! controllers.
//!
//! It watches `/dev` and `/dev/input` with inotify. udevd's events would say the same, but they
//! only reach the network namespace that udevd runs in, so not a container with its own network.
//!
//! A new node belongs to root until udevd has run its rules. The task adds a node once Moonshine
//! may open it: a change of its group, mode or access list is an inotify event too.
//!
//! A device belongs to the session by Moonshine's own word: the pads that Moonshine made for it,
//! which [`announce`] names, and the devices that the application made through the session's
//! uinput proxy, which [`announce_device`] names. Both carry the session's tag in their `phys`
//! (see [`super::device_tag`]), but nothing comes in for its tag alone: a tag is whatever a
//! device's maker wrote, and any user who may make an input device can write another session's.

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rustix::fs::inotify;

use super::{device_helper, hostdev};

/// How long the application's start waits for the client's pads. A client can report a pad that it
/// does not have: Moonlight without multiple controllers always reports one.
const PADS_TIMEOUT: Duration = Duration::from_secs(2);

/// A pad's nodes are complete when no other node came for this long.
const PADS_SETTLE: Duration = Duration::from_millis(50);

/// The session's devices by Moonshine's own word, by tag and by the device's place in sysfs: each
/// node under that place is the session's, one that comes late and one there before the sandbox
/// was. By the device and not by its nodes' names, which the kernel gives to the next device once
/// one has gone. A device that has gone is left out as one is added.
static OWN: Mutex<Vec<(String, PathBuf)>> = Mutex::new(Vec::new());

/// The running device tasks' wakers, by tag: a task looks at every node again when it is woken.
static WAKERS: Mutex<Vec<(String, OwnedFd)>> = Mutex::new(Vec::new());

/// Announce the nodes of a pad that Moonshine made for the session with `tag`: the session's
/// sandbox gets every node of its device.
pub(crate) fn announce(tag: &str, nodes: &[String]) {
	own(tag, nodes.iter().filter_map(|node| device_of(node)).collect());
}

/// Announce a device that an application made through the uinput proxy of the session with `tag`,
/// by the name the kernel gave it (`input<N>`): the session's sandbox gets its nodes.
pub(crate) fn announce_device(tag: &str, name: &str) {
	let root = Path::new("/sys/devices/virtual/input").join(name);
	own(tag, std::fs::canonicalize(&root).into_iter().collect());
}

/// Record devices as the session's, and wake its task.
fn own(tag: &str, roots: Vec<PathBuf>) {
	{
		let mut own = OWN.lock().unwrap_or_else(|e| e.into_inner());
		own.retain(|(_, root)| root.exists());
		for root in roots {
			if !own.iter().any(|(known_tag, known)| known_tag == tag && *known == root) {
				own.push((tag.to_string(), root));
			}
		}
	}
	let wakers = WAKERS.lock().unwrap_or_else(|e| e.into_inner());
	for (registered, wake) in wakers.iter().filter(|(registered, _)| registered == tag) {
		if let Err(e) = rustix::io::write(wake, &[1])
			&& e != rustix::io::Errno::AGAIN
		{
			tracing::warn!(tag = registered, "Failed to wake the device task: {e}");
		}
	}
}

/// Whether a device, by its place in sysfs, is the session's by Moonshine's word, or under one.
fn is_own(sysfs: &Path, tag: &str) -> bool {
	let Ok(place) = std::fs::canonicalize(sysfs) else {
		return false;
	};
	OWN.lock()
		.unwrap_or_else(|e| e.into_inner())
		.iter()
		.any(|(own, root)| own == tag && place.starts_with(root))
}

/// The index of the client pad a node is of, when it is one Moonshine made for the session: what
/// follows the tag in its `phys`.
fn client_index(node: &str, tag: &str) -> Option<String> {
	let sysfs = sysfs_of(node)?;
	if !is_own(&sysfs, tag) {
		return None;
	}
	let phys = if node.starts_with("/dev/input/") {
		input_phys(&sysfs)
	} else {
		hid_phys(&sysfs)
	}?;
	if !super::is_client_pad(&phys, tag) {
		return None;
	}
	phys.strip_prefix(tag)?.split('/').next().map(str::to_string)
}

/// The device a node is of, by its place in sysfs: the HID device of a HID pad's node, which every
/// node of the pad is under, and the input device of any other's.
fn device_of(node: &str) -> Option<PathBuf> {
	let device = sysfs_of(node)?.join("device");
	let device = if node.starts_with("/dev/input/") && device.join("device/uevent").exists() {
		device.join("device")
	} else {
		device
	};
	std::fs::canonicalize(device).ok()
}

/// The start of the application, held until the client's pads are in the sandbox: some games only
/// look for pads when they start. Dropping it means that the application does not start.
pub(super) struct HeldStart {
	/// The init's go (see [`super::init`]).
	go: OwnedFd,
	/// The number of pads to wait for.
	pads: usize,
	deadline: Instant,
	/// When the application started.
	started: Arc<OnceLock<Instant>>,
}

impl HeldStart {
	pub fn new(go: OwnedFd, pads: usize, started: Arc<OnceLock<Instant>>) -> Self {
		Self {
			go,
			pads,
			deadline: Instant::now() + PADS_TIMEOUT,
			started,
		}
	}

	fn release(self) {
		let _ = self.started.set(Instant::now());
		if let Err(e) = rustix::io::write(&self.go, b"1") {
			tracing::error!("Failed to start the application in the sandbox: {e}");
		}
	}
}

/// Runs on its own thread until it is dropped.
pub(super) struct DeviceTask {
	/// The session's tag, by which the task's waker is registered.
	tag: String,
	/// Closing this wakes the thread, which then stops.
	stop: Option<OwnedFd>,
	thread: Option<std::thread::JoinHandle<()>>,
}

impl DeviceTask {
	/// Start the task. `helper` is the device helper's socket, after its `ready`. `bound` are the
	/// nodes directly in `/dev` that bwrap bound when the sandbox started. `others_virtual` is for a
	/// sandbox with the real `/dev/uinput`: the virtual controllers that were there before it.
	/// `remapper` is the socket of a remapper on the host, asked about the client's pads, and told
	/// `sound`, the socket of the session's PipeWire. `held` is the application's start: without the
	/// task, it does not wait for pads.
	#[allow(clippy::too_many_arguments)]
	pub fn start(
		tag: String,
		helper: OwnedFd,
		host_gamepads: bool,
		others_virtual: Option<BTreeSet<String>>,
		remapper: Option<PathBuf>,
		sound: Option<String>,
		bound: Vec<String>,
		held: HeldStart,
	) -> Option<Self> {
		let watch = Watch::new("/dev").inspect_err(|e| {
			tracing::error!(
				"Failed to watch /dev, so the application gets no gamepads: {e}. A security policy \
				 (SELinux, AppArmor) can forbid it, or fs.inotify.max_user_instances is too low."
			);
		});
		let pipe = rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC)
			.inspect_err(|e| tracing::error!("Failed to create a pipe: {e}"));
		let waker = rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC | rustix::pipe::PipeFlags::NONBLOCK)
			.inspect_err(|e| tracing::error!("Failed to create a pipe: {e}"));
		let (Ok(watch), Ok((stop_rx, stop_tx)), Ok((wake_rx, wake_tx))) = (watch, pipe, waker) else {
			held.release();
			return None;
		};
		WAKERS
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.push((tag.clone(), wake_tx));
		let held = if held.pads == 0 {
			held.release();
			None
		} else {
			Some(held)
		};
		let runtime = tokio::runtime::Handle::current();
		let thread = std::thread::Builder::new()
			.name("sandbox-devices".to_string())
			.spawn({
				let tag = tag.clone();
				move || {
					Task {
						remapper: remapper
							.map(|path| super::remapper::Remapper::new(path, tag.clone(), sound, runtime)),
						outputs: BTreeSet::new(),
						held_back: BTreeSet::new(),
						tag,
						helper,
						host_gamepads,
						others_virtual,
						present: bound.into_iter().collect(),
					}
					.run(watch, &stop_rx, &wake_rx, held);
				}
			})
			.map_err(|e| tracing::error!("Failed to start the device thread: {e}"))
			.ok();
		let Some(thread) = thread else {
			unregister(&tag);
			return None;
		};
		Some(Self {
			tag,
			stop: Some(stop_tx),
			thread: Some(thread),
		})
	}
}

impl Drop for DeviceTask {
	fn drop(&mut self) {
		// Closing the write end makes the read end readable (end of file).
		self.stop.take();
		if let Some(thread) = self.thread.take() {
			let _ = thread.join();
		}
		unregister(&self.tag);
	}
}

/// Forget the waker of the task for `tag`. The session's devices stay its own: they can outlive
/// the task.
fn unregister(tag: &str) {
	WAKERS
		.lock()
		.unwrap_or_else(|e| e.into_inner())
		.retain(|(registered, _)| registered != tag);
}

struct Task {
	tag: String,
	helper: OwnedFd,
	/// Whether the sandbox also gets the computer's own controllers.
	host_gamepads: bool,
	/// With the real `/dev/uinput` in the sandbox, it also gets new virtual controllers. These
	/// nodes were there before, so they are not the application's.
	others_virtual: Option<BTreeSet<String>>,
	/// The nodes in the sandbox: bwrap bound them when it started, or the device helper added them.
	present: BTreeSet<String>,
	/// A remapper on the host, asked which of the client's pads it has.
	remapper: Option<super::remapper::Remapper>,
	/// The devices the remapper named as its own pads for the session, by their place in sysfs.
	outputs: BTreeSet<PathBuf>,
	/// The client pads' nodes held back for the remapper: asked about, or claimed.
	held_back: BTreeSet<String>,
}

impl Task {
	fn run(mut self, mut watch: Watch, stop: &OwnedFd, wake: &OwnedFd, mut held: Option<HeldStart>) {
		self.apply(watch.scan());
		loop {
			use rustix::event::{PollFd, PollFlags, poll};

			// With all pads there, the application starts when no other node comes for a moment.
			let ready = held.as_ref().is_some_and(|held| self.complete_pads() >= held.pads);
			let held_wait = held.as_ref().map(|held| {
				let left = held.deadline.saturating_duration_since(Instant::now());
				if ready { left.min(PADS_SETTLE) } else { left }
			});
			// Woken while a remapper's answer for a pad is waited for, and, with a remapper
			// configured and none connected, to try it again: its socket's folder may not have
			// been there to watch, or the socket may have stayed as the connection went.
			let waiting = self.remapper.as_ref().is_some_and(|remapper| remapper.waiting());
			let apart = self.remapper.as_ref().is_some_and(|remapper| !remapper.connected());
			let remapper_wait = if waiting {
				Some(Duration::from_millis(200))
			} else if apart {
				Some(Duration::from_secs(1))
			} else {
				None
			};
			let wait = match (held_wait, remapper_wait) {
				(Some(held), Some(remapper)) => Some(held.min(remapper)),
				(held, remapper) => held.or(remapper),
			};
			let held_due = held_wait.is_some() && wait == held_wait;
			let wait = wait.and_then(|wait| rustix::time::Timespec::try_from(wait).ok());

			let (said, watched) = self.remapper.as_ref().map_or((None, None), |remapper| remapper.fds());
			// SAFETY: the remapper keeps its descriptors open until it is next changed, which is
			// after the poll.
			let said = said.map(|fd| unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) });
			// SAFETY: as above.
			let watched = watched.map(|fd| unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) });
			let mut fds = vec![
				PollFd::new(&watch.fd, PollFlags::IN),
				PollFd::new(stop, PollFlags::IN),
				PollFd::new(wake, PollFlags::IN),
			];
			let mut said_at = None;
			if let Some(fd) = said {
				fds.push(PollFd::from_borrowed_fd(fd, PollFlags::IN));
				said_at = Some(fds.len() - 1);
			}
			let mut watched_at = None;
			if let Some(fd) = watched {
				fds.push(PollFd::from_borrowed_fd(fd, PollFlags::IN));
				watched_at = Some(fds.len() - 1);
			}
			let timed_out = match poll(&mut fds, wait.as_ref()) {
				Ok(n) => n == 0,
				Err(rustix::io::Errno::INTR) => continue,
				Err(e) => {
					tracing::warn!("Device task: poll failed: {e}");
					return;
				},
			};
			let readable = |at: Option<usize>| at.is_some_and(|at| !fds[at].revents().is_empty());
			let (changed, stopped, woken) = (readable(Some(0)), readable(Some(1)), readable(Some(2)));
			let (said, watched) = (readable(said_at), readable(watched_at));
			drop(fds);
			if stopped {
				return;
			}
			if timed_out && held_due {
				if !ready {
					tracing::info!("The client's gamepads did not all come; starting the application without them.");
				}
				if let Some(held) = held.take() {
					held.release();
				}
			}
			if apart && let Some(remapper) = &mut self.remapper {
				remapper.connect();
			}
			if changed {
				self.apply(watch.read());
			}
			// Moonshine named a device as the session's: its nodes can be there already, refused
			// before it was named.
			if woken {
				let mut drain = [0u8; 64];
				while matches!(rustix::io::read(wake, &mut drain), Ok(n) if n > 0) {}
				self.apply(watch.scan());
			}
			// The remapper named a pad of its own: its nodes can be there already, too.
			if said && self.remapper_said() {
				self.apply(watch.scan());
			}
			if watched && let Some(remapper) = &mut self.remapper {
				remapper.watched();
			}
			self.settle();
		}
	}

	/// The number of the session's pads whose nodes are all in the sandbox, or that the remapper
	/// has and stands in for.
	fn complete_pads(&self) -> usize {
		let hid_devices: BTreeSet<PathBuf> = (self.present.iter())
			.filter_map(|node| {
				let device = sysfs_of(node)?.join("device");
				// An input device is below its HID device.
				let hid = if node.starts_with("/dev/input/") {
					device.join("device")
				} else {
					device
				};
				// A HID device that Moonshine made for the session: a pad.
				let ours = hid_phys_of(&hid).is_some() && is_own(&hid, &self.tag);
				ours.then(|| std::fs::canonicalize(hid).ok()).flatten()
			})
			.collect();
		let present = (hid_devices.iter())
			.filter(|hid| self.has_all(hid, &hid_nodes(hid)))
			.count();
		// A pad the remapper has stays out. It is ready once the pads the remapper named for the
		// session are all in the sandbox, which are not counted themselves: one can stand in for
		// several of the client's. A claim without them waits as long as a pad that does not come.
		let outputs: Vec<&PathBuf> = self.outputs.iter().filter(|root| root.exists()).collect();
		let stood_in = !outputs.is_empty() && outputs.iter().all(|root| self.has_all(root, &output_nodes(root)));
		let claimed = (self.remapper.as_ref().filter(|_| stood_in)).map_or(0, |remapper| {
			remapper.pads.values().filter(|pad| pad.claimed == Some(true)).count()
		});
		present + claimed
	}

	/// Whether a pad's nodes, `nodes` of its `device` in sysfs, are all in the sandbox. A pad's
	/// driver can need some time between the hidraw node and the input nodes.
	fn has_all(&self, device: &Path, nodes: &[String]) -> bool {
		(nodes.iter().any(|node| node.starts_with("/dev/input/event")) || is_only_hidraw(device))
			&& nodes.iter().all(|node| self.present.contains(node))
	}

	fn apply(&mut self, changes: Vec<Change>) {
		for change in changes {
			match change {
				Change::Exists(node) => self.consider(&node),
				Change::Deleted(node) => self.remove(&node),
				Change::Scanned => {
					let gone: Vec<String> = (self.present.iter())
						.chain(self.others_virtual.iter().flatten())
						.filter(|node| !Path::new(node).exists())
						.cloned()
						.collect();
					gone.iter().for_each(|node| self.remove(node));
				},
			}
		}
	}

	/// Add a node that is new or changed, if the sandbox gets it and it is ready, unless it is a
	/// client pad's that the remapper has, or has not answered for yet.
	fn consider(&mut self, node: &str) {
		if !device_helper::is_allowed_node(node) || !is_ready(node) {
			return;
		}
		// A node Moonshine may open now: one it could not before is handed over.
		if let Some(remapper) = &mut self.remapper {
			remapper.reported(node);
		}
		if self.present.contains(node) || self.held_back.contains(node) || !self.wants(node) {
			return;
		}
		if let Some(remapper) = &mut self.remapper
			&& let Some(index) = client_index(node, &self.tag)
			&& !remapper.arrived(&index, node)
		{
			tracing::debug!(node, index, "Held a client pad's node back for the remapper.");
			self.held_back.insert(node.to_string());
			return;
		}
		self.add(node);
	}

	/// Add a node to the sandbox.
	fn add(&mut self, node: &str) {
		self.held_back.remove(node);
		if self.present.contains(node) {
			return;
		}
		if request(&self.helper, &format!("add {node}")) {
			tracing::debug!(node, "Added a device node to the sandbox.");
			self.present.insert(node.to_string());
		}
	}

	fn remove(&mut self, node: &str) {
		// A later device can get the same name.
		if let Some(others) = &mut self.others_virtual {
			others.remove(node);
		}
		if let Some(remapper) = &mut self.remapper {
			remapper.removed(node);
		}
		self.held_back.remove(node);
		if self.present.remove(node) {
			request(&self.helper, &format!("remove {node}"));
			tracing::debug!(node, "Removed a device node from the sandbox.");
		}
	}

	/// Take what the remapper said: a pad it has leaves the sandbox, and one it does not comes in.
	/// Returns whether it named a pad of its own, whose nodes can be there already.
	fn remapper_said(&mut self) -> bool {
		let Some(remapper) = &mut self.remapper else {
			return false;
		};
		let Ok(answers) = remapper.read() else {
			return false;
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
		let named = !outputs.is_empty();
		for node in outputs {
			self.output(&node);
		}
		for (claimed, nodes) in changes {
			for node in nodes {
				if !claimed {
					self.add(&node);
					continue;
				}
				self.held_back.insert(node.clone());
				if self.present.remove(&node) {
					request(&self.helper, &format!("remove {node}"));
					tracing::debug!(
						node,
						"Removed a client pad's node from the sandbox: the remapper has the pad."
					);
				}
			}
		}
		named
	}

	/// Note a node the remapper named for a pad of its own: the sandbox gets every node of that
	/// device, those there now and those that come.
	fn output(&mut self, node: &str) {
		let Some(root) = device_of(node) else {
			tracing::warn!(node, "The remapper named a node that is no device's.");
			return;
		};
		tracing::debug!(node, root = %root.display(), "The remapper named a pad of its own.");
		self.outputs.retain(|root| root.exists());
		self.outputs.insert(root);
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

	/// With no remapper connected, the sandbox has every client pad there is; with one that has
	/// not answered for a pad in time, it has that pad.
	fn settle(&mut self) {
		let Some(remapper) = &mut self.remapper else {
			return;
		};
		let nodes: Vec<String> = if remapper.connected() {
			remapper.overdue()
		} else {
			(remapper.pads.values())
				.flat_map(|pad| pad.nodes.iter().cloned())
				.collect()
		};
		for node in nodes {
			self.add(&node);
		}
	}

	/// Whether the sandbox gets a node: the session's pads, the remapper's, the host's nodes
	/// directly in `/dev` that are not hidden, with `host_gamepads` the computer's own controllers, and with the real
	/// `/dev/uinput` the controllers that programs make there.
	fn wants(&self, node: &str) -> bool {
		let Some(sysfs) = sysfs_of(node) else {
			return false;
		};
		let input = node.strip_prefix("/dev/input/");
		if input.is_some_and(|name| !name.starts_with("event") && !name.starts_with("js")) {
			return false;
		}
		let devpath = sysfs.to_string_lossy();
		if is_own(&sysfs, &self.tag)
			|| self.is_output(&sysfs)
			|| crate::usb::belongs_to(devpath.trim_start_matches("/sys"), &self.tag)
		{
			return true;
		}
		let phys = match input {
			Some(_) => input_phys(&sysfs),
			None => hid_phys(&sysfs),
		};
		if phys.is_some_and(|phys| phys.starts_with(&self.tag)) {
			// A tag is whatever a device's maker wrote, so nothing is taken for it alone: the
			// client's pads come by Moonshine's own word, and a remapper's by the remapper's.
			return false;
		}
		match input {
			Some(_) => {
				let new = |others: &BTreeSet<String>| !others.contains(node);
				(self.host_gamepads && hostdev::is_host_gamepad(&sysfs))
					|| (self.others_virtual.as_ref().is_some_and(new) && hostdev::is_virtual_gamepad(&sysfs))
			},
			None => !hostdev::is_hidden(node.trim_start_matches("/dev/"), self.host_gamepads),
		}
	}
}

/// Whether a node is a device that Moonshine may open, so udevd has given it its group and mode.
pub(super) fn is_ready(node: &str) -> bool {
	use rustix::fs::{Access, access};

	std::fs::symlink_metadata(node)
		.is_ok_and(|metadata| metadata.file_type().is_char_device() || metadata.file_type().is_block_device())
		&& access(node, Access::READ_OK | Access::WRITE_OK).is_ok()
}

/// The sysfs folder of a node's device.
fn sysfs_of(node: &str) -> Option<PathBuf> {
	let stat = rustix::fs::stat(node).ok()?;
	let kind = match rustix::fs::FileType::from_raw_mode(stat.st_mode) {
		rustix::fs::FileType::BlockDevice => "block",
		_ => "char",
	};
	let (major, minor) = (rustix::fs::major(stat.st_rdev), rustix::fs::minor(stat.st_rdev));
	std::fs::canonicalize(format!("/sys/dev/{kind}/{major}:{minor}")).ok()
}

/// What happened in the watched folders.
#[derive(Debug, PartialEq, Eq)]
enum Change {
	/// A file is new, has another group or mode, or was there when the folder was scanned.
	Exists(String),
	Deleted(String),
	/// The folders were scanned: deletions before this can have been missed.
	Scanned,
}

/// An inotify watch on a folder of device nodes and its folder `input`.
struct Watch {
	fd: OwnedFd,
	root: String,
	/// The folder of each watch descriptor.
	folders: HashMap<i32, String>,
}

impl Watch {
	fn new(root: &str) -> io::Result<Self> {
		let mut watch = Self {
			fd: inotify::init(inotify::CreateFlags::CLOEXEC | inotify::CreateFlags::NONBLOCK)?,
			root: root.to_string(),
			folders: HashMap::new(),
		};
		watch.add(root.to_string())?;
		watch.add_input()?;
		Ok(watch)
	}

	fn add(&mut self, folder: String) -> rustix::io::Result<()> {
		use inotify::WatchFlags;

		let flags = WatchFlags::CREATE | WatchFlags::ATTRIB | WatchFlags::DELETE | WatchFlags::ONLYDIR;
		self.folders
			.insert(inotify::add_watch(&self.fd, folder.as_str(), flags)?, folder);
		Ok(())
	}

	/// Watch the folder `input`. The kernel makes it with the first input device.
	fn add_input(&mut self) -> rustix::io::Result<()> {
		match self.add(format!("{}/input", self.root)) {
			Err(rustix::io::Errno::NOENT) => Ok(()),
			result => result,
		}
	}

	/// Everything in the folders now.
	fn scan(&self) -> Vec<Change> {
		let mut changes = vec![Change::Scanned];
		for folder in [self.root.clone(), format!("{}/input", self.root)] {
			let entries = std::fs::read_dir(&folder).into_iter().flatten().flatten();
			changes.extend(entries.map(|entry| Change::Exists(entry.path().to_string_lossy().into_owned())));
		}
		changes
	}

	/// The changes since the last read.
	fn read(&mut self) -> Vec<Change> {
		let mut changes = Vec::new();
		let mut scan = false;
		let mut buffer = [MaybeUninit::<u8>::uninit(); 4096];
		let mut reader = inotify::Reader::new(&self.fd, &mut buffer);
		loop {
			let event = match reader.next() {
				Ok(event) => event,
				Err(rustix::io::Errno::INTR) => continue,
				Err(_) => break,
			};
			// The kernel dropped events.
			scan |= event.events().contains(inotify::ReadFlags::QUEUE_OVERFLOW);
			let (Some(folder), Some(name)) = (self.folders.get(&event.wd()), event.file_name()) else {
				continue;
			};
			let path = format!("{folder}/{}", name.to_string_lossy());
			if event.events().contains(inotify::ReadFlags::DELETE) {
				changes.push(Change::Deleted(path));
			} else {
				scan |= event.events().contains(inotify::ReadFlags::CREATE) && path == format!("{}/input", self.root);
				changes.push(Change::Exists(path));
			}
		}
		if scan {
			if let Err(e) = self.add_input() {
				tracing::error!("Failed to watch {}/input: {e}", self.root);
			}
			changes.extend(self.scan());
		}
		changes
	}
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
	hid_phys_of(&node.join("device"))
}

/// The nodes that the sandbox gets of a HID device.
fn hid_nodes(hid: &Path) -> Vec<String> {
	let entries = |folder: PathBuf| std::fs::read_dir(folder).into_iter().flatten().flatten();
	let name = |entry: std::fs::DirEntry| entry.file_name().to_string_lossy().into_owned();
	let hidraw = entries(hid.join("hidraw")).map(|entry| format!("/dev/{}", name(entry)));
	let inputs = entries(hid.join("input"))
		.flat_map(|input| entries(input.path()))
		.map(name)
		.filter(|name| name.starts_with("event") || name.starts_with("js"))
		.map(|name| format!("/dev/input/{name}"));
	hidraw.chain(inputs).collect()
}

/// The nodes that the sandbox gets of a pad the remapper named, by its place in sysfs (see
/// [`device_of`]): a HID device's, or an input device's own, as of one made through uinput.
fn output_nodes(root: &Path) -> Vec<String> {
	let own = (std::fs::read_dir(root).into_iter().flatten().flatten())
		.map(|entry| entry.file_name().to_string_lossy().into_owned())
		.filter(|name| name.starts_with("event") || name.starts_with("js"))
		.map(|name| format!("/dev/input/{name}"));
	hid_nodes(root).into_iter().chain(own).collect()
}

/// Whether a pad gets no input nodes: the kernel has no driver for the Steam Controller (2026).
/// Steam and SDL use its hidraw node.
fn is_only_hidraw(hid: &Path) -> bool {
	hid_property(hid, "HID_ID=").is_some_and(|id| id.split(':').nth(1) == Some(hostdev::VALVE_VENDOR))
}

/// `HID_PHYS` of a HID device's sysfs folder.
fn hid_phys_of(hid: &Path) -> Option<String> {
	hid_property(hid, "HID_PHYS=")
}

/// A line of a HID device's `uevent`, without its `name`.
fn hid_property(hid: &Path, name: &str) -> Option<String> {
	let uevent = std::fs::read_to_string(hid.join("uevent")).ok()?;
	uevent
		.lines()
		.find_map(|line| line.strip_prefix(name))
		.map(str::to_string)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn reports_new_changed_and_deleted_files_in_order() {
		let root = tempfile::tempdir().unwrap();
		let path = |name: &str| root.path().join(name).to_string_lossy().into_owned();
		std::fs::create_dir(path("input")).unwrap();
		std::fs::write(path("input/event0"), b"").unwrap();
		let mut watch = Watch::new(&root.path().to_string_lossy()).unwrap();
		assert_eq!(watch.read(), []);
		assert!(watch.scan().contains(&Change::Exists(path("input/event0"))));

		std::fs::remove_file(path("input/event0")).unwrap();
		std::fs::write(path("input/event0"), b"").unwrap();
		std::fs::write(path("hidraw0"), b"").unwrap();
		std::fs::set_permissions(path("hidraw0"), std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
		assert_eq!(
			watch.read(),
			[
				Change::Deleted(path("input/event0")),
				Change::Exists(path("input/event0")),
				Change::Exists(path("hidraw0")),
				Change::Exists(path("hidraw0")),
			]
		);
	}

	#[test]
	fn follows_the_input_folder_when_it_comes_and_goes() {
		let root = tempfile::tempdir().unwrap();
		let path = |name: &str| root.path().join(name).to_string_lossy().into_owned();
		let mut watch = Watch::new(&root.path().to_string_lossy()).unwrap();
		for _ in 0..2 {
			std::fs::create_dir(path("input")).unwrap();
			std::fs::write(path("input/event0"), b"").unwrap();
			assert!(watch.read().contains(&Change::Exists(path("input/event0"))));
			std::fs::write(path("input/event1"), b"").unwrap();
			assert_eq!(watch.read(), [Change::Exists(path("input/event1"))]);
			std::fs::remove_dir_all(path("input")).unwrap();
			assert!(watch.read().contains(&Change::Deleted(path("input/event1"))));
		}
	}

	#[test]
	fn only_devices_are_ready() {
		let root = tempfile::tempdir().unwrap();
		let link = root.path().join("null").to_string_lossy().into_owned();
		std::os::unix::fs::symlink("/dev/null", &link).unwrap();
		assert!(is_ready("/dev/null"));
		assert!(!is_ready(&link));
		assert!(!is_ready("/dev/input"));
		assert!(!is_ready("/dev/nonexistent"));
	}

	#[test]
	fn finds_the_sysfs_folder_of_a_node() {
		assert_eq!(
			sysfs_of("/dev/null"),
			Some(PathBuf::from("/sys/devices/virtual/mem/null"))
		);
	}

	#[test]
	fn a_pad_the_remapper_has_is_ready_once_every_pad_it_named_is_in_the_sandbox() {
		use crate::sandbox::remapper::{ClientPad, Remapper};

		const TAG: &str = "moonshine/1000/complete-pads/";
		let folder = tempfile::tempdir().unwrap();
		let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
		// No remapper listens there: what it said of the client's two pads is set here.
		let mut remapper = Remapper::new(
			folder.path().join("remapper.sock"),
			TAG.to_string(),
			None,
			runtime.handle().clone(),
		);
		for index in ["0", "1"] {
			let mut pad = ClientPad::default();
			pad.claimed = Some(true);
			remapper.pads.insert(index.to_string(), pad);
		}
		let (helper, _) = rustix::pipe::pipe().unwrap();
		let mut task = Task {
			tag: TAG.to_string(),
			helper,
			host_gamepads: false,
			others_virtual: None,
			present: BTreeSet::new(),
			remapper: Some(remapper),
			outputs: BTreeSet::new(),
			held_back: BTreeSet::new(),
		};
		// Claimed, with nothing named in their place.
		assert_eq!(task.complete_pads(), 0);

		// A pad of the remapper's on uhid stands in for both, once its driver made its input nodes
		// and the sandbox has them all.
		let hid = folder.path().join("0005:054C:0CE6.00F0");
		std::fs::create_dir_all(hid.join("hidraw/hidraw240")).unwrap();
		task.outputs.insert(hid.clone());
		task.present.insert("/dev/hidraw240".to_string());
		assert_eq!(task.complete_pads(), 0);
		std::fs::create_dir_all(hid.join("input/input240/event240")).unwrap();
		std::fs::create_dir_all(hid.join("input/input240/js240")).unwrap();
		task.present.insert("/dev/input/event240".to_string());
		assert_eq!(task.complete_pads(), 0);
		task.present.insert("/dev/input/js240".to_string());
		assert_eq!(task.complete_pads(), 2);

		// Another, made through uinput: every one the remapper named is waited for.
		let input = folder.path().join("input241");
		std::fs::create_dir_all(input.join("event241")).unwrap();
		task.outputs.insert(input.clone());
		assert_eq!(task.complete_pads(), 0);
		task.present.insert("/dev/input/event241".to_string());
		assert_eq!(task.complete_pads(), 2);

		// One that has gone is not.
		std::fs::remove_dir_all(&input).unwrap();
		task.present.remove("/dev/input/event241");
		assert_eq!(task.complete_pads(), 2);
	}
}
