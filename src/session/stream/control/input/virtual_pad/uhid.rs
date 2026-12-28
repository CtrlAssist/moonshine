//! The uhid transport: a HID device that this process implements, through `/dev/uhid`.
//!
//! The kernel exchanges `struct uhid_event` (`linux/uhid.h`, packed, native endian) with
//! plain `read` and `write` calls, so this module builds and parses the events as byte buffers at
//! fixed offsets and needs no `unsafe`.

use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};

use rustix::fs::{Mode, OFlags};

/// The size of `struct uhid_event`: the event type and the union, whose largest member is
/// `uhid_create2_req`. The union is padded to 8 bytes (the legacy request holds a pointer).
pub(super) const EVENT_SIZE: usize = 4 + CREATE2_SIZE.next_multiple_of(8);

/// The largest report that one event can carry (`UHID_DATA_MAX`).
pub(super) const DATA_MAX: usize = 4096;

const CREATE2_SIZE: usize = 128 + 64 + 64 + 2 + 2 + 4 + 4 + 4 + 4 + DATA_MAX;

// Event types (`enum uhid_event_type`).
const DESTROY: u32 = 1;
const START: u32 = 2;
const STOP: u32 = 3;
const OPEN: u32 = 4;
const CLOSE: u32 = 5;
const OUTPUT: u32 = 6;
const GET_REPORT: u32 = 9;
const GET_REPORT_REPLY: u32 = 10;
const CREATE2: u32 = 11;
const INPUT2: u32 = 12;
const SET_REPORT: u32 = 13;
const SET_REPORT_REPLY: u32 = 14;

/// `BUS_USB` from `linux/input.h`.
pub(super) const BUS_USB: u16 = 0x03;
/// `BUS_BLUETOOTH` from `linux/input.h`.
pub(super) const BUS_BLUETOOTH: u16 = 0x05;

/// What the kernel needs to create a device.
#[derive(Clone, Debug)]
pub(super) struct DeviceInfo<'a> {
	pub name: &'a str,
	pub phys: &'a str,
	pub uniq: &'a str,
	pub bus: u16,
	pub vendor: u32,
	pub product: u32,
	pub version: u32,
	pub descriptor: &'a [u8],
}

/// An event from the kernel.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Event {
	Start,
	Stop,
	Open,
	Close,
	/// An output report (`hid_hw_output_report` or `hid_hw_raw_request` of an output report).
	Output(Vec<u8>),
	/// A request for a feature report: answer with [`get_report_reply`].
	GetReport {
		id: u32,
		number: u8,
	},
	/// A feature or output report the driver sets: answer with [`set_report_reply`].
	SetReport {
		id: u32,
		number: u8,
		data: Vec<u8>,
	},
	/// An event this module does not handle.
	Other(u32),
}

/// Open `/dev/uhid`. Each open file is one device.
pub(super) fn open() -> std::io::Result<OwnedFd> {
	Ok(rustix::fs::open(
		"/dev/uhid",
		OFlags::RDWR | OFlags::CLOEXEC | OFlags::NONBLOCK,
		Mode::empty(),
	)?)
}

/// Write one event. The kernel takes an event in one `write`.
pub(super) fn write(fd: &OwnedFd, event: &[u8]) -> std::io::Result<()> {
	let written = rustix::io::write(fd, event)?;
	if written != event.len() {
		return Err(std::io::Error::other("short write to /dev/uhid"));
	}
	Ok(())
}

/// Read one event, or `None` if no event is waiting.
pub(super) fn read(fd: &OwnedFd) -> std::io::Result<Option<Event>> {
	let mut buffer = vec![0u8; EVENT_SIZE];
	match rustix::io::read(fd, &mut buffer) {
		Ok(n) => Ok(Some(parse(&buffer[..n]))),
		Err(rustix::io::Errno::AGAIN) => Ok(None),
		Err(e) => Err(e.into()),
	}
}

fn put(buffer: &mut [u8], offset: usize, bytes: &[u8]) {
	buffer[offset..offset + bytes.len()].copy_from_slice(bytes);
}

/// Copy a string into a fixed, NUL-terminated field.
fn put_str(buffer: &mut [u8], offset: usize, size: usize, value: &str) {
	let bytes = value.as_bytes();
	let len = bytes.len().min(size - 1);
	put(buffer, offset, &bytes[..len]);
}

fn event(kind: u32) -> Vec<u8> {
	let mut buffer = vec![0u8; EVENT_SIZE];
	put(&mut buffer, 0, &kind.to_ne_bytes());
	buffer
}

/// `UHID_CREATE2`.
pub(super) fn create2(info: &DeviceInfo) -> Vec<u8> {
	let mut buffer = event(CREATE2);
	put_str(&mut buffer, 4, 128, info.name);
	put_str(&mut buffer, 132, 64, info.phys);
	put_str(&mut buffer, 196, 64, info.uniq);
	let descriptor = &info.descriptor[..info.descriptor.len().min(DATA_MAX)];
	put(&mut buffer, 260, &(descriptor.len() as u16).to_ne_bytes());
	put(&mut buffer, 262, &info.bus.to_ne_bytes());
	put(&mut buffer, 264, &info.vendor.to_ne_bytes());
	put(&mut buffer, 268, &info.product.to_ne_bytes());
	put(&mut buffer, 272, &info.version.to_ne_bytes());
	// Country (276) stays 0.
	put(&mut buffer, 280, descriptor);
	buffer
}

/// `UHID_DESTROY`.
pub(super) fn destroy() -> Vec<u8> {
	event(DESTROY)
}

/// `UHID_INPUT2` with an input report.
pub(super) fn input2(report: &[u8]) -> Vec<u8> {
	let report = &report[..report.len().min(DATA_MAX)];
	let mut buffer = event(INPUT2);
	put(&mut buffer, 4, &(report.len() as u16).to_ne_bytes());
	put(&mut buffer, 6, report);
	buffer
}

/// `UHID_GET_REPORT_REPLY`: the report, or an errno.
pub(super) fn get_report_reply(id: u32, report: Result<&[u8], u16>) -> Vec<u8> {
	let mut buffer = event(GET_REPORT_REPLY);
	put(&mut buffer, 4, &id.to_ne_bytes());
	match report {
		Ok(report) => {
			let report = &report[..report.len().min(DATA_MAX)];
			put(&mut buffer, 10, &(report.len() as u16).to_ne_bytes());
			put(&mut buffer, 12, report);
		},
		Err(errno) => put(&mut buffer, 8, &errno.to_ne_bytes()),
	}
	buffer
}

/// `UHID_SET_REPORT_REPLY`.
pub(super) fn set_report_reply(id: u32, errno: u16) -> Vec<u8> {
	let mut buffer = event(SET_REPORT_REPLY);
	put(&mut buffer, 4, &id.to_ne_bytes());
	put(&mut buffer, 8, &errno.to_ne_bytes());
	buffer
}

fn u16_at(buffer: &[u8], offset: usize) -> u16 {
	buffer
		.get(offset..offset + 2)
		.map_or(0, |b| u16::from_ne_bytes([b[0], b[1]]))
}

fn u32_at(buffer: &[u8], offset: usize) -> u32 {
	buffer
		.get(offset..offset + 4)
		.map_or(0, |b| u32::from_ne_bytes([b[0], b[1], b[2], b[3]]))
}

fn data_at(buffer: &[u8], offset: usize, size: u16) -> Vec<u8> {
	let size = usize::from(size).min(DATA_MAX);
	let end = (offset + size).min(buffer.len());
	buffer.get(offset..end).map(<[u8]>::to_vec).unwrap_or_default()
}

/// Parse an event that the kernel sent.
pub(super) fn parse(buffer: &[u8]) -> Event {
	let kind = u32_at(buffer, 0);
	match kind {
		START => Event::Start,
		STOP => Event::Stop,
		OPEN => Event::Open,
		CLOSE => Event::Close,
		// struct uhid_output_req { data[4096]; u16 size; u8 rtype; }
		OUTPUT => Event::Output(data_at(buffer, 4, u16_at(buffer, 4 + DATA_MAX))),
		// struct uhid_get_report_req { u32 id; u8 rnum; u8 rtype; }
		GET_REPORT => Event::GetReport {
			id: u32_at(buffer, 4),
			number: buffer.get(8).copied().unwrap_or(0),
		},
		// struct uhid_set_report_req { u32 id; u8 rnum; u8 rtype; u16 size; data[4096]; }
		SET_REPORT => Event::SetReport {
			id: u32_at(buffer, 4),
			number: buffer.get(8).copied().unwrap_or(0),
			data: data_at(buffer, 12, u16_at(buffer, 10)),
		},
		other => Event::Other(other),
	}
}

/// Where the kernel puts the uhid devices.
const DEVICES: &str = "/sys/devices/virtual/misc/uhid";

/// The nodes of the uhid device whose `phys` is `phys`: its `hidraw` node and the event and
/// joystick nodes of every input device that a driver made for it, with those of the client HID
/// device `hid-steam` makes beside a Steam Controller. None while another uhid device has that
/// `phys` too: whoever may open `/dev/uhid` can give a device any `phys`, a pad's too, and the
/// sandbox takes these nodes as the session's own.
pub(super) fn nodes(phys: &str) -> Vec<String> {
	nodes_in(Path::new(DEVICES), phys)
}

/// [`nodes`], of the uhid devices in the folder `devices`.
fn nodes_in(devices: &Path, phys: &str) -> Vec<String> {
	let mut pads = Vec::new();
	let mut clients = Vec::new();
	for path in children(devices) {
		let Ok(uevent) = std::fs::read_to_string(path.join("uevent")) else {
			continue;
		};
		if !uevent.lines().any(|line| line.strip_prefix("HID_PHYS=") == Some(phys)) {
			continue;
		}
		if is_steam_client(&uevent) {
			clients.push(path);
		} else {
			pads.push(path);
		}
	}
	let [pad] = pads.as_slice() else {
		if pads.len() > 1 {
			tracing::warn!(
				phys,
				devices = ?pads,
				"More than one device has the pad's phys: none is taken for the pad."
			);
		}
		return Vec::new();
	};
	let mut nodes = Vec::new();
	for path in std::iter::once(pad).chain(&clients) {
		nodes.extend(
			children(&path.join("hidraw"))
				.into_iter()
				.filter_map(|p| node_name(&p, "hidraw")),
		);
		for input in children(&path.join("input")) {
			for child in children(&input) {
				nodes.extend(node_name(&child, "event").or_else(|| node_name(&child, "js")));
			}
		}
	}
	nodes.sort();
	nodes
}

/// Whether a HID device is the client HID device the kernel's `hid-steam` makes beside a Steam
/// Controller it binds, with the pad's `phys` and its raw node. It is in the driver's group,
/// `HID_GROUP_STEAM`, which the HID core never gives a device that uhid made.
fn is_steam_client(uevent: &str) -> bool {
	uevent
		.lines()
		.any(|line| line.strip_prefix("MODALIAS=hid:b").and_then(|rest| rest.get(4..9)) == Some("g0103"))
}

fn children(path: &Path) -> Vec<PathBuf> {
	std::fs::read_dir(path)
		.map(|entries| entries.flatten().map(|e| e.path()).collect())
		.unwrap_or_default()
}

fn node_name(path: &Path, prefix: &str) -> Option<String> {
	let name = path.file_name()?.to_str()?;
	if !name.starts_with(prefix) {
		return None;
	}
	Some(match prefix {
		"hidraw" => format!("/dev/{name}"),
		_ => format!("/dev/input/{name}"),
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn event_size_matches_the_kernel() {
		// sizeof(struct uhid_event) on Linux.
		assert_eq!(EVENT_SIZE, 4380);
	}

	#[test]
	fn create2_puts_fields_at_their_offsets() {
		let info = DeviceInfo {
			name: "pad",
			phys: "moonshine/x/0",
			uniq: "00:11:22:33:00:00",
			bus: BUS_BLUETOOTH,
			vendor: 0x054c,
			product: 0x0ce6,
			version: 0x8111,
			descriptor: &[0x05, 0x01, 0xc0],
		};
		let buffer = create2(&info);
		assert_eq!(buffer.len(), EVENT_SIZE);
		assert_eq!(&buffer[0..4], &11u32.to_ne_bytes());
		assert_eq!(&buffer[4..8], b"pad\0");
		assert_eq!(&buffer[132..146], b"moonshine/x/0\0");
		assert_eq!(&buffer[196..214], b"00:11:22:33:00:00\0");
		assert_eq!(&buffer[260..262], &3u16.to_ne_bytes());
		assert_eq!(&buffer[262..264], &5u16.to_ne_bytes());
		assert_eq!(&buffer[264..268], &0x054cu32.to_ne_bytes());
		assert_eq!(&buffer[268..272], &0x0ce6u32.to_ne_bytes());
		assert_eq!(&buffer[272..276], &0x8111u32.to_ne_bytes());
		assert_eq!(&buffer[276..280], &[0, 0, 0, 0]);
		assert_eq!(&buffer[280..284], &[0x05, 0x01, 0xc0, 0x00]);
	}

	#[test]
	fn input2_and_replies() {
		let buffer = input2(&[0x31, 0x00, 0x80]);
		assert_eq!(&buffer[0..9], &[12, 0, 0, 0, 3, 0, 0x31, 0x00, 0x80]);

		let buffer = get_report_reply(7, Ok(&[0x05, 0xaa]));
		assert_eq!(&buffer[0..14], &[10, 0, 0, 0, 7, 0, 0, 0, 0, 0, 2, 0, 0x05, 0xaa]);
		let buffer = get_report_reply(8, Err(22));
		assert_eq!(&buffer[0..12], &[10, 0, 0, 0, 8, 0, 0, 0, 22, 0, 0, 0]);

		let buffer = set_report_reply(9, 0);
		assert_eq!(&buffer[0..10], &[14, 0, 0, 0, 9, 0, 0, 0, 0, 0]);
	}

	#[test]
	fn parses_kernel_events() {
		let mut buffer = vec![0u8; EVENT_SIZE];
		buffer[0] = 6;
		buffer[4..7].copy_from_slice(&[0x02, 0x01, 0x02]);
		buffer[4 + DATA_MAX..4 + DATA_MAX + 2].copy_from_slice(&3u16.to_ne_bytes());
		assert_eq!(parse(&buffer), Event::Output(vec![0x02, 0x01, 0x02]));

		let mut buffer = vec![0u8; EVENT_SIZE];
		buffer[0] = 9;
		buffer[4..8].copy_from_slice(&42u32.to_ne_bytes());
		buffer[8] = 0x05;
		assert_eq!(parse(&buffer), Event::GetReport { id: 42, number: 0x05 });

		let mut buffer = vec![0u8; EVENT_SIZE];
		buffer[0] = 13;
		buffer[4..8].copy_from_slice(&3u32.to_ne_bytes());
		buffer[8] = 0x01;
		buffer[10..12].copy_from_slice(&2u16.to_ne_bytes());
		buffer[12..14].copy_from_slice(&[0x01, 0x30]);
		assert_eq!(
			parse(&buffer),
			Event::SetReport {
				id: 3,
				number: 1,
				data: vec![0x01, 0x30]
			}
		);

		assert_eq!(parse(&2u32.to_ne_bytes()), Event::Start);
		assert_eq!(parse(&4u32.to_ne_bytes()), Event::Open);
	}

	/// A uhid device in `devices` as the kernel has it, with `phys`, a raw node, and an input
	/// device with an event and a joystick node, all numbered `number`.
	fn device(devices: &Path, number: u32, phys: &str) {
		let device = devices.join(format!("0005:054C:0CE6.{number:04X}"));
		std::fs::create_dir_all(device.join(format!("hidraw/hidraw{number}"))).unwrap();
		for node in ["event", "js"] {
			std::fs::create_dir_all(device.join(format!("input/input{number}/{node}{number}"))).unwrap();
		}
		let uevent = format!("DRIVER=playstation\nHID_ID=0005:0000054C:00000CE6\nHID_PHYS={phys}\n");
		std::fs::write(device.join("uevent"), uevent).unwrap();
	}

	#[test]
	fn a_pads_nodes_are_those_of_the_one_device_with_its_phys() {
		let devices = tempfile::tempdir().unwrap();
		// The uhid device's own files are no device of it.
		std::fs::write(devices.path().join("uevent"), "MAJOR=10\nMINOR=239\nDEVNAME=uhid\n").unwrap();
		device(devices.path(), 1, "moonshine/1000/test/1");
		device(devices.path(), 2, "moonshine/1000/test/10");
		assert_eq!(
			nodes_in(devices.path(), "moonshine/1000/test/1"),
			["/dev/hidraw1", "/dev/input/event1", "/dev/input/js1"]
		);
		assert!(nodes_in(devices.path(), "moonshine/1000/test/2").is_empty());
	}

	#[test]
	fn no_device_is_taken_for_a_pad_while_another_has_its_phys_too() {
		let devices = tempfile::tempdir().unwrap();
		device(devices.path(), 1, "moonshine/1000/test/1");
		device(devices.path(), 2, "moonshine/1000/test/2");
		// Any program that may open `/dev/uhid` can give a device a pad's `phys`.
		device(devices.path(), 3, "moonshine/1000/test/1");
		assert!(nodes_in(devices.path(), "moonshine/1000/test/1").is_empty());
		assert_eq!(
			nodes_in(devices.path(), "moonshine/1000/test/2"),
			["/dev/hidraw2", "/dev/input/event2", "/dev/input/js2"]
		);
	}

	/// A Steam Controller as `hid-steam` binds it: the pad's own HID device, with its input
	/// devices and no raw node, and beside it, with the same `phys`, the client HID device in the
	/// driver's group, with the raw node.
	fn steam_controller(devices: &Path, number: u32, phys: &str) {
		let pad = devices.join(format!("0003:28DE:1302.{number:04X}"));
		for node in ["event", "js"] {
			std::fs::create_dir_all(pad.join(format!("input/input{number}/{node}{number}"))).unwrap();
		}
		let uevent = format!("DRIVER=hid-steam\nHID_PHYS={phys}\nMODALIAS=hid:b0003g0001v000028DEp00001302\n");
		std::fs::write(pad.join("uevent"), uevent).unwrap();
		let client = devices.join(format!("0003:28DE:1302.{:04X}", number + 1));
		std::fs::create_dir_all(client.join(format!("hidraw/hidraw{number}"))).unwrap();
		let uevent = format!("DRIVER=hid-steam\nHID_PHYS={phys}\nMODALIAS=hid:b0003g0103v000028DEp00001302\n");
		std::fs::write(client.join("uevent"), uevent).unwrap();
	}

	#[test]
	fn a_steam_controllers_nodes_are_its_own_and_its_client_devices() {
		let devices = tempfile::tempdir().unwrap();
		steam_controller(devices.path(), 4, "moonshine/1000/test/0");
		assert_eq!(
			nodes_in(devices.path(), "moonshine/1000/test/0"),
			["/dev/hidraw4", "/dev/input/event4", "/dev/input/js4"]
		);
		// A device another program made with the pad's `phys` is no client of it.
		device(devices.path(), 9, "moonshine/1000/test/0");
		assert!(nodes_in(devices.path(), "moonshine/1000/test/0").is_empty());
	}
}
