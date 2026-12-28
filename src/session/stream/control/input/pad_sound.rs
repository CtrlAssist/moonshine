//! The sound of a DualSense that the client has on USB or Bluetooth: the actuators' waveform, the
//! pad's speaker (or headset) and its microphone.
//!
//! A game plays them in one of two ways, and both end here:
//!
//! - on the pad's sound card, which each such pad gets in the session's PipeWire
//!   ([`crate::session::stream::audio::pipewire::pad_card`]);
//! - in the output reports that Bluetooth pads take ([`super::virtual_pad`]), as GE-Proton does
//!   for a pad without a sound card.
//!
//! The client gets message [`HAPTICS_MESSAGE`] for the actuators, in blocks of 1 ms so that an
//! effect does not wait for its block to fill, and [`SPEAKER_MESSAGE`] for the speaker, each with a
//! 12-byte header and 16-bit stereo samples at 48 kHz. Its microphone comes in the same form
//! ([`MICROPHONE_MESSAGE`]), in blocks of 5 ms. A silent stream sends nothing, so that the pad goes
//! back to its ordinary rumble.
//!
//! A client that asks for DualSense PCM in its stream request's `x-ml-general.featureFlags`
//! ([`CLIENT_PCM_FEATURE`]), as Moonlight V+ does, gets the actuators in the Sunshine fork's message
//! instead, [`CLIENT_PCM_MESSAGE`], with its 28-byte header: the same samples, with the edges of a
//! stream and their time in microseconds. It gets them whether or not its pads say they play them.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use crate::session::stream::audio::pipewire::SampleRing;
use crate::session::stream::control::FeedbackCommand;

/// The capability of a client's pad that plays the actuators' waveform.
pub(crate) const HAPTICS_CAPABILITY: u16 = 0x8000;

pub(crate) const HAPTICS_MESSAGE: u16 = 0x5601;
pub(crate) const SPEAKER_MESSAGE: u16 = 0x5533;
pub(crate) const MICROPHONE_MESSAGE: u16 = 0x5534;
/// What the client's pad has open (operation 1), the pad's volumes (2), and the host's answer to
/// the former (3).
pub(crate) const AUDIO_CONTROL_MESSAGE: u16 = 0x5535;

/// The bit of a client's feature flags that asks for the actuators as [`CLIENT_PCM_MESSAGE`]
/// (moonlight-common-c's `ML_FF_DS5_HAPTICS_PCM`).
pub(crate) const CLIENT_PCM_FEATURE: u32 = 0x04;

/// The Sunshine fork's message for the actuators' samples, as Moonlight V+ reads it.
pub(crate) const CLIENT_PCM_MESSAGE: u16 = 0x550A;

/// The header of [`CLIENT_PCM_MESSAGE`], and its flags: the first block of a stream, its last.
const CLIENT_PCM_HEADER_BYTES: u16 = 28;
const CLIENT_PCM_START: u8 = 1;
const CLIENT_PCM_END: u8 = 2;

/// The client's flags in [`AUDIO_CONTROL_MESSAGE`]: it plays the speaker, it records.
const PLAYS: u8 = 1;
const RECORDS: u8 = 2;

/// Stereo frames in a block of the microphone.
pub(crate) const BLOCK: usize = 240;

/// Stereo frames in a block for the actuators: 1 ms.
pub(crate) const HAPTICS_BLOCK: usize = 48;

/// Stereo frames in a block for the speaker: 2.5 ms. ENet does not split these messages, and
/// Moonlight's packets have at most 900 bytes: 5 ms do not fit.
const SPEAKER_BLOCK: usize = 120;

const HEADER_BYTES: usize = 12;

/// The frames of silence that end a stream, before it stops sending: 20 ms.
const SILENT_FRAMES: usize = 960;

/// How long the client's report of its pad holds. It sends one each second.
const STATUS_HOLDS: Duration = Duration::from_secs(4);

/// Where the pads' sound cards go, whether they have a microphone, and how the actuators go to the
/// client.
#[derive(Clone, Debug)]
pub(crate) struct PadSoundConfig {
	/// The session's PipeWire.
	pub socket: PathBuf,
	pub microphone: bool,
	/// The client asked for the actuators as [`CLIENT_PCM_MESSAGE`] in its stream request. Set as
	/// the streams start, which is before its pads come, and again for a client that takes the
	/// session over. Shared by the pads.
	pub client_pcm: Arc<AtomicBool>,
}

/// One frame of a stream: left and right.
pub(crate) type Frame = [i16; 2];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stream {
	Haptics,
	Speaker,
}

/// The header a stream's messages have: Moonshine's own, or the Sunshine fork's
/// ([`CLIENT_PCM_MESSAGE`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wire {
	Moonshine,
	ClientPcm,
}

/// The state of a stream to the client.
#[derive(Default)]
struct Blocks {
	sequence: u32,
	pending: Vec<Frame>,
	/// Frames of silence since the last sound.
	silent: usize,
	/// The stream has sent a block since it last went silent.
	sounding: bool,
	/// When the stream started, in microseconds of the pad's clock, and its frames since.
	started_us: u64,
	frames: u64,
}

impl Blocks {
	/// Adds frames, and gives the bodies of the messages that are full, of `size` frames each.
	/// `now_us` is the pad's clock, which times a stream that starts.
	fn push(&mut self, pad: u16, size: usize, frames: &[Frame], wire: Wire, now_us: u64) -> Vec<Vec<u8>> {
		self.pending.extend_from_slice(frames);
		let mut bodies = Vec::new();
		let whole = self.pending.len() / size * size;
		for block in self.pending[..whole].chunks_exact(size) {
			self.silent = match block.iter().all(|frame| *frame == [0, 0]) {
				true => self.silent.saturating_add(size),
				false => 0,
			};
			if self.silent > SILENT_FRAMES {
				continue;
			}
			let start = !self.sounding;
			if start {
				(self.sounding, self.started_us, self.frames) = (true, now_us, 0);
			}
			// The last block sent before the silence that ends the stream.
			let end = self.silent == SILENT_FRAMES;
			let samples = block.as_flattened().iter().flat_map(|sample| sample.to_le_bytes());
			let body = match wire {
				Wire::Moonshine => {
					let mut body = Vec::with_capacity(HEADER_BYTES + size * 4);
					// Version 1, and format 1: 48 kHz, 16-bit, stereo.
					body.extend([1, 1]);
					body.extend(pad.to_le_bytes());
					body.extend(self.sequence.to_le_bytes());
					body.extend((size as u16).to_le_bytes());
					body.extend([0, 0]);
					body.extend(samples);
					body
				},
				Wire::ClientPcm => {
					let mut body = Vec::with_capacity(usize::from(CLIENT_PCM_HEADER_BYTES) + size * 4);
					let flags = if start { CLIENT_PCM_START } else { 0 } | if end { CLIENT_PCM_END } else { 0 };
					let presented_us = self.started_us + self.frames * 1_000_000 / 48_000;
					// Version 1.
					body.extend([1, flags]);
					body.extend(CLIENT_PCM_HEADER_BYTES.to_le_bytes());
					body.extend(pad.to_le_bytes());
					body.extend((size as u16).to_le_bytes());
					body.extend(self.sequence.to_le_bytes());
					body.extend(presented_us.to_le_bytes());
					body.extend(48_000u32.to_le_bytes());
					// Two channels, the actuators, of 16 bits.
					body.extend([2, 16, 0, 0]);
					body.extend(samples);
					body
				},
			};
			self.frames += size as u64;
			if end {
				self.sounding = false;
			}
			self.sequence = self.sequence.wrapping_add(1);
			bodies.push(body);
		}
		self.pending.drain(..whole);
		bodies
	}
}

/// The sound of one of the client's pads.
pub(crate) struct PadSound {
	/// The client's number for the pad.
	pad: u16,
	/// The client's pad plays the actuators' waveform now.
	haptics: AtomicBool,
	/// The client asked for the actuators as [`CLIENT_PCM_MESSAGE`] (see [`PadSoundConfig`]).
	client_pcm: Arc<AtomicBool>,
	/// The start of the pad's clock, which times the client's PCM.
	epoch: Instant,
	microphone_offered: bool,
	feedback: mpsc::Sender<FeedbackCommand>,
	/// The streams of the actuators and the speaker.
	streams: [Mutex<Blocks>; 2],
	/// What the client's pad has open, and when it said so.
	status: Mutex<(u8, Option<Instant>)>,
	microphone: Mutex<SampleRing>,
}

impl PadSound {
	pub fn new(pad: u16, config: &PadSoundConfig, feedback: mpsc::Sender<FeedbackCommand>) -> Self {
		Self {
			pad,
			haptics: AtomicBool::new(false),
			client_pcm: config.client_pcm.clone(),
			epoch: Instant::now(),
			microphone_offered: config.microphone,
			feedback,
			streams: Default::default(),
			status: Default::default(),
			microphone: Mutex::new(SampleRing::new(2, BLOCK * 2, BLOCK * 6)),
		}
	}

	/// Whether the client's pad plays the actuators' waveform.
	pub fn set_haptics(&self, plays: bool) {
		self.haptics.store(plays, Ordering::Relaxed);
	}

	/// Whether the card has a microphone.
	pub fn has_microphone(&self) -> bool {
		self.microphone_offered
	}

	/// The game plays `frames` on `stream`.
	pub fn play(&self, stream: Stream, frames: &[Frame]) {
		let client_pcm = self.client_pcm.load(Ordering::Relaxed);
		let (kind, size, wanted, wire) = match stream {
			Stream::Haptics if client_pcm => (CLIENT_PCM_MESSAGE, HAPTICS_BLOCK, true, Wire::ClientPcm),
			Stream::Haptics => (
				HAPTICS_MESSAGE,
				HAPTICS_BLOCK,
				self.haptics.load(Ordering::Relaxed),
				Wire::Moonshine,
			),
			Stream::Speaker => (SPEAKER_MESSAGE, SPEAKER_BLOCK, self.has_open(PLAYS), Wire::Moonshine),
		};
		if !wanted {
			return;
		}
		let now_us = u64::try_from(self.epoch.elapsed().as_micros()).unwrap_or(u64::MAX);
		for body in lock(&self.streams[stream as usize]).push(self.pad, size, frames, wire, now_us) {
			// Late sound is worth nothing: it is dropped when the messages wait.
			let _ = self.feedback.try_send(FeedbackCommand::Extension { kind, body });
		}
	}

	/// The game set the pad's volumes, sound route or microphone light: the two flag bytes of its
	/// output report, then the headphone, speaker and microphone volumes, the route, the light and
	/// the mute bits.
	pub fn control(&self, fields: [u8; 8]) {
		if !self.has_open(PLAYS | RECORDS) {
			return;
		}
		let mut body = vec![1, 2];
		body.extend(self.pad.to_le_bytes());
		body.extend(fields);
		let _ = self.feedback.try_send(FeedbackCommand::Extension {
			kind: AUDIO_CONTROL_MESSAGE,
			body,
		});
	}

	/// The client's report of what its pad has open. The host answers what it takes.
	pub fn set_status(&self, flags: u8) {
		let before = std::mem::replace(&mut *lock(&self.status), (flags, Some(Instant::now())));
		let accepted = PLAYS | if self.microphone_offered { flags & RECORDS } else { 0 };
		if before.0 != flags || before.1.is_none() {
			tracing::debug!(
				"Pad {}: the client has sound {flags:#x}, accepted {accepted:#x}.",
				self.pad
			);
		}
		let mut body = vec![1, 3];
		body.extend(self.pad.to_le_bytes());
		body.extend([accepted, 0, 0, 0]);
		let _ = self.feedback.try_send(FeedbackCommand::Extension {
			kind: AUDIO_CONTROL_MESSAGE,
			body,
		});
	}

	/// The pad's microphone, from the client.
	pub fn record(&self, samples: &[f32]) {
		if self.microphone_offered {
			lock(&self.microphone).push(samples);
		}
	}

	/// Fills `out` with the pad's microphone, for the game.
	pub fn read_microphone(&self, out: &mut [f32]) {
		lock(&self.microphone).pop(out);
	}

	fn has_open(&self, flags: u8) -> bool {
		let (open, at) = *lock(&self.status);
		open & flags != 0 && at.is_some_and(|at| at.elapsed() < STATUS_HOLDS)
	}
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
	mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What a client says about a pad's sound.
#[derive(Debug, PartialEq)]
pub(crate) enum PadSoundMessage {
	Status { pad: u8, flags: u8 },
	Microphone { pad: u8, samples: Vec<f32> },
}

impl PadSoundMessage {
	pub fn parse(kind: u16, body: &[u8]) -> Option<Self> {
		let pad = u8::try_from(u16::from_le_bytes([*body.get(2)?, *body.get(3)?]))
			.ok()
			.filter(|pad| *pad < 16)?;
		match (kind, body) {
			(AUDIO_CONTROL_MESSAGE, [1, 1, _, _, flags @ 0..16, 0, 0, 0]) => Some(Self::Status { pad, flags: *flags }),
			(MICROPHONE_MESSAGE, [1, 1, _, _, _, _, _, _, low, high, 0, 0, samples @ ..]) => {
				let frames = usize::from(u16::from_le_bytes([*low, *high]));
				let valid = (1..=BLOCK).contains(&frames) && samples.len() == frames * 4;
				valid.then(|| Self::Microphone {
					pad,
					samples: (samples.as_chunks::<2>().0.iter())
						.map(|sample| f32::from(i16::from_le_bytes(*sample)) / 32768.0)
						.collect(),
				})
			},
			_ => None,
		}
	}

	pub fn pad(&self) -> u8 {
		match self {
			Self::Status { pad, .. } | Self::Microphone { pad, .. } => *pad,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn next(receiver: &mut mpsc::Receiver<FeedbackCommand>) -> Option<(u16, Vec<u8>)> {
		match receiver.try_recv().ok()? {
			FeedbackCommand::Extension { kind, body } => Some((kind, body)),
			other => panic!("{other:?}"),
		}
	}

	fn config(microphone: bool) -> PadSoundConfig {
		PadSoundConfig {
			socket: PathBuf::new(),
			microphone,
			client_pcm: Default::default(),
		}
	}

	#[test]
	fn sound_goes_out_in_blocks_and_silence_ends_it() {
		let (sender, mut receiver) = mpsc::channel(64);
		let sound = PadSound::new(3, &config(false), sender);
		sound.play(Stream::Haptics, &[[258, -1]; 240]);
		assert!(next(&mut receiver).is_none());
		sound.set_haptics(true);
		sound.play(Stream::Haptics, &[[258, -1]; 60]);
		let (kind, body) = next(&mut receiver).unwrap();
		assert_eq!((kind, body.len()), (0x5601, 204));
		assert_eq!(body[..16], [1, 1, 3, 0, 0, 0, 0, 0, 48, 0, 0, 0, 2, 1, 0xff, 0xff]);
		assert!(next(&mut receiver).is_none());
		sound.play(Stream::Haptics, &[[0, 0]; 36]);
		assert_eq!(next(&mut receiver).unwrap().1[4], 1);
		// 20 ms of silence end the stream.
		sound.play(Stream::Haptics, &[[0, 0]; 48 * 50]);
		assert_eq!(std::iter::from_fn(|| next(&mut receiver)).count(), 20);
	}

	#[test]
	fn a_client_that_asked_for_pcm_gets_the_sunshine_message_with_its_edges_and_times() {
		let (sender, mut receiver) = mpsc::channel(64);
		let config = config(false);
		config.client_pcm.store(true, Ordering::Relaxed);
		// The pad doesn't say it plays the actuators: the client's asking is enough.
		let sound = PadSound::new(3, &config, sender);
		sound.play(Stream::Haptics, &[[258, -1]; 60]);
		let (kind, first) = next(&mut receiver).unwrap();
		assert_eq!((kind, first.len()), (0x550A, 28 + 48 * 4));
		// Version 1, the stream's start, the header's size, the pad, the frames, the sequence.
		assert_eq!(first[..12], [1, 1, 28, 0, 3, 0, 48, 0, 0, 0, 0, 0]);
		// 48 kHz, two channels of 16 bits, then the first sample.
		assert_eq!(first[20..32], [0x80, 0xbb, 0, 0, 2, 16, 0, 0, 2, 1, 0xff, 0xff]);
		let time = |body: &[u8]| u64::from_le_bytes(body[12..20].try_into().unwrap());

		sound.play(Stream::Haptics, &[[0, 0]; 36]);
		let (_, second) = next(&mut receiver).unwrap();
		assert_eq!((second[1], second[8]), (0, 1));
		assert_eq!(time(&second), time(&first) + 1000);

		// The last block before 20 ms of silence ends the stream, and the next sound starts one.
		sound.play(Stream::Haptics, &[[0, 0]; 48 * 50]);
		let silence: Vec<_> = std::iter::from_fn(|| next(&mut receiver)).collect();
		assert_eq!(silence.len(), 20);
		assert!(silence[..19].iter().all(|(_, body)| body[1] == 0));
		assert_eq!(silence[19].1[1], 2);
		sound.play(Stream::Haptics, &[[1, 1]; 48]);
		assert_eq!(next(&mut receiver).unwrap().1[1], 1);
	}

	#[test]
	fn the_speaker_plays_while_the_client_has_it_open() {
		let (sender, mut receiver) = mpsc::channel(64);
		let sound = PadSound::new(1, &config(true), sender);
		sound.play(Stream::Speaker, &[[1, 1]; 240]);
		sound.play(Stream::Haptics, &[[1, 1]; 240]);
		assert!(next(&mut receiver).is_none());
		sound.set_status(3);
		assert_eq!(next(&mut receiver), Some((0x5535, vec![1, 3, 1, 0, 3, 0, 0, 0])));
		sound.play(Stream::Speaker, &[[1, 1]; 240]);
		for _ in 0..2 {
			let (kind, body) = next(&mut receiver).unwrap();
			assert_eq!((kind, body.len()), (0x5533, 492));
		}
		sound.control([0x20, 0, 0, 100, 0, 0, 0, 0]);
		assert_eq!(
			next(&mut receiver),
			Some((0x5535, vec![1, 2, 1, 0, 0x20, 0, 0, 100, 0, 0, 0, 0]))
		);
	}

	#[test]
	fn the_clients_messages_are_checked() {
		let status = PadSoundMessage::parse(0x5535, &[1, 1, 2, 0, 5, 0, 0, 0]);
		assert_eq!(status, Some(PadSoundMessage::Status { pad: 2, flags: 5 }));
		assert_eq!(PadSoundMessage::parse(0x5535, &[1, 1, 16, 0, 5, 0, 0, 0]), None);
		assert_eq!(PadSoundMessage::parse(0x5535, &[1, 1, 2, 0, 16, 0, 0, 0]), None);
		let microphone = [1, 1, 2, 0, 9, 0, 0, 0, 1, 0, 0, 0, 0, 0x40, 0, 0xc0];
		assert_eq!(
			PadSoundMessage::parse(0x5534, &microphone),
			Some(PadSoundMessage::Microphone {
				pad: 2,
				samples: vec![0.5, -0.5]
			})
		);
		assert_eq!(PadSoundMessage::parse(0x5534, &microphone[..15]), None);
	}
}
