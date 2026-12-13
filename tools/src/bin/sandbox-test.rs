//! Test the sandbox without a GPU: run a command in a sandbox, add an Xbox and a DualSense test
//! pad after a delay, and remove them again.
//!
//! ```sh
//! moonshine-sandbox-test --add-after 2 --remove-after 6 -- sh -c 'ls /dev/input; sleep 10'
//! ```

use std::time::Duration;

use clap::Parser;

#[derive(Parser)]
struct Args {
	/// Seconds after the start to add the test pads.
	#[arg(long, default_value_t = 2)]
	add_after: u64,

	/// Seconds after the add to remove the test pads.
	#[arg(long, default_value_t = 6)]
	remove_after: u64,

	/// The session's name, which its tag has after the user.
	#[arg(long, default_value = SESSION)]
	session: String,

	/// A FIFO to take `add <index> [gyro] [touch]` and `remove <index>` from: pads made in this process,
	/// as the server makes a client's.
	#[arg(long)]
	control: Option<std::path::PathBuf>,

	/// Do not create test pads.
	#[arg(long)]
	no_pads: bool,

	/// Also give the sandbox the computer's own controllers (`host_gamepads = true`).
	#[arg(long)]
	host_gamepads: bool,

	/// Keep the client's own pads out of the sandbox (`withhold_client_gamepads = true`).
	#[arg(long)]
	withhold_client_pads: bool,

	/// The socket of a remapper on the host, asked which of the client's pads it has
	/// (`remapper = "<path>"`).
	#[arg(long)]
	remapper: Option<std::path::PathBuf>,

	/// Add Moonshine's `steamos-session-select` first in `PATH` (`steam_integration = true`).
	#[arg(long)]
	steam_integration: bool,

	/// A pre command (a shell command line). Can be given more than once.
	#[arg(long)]
	pre: Vec<String>,

	/// A post command (a shell command line). Can be given more than once.
	#[arg(long)]
	post: Vec<String>,

	/// The command to run in the sandbox.
	#[arg(trailing_var_arg = true, required = true)]
	command: Vec<String>,
}

const SESSION: &str = "moonshine-sandbox-test";

fn main() -> std::process::ExitCode {
	// The sandbox's helper processes are this binary too (see `moonshine::sandbox`).
	moonshine::sandbox::run_helper_if_requested();

	tracing_subscriber::fmt()
		.with_env_filter(
			tracing_subscriber::EnvFilter::try_from_env("MOONSHINE_LOG")
				.unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
		)
		.init();
	let args = Args::parse();

	if !args.no_pads {
		let (add, remove) = (args.add_after, args.remove_after);
		let session = args.session.clone();
		// The pads live on a thread of their own, which removes them after a while.
		std::thread::spawn(move || {
			std::thread::sleep(Duration::from_secs(add));
			let pads: Vec<_> = [false, true]
				.into_iter()
				.enumerate()
				.filter_map(|(index, playstation)| {
					moonshine::sandbox::TestGamepad::new(&session, index as u8, playstation)
						.map_err(|e| tracing::warn!(playstation, "Failed to create a test pad: {e}"))
						.ok()
				})
				.collect();
			tracing::info!("Created {} test pads.", pads.len());
			std::thread::sleep(Duration::from_secs(remove));
			drop(pads);
			tracing::info!("Removed the test pads.");
		});
	}

	// Pads made here, in the process whose sandbox they are for, as the server makes a client's:
	// told to by lines written to a FIFO, `add <index> [gyro] [touch]` and `remove <index>`. What a
	// program sends a pad is printed, `feedback <index>: ...`.
	if let Some(control) = args.control.clone() {
		let session = args.session.clone();
		std::thread::spawn(move || {
			use std::io::BufRead;
			// Opened for writing too, so that reading never ends as a writer closes.
			let fifo = std::fs::OpenOptions::new()
				.read(true)
				.write(true)
				.open(&control)
				.expect("the control FIFO");
			let mut pads = std::collections::BTreeMap::new();
			for line in std::io::BufReader::new(fifo).lines().map_while(Result::ok) {
				let mut words = line.split_whitespace();
				let (Some(word), Some(Ok(index))) = (words.next(), words.next().map(str::parse::<u8>)) else {
					continue;
				};
				match word {
					"add" => {
						let asked: Vec<&str> = words.collect();
						let (gyro, touch) = (asked.contains(&"gyro"), asked.contains(&"touch"));
						let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
						pads.insert(index, stop.clone());
						let session = session.clone();
						// The pad lives on a thread of its own, which presses a button every second and,
						// when asked, turns after a rest and taps its touchpad.
						std::thread::spawn(move || {
							let pad = match moonshine::sandbox::TestGamepad::new(&session, index, true) {
								Ok(pad) => pad,
								Err(e) => return println!("failed {index}: {e}"),
							};
							println!("nodes {index}: {}", pad.nodes().join(" "));
							let start = std::time::Instant::now();
							let mut tick = 0u64;
							while !stop.load(std::sync::atomic::Ordering::Relaxed) {
								let buttons = if tick.is_multiple_of(2) { 0x1000 } else { 0 };
								let turning = gyro && start.elapsed() > Duration::from_secs(14);
								pad.set(buttons, [(0, 0); 2], (0, 0), None, turning.then_some([0.0, 90.0, 0.0]));
								if touch {
									let place = if tick.is_multiple_of(4) { (0.3, 0.6) } else { (0.7, 0.4) };
									pad.touch(tick.is_multiple_of(2).then_some(place));
								}
								for sent in pad.feedback() {
									println!("feedback {index}: {sent}");
								}
								tick += 1;
								std::thread::sleep(Duration::from_millis(500));
							}
							drop(pad);
							println!("removed {index}");
						});
					},
					"remove" => {
						if let Some(stop) = pads.remove(&index) {
							stop.store(true, std::sync::atomic::Ordering::Relaxed);
						}
					},
					_ => {},
				}
			}
		});
	}

	let runtime = tokio::runtime::Builder::new_multi_thread()
		.enable_all()
		.build()
		.expect("tokio runtime");
	let shell = |lines: &[String]| -> Vec<Vec<String>> {
		lines
			.iter()
			.map(|line| vec!["sh".to_string(), "-c".to_string(), line.clone()])
			.collect()
	};
	let (pre, post) = (shell(&args.pre), shell(&args.post));
	match runtime.block_on(moonshine::sandbox::run_test_sandbox(
		moonshine::sandbox::SandboxConfig {
			withhold_client_gamepads: args.withhold_client_pads,
			remapper: args.remapper.clone(),
			..Default::default()
		},
		&args.session,
		&args.command,
		args.host_gamepads,
		args.steam_integration,
		&pre,
		&post,
	)) {
		Ok(()) => std::process::ExitCode::SUCCESS,
		Err(()) => std::process::ExitCode::FAILURE,
	}
}
