//! Runs what a session has that needs no GPU and no client, as the server runs it, from the
//! server's own configuration file: see `moonshine::session::run_test_session`.

use std::path::PathBuf;

use clap::Parser;

#[derive(Parser)]
struct Args {
	/// The server's configuration file.
	config: PathBuf,

	/// The title of the application to launch.
	#[arg(long)]
	application: String,

	/// The session's name. The server's is `moonshine`.
	#[arg(long, default_value = "moonshine")]
	session: String,

	/// A FIFO to take the client's part from, line by line.
	#[arg(long)]
	control: PathBuf,
}

fn main() -> std::process::ExitCode {
	moonshine::sandbox::run_helper_if_requested();
	tracing_subscriber::fmt()
		.with_env_filter(
			tracing_subscriber::EnvFilter::try_from_env("MOONSHINE_LOG")
				.unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
		)
		.init();
	let args = Args::parse();
	let Ok(config) = moonshine::config::Config::read_from_file(&args.config) else {
		return std::process::ExitCode::FAILURE;
	};
	let runtime = tokio::runtime::Builder::new_multi_thread()
		.enable_all()
		.build()
		.expect("tokio runtime");
	match runtime.block_on(moonshine::session::run_test_session(
		config,
		&args.application,
		&args.session,
		&args.control,
	)) {
		Ok(()) => std::process::ExitCode::SUCCESS,
		Err(()) => std::process::ExitCode::FAILURE,
	}
}
