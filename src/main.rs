mod command;
mod console_ext;
mod ffmpeg;
mod ffprobe;
mod float;
mod log;
mod process;
mod sample;
mod score_stream;
mod temporary;
#[cfg(test)]
mod test_support;
mod vmaf;
mod xpsnr;

use anyhow::anyhow;
use clap::Parser;
use futures_util::FutureExt;
use tokio::signal;
use tracing_subscriber::{EnvFilter, fmt};

const FAILURE_EXIT_CODE: i32 = 1;

#[derive(Parser)]
#[command(version, about)]
enum Command {
    SampleEncode(command::sample_encode::Args),
    Vmaf(command::vmaf::Args),
    Xpsnr(command::xpsnr::Args),
    Encode(command::encode::Args),
    CrfSearch(command::crf_search::CommandArgs),
    AutoEncode(command::auto_encode::Args),
    Worker(command::worker::Args),
    PrintCompletions(command::print_completions::Args),
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("install rustls crypto provider");

    let default_filter = if cfg!(debug_assertions) {
        "ab_av1=debug"
    } else {
        "ab_av1=info"
    };
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    fmt().with_env_filter(filter).init();

    let action = Command::parse();
    let keep = action.keep_temp_files();
    let is_worker = matches!(action, Command::Worker(_));
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(None);

    let local = tokio::task::LocalSet::new();
    let command = local.run_until(match action {
        Command::SampleEncode(args) => {
            command::sample_encode(command::sample_encode::SampleEncodeConfig::from(args))
                .boxed_local()
        }
        Command::Vmaf(args) => command::vmaf(args.into()).boxed_local(),
        Command::Xpsnr(args) => command::xpsnr(args.into()).boxed_local(),
        Command::Encode(args) => {
            command::encode(command::encode::EncodeConfig::from(args)).boxed_local()
        }
        Command::CrfSearch(args) => {
            command::crf_search(command::crf_search::CommandConfig::from(args)).boxed_local()
        }
        Command::AutoEncode(args) => {
            command::auto_encode(command::auto_encode::AutoEncodeConfig::from(args)).boxed_local()
        }
        Command::Worker(args) => async move {
            let config = command::worker::WorkerConfig::try_from(args)?;
            command::worker(config, shutdown_rx).await
        }
        .boxed_local(),
        Command::PrintCompletions(args) => return command::print_completions(args.into()),
    });

    let out = if is_worker {
        tokio::pin!(command);
        tokio::select! {
            r = &mut command => r,
            reason = shutdown_signal(true) => {
                let _ = shutdown_tx.send(Some(reason));
                let _ = shutdown_outcome(true, reason);
                tokio::select! {
                    r = &mut command => r,
                    second = shutdown_signal(true) => {
                        tracing::warn!(signal = second, "second shutdown signal received; forcing exit");
                        Ok(())
                    }
                }
            }
        }
    } else {
        tokio::select! {
            r = command => r,
            reason = shutdown_signal(false) => shutdown_outcome(false, reason),
        }
    };
    drop(local);

    // Final cleanup. Samples are already deleted (if wished by the user) during `command::sample_encode::run`.
    temporary::clean(keep).await;

    if let Err(err) = out {
        eprintln!("Error: {err}");
        std::process::exit(FAILURE_EXIT_CODE);
    }
}

async fn shutdown_signal(is_worker: bool) -> &'static str {
    #[cfg(unix)]
    if is_worker {
        let mut sigterm =
            signal::unix::signal(signal::unix::SignalKind::terminate()).ok();
        return tokio::select! {
            _ = signal::ctrl_c() => "SIGINT",
            _ = async {
                match sigterm.as_mut() {
                    Some(stream) => {
                        stream.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            } => "SIGTERM",
        };
    }

    let _ = is_worker;
    let _ = signal::ctrl_c().await;
    "ctrl_c"
}

fn shutdown_outcome(is_worker: bool, reason: &str) -> anyhow::Result<()> {
    if is_worker {
        tracing::info!(signal = reason, "worker shutting down cleanly");
        Ok(())
    } else {
        Err(anyhow!("{reason}"))
    }
}

impl Command {
    /// This decides what commands will keep temp files.
    ///
    /// # Important
    ///
    /// Add commands using the sample sub-args here referencing the `keep` flag,
    /// or the temp files will be removed anyways.
    fn keep_temp_files(&self) -> bool {
        match self {
            Self::SampleEncode(args) => args.sample.keep,
            Self::CrfSearch(args) => args.search.sample.keep,
            Self::AutoEncode(args) => args.search.sample.keep,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_shutdown_signal_returns_ok() {
        assert!(shutdown_outcome(true, "SIGINT").is_ok());
        assert!(shutdown_outcome(true, "SIGTERM").is_ok());
    }

    #[test]
    fn non_worker_shutdown_signal_returns_ctrl_c_error() {
        let err = shutdown_outcome(false, "ctrl_c").expect_err("non-worker ctrl_c must fail");
        assert_eq!(err.to_string(), "ctrl_c");
    }

    #[test]
    fn command_parse_routes_sample_encode_subcommand() {
        let command = Command::try_parse_from([
            "ab-av1",
            "sample-encode",
            "--input",
            "input.mkv",
            "--crf",
            "30",
        ])
        .expect("parse sample-encode command");

        match command {
            Command::SampleEncode(args) => {
                assert!(!args.sample.keep);
                assert_eq!(args.args.input, std::path::Path::new("input.mkv"));
            }
            _ => panic!("expected sample-encode command"),
        }
    }

    #[test]
    fn command_parse_routes_print_completions_subcommand() {
        let command = Command::try_parse_from(["ab-av1", "print-completions", "bash"])
            .expect("parse print-completions command");

        match command {
            Command::Worker(_) => {}
            Command::PrintCompletions(_) => {}
            _ => panic!("expected print-completions command"),
        }
    }
}
