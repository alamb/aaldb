mod context;
mod repl;
mod trace;

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about, args_conflicts_with_subcommands = true)]
struct Cli {
    /// Run SQL and exit (repeatable)
    #[arg(short = 'c', value_name = "SQL", conflicts_with = "file")]
    commands: Vec<String>,
    /// Run a SQL file and exit
    #[arg(short = 'f', value_name = "FILE")]
    file: Option<PathBuf>,
    /// Start with query tracing enabled (toggle with \tracing during the session)
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true,
          num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    trace: bool,
    /// Directory for saved traces
    #[arg(long, default_value = "./traces", value_name = "DIR")]
    trace_dir: PathBuf,
    /// Send live spans to OTEL_EXPORTER_OTLP_ENDPOINT (default http://localhost:4317)
    #[arg(long)]
    otlp: bool,
    #[command(subcommand)]
    action: Option<Action>,
}

#[derive(Subcommand)]
enum Action {
    /// Send saved Parquet traces to the OTLP collector
    Replay {
        /// Trace files to send
        #[arg(required = true)]
        files: Vec<String>,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    if let Some(Action::Replay { files }) = cli.action {
        return trace::replay::replay(&files).await;
    }

    let tracing = trace::Tracing::start(cli.trace_dir, cli.otlp, cli.trace)?;
    let result = repl::run(cli.commands, cli.file, &tracing).await;
    result.and(tracing.shutdown())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initial_trace_setting() {
        assert!(Cli::parse_from(["aaldb"]).trace);
        assert!(Cli::parse_from(["aaldb", "--trace"]).trace);
        assert!(!Cli::parse_from(["aaldb", "--trace=false"]).trace);
    }
}
