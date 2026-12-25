//! `benchmark` — clustard spike/benchmark harness. Tracing init and the
//! clap wiring live here; each benchmark is a subcommand in its own
//! module (`ping`: SPECIFICATION.md + DESIGN.md in this directory;
//! `roundrobin`: spec in its module docs). `cluster` is the shared
//! backend-selection / multi-node start-and-teardown harness.

mod cluster;
mod ping;
mod roundrobin;

use std::process::ExitCode;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "benchmark",
    about = "clustard benchmark harness: spikes over the ask/tell fabric"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,

    /// clustard internal logging: none = warn, -v = info, -vv = debug, -vvv = trace
    #[arg(short, long, action = clap::ArgAction::Count, global = true)]
    verbose: u8,
}

#[derive(Subcommand)]
enum Command {
    /// ping/pong ask/tell spike (SPECIFICATION.md)
    Ping(ping::PingArgs),
    /// round-robin tell relay ring (module docs)
    #[command(name = "roundrobin")]
    RoundRobin(roundrobin::RoundRobinArgs),
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    init_tracing(cli.verbose);
    match cli.command {
        Command::Ping(args) => ping::run(args).await,
        Command::RoundRobin(args) => roundrobin::run(args).await,
    }
}

/// `stderr` tracing at the requested verbosity; library internals stay
/// silent without it.
fn init_tracing(verbose: u8) {
    let level = match verbose {
        0 => tracing::Level::WARN,
        1 => tracing::Level::INFO,
        2 => tracing::Level::DEBUG,
        _ => tracing::Level::TRACE,
    };
    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_writer(std::io::stderr)
        .init();
}
