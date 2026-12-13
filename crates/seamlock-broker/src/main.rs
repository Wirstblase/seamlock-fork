//! `seamlock-broker`: serve the contract-coherence directory to remote devices.

use anyhow::Context;
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

#[derive(Parser)]
#[command(
    name = "seamlock-broker",
    version,
    about = "Contract-coherence broker: serves seamlock-core's Directory to remote devices."
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve the broker until stopped.
    Serve {
        /// Address to bind (default: an OS-assigned loopback port).
        #[arg(long, default_value = "127.0.0.1:0")]
        addr: String,
        /// Append-only state file.
        #[arg(long, default_value = "broker-state.jsonl")]
        state: PathBuf,
    },
}

fn main() -> anyhow::Result<()> {
    match Cli::parse().cmd {
        Cmd::Serve { addr, state } => {
            let broker = seamlock_broker::Broker::load(&state)?;
            let listener = std::net::TcpListener::bind(&addr).with_context(|| format!("binding {addr}"))?;
            eprintln!(
                "seamlock-broker serving on {} (state: {})",
                listener.local_addr()?,
                state.display()
            );
            let token = std::env::var("SEAMLOCK_AUTH_TOKEN").ok().filter(|t| !t.is_empty());
            seamlock_broker::serve(listener, Arc::new(Mutex::new(broker)), token);
            Ok(())
        }
    }
}
