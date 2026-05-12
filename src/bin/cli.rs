use anyhow::anyhow;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Listen { talker: String },
    Talk,
}

#[tokio::main]
async fn main() -> anyhow::Result<(), anyhow::Error> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();

    match &cli.command {
        Commands::Talk => babyio::broadcaster::broadcast_loop()
            .await
            .map_err(|e| anyhow!("broadcaster error : {:?}", e))?,
        Commands::Listen { talker } => babyio::listener::listener_loop(talker)
            .await
            .map_err(|e| anyhow!("listener error : {:?}", e))?,
    }

    Ok(())
}
