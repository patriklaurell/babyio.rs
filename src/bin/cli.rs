use anyhow::anyhow;
use clap::{Parser, Subcommand};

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
    env_logger::init();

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
