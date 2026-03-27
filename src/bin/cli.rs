use babyio::network::Error;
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
async fn main() -> anyhow::Result<(), Error> {
    let cli = Cli::parse();

    match &cli.command {
        Commands::Talk => babyio::network::talker::broadcast_loop().await?,
        Commands::Listen { talker } => babyio::network::listener::listener_loop(talker).await?,
    }

    Ok(())
}
