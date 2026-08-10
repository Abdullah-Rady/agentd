use clap::Parser;

#[derive(Parser)]
#[command(name = "agentd", version)]
struct Cli {}

fn main() {
    let _cli = Cli::parse();
    println!("agentd v{}", env!("CARGO_PKG_VERSION"));
}
