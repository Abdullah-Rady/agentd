use clap::Parser;

#[derive(Parser)]
#[command(name = "agentd", version)]
struct Cli {
    #[arg(long)]
    data_dir: Option<std::path::PathBuf>,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(run(cli.data_dir.as_deref()))
}

async fn run(data_dir: Option<&std::path::Path>) -> anyhow::Result<()> {
    let dir = data_dir
        .map(std::path::PathBuf::from)
        .unwrap_or_else(agentd_daemon::paths::data_dir);
    std::fs::create_dir_all(&dir)?;
    let _lock = agentd_daemon::paths::LockGuard::acquire(&agentd_daemon::paths::lock_path(&dir))?;
    let cfg = std::sync::Arc::new(agentd_daemon::config::Config::load(&dir)?);
    let daemon = agentd_daemon::server::Daemon::bind("127.0.0.1:0", cfg, dir.clone()).await?;
    let addr = daemon.local_addr();
    std::fs::write(
        agentd_daemon::paths::port_file_path(&dir),
        addr.port().to_string(),
    )?;
    agentd_daemon::server::log(
        "info",
        &format!("agentd listening on {addr}, data dir {}", dir.display()),
    );
    let result = daemon.run().await;
    agentd_daemon::server::log("info", "agentd stopped");
    result
}
