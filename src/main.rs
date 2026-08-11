use agentd_transport::Endpoint;
use clap::Parser;
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "agentd", version)]
struct Cli {
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Bind endpoint override, e.g. `unix:///tmp/agentd.sock`,
    /// `pipe://C:\Users\me\.agentd\agentd.sock`, or `tcp://127.0.0.1:0`.
    /// Defaults to `AGENTD_ENDPOINT`, then the platform default
    /// (UDS on Unix, named pipe on Windows).
    #[arg(long)]
    endpoint: Option<String>,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(run(cli.data_dir.as_deref(), cli.endpoint.as_deref()))
}

async fn run(data_dir: Option<&std::path::Path>, endpoint: Option<&str>) -> anyhow::Result<()> {
    let dir = data_dir
        .map(PathBuf::from)
        .unwrap_or_else(agentd_daemon::paths::data_dir);
    std::fs::create_dir_all(&dir)?;
    let _lock = agentd_daemon::paths::LockGuard::acquire(&agentd_daemon::paths::lock_path(&dir))?;

    // Resolve the bind endpoint: CLI arg, then env, then platform default.
    let endpoint = match endpoint {
        Some(spec) => Endpoint::parse(spec).map_err(anyhow::Error::msg)?,
        None => match std::env::var("AGENTD_ENDPOINT") {
            Ok(spec) => Endpoint::parse(&spec).map_err(anyhow::Error::msg)?,
            Err(_) => agentd_daemon::paths::default_endpoint(&dir),
        },
    };

    // Remove any stale socket artifact before binding. Safe under the
    // exclusive lock: no live daemon can exist, so the path is provably stale.
    // On Windows this is a no-op (named pipes leave no filesystem node).
    if let Some(path) = endpoint.path_name() {
        agentd_transport::remove_socket(path);
    }

    let cfg = std::sync::Arc::new(agentd_daemon::config::Config::load(&dir)?);
    let daemon = agentd_daemon::server::Daemon::bind(&endpoint, cfg, dir.clone()).await?;
    let bound = daemon.local_endpoint();
    agentd_transport::save_endpoint(&dir, &bound)?;
    agentd_daemon::server::log(
        "info",
        &format!("agentd listening on {bound}, data dir {}", dir.display()),
    );
    let result = daemon.run().await;
    agentd_daemon::server::log("info", "agentd stopped");
    result
}
