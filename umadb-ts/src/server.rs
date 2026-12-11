use crate::errors::invalid_arg;
use clap::Parser;
use napi::bindgen_prelude::*;
use napi_derive::napi;
use tokio::sync::{oneshot, Mutex};
use tokio::task::JoinHandle;
use umadb_server::{
    raise_open_file_limit, start_server_with_options, ServerOptions, ServerTlsOptions,
    StorageOptions,
};

#[napi(object)]
pub struct JsServerConfig {
    pub db_path: String,
    pub listen: Option<String>,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub api_key: Option<String>,
    pub page_cache_max_pages: Option<u32>,
    pub page_cache_max_mb: Option<u32>,
    pub zero_fill_pages: Option<bool>,
}

#[derive(Parser, Debug)]
#[command(name = "umadb", version, about = "UmaDB Event Store Server")]
struct CliArgs {
    #[arg(long, env = "UMADB_DB_PATH", default_value = "./uma.db")]
    db_path: String,

    #[arg(long, env = "UMADB_LISTEN", default_value = "127.0.0.1:50051")]
    listen: String,

    #[arg(long, env = "UMADB_TLS_CERT")]
    tls_cert: Option<String>,

    #[arg(long, env = "UMADB_TLS_KEY")]
    tls_key: Option<String>,

    #[arg(long, env = "UMADB_API_KEY")]
    api_key: Option<String>,

    #[arg(long, env = "UMADB_PAGE_CACHE_MAX_PAGES")]
    page_cache_max_pages: Option<usize>,

    #[arg(long, env = "UMADB_PAGE_CACHE_MAX_MB")]
    page_cache_max_mb: Option<usize>,

    #[arg(long, env = "UMADB_ZERO_FILL_PAGES")]
    zero_fill_pages: Option<bool>,
}

fn build_server_options(cfg: &JsServerConfig, listen_addr: &str) -> Result<ServerOptions> {
    let tls = ServerTlsOptions::from_path_strings(cfg.tls_cert.clone(), cfg.tls_key.clone())
        .map_err(|e| invalid_arg(e.to_string()))?;

    let mut storage = StorageOptions::default().db_path(&cfg.db_path);
    if let Some(pages) = cfg.page_cache_max_pages {
        storage.page_cache_max_pages = pages as usize;
    }
    if let Some(mb) = cfg.page_cache_max_mb {
        storage.page_cache_max_mb = mb as usize;
    }
    if let Some(zero_fill) = cfg.zero_fill_pages {
        storage.zero_fill_pages = zero_fill;
    }

    Ok(ServerOptions {
        listen_addr: listen_addr.to_string(),
        tls,
        api_key: cfg.api_key.clone(),
        storage,
    })
}

#[napi]
pub struct NativeEmbeddedServer {
    url: String,
    shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
    join_handle: Mutex<Option<JoinHandle<()>>>,
}

#[napi]
impl NativeEmbeddedServer {
    #[napi(factory)]
    pub async fn start(config: JsServerConfig) -> Result<Self> {
        raise_open_file_limit();

        let requested_listen = config
            .listen
            .clone()
            .unwrap_or_else(|| "127.0.0.1:0".to_string());
        let scheme = if config.tls_cert.is_some() {
            "https"
        } else {
            "http"
        };

        let server_opts = build_server_options(&config, &requested_listen)?;
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let (ready_tx, ready_rx) = oneshot::channel::<std::net::SocketAddr>();

        let handle = tokio::spawn(async move {
            if let Err(err) =
                start_server_with_options(server_opts, shutdown_rx, Some(ready_tx)).await
            {
                eprintln!("UmaDB embedded server exited with error: {err}");
            }
        });

        let bound_addr = ready_rx.await.map_err(|_| {
            napi::Error::new(
                Status::GenericFailure,
                "UmaDB server failed to start listening",
            )
        })?;
        let url = format!("{scheme}://{bound_addr}");

        Ok(Self {
            url,
            shutdown_tx: Mutex::new(Some(shutdown_tx)),
            join_handle: Mutex::new(Some(handle)),
        })
    }

    #[napi(getter)]
    pub fn url(&self) -> String {
        self.url.clone()
    }

    #[napi]
    pub async fn stop(&self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.lock().await.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.join_handle.lock().await.take() {
            let _ = handle.await;
        }
        Ok(())
    }
}

#[napi]
pub async fn run_cli(args: Vec<String>) -> Result<()> {
    let parsed = match CliArgs::try_parse_from(args) {
        Ok(a) => a,
        Err(e) => {
            let _ = e.print();
            std::process::exit(e.exit_code());
        }
    };

    raise_open_file_limit();

    let cfg = JsServerConfig {
        db_path: parsed.db_path,
        listen: Some(parsed.listen.clone()),
        tls_cert: parsed.tls_cert,
        tls_key: parsed.tls_key,
        api_key: parsed.api_key,
        page_cache_max_pages: parsed.page_cache_max_pages.map(|v| v as u32),
        page_cache_max_mb: parsed.page_cache_max_mb.map(|v| v as u32),
        zero_fill_pages: parsed.zero_fill_pages,
    };

    let server_opts = build_server_options(&cfg, &parsed.listen)?;
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(());
    });

    start_server_with_options(server_opts, shutdown_rx, None)
        .await
        .map_err(|e| napi::Error::new(Status::GenericFailure, format!("Server error: {e}")))
}