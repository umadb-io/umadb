use clap::{CommandFactory, FromArgMatches, Parser};
use std::io::{IsTerminal, Read};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use umadb_server::{
    DEFAULT_PAGE_SIZE, ReadMethod, ServerTlsOptions, server_uptime, start_server_with_options,
};
pub use umadb_server::{ServerOptions, StorageOptions};

/// Parses an iterator of string arguments into CliOptions.
/// Exits the process automatically on `--help` or `--version`.
pub fn parse_cli_options<I, T>(args: I) -> Result<CliOptions, Box<dyn std::error::Error>>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let mut cmd = Args::command();
    cmd = cmd.about(format!(
        "UmaDB gRPC server ({}-{})",
        std::env::consts::OS,
        std::env::consts::ARCH
    ));

    // `get_matches_from` will automatically print the help/version strings
    // and gracefully exit the process if `-h` or `-V` are provided.
    let matches = cmd.get_matches_from(args);
    let parsed_args = Args::from_arg_matches(&matches)?;
    let options = CliOptions::from_args(parsed_args);
    options.validate()?;
    Ok(options)
}

#[derive(Parser, Debug)]
#[command(version)]
pub struct Args {
    /// Address to bind to
    #[arg(
        long = "listen",
        env = "UMADB_LISTEN",
        default_value = "127.0.0.1:50051"
    )]
    listen: String,

    /// Path to database file or directory
    #[arg(long = "db-path", env = "UMADB_DB_PATH", default_value = "./uma.db")]
    db_path: String,

    /// Path to server TLS certificate (PEM), optional
    #[arg(long = "tls-cert", env = "UMADB_TLS_CERT", required = false)]
    cert_path: Option<String>,

    /// Path to server TLS private key (PEM), optional
    #[arg(long = "tls-key", env = "UMADB_TLS_KEY", required = false)]
    key_path: Option<String>,

    /// API key for authenticating clients, optional
    #[arg(long = "api-key", env = "UMADB_API_KEY", required = false)]
    api_key: Option<String>,

    /// Read method (fileio or mmap)
    #[arg(
        long = "read-method",
        env = "UMADB_READ_METHOD",
        default_value = "fileio"
    )]
    read_method: String,

    /// Page cache max pages (0 to disable)
    #[arg(
        long = "page-cache-max-pages",
        env = "UMADB_PAGE_CACHE_MAX_PAGES",
        default_value = "0"
    )]
    page_cache_max_pages: usize,

    /// Page cache max size in MB (0 to disable)
    #[arg(
        long = "page-cache-max-mb",
        env = "UMADB_PAGE_CACHE_MAX_MB",
        default_value = "0"
    )]
    page_cache_max_mb: usize,

    /// Zero-fill pages
    #[arg(
        long = "zero-fill-pages",
        env = "UMADB_ZERO_FILL_PAGES",
        default_value = "true",
        action = clap::ArgAction::Set,
    )]
    zero_fill_pages: bool,

    /// Pipelined writer
    #[arg(
        long = "pipelined-writer",
        env = "UMADB_PIPELINED_WRITER",
        default_value = "false",
        action = clap::ArgAction::Set,
    )]
    pipelined_writer: bool,

    /// Maximum number of blocking threads
    #[arg(
        long = "max-blocking-threads",
        env = "UMADB_MAX_BLOCKING_THREADS",
        default_value = "512"
    )]
    max_blocking_threads: usize,
}

#[derive(Clone, Debug)]
pub struct CliOptions {
    pub listen_addr: String,
    pub db_path: String,
    pub tls_cert_path: Option<String>,
    pub tls_key_path: Option<String>,
    pub api_key: Option<String>,
    pub read_method: ReadMethod,
    pub page_cache_max_pages: usize,
    pub page_cache_max_mb: usize,
    pub zero_fill_pages: bool,
    pub pipelined_writer: bool,
    pub max_blocking_threads: usize,
}

impl Default for CliOptions {
    fn default() -> Self {
        Self {
            listen_addr: "127.0.0.1:50051".to_string(),
            db_path: "./uma.db".to_string(),
            tls_cert_path: None,
            tls_key_path: None,
            api_key: None,
            read_method: ReadMethod::FileIo,
            page_cache_max_pages: 0,
            page_cache_max_mb: 0,
            zero_fill_pages: true,
            pipelined_writer: false,
            max_blocking_threads: 512,
        }
    }
}

impl CliOptions {
    fn from_args(args: Args) -> Self {
        Self {
            listen_addr: args.listen,
            db_path: args.db_path,
            tls_cert_path: args.cert_path,
            tls_key_path: args.key_path,
            api_key: args.api_key,
            read_method: args.read_method.parse().unwrap_or(ReadMethod::Mmap),
            page_cache_max_pages: args.page_cache_max_pages,
            page_cache_max_mb: args.page_cache_max_mb,
            zero_fill_pages: args.zero_fill_pages,
            pipelined_writer: args.pipelined_writer,
            max_blocking_threads: args.max_blocking_threads,
        }
    }
}

impl CliOptions {
    fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.tls_cert_path.is_some() != self.tls_key_path.is_some() {
            return Err("both tls_cert_path and tls_key_path must be provided for TLS".into());
        }
        Ok(())
    }

    fn to_server_options(&self) -> Result<ServerOptions, Box<dyn std::error::Error>> {
        let tls = ServerTlsOptions::from_path_strings(
            self.tls_cert_path.clone(),
            self.tls_key_path.clone(),
        )?;

        let storage = StorageOptions::default()
            .db_path(self.db_path.clone())
            .page_size(DEFAULT_PAGE_SIZE)
            .read_method(self.read_method)
            .page_cache_max_pages(self.page_cache_max_pages)
            .page_cache_max_mb(self.page_cache_max_mb)
            .zero_fill_pages(self.zero_fill_pages)
            .pipelined_writer(self.pipelined_writer);
        Ok(ServerOptions {
            listen_addr: self.listen_addr.clone(),
            tls,
            api_key: self.api_key.clone(),
            storage,
        })
    }
}

pub fn start_server_with_cli_options(
    cli_options: CliOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = server_uptime(); // Need to access to initialize.
    let server_options = cli_options.to_server_options()?;
    let rt = build_server_runtime(&cli_options)?;

    print_banner();

    rt.block_on(async {
        let (shutdown_rx, _) = spawn_shutdown_on_signal();
        start_server_with_options(server_options, shutdown_rx, None).await
    })
}

fn build_server_runtime(
    cli_options: &CliOptions,
) -> Result<tokio::runtime::Runtime, Box<dyn std::error::Error>> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4),
        )
        .max_blocking_threads(cli_options.max_blocking_threads)
        .enable_all()
        .build()?)
}

fn print_banner() {
    const ART: &[&str] = &[
        r"██╗  ██╗ ███╗   ███╗  █████╗  ██████╗  ██████╗ ",
        r"██║  ██║ ████╗ ████║ ██╔══██╗ ██╔══██╗ ██╔══██╗",
        r"██║  ██║ ██╔████╔██║ ███████║ ██║  ██║ ██████╔╝",
        r"██║  ██║ ██║╚██╔╝██║ ██╔══██║ ██║  ██║ ██╔══██╗",
        r"╚█████╔╝ ██║ ╚═╝ ██║ ██║  ██║ ██████╔╝ ██████╔╝",
        r" ╚════╝  ╚═╝     ╚═╝ ╚═╝  ╚═╝ ╚═════╝  ╚═════╝ ",
    ];
    const PAD: &str = "    ";
    const VERSION: &str = env!("CARGO_PKG_VERSION");

    println!();
    const COLORS: &[&str] = &[
        "\x1b[38;5;214m",
        "\x1b[38;5;214m",
        "\x1b[38;5;214m",
        "\x1b[38;5;214m",
        "\x1b[38;5;214m",
        "\x1b[38;5;220m",
    ];
    let art_width = ART[0].chars().count();
    let version_width = VERSION.chars().count() + 1;
    let offset = " ".repeat(art_width - version_width - 6);
    if std::io::stdout().is_terminal() {
        for (line, color) in ART.iter().zip(COLORS) {
            println!("{PAD}\x1b[1m{color}{line}\x1b[0m");
        }
        println!("{PAD}\x1b[2m{offset}v{VERSION}\x1b[0m");
    } else {
        for line in ART {
            println!("{PAD}{line}");
        }
        println!("{PAD}{offset}v{VERSION}");
    }
    println!();
}

fn spawn_stdin_eof_watcher() -> Option<oneshot::Receiver<()>> {
    if !stdin_open_at_startup() {
        return None;
    }

    let (tx, rx) = oneshot::channel::<()>();
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        loop {
            match std::io::stdin().read(&mut buf) {
                Ok(0) => {
                    // EOF reached: stdin was closed.
                    let _ = tx.send(());
                    break;
                }
                Ok(_) => {
                    // Drain any bytes sent to stdin and keep waiting for EOF.
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    let _ = tx.send(());
                    break;
                }
            }
        }
    });

    Some(rx)
}

fn spawn_shutdown_on_signal() -> (oneshot::Receiver<()>, JoinHandle<()>) {
    let (tx, rx) = oneshot::channel::<()>();
    let stdin_eof_rx = spawn_stdin_eof_watcher();

    let task = tokio::spawn(async move {
        let wait_for_stdin_eof = async {
            match stdin_eof_rx {
                Some(rx) => {
                    let _ = rx.await;
                }
                None => std::future::pending::<()>().await,
            }
        };

        #[cfg(unix)]
        {
            use tokio::signal;
            use tokio::signal::unix::{SignalKind, signal as unix_signal};
            let mut sigterm =
                unix_signal(SignalKind::terminate()).expect("failed to register SIGTERM handler");
            tokio::select! {
                _ = signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
                _ = wait_for_stdin_eof => {}
            }
        }
        #[cfg(windows)]
        {
            use tokio::signal;
            use tokio::signal::windows;
            let mut ctrl_break =
                windows::ctrl_break().expect("failed to register CTRL_BREAK handler");
            let mut ctrl_close =
                windows::ctrl_close().expect("failed to register CTRL_CLOSE handler");
            let mut ctrl_shutdown =
                windows::ctrl_shutdown().expect("failed to register CTRL_SHUTDOWN handler");
            let mut ctrl_logoff =
                windows::ctrl_logoff().expect("failed to register CTRL_LOGOFF handler");
            tokio::select! {
                _ = signal::ctrl_c() => {}
                _ = ctrl_break.recv() => {}
                _ = ctrl_close.recv() => {}
                _ = ctrl_shutdown.recv() => {}
                _ = ctrl_logoff.recv() => {}
                _ = wait_for_stdin_eof => {}
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = wait_for_stdin_eof => {}
            }
        }
        let _ = tx.send(());
    });

    (rx, task)
}

/// Returns `true` if `stdin` appears open/active at startup (not already at EOF/closed),
/// without blocking when a pipe has no bytes available yet.
fn stdin_open_at_startup() -> bool {
    let stdin = std::io::stdin();
    if stdin.is_terminal() {
        return true;
    }

    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        let fd = stdin.as_raw_fd();
        unsafe {
            let flags = libc::fcntl(fd, libc::F_GETFL);
            if flags < 0 {
                return false;
            }
            let was_nonblocking = (flags & libc::O_NONBLOCK) != 0;
            if !was_nonblocking && libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
                return true;
            }

            let mut buf = [0u8; 1];
            let n = libc::read(fd, buf.as_mut_ptr().cast(), buf.len());

            if !was_nonblocking {
                let _ = libc::fcntl(fd, libc::F_SETFL, flags);
            }

            if n > 0 {
                // Note: if bytes were already buffered in the pipe/file and consumed here,
                // be aware that this tiny probe read 1 byte. For EOF-only signaling in tests
                // (where nothing is written until closing stdin), n == 0 means EOF and
                // EAGAIN/EWOULDBLOCK means open with nothing available yet.
                true
            } else if n == 0 {
                false
            } else {
                let err = std::io::Error::last_os_error();
                matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                )
            }
        }
    }

    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        // On Windows, PeekNamedPipe can check whether a pipe is open or already broken/closed
        // without blocking or consuming bytes.
        unsafe extern "system" {
            fn PeekNamedPipe(
                hNamedPipe: *mut core::ffi::c_void,
                lpBuffer: *mut core::ffi::c_void,
                nBufferSize: u32,
                lpBytesRead: *mut u32,
                lpTotalBytesAvail: *mut u32,
                lpBytesLeftThisMessage: *mut u32,
            ) -> i32;
        }

        let handle = stdin.as_raw_handle() as *mut core::ffi::c_void;
        if handle.is_null() {
            return false;
        }
        let mut avail = 0u32;
        let ok = unsafe {
            PeekNamedPipe(
                handle,
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                &mut avail,
                std::ptr::null_mut(),
            )
        };
        ok != 0
    }

    #[cfg(not(any(unix, windows)))]
    {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::CliOptions;

    #[test]
    fn tls_paths_must_be_pairwise() {
        let options = CliOptions {
            tls_cert_path: Some("cert.pem".to_string()),
            tls_key_path: None,
            ..CliOptions::default()
        };

        assert!(options.validate().is_err());
    }

    #[test]
    fn default_options_validate() {
        assert!(CliOptions::default().validate().is_ok());
    }
}
