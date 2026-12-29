//! Strawberry WhatsApp sidecar entrypoint (substitui o bridge Node/Baileys).
//!
//! Transportes:
//! - `STRAWBERRY_TRANSPORT=stdio` -> NDJSON stdin/stdout (primário, desktop).
//!   Stdout é só protocolo; logs vão para stderr.
//! - caso contrário HTTP em 127.0.0.1:`PORT` (default 8791) com SSE `/events`.
//!
//! Sessão: `STRAWBERRY_SESSION_DIR` ?? `WHATSAPP_SESSION_DIR` ?? `./session`.
//! `STRAWBERRY_OFFLINE=1` = sem rede (paridade com o Node atual).
//! Com a feature `whatsapp`, o backend é a lib whatsapp-rust (spike GO);
//! sem ela, o `OfflineBackend` honesto serve o histórico importado.
#![allow(dead_code)]

mod backend;
#[cfg(feature = "whatsapp")]
mod backend_whatsapp;
mod format;
mod jobs;
mod normalize;
mod server;
mod store;

use server::{media_inline_max_bytes_from, App};
use std::path::PathBuf;
use std::sync::Arc;

fn session_dir() -> PathBuf {
    for var in ["STRAWBERRY_SESSION_DIR", "WHATSAPP_SESSION_DIR"] {
        if let Some(dir) = std::env::var_os(var) {
            if !dir.is_empty() {
                return PathBuf::from(dir);
            }
        }
    }
    PathBuf::from("session")
}

fn bridge_token() -> Option<String> {
    std::env::var("STRAWBERRY_BRIDGE_TOKEN").ok().filter(|s| !s.is_empty())
}

fn http_port() -> u16 {
    std::env::var("PORT").ok().and_then(|s| s.trim().parse::<u16>().ok()).unwrap_or(8791)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("[whatsapp-sidecar] erro fatal: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let dir = session_dir();
    let token = bridge_token();
    let inline_max = media_inline_max_bytes_from(std::env::var("STRAWBERRY_MEDIA_INLINE_MAX_BYTES").ok().as_deref());
    let offline = std::env::var("STRAWBERRY_OFFLINE").ok().as_deref() == Some("1");
    let store = Arc::new(store::Store::load(dir.clone()));

    #[cfg(feature = "whatsapp")]
    let backend: Arc<dyn backend::Backend> = if offline {
        Arc::new(backend::OfflineBackend::new(true))
    } else {
        Arc::new(backend_whatsapp::WaBackend::open(dir.clone()))
    };
    #[cfg(not(feature = "whatsapp"))]
    let backend: Arc<dyn backend::Backend> = Arc::new(backend::OfflineBackend::new(offline));

    let app = Arc::new(App::new(store, backend, dir.clone(), token, inline_max, offline));
    app.start_backend();

    let use_stdio = std::env::var("STRAWBERRY_TRANSPORT").ok().as_deref() == Some("stdio");
    if use_stdio {
        eprintln!("[whatsapp] transporte stdio ativo (porta ignorada); sessão em {}", dir.display());
        let app_stdio = Arc::clone(&app);
        tokio::select! {
            result = server::run_stdio(app_stdio) => {
                result?;
            }
            _ = server::wait_for_shutdown_signal() => {
                eprintln!("[whatsapp] sinal de paragem recebido");
            }
        }
    } else {
        let port = http_port();
        eprintln!("[whatsapp] bridge Rust em http://127.0.0.1:{port} (sessão em {}; pid={})", dir.display(), std::process::id());
        server::run_http(Arc::clone(&app), port).await?;
    }

    app.shutdown().await;
    eprintln!("[whatsapp] store guardada; a terminar");
    Ok(())
}
