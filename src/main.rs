use anyhow::{Context, Result};
use bifrost::broker::run_broker_with_shutdown;
use bifrost::config::{
    apply_listen_port, apply_port_override, bifrost_dir, load_toml_or_default, write_secret_file,
    BrokerConfig, PublisherConfig, PublisherProfile, SubscriberConfig, DEFAULT_BROKER_URL,
};
use bifrost::publisher::{
    build_http_client, delete_queue, get_status, publish_event, register_queue,
};
use bifrost::subscriber::run_subscriber_with_shutdown;
use bifrost::update_check::maybe_notify_update;
use clap::{Parser, Subcommand};
use std::fs;
use std::io::Read;
use std::path::PathBuf;
use tokio::sync::watch;

#[derive(Parser)]
#[command(
    name = "bifrost",
    version,
    about = "Lightweight, secure multi-tenant pub/sub command-bridge"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the cloud pub/sub broker daemon
    Broker {
        #[arg(long)]
        listen: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        repo_url: Option<String>,
        #[arg(long)]
        allow_root: bool,
        #[arg(long)]
        plain_http: bool,
        #[arg(long)]
        self_signed: bool,
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        #[arg(long)]
        tls_key: Option<PathBuf>,
        #[arg(long = "trusted-proxy")]
        trusted_proxies: Vec<String>,
        #[arg(long, env = "BIFROST_REG_KEY")]
        registration_key: Option<String>,
    },
    /// Register a new queue on the broker (auto-saves to ~/.bifrost/publisher.toml)
    Register {
        #[arg(short, long, default_value = DEFAULT_BROKER_URL)]
        broker: String,
        #[arg(long)]
        port: Option<u16>,
        #[arg(short, long)]
        name: Option<String>,
        #[arg(long, hide = true)]
        save: bool,
        #[arg(long)]
        no_save: bool,
        #[arg(long)]
        json: bool,
        #[arg(long, env = "BIFROST_REG_KEY")]
        registration_key: Option<String>,
        #[arg(long)]
        ca_cert: Option<PathBuf>,
        #[arg(long)]
        verify_tls: bool,
        #[arg(long, hide = true)]
        insecure: bool,
    },
    /// Publish an event to a queue (e.g. `bifrost pub ping "hello" -w`)
    Pub {
        /// Event ID (positional or --event)
        #[arg(value_name = "EVENT")]
        event_pos: Option<String>,
        /// Metadata payload <= 1KB (positional or --meta)
        #[arg(value_name = "META")]
        meta_pos: Option<String>,
        #[arg(short, long)]
        broker: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        #[arg(short, long)]
        profile: Option<String>,
        #[arg(short, long)]
        queue: Option<String>,
        /// Publisher token (prefer BIFROST_PUB_TOKEN, --token-file, or ~/.bifrost/publisher.toml)
        #[arg(long, env = "BIFROST_PUB_TOKEN")]
        token: Option<String>,
        #[arg(long)]
        token_file: Option<PathBuf>,
        #[arg(short, long)]
        event: Option<String>,
        #[arg(short, long)]
        meta: Option<String>,
        #[arg(long)]
        meta_stdin: bool,
        /// Wait for subscriber response and exit with its exit code
        #[arg(short, long, conflicts_with = "async_mode")]
        wait: bool,
        /// Fire-and-forget (default)
        #[arg(short, long = "async")]
        async_mode: bool,
        #[arg(long, default_value_t = 30)]
        timeout_secs: u64,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        ca_cert: Option<PathBuf>,
        #[arg(long)]
        verify_tls: bool,
        #[arg(long, hide = true)]
        insecure: bool,
    },
    /// Run the persistent subscriber daemon
    Sub {
        #[arg(short, long)]
        broker: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        #[arg(short, long)]
        queue: Option<String>,
        /// Subscriber token (prefer BIFROST_SUB_TOKEN, --token-file, or ~/.bifrost/subscriber.toml)
        #[arg(long, env = "BIFROST_SUB_TOKEN")]
        token: Option<String>,
        #[arg(long)]
        token_file: Option<PathBuf>,
        /// Allowlisted handler mapping: event_id=/path/to/script
        #[arg(short = 'H', long = "handler")]
        handlers: Vec<String>,
        #[arg(short, long)]
        default_handler: Option<PathBuf>,
        #[arg(long)]
        timeout_secs: Option<u64>,
        #[arg(long)]
        event_log: Option<PathBuf>,
        #[arg(long)]
        save: bool,
        #[arg(long)]
        ca_cert: Option<PathBuf>,
        #[arg(long)]
        verify_tls: bool,
        #[arg(long, hide = true)]
        insecure: bool,
    },
    /// Check queue status
    Status {
        #[arg(long)]
        broker: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long, env = "BIFROST_PUB_TOKEN")]
        token: Option<String>,
        #[arg(long)]
        token_file: Option<PathBuf>,
        #[arg(long)]
        ca_cert: Option<PathBuf>,
        #[arg(long)]
        verify_tls: bool,
        #[arg(long, hide = true)]
        insecure: bool,
    },
    /// Delete a queue
    Delete {
        #[arg(long)]
        broker: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        profile: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long, env = "BIFROST_PUB_TOKEN")]
        token: Option<String>,
        #[arg(long)]
        token_file: Option<PathBuf>,
        #[arg(long)]
        ca_cert: Option<PathBuf>,
        #[arg(long)]
        verify_tls: bool,
        #[arg(long, hide = true)]
        insecure: bool,
    },
}

fn read_token_file(path: &PathBuf) -> Result<String> {
    let s = fs::read_to_string(path)
        .with_context(|| format!("Failed to read token file {}", path.display()))?;
    Ok(s.trim().to_string())
}

fn resolve_pub_target(
    broker: Option<String>,
    port: Option<u16>,
    profile_name: Option<String>,
    queue: Option<String>,
    token: Option<String>,
    token_file: Option<PathBuf>,
    ca_cert: Option<PathBuf>,
) -> Result<(String, String, String, Option<PathBuf>)> {
    let cfg: PublisherConfig = load_toml_or_default(&bifrost_dir()?.join("publisher.toml"))?;
    let prof = profile_name
        .as_deref()
        .or(cfg.default_profile.as_deref())
        .and_then(|name| cfg.profiles.get(name));

    let raw_url = broker
        .or_else(|| prof.map(|p| p.broker_url.clone()))
        .unwrap_or_else(|| DEFAULT_BROKER_URL.into());
    let effective_port = port.or_else(|| prof.and_then(|p| p.port));
    let broker_url = apply_port_override(&raw_url, effective_port)?;
    let queue_id = queue
        .or_else(|| prof.map(|p| p.queue_id.clone()))
        .context("Missing --queue (or saved profile in ~/.bifrost/publisher.toml)")?;
    let pub_token = match (token, token_file) {
        (Some(t), _) => t,
        (None, Some(tf)) => read_token_file(&tf)?,
        (None, None) => prof
            .map(|p| p.pub_token.clone())
            .context("Missing --token / BIFROST_PUB_TOKEN / --token-file")?,
    };
    let ca = ca_cert.or_else(|| prof.and_then(|p| p.ca_cert.clone()));
    Ok((broker_url, queue_id, pub_token, ca))
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "bifrost=info".into()),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Broker {
            listen,
            port,
            repo_url,
            allow_root,
            plain_http,
            self_signed,
            tls_cert,
            tls_key,
            trusted_proxies,
            registration_key,
        } => {
            #[cfg(unix)]
            if !allow_root && std::fs::metadata("/proc/self").is_ok() {
                if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
                    if status.lines().any(|l| l.starts_with("Uid:\t0\t")) {
                        anyhow::bail!(
                            "Refusing to run `bifrost broker` as root (prevents root-owned ~/.bifrost files). Run as a regular user, or pass --allow-root if intentional."
                        );
                    }
                }
            }
            let mut cfg: BrokerConfig = load_toml_or_default(&bifrost_dir()?.join("broker.toml"))?;
            if let Some(l) = listen {
                cfg.listen_addr = l;
            }
            let effective_port = port.or(cfg.port);
            cfg.listen_addr = apply_listen_port(&cfg.listen_addr, effective_port);
            if let Some(url) = repo_url {
                cfg.repo_url = url;
            }
            if plain_http {
                cfg.plain_http = true;
            }
            if self_signed {
                cfg.self_signed = true;
            }
            if tls_cert.is_some() {
                cfg.tls_cert = tls_cert;
            }
            if tls_key.is_some() {
                cfg.tls_key = tls_key;
            }
            if !trusted_proxies.is_empty() {
                cfg.trusted_proxies = trusted_proxies;
            }
            if registration_key.is_some() {
                cfg.registration_key = registration_key;
            }

            let (tx, rx) = watch::channel(false);
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = tx.send(true);
            });
            run_broker_with_shutdown(cfg, rx).await?;
        }
        Commands::Register {
            broker,
            port,
            name,
            save: _,
            no_save,
            json,
            registration_key,
            ca_cert,
            verify_tls,
            insecure,
        } => {
            let broker_url = apply_port_override(&broker, port)?;
            let skip_tls = !verify_tls || insecure;
            let client = build_http_client(ca_cert.as_deref(), skip_tls)?;
            let resp = register_queue(&client, &broker_url, registration_key.as_deref()).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&resp)?);
            } else {
                println!("queue_id={}", resp.queue_id);
                println!("pub_token={}", resp.pub_token);
                println!("sub_token={}", resp.sub_token);

                let broker_flag = if broker_url != DEFAULT_BROKER_URL {
                    format!(" -b {broker_url}")
                } else {
                    String::new()
                };
                println!("\n--- Subscriber Setup (run on your subscriber device) ---");
                println!("git clone https://github.com/royans/bifrost.git && cd bifrost && cargo install --path .");
                println!("mkdir -p ~/.bifrost/queue && cp templates/command.queue.template ~/.bifrost/queue/command.queue");
                println!(
                    "BIFROST_SUB_TOKEN=\"{}\" bifrost sub{} -q {} --save",
                    resp.sub_token, broker_flag, resp.queue_id
                );
                println!("(Secrets & config are saved to ~/.bifrost/subscriber.toml; future runs only need: bifrost sub)");
                println!("\n--- Test from Publisher ---");
                println!("bifrost pub ping \"hello\" -w");
            }

            if !no_save {
                let path = bifrost_dir()?.join("publisher.toml");
                let mut cfg: PublisherConfig = load_toml_or_default(&path)?;
                let prof_name = name.unwrap_or_else(|| "default".to_string());
                cfg.default_profile = Some(prof_name.clone());
                cfg.profiles.insert(
                    prof_name.clone(),
                    PublisherProfile {
                        broker_url,
                        port,
                        queue_id: resp.queue_id,
                        pub_token: resp.pub_token,
                        ca_cert,
                    },
                );
                let toml_bytes = toml::to_string_pretty(&cfg)?.into_bytes();
                write_secret_file(&path, &toml_bytes)?;
                if !json {
                    eprintln!(
                        "Saved publisher profile '{prof_name}' to {}",
                        path.display()
                    );
                }
            }
        }
        Commands::Pub {
            event_pos,
            meta_pos,
            broker,
            port,
            profile,
            queue,
            token,
            token_file,
            event,
            meta,
            meta_stdin,
            wait,
            async_mode: _,
            timeout_secs,
            json,
            ca_cert,
            verify_tls,
            insecure,
        } => {
            let event_name = event
                .or(event_pos)
                .context("Missing event ID (pass positional <EVENT> or --event <EVENT>)")?;
            let (broker_url, queue_id, pub_token, ca) =
                resolve_pub_target(broker, port, profile, queue, token, token_file, ca_cert)?;
            let metadata = if meta_stdin {
                let mut buf = String::new();
                std::io::stdin().read_to_string(&mut buf)?;
                buf
            } else {
                meta.or(meta_pos).unwrap_or_default()
            };
            let skip_tls = !verify_tls || insecure;
            let client = build_http_client(ca.as_deref(), skip_tls)?;
            if !json {
                maybe_notify_update(&client, &broker_url).await;
            }
            let resp = publish_event(
                &client,
                &broker_url,
                &queue_id,
                &pub_token,
                &event_name,
                &metadata,
                wait,
                Some(timeout_secs * 1000),
            )
            .await?;

            if json {
                println!("{}", serde_json::to_string_pretty(&resp)?);
                if wait {
                    std::process::exit(resp.exit_code.unwrap_or(1));
                }
            } else if wait {
                if let Some(out) = resp.stdout {
                    print!("{out}");
                }
                if let Some(err) = resp.stderr {
                    eprint!("{err}");
                }
                std::process::exit(resp.exit_code.unwrap_or(1));
            } else {
                println!("{}", resp.correlation_id);
            }
        }
        Commands::Sub {
            broker,
            port,
            queue,
            token,
            token_file,
            handlers,
            default_handler,
            timeout_secs,
            event_log,
            save,
            ca_cert,
            verify_tls,
            insecure,
        } => {
            let sub_path = bifrost_dir()?.join("subscriber.toml");
            let mut cfg: SubscriberConfig = load_toml_or_default(&sub_path)?;
            if let Some(b) = broker {
                cfg.broker_url = b;
            }
            cfg.broker_url = apply_port_override(&cfg.broker_url, port.or(cfg.port))?;
            if let Some(q) = queue {
                cfg.queue_id = q;
            }
            if let Some(t) = token {
                cfg.sub_token = t;
            } else if let Some(tf) = token_file {
                cfg.sub_token = read_token_file(&tf)?;
            }
            for h in handlers {
                let (ev, path) = h
                    .split_once('=')
                    .context("Handler must be in format event_id=/path/to/script")?;
                cfg.handlers.insert(ev.to_string(), PathBuf::from(path));
            }
            if default_handler.is_some() {
                cfg.default_handler = default_handler;
            }
            if let Some(ts) = timeout_secs {
                cfg.timeout_secs = ts;
            }
            if event_log.is_some() {
                cfg.event_log = event_log;
            }
            if ca_cert.is_some() {
                cfg.ca_cert = ca_cert;
            }
            if verify_tls {
                cfg.insecure = false;
            } else if insecure {
                cfg.insecure = true;
            }
            if save {
                let toml_bytes = toml::to_string_pretty(&cfg)?.into_bytes();
                write_secret_file(&sub_path, &toml_bytes)?;
                eprintln!("Saved subscriber config to {}", sub_path.display());
            }

            if let Ok(client) = build_http_client(cfg.ca_cert.as_deref(), cfg.insecure) {
                maybe_notify_update(&client, &cfg.broker_url).await;
            }

            let (tx, rx) = watch::channel(false);
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = tx.send(true);
            });
            run_subscriber_with_shutdown(cfg, rx).await?;
        }
        Commands::Status {
            broker,
            port,
            profile,
            queue,
            token,
            token_file,
            ca_cert,
            verify_tls,
            insecure,
        } => {
            let (broker_url, queue_id, tok, ca) =
                resolve_pub_target(broker, port, profile, queue, token, token_file, ca_cert)?;
            let client = build_http_client(ca.as_deref(), !verify_tls || insecure)?;
            let st = get_status(&client, &broker_url, &queue_id, &tok).await?;
            println!("{}", serde_json::to_string_pretty(&st)?);
        }
        Commands::Delete {
            broker,
            port,
            profile,
            queue,
            token,
            token_file,
            ca_cert,
            verify_tls,
            insecure,
        } => {
            let (broker_url, queue_id, tok, ca) =
                resolve_pub_target(broker, port, profile, queue, token, token_file, ca_cert)?;
            let client = build_http_client(ca.as_deref(), !verify_tls || insecure)?;
            delete_queue(&client, &broker_url, &queue_id, &tok).await?;
            println!("Deleted queue {queue_id}");
        }
    }

    Ok(())
}
