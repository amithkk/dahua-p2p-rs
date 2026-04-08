use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(name = "dahua-p2p", about = "Dahua P2P camera tunnel")]
struct Cli {
    /// P2P server hostname
    #[arg(long, default_value = "instaonserver.com")]
    server: String,

    /// P2P server port
    #[arg(long, default_value_t = 8800)]
    port: u16,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Discover P2P infrastructure
    Discover {
        /// Camera serial number
        serial: String,
    },

    /// Stream cameras via web/RTSP
    Serve {
        /// Camera serial number
        serial: String,

        /// Device username
        #[arg(long, default_value = "admin")]
        user: String,

        /// Device password
        #[arg(long, default_value = "admin@123")]
        password: String,

        /// Channels to stream (comma-separated, e.g. "1,2,3")
        #[arg(long, default_value = "1")]
        channels: String,

        /// Output mode
        #[arg(long, default_value = "web")]
        mode: String,

        /// Listen port
        #[arg(long, short, default_value_t = 8080)]
        port: u16,
    },

    /// Capture a snapshot
    Snapshot {
        /// Camera serial number
        serial: String,

        /// Device username
        #[arg(long, default_value = "admin")]
        user: String,

        /// Device password
        #[arg(long, default_value = "admin@123")]
        password: String,

        /// Camera channel
        #[arg(long, default_value_t = 1)]
        channel: u32,

        /// Output file
        #[arg(short, long, default_value = "snapshot.jpg")]
        output: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv(); // Load .env if present
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("dahua_p2p=info".parse()?))
        .init();

    let cli = Cli::parse();

    match cli.command {
        Command::Discover { serial } => {
            let p2p = dahua_p2p::DahuaP2P::new(&serial, "", "")
                .with_server(&cli.server, cli.port);
            let info = p2p.discover().await?;
            println!("{info:#?}");
        }

        Command::Serve {
            serial,
            user,
            password,
            channels,
            mode,
            port,
        } => {
            use dahua_p2p::output::manager::StreamId;

            let channel_list: Vec<u32> = channels
                .split(',')
                .filter_map(|c| c.trim().parse().ok())
                .collect();

            // Both main and sub available for each channel (web UI toggles between them)
            let mut available_streams: Vec<StreamId> = Vec::new();
            for &ch in &channel_list {
                available_streams.push(StreamId::main(ch));
                available_streams.push(StreamId::sub(ch));
            }

            let config = dahua_p2p::output::manager::ChannelConfig {
                serial, username: user, password,
                server: cli.server.clone(), port: cli.port,
            };

            match mode.as_str() {
                #[cfg(feature = "web")]
                "web" => {
                    use dahua_p2p::output::manager::ChannelManager;
                    use dahua_p2p::output::gst_hls::HlsPipeline;

                    let hls_dir = std::env::temp_dir().join("dahua-p2p-hls");
                    if hls_dir.exists() {
                        let _ = std::fs::remove_dir_all(&hls_dir);
                    }
                    std::fs::create_dir_all(&hls_dir)?;

                    // HLS sink factory: creates GStreamer HLS pipeline per stream
                    let hls_dir_c = hls_dir.clone();
                    let sink_factory: dahua_p2p::output::manager::FrameSinkFactory =
                        std::sync::Arc::new(move |sid| {
                            let label = sid.label();
                            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(16);
                            let dir = hls_dir_c.clone();
                            std::thread::Builder::new()
                                .name(format!("gst-{label}"))
                                .spawn(move || {
                                    // Clean stale segments then create fresh dir
                                    let stream_dir = dir.join(format!("ch{label}"));
                                    let _ = std::fs::remove_dir_all(&stream_dir);
                                    let _ = std::fs::create_dir_all(&stream_dir);
                                    let pipeline = match HlsPipeline::new_with_dir(
                                        &label, &stream_dir
                                    ) {
                                        Ok(p) => p,
                                        Err(e) => { tracing::warn!("{label}: HLS: {e}"); return; }
                                    };
                                    let _ = pipeline.start();
                                    while let Ok(data) = rx.recv() {
                                        pipeline.push_data(&data);
                                    }
                                })
                                .ok();
                            tx
                        });

                    let manager = ChannelManager::new(config, &available_streams, sink_factory);
                    manager.clone().spawn_idle_checker(30);

                    tracing::info!("Channels {channel_list:?} available on demand");
                    dahua_p2p::output::web::serve(manager, hls_dir, port).await?;
                }

                #[cfg(feature = "rtsp")]
                "rtsp" => {
                    use dahua_p2p::output::manager::ChannelManager;

                    // RTSP: setup + GLib main loop on a dedicated thread
                    let mount_labels: Vec<String> = available_streams.iter().map(|s| s.label()).collect();
                    let (rtsp_tx, rtsp_rx) = std::sync::mpsc::sync_channel(1);
                    let rtsp_port = port;
                    std::thread::Builder::new()
                        .name("glib-rtsp".into())
                        .spawn(move || {
                            dahua_p2p::output::rtsp::run_server(mount_labels, rtsp_port, rtsp_tx);
                        })?;
                    let rtsp_state = rtsp_rx.recv().map_err(|e| anyhow::anyhow!("{e}"))??;

                    let feeds = rtsp_state.feeds.clone();
                    let sink_factory: dahua_p2p::output::manager::FrameSinkFactory =
                        std::sync::Arc::new(move |sid| {
                            let label = sid.label();
                            let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(16);
                            let feeds = feeds.clone();
                            std::thread::Builder::new()
                                .name(format!("rtsp-{label}"))
                                .spawn(move || {
                                    while let Ok(data) = rx.recv() {
                                        let feeds = feeds.lock().unwrap();
                                        if let Some(feed) = feeds.get(&label) {
                                            let buffer = gstreamer::Buffer::from_slice(data);
                                            let _ = feed.appsrc.push_buffer(buffer);
                                        }
                                    }
                                })
                                .ok();
                            tx
                        });

                    let manager = ChannelManager::new(config, &available_streams, sink_factory);
                    // Stop streams when RTSP clients disconnect
                    let ac = rtsp_state.active_clients.clone();
                    manager.clone().spawn_subscriber_checker(10, move |label| {
                        ac.lock().unwrap().contains(label)
                    });

                    // On-demand: relay RTSP client connections to tokio
                    let mgr = manager.clone();
                    let client_rx = rtsp_state.client_rx;
                    let (demand_tx, mut demand_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
                    std::thread::Builder::new()
                        .name("rtsp-demand".into())
                        .spawn(move || {
                            while let Ok(label) = client_rx.recv() {
                                let _ = demand_tx.send(label);
                            }
                        })?;

                    tracing::info!("RTSP server running. Press Ctrl+C to stop.");
                    loop {
                        tokio::select! {
                            Some(label) = demand_rx.recv() => {
                                if let Some(sid) = StreamId::from_label(&label) {
                                    mgr.ensure_active(sid);
                                }
                            }
                            _ = tokio::signal::ctrl_c() => { break; }
                        }
                    }
                }

                _ => {
                    anyhow::bail!("Unknown mode: {mode}. Use 'web' or 'rtsp'.");
                }
            }
        }

        Command::Snapshot {
            serial,
            user,
            password,
            channel,
            output,
        } => {
            tracing::info!("Capturing snapshot from channel {channel}...");
            let p2p = dahua_p2p::DahuaP2P::new(&serial, &user, &password)
                .with_server(&cli.server, cli.port);
            let mut stream = p2p.connect(channel, dahua_p2p::StreamType::Main).await?;

            let mut h264_data = Vec::new();
            let mut got_keyframe = false;
            for _ in 0..60 {
                if let Some(frame) = stream.next_frame().await {
                    if frame.is_keyframe {
                        got_keyframe = true;
                    }
                    if got_keyframe {
                        for nalu in &frame.nalus {
                            h264_data.extend_from_slice(nalu);
                        }
                        if h264_data.len() > 50_000 {
                            break;
                        }
                    }
                }
            }

            if !h264_data.is_empty() {
                let raw_path = output.replace(".jpg", ".h264");
                std::fs::write(&raw_path, &h264_data)?;
                tracing::info!("Saved {}B of H.264 to {raw_path}", h264_data.len());
            } else {
                tracing::error!("No video data received");
            }
        }
    }

    Ok(())
}
