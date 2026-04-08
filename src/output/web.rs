//! Web viewer — serves HTML page with HLS video players.
//!
//! Channels connect on-demand when a client requests their HLS playlist.

use std::path::PathBuf;

use axum::{Router, routing::get, response::{Html, IntoResponse}, extract::{Path, State}};
use tower_http::services::ServeDir;
use tracing::info;

use super::manager::ChannelManager;

#[derive(Clone)]
struct AppState {
    manager: ChannelManager,
    hls_dir: PathBuf,
    port: u16,
}

/// Build the Axum router.
pub fn router(manager: ChannelManager, hls_dir: PathBuf, port: u16) -> Router {
    let state = AppState { manager, hls_dir: hls_dir.clone(), port };

    Router::new()
        .route("/", get({
            let s = state.clone();
            move || async move { index_page(s) }
        }))
        // Intercept playlist requests to trigger on-demand connection
        .route("/hls/:dir/:file", get(hls_handler))
        // Fallback: serve static HLS files
        .nest_service("/hls-static", ServeDir::new(hls_dir))
        .with_state(state)
}

/// HLS file handler — triggers on-demand connection for playlist requests.
async fn hls_handler(
    Path((dir, file)): Path<(String, String)>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    // Extract stream ID from "ch1" (main), "ch1s" (sub), etc.
    if let Some(label) = dir.strip_prefix("ch") {
        if let Some(sid) = super::manager::StreamId::from_label(label) {
            state.manager.ensure_active(sid);
        }
    }

    // Serve the file from disk
    let path = state.hls_dir.join(&dir).join(&file);
    if path.exists() {
        let data = tokio::fs::read(&path).await.unwrap_or_default();
        let content_type = if file.ends_with(".m3u8") {
            "application/vnd.apple.mpegurl"
        } else if file.ends_with(".ts") {
            "video/mp2t"
        } else {
            "application/octet-stream"
        };
        axum::response::Response::builder()
            .header("Content-Type", content_type)
            .header("Cache-Control", "no-cache")
            .body(axum::body::Body::from(data))
            .unwrap()
            .into_response()
    } else {
        // File not ready yet (channel still connecting) — 404, hls.js will retry
        (axum::http::StatusCode::NOT_FOUND, "Not ready").into_response()
    }
}

fn index_page(state: AppState) -> Html<String> {
    let streams = state.manager.available_streams();
    let port = state.port;

    // Deduplicate to unique channel numbers
    let mut seen = std::collections::HashSet::new();
    let channel_nums: Vec<u32> = streams.iter()
        .filter_map(|s| if seen.insert(s.channel) { Some(s.channel) } else { None })
        .collect();

    let mut cards = String::new();
    for &ch in &channel_nums {
        cards.push_str(&format!(
            r#"
        <div class="card" id="card-{ch}">
            <h2>Channel {ch}
                <button class="stream-toggle" onclick="switchStream({ch}, 'main')" id="btn-{ch}-main" style="background:#e94560">HD</button>
                <button class="stream-toggle" onclick="switchStream({ch}, 'sub')" id="btn-{ch}-sub">SD</button>
            </h2>
            <div class="video-container">
                <video id="video-{ch}" muted autoplay playsinline controls></video>
            </div>
            <div class="controls">
                <label><input type="checkbox" onchange="toggleDehaze('{ch}', this.checked)"> Dehaze</label>
                <label>Contrast <input type="range" min="80" max="200" value="140" oninput="updateFilter('{ch}')"></label>
                <label>Brightness <input type="range" min="80" max="150" value="105" oninput="updateFilter('{ch}')"></label>
            </div>
            <div class="links">
                <code>ffplay http://localhost:{port}/hls/ch{ch}/playlist.m3u8</code>
            </div>
        </div>"#
        ));
    }

    let mut init_scripts = String::new();
    for &ch in &channel_nums {
        init_scripts.push_str(&format!(
            "            setupChannel('{ch}');\n"
        ));
    }

    let html = format!(
        r#"<!DOCTYPE html>
<html>
<head>
    <title>Dahua P2P Camera Viewer</title>
    <style>
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{ background: #1a1a2e; color: #eee; font-family: -apple-system, BlinkMacSystemFont, sans-serif; padding: 20px; }}
        h1 {{ text-align: center; margin-bottom: 20px; color: #e94560; }}
        .grid {{ display: flex; flex-wrap: wrap; gap: 20px; justify-content: center; }}
        .card {{ background: #16213e; border-radius: 12px; padding: 16px; max-width: 800px; width: 100%; }}
        .card h2 {{ margin-bottom: 10px; font-size: 1.1em; color: #e94560; }}
        .video-container {{ background: #000; border-radius: 8px; overflow: hidden; aspect-ratio: 16/9; }}
        .video-container video {{ width: 100%; height: 100%; object-fit: contain; transition: filter 0.3s; }}
        .video-container video.dehaze {{ filter: contrast(1.4) saturate(1.3) brightness(1.05); }}
        .controls {{ margin-top: 8px; display: flex; gap: 10px; align-items: center; }}
        .controls label {{ font-size: 12px; color: #aaa; cursor: pointer; }}
        .controls input[type=range] {{ width: 100px; }}
        .stream-toggle {{ border: none; padding: 2px 8px; border-radius: 4px; font-size: 11px; cursor: pointer; margin-left: 6px; background: #0f3460; color: #aaa; }}
        .links {{ margin-top: 10px; font-size: 12px; color: #888; }}
        .links code {{ background: #0f3460; padding: 2px 6px; border-radius: 4px; font-size: 11px; }}
    </style>
</head>
<body>
    <h1>Dahua P2P Camera Viewer</h1>
    <div class="grid">
        {cards}
    </div>

    <script src="https://cdn.jsdelivr.net/npm/hls.js@1"></script>
    <script>
    function toggleDehaze(id, on) {{
        const video = document.getElementById('video-' + id);
        video.classList.toggle('dehaze', on);
        const card = video.closest('.card');
        card.querySelectorAll('input[type=range]').forEach(r => r.disabled = !on);
    }}

    function updateFilter(id) {{
        const video = document.getElementById('video-' + id);
        const card = video.closest('.card');
        const sliders = card.querySelectorAll('input[type=range]');
        const contrast = sliders[0].value / 100;
        const brightness = sliders[1].value / 100;
        video.style.filter = `contrast(${{contrast}}) saturate(1.3) brightness(${{brightness}})`;
    }}

    // Track HLS instances per channel for stream switching
    const hlsInstances = {{}};
    const currentMode = {{}}; // ch -> 'main' or 'sub'

    function switchStream(ch, mode) {{
        if (currentMode[ch] === mode) return;
        currentMode[ch] = mode;
        // Update button styles
        document.getElementById('btn-' + ch + '-main').style.background = mode === 'main' ? '#e94560' : '#0f3460';
        document.getElementById('btn-' + ch + '-sub').style.background = mode === 'sub' ? '#e94560' : '#0f3460';
        // Rebuild HLS source
        const id = mode === 'sub' ? ch + 's' : '' + ch;
        const video = document.getElementById('video-' + ch);
        const url = '/hls/ch' + id + '/playlist.m3u8';
        if (hlsInstances[ch]) {{
            hlsInstances[ch].destroy();
        }}
        const hls = new Hls({{
            liveSyncDurationCount: 1,
            liveMaxLatencyDurationCount: 3,
            liveDurationInfinity: true,
            lowLatencyMode: true,
        }});
        hls.loadSource(url);
        hls.attachMedia(video);
        hls.on(Hls.Events.MANIFEST_PARSED, function() {{ video.play(); }});
        hls.on(Hls.Events.ERROR, function(event, data) {{
            if (data.fatal) {{ setTimeout(function() {{ hls.loadSource(url); hls.attachMedia(video); }}, 3000); }}
        }});
        hlsInstances[ch] = hls;
    }}

    function setupChannel(id) {{
        const video = document.getElementById('video-' + id);
        currentMode[id] = 'main';
        const url = '/hls/ch' + id + '/playlist.m3u8';

        if (Hls.isSupported()) {{
            const hls = new Hls({{
                liveSyncDurationCount: 1,
                liveMaxLatencyDurationCount: 3,
                liveDurationInfinity: true,
                lowLatencyMode: true,
            }});
            hls.loadSource(url);
            hls.attachMedia(video);
            hls.on(Hls.Events.MANIFEST_PARSED, function() {{ video.play(); }});
            hls.on(Hls.Events.ERROR, function(event, data) {{
                if (data.fatal) {{
                    setTimeout(function() {{ hls.loadSource(url); hls.attachMedia(video); }}, 3000);
                }}
            }});
            hlsInstances[id] = hls;
        }} else if (video.canPlayType('application/vnd.apple.mpegurl')) {{
            video.src = url;
            video.addEventListener('loadedmetadata', function() {{
                video.play();
            }});
        }}
    }}

    {init_scripts}
    </script>
</body>
</html>"#
    );

    Html(html)
}

/// Start the web server.
pub async fn serve(manager: ChannelManager, hls_dir: PathBuf, port: u16) -> crate::error::Result<()> {
    let app = router(manager, hls_dir, port);
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    info!("Web viewer at http://localhost:{port}/");
    axum::serve(listener, app)
        .await
        .map_err(|e| crate::error::Error::Other(e.to_string()))?;
    Ok(())
}
