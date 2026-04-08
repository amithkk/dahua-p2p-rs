//! GStreamer RTSP server output.
//!
//! Mounts at /{label}: /1 (ch1 main), /1s (ch1 sub), /2, /2s, etc.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use gstreamer_rtsp_server as gst_rtsp;
use gstreamer_rtsp_server::prelude::*;
use gstreamer::glib;
use tracing::info;

use crate::error::{Error, Result};

pub struct ChannelFeed {
    pub appsrc: gst_app::AppSrc,
}

pub struct RtspState {
    pub feeds: Arc<Mutex<HashMap<String, ChannelFeed>>>,
    /// Receives label when a client connects to a mount (for on-demand activation)
    pub client_rx: std::sync::mpsc::Receiver<String>,
    /// Labels with at least one active RTSP client
    pub active_clients: Arc<Mutex<std::collections::HashSet<String>>>,
}

/// Start RTSP server and run GLib main loop on the current thread.
/// Sends the RtspState back via `state_tx` before blocking on the main loop.
/// Must be called on a dedicated thread.
pub fn run_server(
    labels: Vec<String>,
    port: u16,
    state_tx: std::sync::mpsc::SyncSender<Result<RtspState>>,
) {
    gst::init().unwrap();

    let ctx = glib::MainContext::new();
    let _guard = match ctx.acquire() {
        Ok(g) => g,
        Err(e) => {
            let _ = state_tx.send(Err(Error::Other(format!("acquire context: {e}"))));
            return;
        }
    };

    match setup_server(&labels, port, &ctx) {
        Ok(state) => {
            let _ = state_tx.send(Ok(state));
            let main_loop = glib::MainLoop::new(Some(&ctx), false);
            info!("RTSP GLib main loop running");
            main_loop.run();
        }
        Err(e) => {
            let _ = state_tx.send(Err(e));
        }
    }
}

fn setup_server(labels: &[String], port: u16, ctx: &glib::MainContext) -> Result<RtspState> {
    let server = gst_rtsp::RTSPServer::new();
    server.set_service(&port.to_string());
    let mounts = server.mount_points().ok_or_else(|| Error::Other("No mount points".into()))?;
    let (client_tx, client_rx) = std::sync::mpsc::channel::<String>();
    let active_clients: Arc<Mutex<std::collections::HashSet<String>>> =
        Arc::new(Mutex::new(std::collections::HashSet::new()));
    let state = RtspState {
        feeds: Arc::new(Mutex::new(HashMap::new())),
        client_rx,
        active_clients: active_clients.clone(),
    };

    for label in labels {
        let factory = gst_rtsp::RTSPMediaFactory::new();
        factory.set_launch(&format!(
            "( appsrc name=src-{label} is-live=true do-timestamp=true format=time \
               caps=video/x-h264,stream-format=byte-stream,alignment=au,parsed=true \
             ! rtph264pay name=pay0 pt=96 config-interval=1 )"
        ));
        factory.set_shared(true);
        factory.set_latency(500);

        let feeds = state.feeds.clone();
        let lbl = label.clone();
        let ctx = client_tx.clone();
        let ac = active_clients.clone();
        factory.connect_media_constructed(move |_factory, media| {
            let bin = media.element().downcast::<gst::Bin>().expect("not a Bin");
            let name = format!("src-{lbl}");
            if let Some(src) = bin.by_name(&name) {
                let appsrc = src.downcast::<gst_app::AppSrc>().expect("not AppSrc");
                appsrc.set_format(gst::Format::Time);
                appsrc.set_is_live(true);
                appsrc.set_do_timestamp(true);
                info!("RTSP {lbl}: client connected");
                feeds.lock().unwrap().insert(lbl.clone(), ChannelFeed { appsrc });
                ac.lock().unwrap().insert(lbl.clone());
                let _ = ctx.send(lbl.clone());
            }

            // Track when last client disconnects
            let lbl2 = lbl.clone();
            let ac2 = ac.clone();
            media.connect_unprepared(move |_media| {
                info!("RTSP {lbl2}: no more clients");
                ac2.lock().unwrap().remove(&lbl2);
            });
        });

        let mount = format!("/{label}");
        mounts.add_factory(&mount, factory);
        info!("RTSP mount: rtsp://0.0.0.0:{port}{mount}");
    }

    let _id = server.attach(Some(ctx))
        .map_err(|e| Error::Other(format!("RTSP server failed to start on port {port} (is it already in use?): {e}")))?;
    info!("RTSP server at rtsp://0.0.0.0:{port}/");

    Ok(state)
}
