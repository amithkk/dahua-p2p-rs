//! GStreamer HLS pipeline: appsrc → h264parse → mpegtsmux → hlssink2.
//!
//! Creates HLS segments (.ts) and a playlist (.m3u8) per channel
//! in a temp directory, served by the web module.

use std::path::{Path, PathBuf};

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use tracing::{info, warn, error};

use crate::error::{Error, Result};

/// A GStreamer HLS pipeline for one camera channel.
pub struct HlsPipeline {
    pipeline: gst::Pipeline,
    appsrc: gst_app::AppSrc,
    pub hls_dir: PathBuf,
    pub label: String,
}

impl HlsPipeline {
    /// Create a new HLS pipeline for the given channel.
    /// Writes HLS segments to `base_dir/ch{channel}/`.
    pub fn new(channel: u32, base_dir: &Path) -> Result<Self> {
        let hls_dir = base_dir.join(format!("ch{channel}"));
        Self::new_with_dir(&channel.to_string(), &hls_dir)
    }

    /// Create with an explicit output directory and label.
    pub fn new_with_dir(label: &str, hls_dir: &Path) -> Result<Self> {
        gst::init().map_err(|e| Error::Other(format!("GStreamer init: {e}")))?;
        info!("{label}: GStreamer initialized");

        std::fs::create_dir_all(hls_dir)
            .map_err(|e| Error::Other(format!("mkdir {}: {e}", hls_dir.display())))?;

        let playlist_path = hls_dir.join("playlist.m3u8");
        let segment_path = hls_dir.join("segment%05d.ts");

        // Use gst_parse_launch — hlssink2 is a bin, so link_many doesn't work
        let pipeline_str = format!(
            "appsrc name=src \
             ! h264parse config-interval=-1 \
             ! hlssink2 \
                 location={segment} \
                 playlist-location={playlist} \
                 target-duration=2 \
                 max-files=10 \
                 playlist-length=5",
            segment = segment_path.display(),
            playlist = playlist_path.display(),
        );

        info!("{label}: pipeline: {pipeline_str}");

        let pipeline = gst::parse::launch(&pipeline_str)
            .map_err(|e| Error::Other(format!("GStreamer parse_launch: {e}")))?
            .downcast::<gst::Pipeline>()
            .map_err(|_| Error::Other("Not a pipeline".into()))?;

        let appsrc = pipeline
            .by_name("src")
            .ok_or_else(|| Error::Other("No appsrc element".into()))?
            .downcast::<gst_app::AppSrc>()
            .map_err(|_| Error::Other("Not an AppSrc".into()))?;

        // Configure appsrc for live H.264 byte-stream
        appsrc.set_is_live(true);
        appsrc.set_do_timestamp(true);
        appsrc.set_format(gst::Format::Time);
        appsrc.set_caps(Some(
            &gst::Caps::builder("video/x-h264")
                .field("stream-format", "byte-stream")
                .build(),
        ));

        // Bus watcher for pipeline errors
        let bus = pipeline.bus().unwrap();
        let lbl = label.to_string();
        std::thread::spawn(move || {
            for msg in bus.iter_timed(gst::ClockTime::NONE) {
                match msg.view() {
                    gst::MessageView::Error(err) => {
                        error!("{lbl}: GStreamer error from {:?}: {}",
                            err.src().map(|s| s.path_string()), err.error());
                        if let Some(dbg_info) = err.debug() {
                            error!("{lbl}: debug: {dbg_info}");
                        }
                        break;
                    }
                    gst::MessageView::Warning(w) => {
                        warn!("{lbl}: GStreamer warning: {}", w.error());
                    }
                    gst::MessageView::Eos(_) => {
                        info!("{lbl}: GStreamer EOS");
                        break;
                    }
                    _ => {}
                }
            }
        });

        info!("{label}: HLS pipeline created → {}", hls_dir.display());

        Ok(Self {
            pipeline,
            appsrc,
            hls_dir: hls_dir.to_path_buf(),
            label: label.to_string(),
        })
    }

    /// Start the pipeline.
    pub fn start(&self) -> Result<()> {
        self.pipeline
            .set_state(gst::State::Playing)
            .map_err(|e| Error::Other(format!("Ch{}: pipeline start: {e}", self.label)))?;
        info!("Ch{}: HLS pipeline playing", self.label);
        Ok(())
    }

    /// Push H.264 Annex B data (concatenated NALUs with start codes) into the pipeline.
    /// Non-blocking: if the pipeline is backpressured, the data is dropped.
    pub fn push_data(&self, data: &[u8]) {
        let buffer = gst::Buffer::from_slice(data.to_vec());
        match self.appsrc.push_buffer(buffer) {
            Ok(_) => {}
            Err(gst::FlowError::Flushing) => {
                // Pipeline shutting down
                warn!("Ch{}: pipeline flushing", self.label);
            }
            Err(e) => {
                warn!("Ch{}: push_buffer: {e}", self.label);
            }
        }
    }

    /// Stop the pipeline.
    pub fn stop(&self) {
        let _ = self.appsrc.end_of_stream();
        let _ = self.pipeline.set_state(gst::State::Null);
    }
}

impl Drop for HlsPipeline {
    fn drop(&mut self) {
        self.stop();
    }
}
