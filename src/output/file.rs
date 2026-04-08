//! File output — save raw DHAV stream to disk.

use std::io::Write;
use std::path::Path;

use crate::error::Result;

pub struct FileOutput {
    file: std::fs::File,
    bytes_written: usize,
}

impl FileOutput {
    pub fn new(path: &Path) -> Result<Self> {
        let file = std::fs::File::create(path)?;
        Ok(Self {
            file,
            bytes_written: 0,
        })
    }

    pub fn write_dhav(&mut self, data: &[u8]) -> Result<()> {
        self.file.write_all(data)?;
        self.bytes_written += data.len();
        Ok(())
    }

    pub fn bytes_written(&self) -> usize {
        self.bytes_written
    }
}
