pub mod remote_zip;
pub mod stream_tar;

pub use remote_zip::{RemoteZipArchive, RemoteZipEntry, RemoteZipReport, build_zip_archive};
pub use stream_tar::{
    ExtractionReport, StreamExtractConfig, StreamFormat, extract_from_reader,
    stream_extract_from_http,
};

/// Streaming post-processing / archive extraction modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExtractionMode {
    #[default]
    None,
    StreamTar,
    RemoteZip,
}
