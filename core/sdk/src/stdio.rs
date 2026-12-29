//! Taking over an open file from the runner.

use crate::protocol::{Error, Result};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

/// The one file that is sent at the socket `path`, see [`Request::Stdio`](crate::protocol::Request).
#[cfg(feature = "stdio")]
pub(crate) fn receive(path: &Path) -> Result<Arc<File>> {
    use rustix::io::retry_on_intr;
    use rustix::net::{recvmsg, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags};
    let socket = std::os::unix::net::UnixStream::connect(path)?;
    let mut space = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut files = RecvAncillaryBuffer::new(&mut space);
    let mut byte = [0];
    retry_on_intr(|| {
        let mut data = [std::io::IoSliceMut::new(&mut byte)];
        recvmsg(&socket, &mut data, &mut files, RecvFlags::empty())
    })
    .map_err(std::io::Error::from)?;
    let sent = files.drain().find_map(|message| match message {
        RecvAncillaryMessage::ScmRights(mut files) => files.next(),
        _ => None,
    });
    let file = sent.ok_or_else(|| Error::fatal("the runner sent no file"))?;
    Ok(Arc::new(file.into()))
}

#[cfg(not(feature = "stdio"))]
pub(crate) fn receive(_: &Path) -> Result<Arc<File>> {
    Err(Error::fatal("protocol misuse: this connector does not use standard input or output"))
}
