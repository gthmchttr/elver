//! A file that is being written: on this machine or on its way to an object store.

use crate::sink::flush;
use elver_cloud::{Ready, Writer};
use elver_sdk::{Error, Result};
use std::fs::File;
use std::io::{Error as IoError, Result as IoResult, Write};
use std::sync::{Arc, Mutex};

pub enum Out {
    Disk(File),
    Store(Arc<Upload>),
}

/// Everything is sent in order, so only one lane at a time can write.
pub struct Upload(Mutex<Stage>);

enum Stage {
    Open(Writer),
    Ready(Ready),
    /// Why it cannot be completed. Libraries may only pass on the text of an error.
    Failed(Error),
}

impl Upload {
    fn new(writer: Writer) -> Arc<Self> {
        Arc::new(Self(Mutex::new(Stage::Open(writer))))
    }

    pub(crate) fn write(&self, bytes: &[u8]) -> Result<()> {
        let mut stage = self.0.lock().unwrap();
        let done = match &mut *stage {
            Stage::Open(writer) => writer.write(bytes),
            Stage::Ready(_) => Err(Error::fatal("a complete file cannot be added to")),
            Stage::Failed(e) => return Err(e.clone()),
        };
        done.inspect_err(|e| *stage = Stage::Failed(e.clone()))
    }

    fn finish(&self) -> Result<Ready> {
        let mut stage = self.0.lock().unwrap();
        let interrupted = Stage::Failed(Error::fatal("an upload was interrupted"));
        let done = match std::mem::replace(&mut *stage, interrupted) {
            Stage::Open(writer) => writer.finish(),
            Stage::Ready(ready) => Ok(ready),
            Stage::Failed(e) => Err(e),
        };
        *stage = match &done {
            Ok(ready) => Stage::Ready(ready.clone()),
            Err(e) => Stage::Failed(e.clone()),
        };
        done
    }
}

impl Out {
    pub(crate) fn upload(writer: Writer) -> Self {
        Self::Store(Upload::new(writer))
    }

    pub(crate) fn try_clone(&self) -> IoResult<Self> {
        Ok(match self {
            Self::Disk(file) => Self::Disk(file.try_clone()?),
            Self::Store(upload) => Self::Store(upload.clone()),
        })
    }

    /// The error that is behind one of a format, if it could not write.
    pub(crate) fn explain<T>(&self, result: Result<T>) -> Result<T> {
        match (result, self) {
            (Err(e), Self::Store(upload)) => Err(match &*upload.0.lock().unwrap() {
                Stage::Failed(why) => why.clone(),
                _ => e,
            }),
            (result, _) => result,
        }
    }

    /// The same if the size is not known.
    pub(crate) fn ready(&self) -> Result<Ready> {
        match self {
            Self::Disk(_) => Err(Error::fatal("it is not in a store")),
            Self::Store(upload) => upload.finish(),
        }
    }

    /// Nothing follows, and `size` was written. On disk it survives a power failure from now on.
    /// For a store this returns what to commit.
    pub(crate) fn complete(&self, size: u64) -> Result<Option<Ready>> {
        let (is, ready) = match self {
            Self::Disk(file) => {
                flush(file)?;
                (file.metadata()?.len(), None)
            }
            Self::Store(upload) => {
                let ready = upload.finish()?;
                (ready.size, Some(ready))
            }
        };
        if is != size {
            let why = "refusing to commit: a staged file does not have the size that was written";
            return Err(Error::fatal(why));
        }
        Ok(ready)
    }
}

impl Write for Out {
    fn write(&mut self, bytes: &[u8]) -> IoResult<usize> {
        match self {
            Self::Disk(file) => file.write(bytes),
            Self::Store(upload) => {
                upload.write(bytes).map_err(IoError::other)?;
                Ok(bytes.len())
            }
        }
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}
