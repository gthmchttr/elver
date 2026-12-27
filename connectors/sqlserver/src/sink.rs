use crate::settings::Settings;
use elver_sdk::protocol::StreamId;
use elver_sdk::{ByStream, Cancel, Result, Sink, Target};
pub struct SqlServerSink {
    pub settings: Settings,
    pub timeouts: ByStream<i64>,
}
impl Sink for SqlServerSink {
    fn check(&self, _: &Cancel) -> Result<()> {
        todo!()
    }
    fn lock(&self, _: &str, _: &[StreamId], _: &str, _: &Cancel) -> Result<Box<dyn Target>> {
        todo!()
    }
}
