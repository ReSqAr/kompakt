//! Finding a write in a node's unstable tail.

use bytes::Bytes;
use crossbeam_combinators::testing::ChannelTestExt as _;
use futures::StreamExt;
use std::sync::Arc;
use std::time::Duration;
use zslg_log::DataId;

/// Write `payload` until `reader`'s unstable tail shows it. Returns the entry
/// it found there and every write that was acknowledged.
///
/// An entry is in the tail only until a snapshot covers it, which may happen
/// between two looks. So one that is not found soon is written again.
pub(crate) async fn write_until_in_unstable_tail(
    writer: &Arc<dyn zslg_log::Writer>,
    reader: &Arc<dyn zslg_log::Reader>,
    payload: &Bytes,
    within: Duration,
) -> (DataId, Vec<DataId>) {
    let mut acked = Vec::new();
    let found = tokio::time::timeout(within, async {
        loop {
            let id = writer
                .write(payload.clone())
                .await
                .expect("quorum write succeeds");
            acked.push(id);
            for _ in 0..20 {
                let mut stream = reader.unstable_tail().into_test_stream();
                while let Some(item) = stream.next().await {
                    if let Ok(d) = item
                        && d.blob == *payload
                    {
                        return d.data_id;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    })
    .await
    .expect("written entry never appeared in the unstable tail");
    assert!(acked.contains(&found), "{found:?} is none of {acked:?}");
    (found, acked)
}
