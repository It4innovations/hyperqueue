use crate::TaskId;
use crate::comm::{deserialize, serialize};
use crate::internal::worker::state::WorkerStateRef;
use bytes::{Bytes, BytesMut};
use futures::{Sink, SinkExt, Stream, StreamExt};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct Notification {
    pub message: Box<[u8]>,
}

#[derive(Serialize, Deserialize)]
pub enum NotificationResponse {
    Ok,
}

pub(crate) async fn notify_local_connection_handler(
    worker_ref: WorkerStateRef,
    mut rx: impl Stream<Item = Result<BytesMut, std::io::Error>> + Unpin,
    mut tx: impl Sink<Bytes> + Unpin,
    task_id: TaskId,
) -> crate::Result<()> {
    while let Some(data) = rx.next().await {
        let data = data?;
        let notify_message: Notification = deserialize(&data)?;
        worker_ref
            .get_mut()
            .send_notify(task_id, notify_message.message);
        let data = serialize(&NotificationResponse::Ok)?;
        let _ = tx.send(data.into()).await;
    }
    Ok(())
}
