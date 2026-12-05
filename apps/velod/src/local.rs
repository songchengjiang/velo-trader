use std::{future::Future, io, sync::Arc, time::Duration};

use tokio::{sync::Semaphore, time::timeout};
use velo_command::{
    ipc::{FrameError, LocalConnection, LocalListener, read_frame, write_frame},
    protocol::{CommandError, Reply, Request},
};

const MAX_CONNECTIONS: usize = 32;
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);

pub async fn run(
    mut listener: LocalListener,
    shutdown: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    let available = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            result = &mut shutdown => return result,
            connection = listener.accept() => {
                let stream = connection?;
                if let Ok(permit) = available.clone().try_acquire_owned() {
                    tokio::spawn(async move {
                        let _permit = permit;
                        serve(stream).await;
                    });
                }
            }
        }
    }
}

async fn serve(mut stream: LocalConnection) {
    let result = match timeout(FRAME_TIMEOUT, read_frame(&mut stream)).await {
        Ok(Ok(Some(Request { expression }))) => crate::command::evaluate(&expression),
        Ok(Err(error)) => Err(frame_error(error)),
        Ok(Ok(None)) | Err(_) => return,
    };
    let mut reply = Reply::from(result);
    if let Err(error) = crate::report(&reply) {
        reply = Reply::CommandError {
            error: CommandError::new(
                "output_failed",
                format!("Could not write command result: {error}"),
            ),
        };
    }
    let _ = timeout(FRAME_TIMEOUT, write_frame(&mut stream, &reply)).await;
}

fn frame_error(error: FrameError) -> CommandError {
    let code = match error {
        FrameError::UnsupportedVersion { .. } => "unsupported_version",
        _ => "invalid_frame",
    };
    CommandError::new(code, error.to_string())
}
