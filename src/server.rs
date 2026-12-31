//! HTTP server around the S3 implementation.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use hyper_util::server::graceful::GracefulShutdown;
use s3s::service::S3ServiceBuilder;
use tokio::net::TcpListener;

use crate::access::Keys;
use crate::s3::StorageBox;
use crate::store::Store;

pub async fn serve(
    listener: TcpListener,
    store: Arc<Store>,
    keys: Keys,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    let service = {
        let mut builder = S3ServiceBuilder::new(StorageBox::new(store));
        // With authentication configured, anonymous requests are rejected.
        let (auth, access) = keys.split();
        builder.set_auth(auth);
        builder.set_access(access);
        builder.build()
    };

    let http = Builder::new(TokioExecutor::new());
    let graceful = GracefulShutdown::new();
    let mut shutdown = std::pin::pin!(shutdown);

    loop {
        let socket = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((socket, _)) => socket,
                Err(error) => {
                    tracing::error!(%error, "accept");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
            () = &mut shutdown => break,
        };
        let connection = http.serve_connection(TokioIo::new(socket), service.clone());
        let connection = graceful.watch(connection.into_owned());
        tokio::spawn(async move {
            let _ = connection.await;
        });
    }

    let _ = tokio::time::timeout(Duration::from_secs(30), graceful.shutdown()).await;
    Ok(())
}
