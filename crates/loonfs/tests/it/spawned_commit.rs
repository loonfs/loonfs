//! A put that an embedder spawns from its own async functions.

use crate::common::*;
use loonfs::PutFileOptions;
use std::future::Future;

/// An embedder can spawn a commit from ten layers of its own async
/// functions without raising its recursion limit, because the compiler
/// proves the commit's future `Send` within the default limit.
#[tokio::test]
async fn a_put_spawned_from_ten_async_layers_publishes() {
    let directory = tempfile::tempdir().expect("tempdir");
    let runtime = open_runtime_async(store(directory.path()), "writer").await;
    let namespace_id = namespace(&runtime).await;
    let namespace = runtime.namespace_writer(&namespace_id).await.expect("open");
    let task = tokio::spawn(async move {
        let options = PutFileOptions::default();
        let put = || namespace.put_file_with_options("/a.txt", b"a", &options);
        let put = || layer(|| layer(|| layer(|| layer(|| layer(put)))));
        layer(|| layer(|| layer(|| layer(|| layer(put))))).await
    });
    task.await.expect("the put's task").expect("put");
}

/// Awaits the future that `inner` makes in an async function of its own,
/// as each function of an embedder's call chain does.
async fn layer<F: Future>(inner: impl FnOnce() -> F) -> F::Output {
    inner().await
}
