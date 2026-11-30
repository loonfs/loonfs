//! Writes and reads one file through an embedded runtime on the local
//! filesystem.

use loonfs::{
    ActorId, CreateNamespaceOptions, DestinationBehavior, LoonFs, NamespaceId, PutFileOptions,
    StoreConfig, WriterId,
};
use loonfs_objectstore::local_fs_store::LocalFsStoreConfig;

#[allow(
    clippy::print_stdout,
    reason = "example binary prints the file content it reads"
)]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // This example intentionally prints the file content it just read.
    let root = std::env::temp_dir().join("loonfs-embedded-local-fs-example");

    // This short-lived example runs no maintenance of its own. A
    // long-running host would maintain its namespaces on a cadence.
    let runtime = LoonFs::builder(
        StoreConfig::LocalFs(LocalFsStoreConfig {
            root: root.to_string_lossy().into_owned(),
            key_prefix: None,
        }),
        loonfs::Context::Service,
    )
    .writer_id(WriterId::parse("embedded-example")?)
    .build()
    .await?;

    let namespace_id = NamespaceId::parse("demo")?;
    let actor = ActorId::parse("embedded-example")?;
    runtime
        .create_namespace_with_options(
            &namespace_id,
            &actor,
            &CreateNamespaceOptions {
                allow_existing: true,
                ..Default::default()
            },
        )
        .await?;
    let namespace = runtime.open_namespace(&namespace_id)?;
    namespace
        .put_file_with_options(
            "/hello.txt",
            b"hello from embedded LoonFS\n",
            &actor,
            &PutFileOptions {
                behavior: DestinationBehavior::Replace,
                ..Default::default()
            },
        )
        .await?;

    let file = namespace.read_file("/hello.txt").await?;
    println!("{}", String::from_utf8_lossy(&file.bytes));

    runtime.shutdown().await?;
    Ok(())
}
