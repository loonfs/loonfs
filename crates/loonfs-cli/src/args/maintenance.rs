//! The `maintenance` commands.

use super::flags::PaginationArgs;
use super::parse::parse_change_seq;
use clap::{Args, Subcommand, ValueHint};
use loonfs_types::{CommitSeq, PoolId};
use std::num::NonZeroU64;

#[derive(Debug, Subcommand)]
pub(crate) enum MaintenanceCommand {
    /// Fold the WAL tail if it's due, and compact metadata until nothing is due.
    ///
    /// A compaction unit can take minutes, so the command can too. It
    /// stops after 16 compaction units. A `due` outcome means that work
    /// remains, and a later job continues it. On a server whose
    /// `writer_builds` setting is false, the command folds the tail when
    /// it's due and compacts nothing. On an embedded profile, the command
    /// runs as the namespace's writer, so it fences a server that writes
    /// the namespace.
    Metadata(MaintenanceMetadataArgs),
    /// Fold the WAL tail whatever its length, and compact metadata until
    /// nothing is due.
    ///
    /// On an embedded profile, the command runs as the namespace's writer,
    /// so it fences a server that writes the namespace.
    Fold,
    /// Show the maintenance that the namespace's writer has due, and when
    /// each item that isn't due yet becomes due.
    ///
    /// The items are a fold, a metadata compaction unit, a retention advance
    /// under the namespace's window, and, on a server whose configuration
    /// includes the grep index (whether or not its writer builds), index
    /// work. The command reads the namespace and writes
    /// nothing, so it claims nothing, on an embedded profile too.
    Due,
    /// List the snapshot inventory: every snapshot, user snapshots and fork snapshots.
    Snapshot {
        #[command(subcommand)]
        command: MaintenanceSnapshotCommand,
    },
    /// Inspect and manage the grep index.
    Index {
        #[command(subcommand)]
        command: MaintenanceIndexCommand,
    },
    /// Manage retained replay history.
    Retention {
        #[command(subcommand)]
        command: MaintenanceRetentionCommand,
    },
    /// Collect aged, unreferenced objects, including grep index objects when the deployment
    /// maintains the index.
    Gc,
    /// Collect a pool's content objects and upload records.
    Pool {
        #[command(subcommand)]
        command: MaintenancePoolCommand,
    },
    /// Inspect and manage the profile's object store.
    Store {
        #[command(subcommand)]
        command: MaintenanceStoreCommand,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum MaintenanceSnapshotCommand {
    /// List every snapshot in snapshot ID order, user snapshots and fork snapshots.
    ///
    /// Expired snapshots remain listed until garbage collection deletes them.
    List(MaintenanceSnapshotListArgs),
}

#[derive(Debug, Subcommand)]
pub(crate) enum MaintenanceIndexCommand {
    /// Enable the grep index and wait for its backfill to reach the
    /// sequence the namespace was at when this command started.
    ///
    /// Against a server whose `writer_builds` setting is false, the server
    /// only records the entry, so without --max-steps or --deadline-ms the
    /// command waits until a builder has built the backfill. On an
    /// embedded profile, the command runs as the namespace's writer, so it
    /// fences a server that writes the namespace. The writer can refuse to
    /// publish a step's changes. When another publication changed the index
    /// first, the next step plans from that change, and for any other reason
    /// (such as an object store that returns no checksum) the command fails
    /// with the reason, because every later step would be refused the same
    /// way.
    Enable(MaintenanceIndexEnableArgs),
    /// Disable the grep index.
    ///
    /// On an embedded profile, the command runs as the namespace's writer,
    /// so it fences a server that writes the namespace.
    Disable,
    /// Show whether the grep index is disabled, backfilling, or active.
    Status,
}

#[derive(Debug, Subcommand)]
pub(crate) enum MaintenanceRetentionCommand {
    /// Advance the retention floor and discard older replay history.
    ///
    /// The floor moves to the folded manifest head unless a target is given.
    /// Whatever the target, the floor doesn't pass a commit that's less than
    /// 24 hours old, and the output shows the floor that the advance reached.
    /// A later base compaction keeps every file revision above the floor and
    /// each file's newest revision at or below it. To keep the namespace's
    /// retention window, pass --window, because an advance without a target
    /// can pass commits that the window keeps. When the output shows when
    /// an advance under the window comes due, run the command with --window
    /// then. On an embedded profile, the command runs as the namespace's
    /// writer, so it fences a server that writes the namespace.
    Advance(MaintenanceRetentionAdvanceArgs),
    /// Set or clear the namespace's retention window.
    ///
    /// An advance under the namespace's window, such as the server's
    /// maintenance round sends, keeps this much of the namespace's history.
    /// Once the namespace's window is cleared, no such advance moves the
    /// namespace's floor. On an embedded profile, the command
    /// runs as the namespace's writer, so it fences a server that writes
    /// the namespace.
    Window(MaintenanceRetentionWindowArgs),
}

#[derive(Debug, Subcommand)]
pub(crate) enum MaintenancePoolCommand {
    /// Collect a pool's aged, unreferenced content objects and upload records.
    ///
    /// Without a pool ID, the command collects the pool of the selected
    /// namespace, which `loonfs namespace show` prints.
    Gc(MaintenancePoolGcArgs),
}

#[derive(Debug, Subcommand)]
pub(crate) enum MaintenanceStoreCommand {
    /// Test the object-store operations LoonFS requires.
    Probe,
}

#[derive(Debug, Args)]
pub(crate) struct MaintenanceIndexEnableArgs {
    /// Return as soon as the index is enabled, without waiting for the
    /// backfill.
    #[arg(long, conflicts_with_all = ["max_steps", "deadline_ms"])]
    pub no_wait: bool,
    /// Stop after this many steps (one bounded index step on an embedded
    /// profile, or one status check on a remote profile). The command exits
    /// nonzero and reports how far the index got.
    #[arg(long)]
    pub max_steps: Option<u64>,
    /// Stop after this many milliseconds. The command exits nonzero and
    /// reports how far the index got.
    #[arg(long)]
    pub deadline_ms: Option<u64>,
}

#[derive(Debug, Args)]
pub(crate) struct MaintenanceRetentionAdvanceArgs {
    /// Advance the floor to this sequence, or to the folded manifest head
    /// when that's lower.
    #[arg(long, conflicts_with = "before", value_parser = parse_change_seq)]
    pub to_seq: Option<CommitSeq>,
    /// Advance the floor to the last commit made at or before this Unix
    /// time, in milliseconds.
    #[arg(long, value_name = "UNIX_MS")]
    pub before: Option<u64>,
    /// Advance the floor under the namespace's retention window, to the
    /// last commit made at or before the current time minus the window. A
    /// namespace without a window keeps its floor.
    #[arg(long, conflicts_with_all = ["to_seq", "before"])]
    pub window: bool,
}

#[derive(Debug, Args)]
pub(crate) struct MaintenanceRetentionWindowArgs {
    /// The namespace's new retention window, in milliseconds, at least
    /// 86400000 (24 hours).
    #[arg(long, required_unless_present = "clear", conflicts_with = "clear")]
    pub retention_window_ms: Option<NonZeroU64>,
    /// Clear the namespace's window, so that no advance under the window
    /// moves the namespace's floor.
    #[arg(long)]
    pub clear: bool,
}

#[derive(Debug, Args)]
pub(crate) struct MaintenanceSnapshotListArgs {
    #[command(flatten)]
    pub pagination: PaginationArgs,
}

#[derive(Debug, Args)]
pub(crate) struct MaintenanceMetadataArgs {
    /// Fold the visible WAL tail into metadata segments when it reaches this
    /// many WAL objects (server default when omitted).
    #[arg(long)]
    pub max_wal_tail_objects: Option<NonZeroU64>,
}

#[derive(Debug, Args)]
pub(crate) struct MaintenancePoolGcArgs {
    /// Pool to collect. When omitted, the selected namespace's pool.
    #[arg(value_hint = ValueHint::Other, conflicts_with = "namespace")]
    pub pool_id: Option<PoolId>,
}
