# loonfs-cli

`loonfs-cli` provides the `loonfs` command, which you can use to manage profiles, namespaces, and namespace maintenance, and to work with files and directories by path. To use LoonFS from a Rust program instead, use the `loonfs` crate to embed the runtime, or `loonfs-client` to call a LoonFS server. To run a server, use `loonfs-server`.

A "profile" is an entry in the config file that tells the CLI which object store or server to use. A remote profile sends requests to a LoonFS server. An embedded profile (`local`, `s3`, `r2`, `gcs`, or `abs`) reads and writes the object store directly. It runs the HTTP API (`loonfs-http`) in memory, on top of its own runtime handles, and the CLI sends requests to that in-memory HTTP API through the same client that a remote profile uses. Because of that, both kinds of profile follow the same API contract. An embedded profile doesn't open a network listener and doesn't need a bearer token.

On an embedded profile, `loonfs maintenance index enable` runs its bounded index steps directly on the local runtime handles, instead of through the HTTP API. A command on an embedded profile returns only after the [folds](../../docs/specs/glossary.md#fold) and metadata compactions that its writes started have finished.

Requests through an embedded profile work as follows:

- **Validation and errors.** Requests go through the HTTP API's validation, error envelope, and JSON body limits. A failed request reports the HTTP API's request ID and error details.
- **Deadline.** The HTTP API cancels a request that runs longer than 60 seconds (the server's default deadline). Routes that stream file content and maintenance jobs aren't subject to that deadline.
- **Concurrency.** The HTTP API admits at most 8 concurrent uploads and 16 concurrent downloads, the same defaults as the server.
- **Transfer size.** The upload and download size limits are `u64::MAX`, so embedded transfers aren't limited in size.
- **Downloads.** An interrupted download starts again from the beginning, through any profile. Progress for a single-file `loonfs get` counts the bytes received, but doesn't show a total.
- **Uploads.** A file upload records its prepared commit request. If you rerun the command after the process restarts, the rerun submits that request again and renews its content token through the upload session, so the file isn't uploaded again.

If another writer [fences](../../docs/specs/glossary.md#fence) an embedded profile's [writer session](../../docs/specs/glossary.md#writer-session), that session can't be used again. The request fails with `writer_fenced`, and so does every later write to that namespace by the same command. The next command starts a new writer session, which takes the namespace.

If writes to one namespace keep failing with `writer_fenced`, its traffic is being sent to two writers. Send all of that namespace's traffic to one writer.

## Shell completion

`loonfs completion` prints a completion script for Bash, Zsh, Fish, PowerShell, or Elvish:

```sh
loonfs completion --shell zsh
```

If you omit `--shell`, the CLI chooses the shell from `$SHELL`.

For example, to enable Zsh completion in the current shell, run:

```sh
source <(loonfs completion --shell zsh)
```

## Command Reference

This reference lists the CLI's commands and flags, how the CLI chooses its config file, and how transfers, progress, and other behaviors work.

```text
LoonFS CLI Command Reference

`loonfs` works with profiles, namespaces, and path-based filesystem operations.

Global flags
  --config <path>
    Config file to use, ahead of LOONFS_CONFIG and the default location

  --json
    Emit machine-readable JSON instead of human output. A failure prints
    the same envelope on stderr, with an `error` object instead of `data`.
    That includes a command line the parser rejected (an unknown command, a
    bad value, or a missing option), whose error includes
    `"kind": "parse_error"` and the code `invalid_usage`. A parse failure
    exits with status 2, and a command that ran and failed exits with
    status 1, so you can tell the two apart without reading the message

  --no-retry
    Disable bounded retry of `server_busy`, `commit_queue_full`,
    `shutting_down`, and transport errors

  --no-input
    Never prompt. Fail instead when input would be required

  --no-progress
    Don't show progress while a transfer runs, either on a terminal or
    under --json

  -h, --help
    Show command help

  -V, --version
    Print the version string, as `loonfs version` does

Selectors
  Every command that reaches a store accepts:
    --profile <name>
      Profile to use. If omitted, the CLI uses LOONFS_PROFILE and then the
      configured default.
    LOONFS_PROFILE=<name>
      Default profile for the current environment.

  Commands that address one namespace also accept:
    --namespace <name>
      Namespace to run against, defaulting to the profile's default
    LOONFS_NAMESPACE=<name>
      Default namespace for the current environment. --namespace takes
      precedence over it, and it takes precedence over the profile default

  Commands that commit (put, mkdir, rm, mv, cp, restore) accept:
    -m, --message <message>
      Annotation recorded on the commit and shown by `loonfs changes`

    --commit-id <id>
      Idempotency key for the commit. One is generated when omitted, and
      reported in the output. To retry safely, resubmit the same ID. The
      message is part of the commit's identity, so the same ID with a
      different message is a conflict

Setup and configuration
  loonfs init
    Interactively create the config file and a first profile, and make
    that profile the default. The command fails if the config file already
    exists

  loonfs config path
    Print the path of the config file this invocation uses, and which rule
    selected it

  loonfs config show
    Print the config file (secrets redacted)

  loonfs version
    Print version and build metadata

Config file location
  Each invocation uses one config file, selected by the first rule that
  applies:
    1. --config <path>
    2. LOONFS_CONFIG=<path>
    3. $XDG_CONFIG_HOME/loonfs/config.toml, when XDG_CONFIG_HOME is an
       absolute directory path
    4. ~/.config/loonfs/config.toml
  Profile selection uses --profile, then LOONFS_PROFILE=<name>, then the
  configured default. Namespace selection uses --namespace, then
  LOONFS_NAMESPACE=<name>, then the profile default.

  A path given to --config or LOONFS_CONFIG is the file this invocation
  uses, whether or not the file exists yet, and `loonfs init` creates the
  directories it needs. You can use this to get past a config file that
  this build won't read. An unknown key is an error, so every command that
  reads the file fails until you fix the file or point the CLI at a
  different one. Each of those errors identifies the file and what's wrong
  in it, and describes both of those options.

  `loonfs config path` doesn't read the file, so it still works when the
  file is unreadable.

  Whether the file exists doesn't affect which rule applies. An unset or
  relative XDG_CONFIG_HOME uses the default in rule 4. An absolute
  XDG_CONFIG_HOME selects rule 3, even before the file is created.

Profile management
  loonfs profile create s3 <name> [s3-options]
  loonfs profile create r2 <name> [r2-options]
  loonfs profile create gcs <name> [gcs-options]
  loonfs profile create abs <name> [abs-options]
  loonfs profile create local <name> [local-options]
  loonfs profile create remote <name> [remote-options]
    Add a provider-specific profile to the config file

  loonfs profile list
    List configured profiles and mark the default

  loonfs profile show [name]
    Show one profile (secrets redacted). Without a name, show the profile
    selected by LOONFS_PROFILE or the configured default.

  loonfs profile update <provider> <name> [update-options]
    Update fields of an existing profile. If you pass no flags and the CLI
    is running on a terminal, it asks for each field instead

  loonfs profile delete <name>
    Delete a profile from the config file

  loonfs profile use <name>
    Make a profile the default

Namespace management
  loonfs namespace create [namespace] [--retention-window-ms <ms>] [--actor-id <stable-id>]
    Create a new empty namespace. Without a namespace ID, the CLI generates
    an ID, prints it on stderr before it sends the request, and shows it
    with the new namespace. With --json, the ID appears only in the result.
    A new namespace has no administrators. Set them with
    `loonfs access set / --grant <principal>=admin` without principals.
    --retention-window-ms sets how many milliseconds of the namespace's
    history that an advance under the window keeps, such as the server's
    maintenance round sends, at least 86400000 (24
    hours). Without this option, the namespace's window is the server's
    retention_window_ms setting, if the server has that setting

  loonfs namespace show [namespace]
    Show the selected namespace's status, creator, retention window, and
    pool ID

  loonfs namespace list [--limit <n>] [--page-size <n>] [--cursor <cursor>]
                        [--all] [--jsonl] [--include-deleted]
    List the store's namespaces in object-key order: namespace ID order,
    except that an ID sorts after the longer IDs that extend it with - or .
    Deleted namespaces are left out unless --include-deleted is set, and
    then each one shows the time it was deleted. Namespaces whose creation
    hasn't finished are left out. Without --page-size, each request lists
    up to 100 namespaces

  loonfs namespace fork <source> [new-namespace] [--snapshot-id <id>]
                        [--actor-id <stable-id>]
    Fork a namespace into a new one. Without a new namespace ID, the CLI
    generates an ID, prints it on stderr before it sends the request, and
    shows it with the new namespace. With --json, the ID appears only in the
    result. The fork shares the source's existing content and metadata
    objects without copying the filesystem. Forking the current head might
    first fold the source's outstanding WAL tail. Use --snapshot-id to fork
    from an unexpired snapshot instead of the current head.

  loonfs namespace delete <namespace> [--expected-head-seq <seq>] [--yes]
    Delete a namespace. The deletion can't be undone, and the namespace ID
    can't be created or forked into again. Garbage collection later
    retires the namespace and deletes its metadata objects. To confirm,
    type the ID back at the prompt or pass --yes. With --expected-head-seq,
    the command deletes only if the namespace head is still at that
    sequence

  loonfs merge <namespace> --source-namespace-id <fork>
               [--source-through-seq <seq>] [--record <path>] [--abandon]
               [--actor-id <stable-id>]
    Merge a fork into the namespace it was forked from. A merge that's too
    large is merged in pieces. A merge that conflicts is rebased into a new
    fork, and because the command doesn't resolve conflicts, it then fails
    with the conflicts and the new fork to inspect. If the rebase applied
    every change, the command merges the new fork instead. On a terminal,
    the command prints one line for each step. --source-through-seq merges
    the fork's commits through that sequence instead of through its head.

    The command saves the session in a record file after every step, under
    $XDG_STATE_HOME/loonfs/merges (or ~/.local/state/loonfs/merges when
    XDG_STATE_HOME is unset) unless --record points to another file. A rerun
    resumes the session, and it has to use the same actor and
    --source-through-seq. The command removes the record once the session is merged
    or abandoned. Without a record, it recovers the session's new forks
    from the namespace's fork snapshots. --abandon abandons a failed session and
    deletes the new forks that its rebases created

  loonfs use <namespace>
    Set the default namespace for a profile. This sets the interactive
    default. Automation that runs concurrently should pass --namespace or
    set LOONFS_NAMESPACE instead

  loonfs current
    Show the selected profile and namespace

Snapshot management
  loonfs snapshot create [--name <label>] [--ttl-ms <ms>]
    Save the selected namespace's current state as a new snapshot. Every call
    creates a new snapshot. The name is an optional label, not a key, and
    a snapshot created without --name has no label. --ttl-ms sets
    an expiry. Without it, the snapshot lasts until it's deleted. An
    expired snapshot can't be read or forked

  loonfs snapshot list [--limit <n>] [--page-size <n>]
                       [--cursor <cursor>] [--all] [--jsonl]
    List snapshots in snapshot ID order. Expired and deleted snapshots
    are left out

  loonfs snapshot extend <snapshot-id> --ttl-ms <ms>
    Keep an unexpired snapshot available for longer. The expiry never
    moves earlier

  loonfs snapshot delete <snapshot-id>
    Delete the snapshot. Deleting a missing snapshot succeeds, so the
    command can be repeated

Pagination
  ls, grep, revisions, trash, changes, namespace list, snapshot list, and
  maintenance snapshot list return one page by default. --limit sets the
  total maximum across pages, --page-size sets the size of each request,
  and --cursor resumes a previous result. --all fetches every page for human
  output. --json returns a bounded document and can't be combined with
  --all. Use --jsonl to stream every result. --jsonl prints only the items,
  without envelope fields such as the namespace, head sequence, or
  trailing cursor. changes uses --after instead of --cursor.

Reading
  loonfs ls [path] [--limit <n>] [--page-size <n>] [--cursor <cursor>]
                   [--all] [--jsonl] [--snapshot-id <id>]
    List the entries of a directory, or `/` when the path is omitted

  loonfs stat <path> [--snapshot-id <id>]
  loonfs stat --inode <inode-id>
    Describe a path or visible inode. The output includes its kind, size,
    revision, content digest, and attributes

  loonfs cat <path> [--revision <n>] [--snapshot-id <id>]
    Print a file's content to stdout. --revision prints that revision
    instead of the current content

  loonfs get <remote-path> [local-destination] [-r] [--revision <n>]
             [--snapshot-id <id>] [--force]
    Download a file (or directory tree with -r) to a local path. For
    recursive downloads, the local destination is the root of the
    downloaded contents. Existing files aren't overwritten unless --force
    is set. --revision downloads an older revision of one file

  loonfs grep <pattern> [--path <path>] [-i] [--limit <n>]
                        [--page-size <n>] [--cursor <cursor>] [--all] [--jsonl]
                        [--allow-scan] [--allow-stale]
    Search file content through the gram index, with a pattern in the Rust
    regex dialect (`^` and `$` match at line boundaries). -i ignores ASCII
    case, --path limits the search to a subtree, --allow-scan
    permits a bounded scan for patterns with no literal bytes, and
    --allow-stale permits results that leave out an unindexed tail that's
    too large to scan

Writing
  Every writing command, including namespace create and namespace fork,
  accepts --actor-id <stable-id>. The flag overrides LOONFS_ACTOR_ID, which
  overrides the profile's actor_id. Without any of them, the actor ID
  defaults to loonfs-cli, which identifies the tool, not the person
  running it.

  Every command that reaches a namespace accepts --principals <a,b>. The
  flag overrides LOONFS_PRINCIPALS, which overrides the profile's
  principals field. With principals, LoonFS checks each request against
  the namespace's access rows. Without principals, the CLI sends
  `Loonfs-Context: service`, and LoonFS checks no rights.

  loonfs put <local-path|-> [remote-path] [-r] [--force]
             [--expected-inode-id <id>] [--expected-revision <n>]
             [--actor-id <id>]
    Upload a local file, standard input when the local path is `-`, or with
    -r the directory tree rooted at the local path. --force replaces an
    existing destination. The expected value flags replace the file only if
    it still has the inode, and optionally the revision, that you read. A
    revision precondition requires the inode precondition, and neither can
    be used with -r

  loonfs append <local-path|-> <remote-path> [--expected-inode-id <id>]
                [--expected-revision <n>] [--actor-id <id>]
    Add the bytes of a local file, or of standard input when the local path
    is `-`, to the end of an existing file as its next revision. One append
    can add from 1 byte to 256 KiB. The expected value flags append only if
    the file still has the inode and optional revision that you read

  loonfs mkdir <path> [-p] [--actor-id <id>]
    Create a directory. -p creates missing parent directories as well, and
    succeeds when the directory is already there

  loonfs annotate <path> [--set key=value]... [--remove key]...
                         [--attributes-json '<update>']
                         [--expected-inode-id <n>]
                         [--expected-attributes-revision <n>]
                         [--actor-id <id>]
    Write and remove attributes on a file or directory. --set takes
    key=value, and the key ends at the first `=`, so the value can contain
    more of them. --remove takes a key. Both flags can be repeated.
    Attribute values must be strings. --attributes-json accepts an update
    document in the form {"set": {...}, "remove": [...]}. Values inside set
    must also be strings. To store JSON data, serialize it as a string.

      loonfs annotate /docs/report.csv --set owner=ada
      loonfs annotate /docs/report.csv --attributes-json \
        '{"set":{"tags":"[\"red\",\"blue\"]"}}'

    --attributes-json can't be combined with --set or --remove. The
    expected value flags reject the update if the inode or attributes
    changed

  loonfs access set <path> --grant <principal>=<right>[,<right>...]... [--boundary]
                    [--expected-inode-id <id> --expected-access-revision <n>]

  loonfs rm <path> [-r] [--actor-id <id>]
    Delete a file, or with -r a directory and everything under it, as one
    commit. The output includes the handle that `loonfs restore` needs

  loonfs mv <source> <dest> [--force]
            [--expected-destination-inode-id <id>]
            [--expected-destination-revision <n>]
            [--actor-id <id>]
    Move or rename a path (a directory included) in one commit. --force
    replaces an existing destination. The expected value flags replace only
    if the destination still has the inode and optional revision that you
    read

  loonfs cp <source> <dest> [-r] [--force]
            [--expected-destination-inode-id <id>]
            [--expected-destination-revision <n>]
            [--actor-id <id>]
    Copy a file (or directory tree with -r) to another path. --force
    replaces an existing destination. The expected value flags use the same
    checks as mv and can't be used with -r

History and recovery
  loonfs revisions <path> [--limit <n>] [--page-size <n>] [--cursor <cursor>]
                          [--all] [--jsonl]
    List a file's revision history, newest first

  loonfs restore <path> --revision <n>
                 [--actor-id <id>]
    Write a prior revision's content as the file's next revision

  loonfs restore --inode <id> --deletion-seq <seq> [--to <path>]
                 [--actor-id <id>]
    Restore a deleted file or directory. --inode and --deletion-seq come
    from `loonfs trash` or the `rm` output, and together they identify one
    exact deletion, so a stale command can't cancel a later delete. Omit
    --to to restore the item in place, under the parent and name recorded
    with its deletion. That works even if an enclosing directory was
    renamed since. Pass --to to restore it somewhere else

  loonfs trash [--limit <n>] [--page-size <n>] [--cursor <cursor>]
               [--all] [--jsonl]
    List the trash, including when each item was deleted and the
    exact `loonfs restore` command that restores it

  loonfs changes [--after <seq>] [--limit <n>] [--page-size <n>]
                 [--all] [--jsonl] [--snapshot-id <id>]
    List committed changes after a sequence number. When --after is
    omitted, the list starts at the beginning of retained history.
    --snapshot-id ends the feed at the snapshot's captured sequence.

Inspection and diagnostics
  loonfs capabilities [--profile <name>]
    Show the protocol version, API groups, features, and limits supported by
    the selected deployment

  loonfs doctor [--profile <name>] [--namespace <name>]
    Check the configuration, provider, connection, authentication, server
    health, capabilities, and selected namespace. The command prints every
    result and exits nonzero if a check fails

Maintenance
  loonfs maintenance metadata [--max-wal-tail-objects <n>]
    Fold the WAL tail if it's due, and compact metadata until nothing is
    due. A compaction unit can take minutes, so the command can too.
    It stops after 16 compaction units. A `due` outcome means that work
    remains, and a later job continues it. On a server whose
    `writer_builds` setting is false, the command folds the tail when
    it's due and compacts nothing. --max-wal-tail-objects overrides the
    default fold threshold. On an embedded profile, the command runs as
    the namespace's writer, so it fences a server that writes the
    namespace.

  loonfs maintenance fold
    Fold the WAL tail whatever its length, and compact metadata until
    nothing is due. On an embedded profile, the command runs as the
    namespace's writer, so it fences a server that writes the namespace.

  loonfs maintenance due
    Show the maintenance that the namespace's writer has due: a fold of
    the WAL tail, a metadata compaction unit, a retention advance under
    the namespace's window, and, on a server whose configuration includes
    the grep index (whether or not its writer builds), index work. Each item that isn't due yet shows when it becomes due,
    or why it has no time. The command reads the namespace and writes
    nothing, so it claims nothing, on an embedded profile too. For
    example:

      due maintenance for demo
      fold: due at 2026-11-11 09:30:00Z
      compaction: not due
      retention advance: no retention window
      index: not due

  loonfs maintenance retention advance [--to-seq <seq> | --before <unix-ms> | --window]
    Advance the retention floor and discard the change-feed replay history
    below it. A later base compaction keeps every file revision above the
    floor and each file's newest revision at or below it. The floor moves
    to the folded manifest head unless a target is given. --to-seq moves
    it to that sequence, or to the folded manifest head when that is
    lower. --before moves it to the last commit made at or before that
    Unix time in milliseconds. --window moves it under the namespace's
    retention window, to the last commit made at or before the current
    time minus the window, and keeps the floor of a namespace without a
    window. Whatever the target, the floor doesn't
    pass a commit that's less than 24 hours old, and the output shows the
    floor that the advance reached. To keep the namespace's retention
    window, pass --window, because an advance without a target can pass
    commits that the window keeps. When the output shows when an advance
    under the window comes due, run the command with --window then. An
    embedded advance runs as the
    namespace's writer, so it claims the namespace first and fences a
    server's session for it. The new floor is recorded in a manifest
    after a fold, and commits pause only for the fold of the commits that
    arrived during that fold.

  loonfs maintenance retention window (--retention-window-ms <ms> | --clear)
    Set or clear the namespace's retention window. An advance under the
    window, such as the server's maintenance round sends, keeps this much
    of the namespace's history, in milliseconds, at least 86400000 (24
    hours). --clear removes the namespace's window, so no such advance
    moves the namespace's floor. The new window takes effect at the next
    advance under the window, and the
    command doesn't move the floor itself. On an embedded profile, the
    command runs as the namespace's writer, so it fences a server that
    writes the namespace.

  loonfs maintenance gc
    Run one collection of the namespace and print its report. Each
    call finds the current manifest, lists the snapshots, then lists
    every family under the namespace's prefix from the beginning and
    sweeps each family to the end. The collection deletes the namespace's
    unreferenced manifests, WAL objects, metadata segments, extension
    segments, and snapshots, and its build results that are more than 24
    hours old. For a deleted namespace whose grace window
    has passed and that has no snapshots, the collection retires the
    namespace. A later collection of a retired namespace deletes every
    manifest, WAL object, segment, build result, and snapshot under its prefix once the
    object is more than 24 hours old, and keeps the manifest boundary
    object. The namespace's content objects and upload records are stored
    in its pool, and this command doesn't delete them. `loonfs maintenance pool gc` collects them, and a
    server's collection pass runs a collection of each pool.
    --json includes every retention reason.
    deleted.extension_segments counts the gram content index's segments
    that no retained manifest lists. Like metadata segments, they're
    deleted once they're more than 24 hours old.

  loonfs maintenance pool gc [<pool-id>]
    Run one collection of a pool and print its report. A pool stores the
    content objects and upload records of a namespace and its forks. This
    command deletes the pool's unreferenced content objects and upload
    records, and `loonfs maintenance gc` doesn't. Without <pool-id>, the command
    collects the pool of the selected namespace, which
    `loonfs namespace show` prints as `pool`. With <pool-id>, the command
    doesn't read a namespace. --json includes every retention reason. For
    example:

      gc for pool_3s0drmj8em84yb4mnetqkz2j0x: gc deleted 12 content objects, 1 upload sessions (240 retained); mostly referenced: 236
      listed 734003200 bytes under the pool
      next reclamation at 2026-11-11 09:30:00Z

    A pool with nothing under its prefix returns `pool_not_found`.

  loonfs maintenance snapshot list [--limit <n>] [--page-size <n>]
                             [--cursor <cursor>] [--all] [--jsonl]
    List every snapshot in snapshot ID order: user snapshots and the fork
    snapshots that forks keep on their source. This is the inventory of what
    keeps old manifests from garbage collection. Expired snapshots remain
    listed until garbage collection deletes them.

  loonfs maintenance index enable [--no-wait] [--max-steps <n>] [--deadline-ms <ms>]
    Enable the gram content index and wait for its backfill to reach the
    sequence the namespace was at when this command started. --no-wait
    returns as soon as the index is enabled. --max-steps and --deadline-ms
    limit the wait, so neither can be combined with --no-wait. When either
    limit stops the command, it exits nonzero and reports how far the index
    got. Against a server whose `writer_builds` setting is false, the
    server only records the entry, so without a limit the command waits
    until a builder has built the backfill. On an embedded profile,
    the command runs as the namespace's writer, so it fences a server that
    writes the namespace.

  loonfs maintenance index status
    Show whether the gram content index is disabled, backfilling, or active.

  loonfs maintenance index disable
    Disable the gram content index. This also resets a corrupt index so
    that you can enable it again. For an index in another version of the
    index format, the command fails and leaves the index unchanged. On an
    embedded profile, the command runs as the namespace's writer, so it
    fences a server that writes the namespace.

Profile create options
  Used by:
    loonfs profile create <provider> <name>

  If a required value is missing, the CLI prompts for it on a terminal.
  Under --no-input or --json, the command returns an error instead. Each
  provider accepts only its own flags. S3 and R2 use ambient credentials by
  default, and read AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY when the
  store is opened. If you pass the static credential flags, the CLI stores
  those credentials in the profile. A gcs profile also uses ambient
  credentials by default, Google's application default credentials, and
  stores a key file's path when you pass one. An abs profile stores the
  account key.

  Every embedded profile:
    --key-prefix <prefix>              optional

  loonfs profile create local:
    --root <path>

  loonfs profile create s3:
    --bucket <name>
    --region <region>
    --credential-source <ambient|static>
    --access-key-id <id>               static credentials only
    --secret-access-key <secret>       static credentials only
    --session-token <token>            optional static session token
    --endpoint-url <url>               optional
    --force-path-style[=<path|virtual-hosted>]
                                       optional. The bare flag selects
                                       path-style addressing

  loonfs profile create r2:
    --bucket <name>
    --endpoint-url <url>
    --credential-source <ambient|static>
    --access-key-id <id>               static credentials only
    --secret-access-key <secret>       static credentials only

  loonfs profile create gcs:
    --bucket <name>
    --credential-source <ambient|service-account-file>
    --service-account-key-path <path>  service-account-file only

  loonfs profile create abs:
    --account-name <name>
    --container <name>
    --account-key <key>
    --endpoint-url <url>               optional

  loonfs profile create remote:
    --server-url <url>
    --auth-token <token>               optional. A profile without one uses
                                       LOONFS_AUTH_TOKEN at request time
    --ca-cert-path <path>              optional. PEM bundle of extra
                                       certificate authorities to trust for
                                       an https server URL

  Mutation actor:
    --actor-id <stable-id>             optional
    The default, loonfs-cli, identifies the tool, not the person.

Update options
  Used by:
    loonfs profile update <provider> <name>

  A flag that doesn't apply to the profile's own store is rejected. The
  mode and the store kind can't be changed after the profile is created.
  S3 updates accept --force-path-style=path or
  --force-path-style=virtual-hosted, and the bare flag selects path-style
  addressing. Omit it to keep the stored value.

  Shared:
    --key-prefix <prefix>

  local_fs profile updates:
    --root <path>

  aws_s3 profile updates:
    --bucket <name>
    --region <region>
    --credential-source <ambient|static>
    --access-key-id <id>
    --secret-access-key <secret>
    --session-token <token>
    --endpoint-url <url>
    --force-path-style[=<path|virtual-hosted>]

  cloudflare_r2 profile updates:
    --bucket <name>
    --endpoint-url <url>
    --credential-source <ambient|static>
    --access-key-id <id>
    --secret-access-key <secret>

  gcp_gcs profile updates:
    --bucket <name>
    --credential-source <ambient|service-account-file>
    --service-account-key-path <path>

  azure_blob profile updates:
    --account-name <name>
    --container <name>
    --account-key <key>
    --endpoint-url <url>

  Remote profile updates:
    --server-url <url>
    --auth-token <token>
    --ca-cert-path <path>

  Mutation actor updates:
    --actor-id <stable-id>

Interrupted transfers
  To recover from a transfer that was killed partway through, rerun the
  same command. The CLI doesn't ask for anything, and there's no flag to
  turn this on.

  A rerun of an interrupted download starts over from the beginning. A
  download writes into `.<name>.loonfs-partial` next to its destination,
  and the rerun replaces whatever an interrupted run left in that file.

  An upload resumes only when the transfer had parts to lose, which means
  a remote profile's direct multipart upload of a file larger than 8 MiB.
  The parts that were uploaded are recorded under
  $XDG_STATE_HOME/loonfs/uploads (or ~/.local/state/loonfs/uploads when
  XDG_STATE_HOME is unset), and a rerun sends only the parts that are
  still missing. If the transfer had actually finished and only the commit
  was lost, the rerun commits what's already stored and sends nothing. If
  the source changed since the record was written, the command stops and
  prints the record's path, because the parts already stored came from
  bytes that no longer exist. An upload session belongs to the actor that
  opened it, so a rerun with a different actor also stops. Pass a new
  --commit-id or remove the record to start another attempt.

  Every file upload, including embedded and proxied uploads, also records
  its prepared commit request before it submits the commit, and a rerun
  submits that saved request again. If the server rejects the request's
  content token, the rerun gets a new token from the completed upload
  session, so the file isn't uploaded again. What happens to the record
  depends on how the commit ends:
    - If the upload commits, the record is removed. A record made with an
      explicit --commit-id is kept instead, so repeating the command
      replays the same request.
    - If the commit is refused because of the namespace's state, the
      record is removed, even with an explicit ID.
    - After a transport failure, an unknown outcome, admission pressure,
      another unavailable condition, or commit_id_reuse_conflict, the
      record is kept.
  `loonfs put -` keeps no record, because a pipe can't be read a second
  time.

  An uploaded tree resumes file by file, under the same rules. Each file
  of a `put -r` keeps its own record, identified by the profile,
  namespace, remote path, and local file of that upload, so rerunning the
  command resumes whichever files were interrupted and doesn't upload
  again any file that already committed.

Transfer progress
  `loonfs get` and `loonfs put` report their progress while they run, for
  one file or a whole tree. They never report it on stdout, which contains
  either the file's bytes or the JSON result.

  On a terminal, the CLI redraws one line on stderr in place. The line
  shows the bytes transferred, the total when it's known, a percentage, a
  rate, and how long is left at that rate. For a tree, it also shows the
  files finished out of the files found. The line is erased when the
  transfer ends. When stderr isn't a terminal, nothing is printed, the
  same way curl stays quiet in a pipeline.

  With --json, the CLI writes one JSON object per line to stderr instead,
  so an agent can tell healthy work from a hang. Under --json, stderr is a
  stream of JSON documents (these events while the command runs, and then
  the failure envelope if the command failed). The names and fields below
  are stable.

    {"kind":"file_started","op":"get","path":"/docs/a.bin",
     "bytes_total":4096,"elapsed_ms":12}
      One file started transferring. bytes_total is omitted when the size
      isn't known.

    {"kind":"progress","op":"get","path":"/docs/a.bin","bytes_done":2048,
     "bytes_total":4096,"files_done":0,"files_total":1,"rate_bps":10240,
     "elapsed_ms":200}
      The progress of the whole operation. `path` is the file for a single
      transfer, and `<namespace>:<root>` for a tree. bytes_total and
      files_total are null when they can't be known (for a piped put, or
      for a tree that contains a file whose length the walk couldn't read).
      rate_bps is the average over the transfer so far. This event is
      reported at most four times a second, and whenever the whole-number
      percentage changes.

    {"kind":"file_finished","op":"get","path":"/docs/a.bin",
     "bytes_done":4096,"elapsed_ms":420}
      One file finished. bytes_done is how many bytes it actually moved.

    {"kind":"phase","op":"put","path":"/docs/a.bin","phase":"committing",
     "elapsed_ms":900}
      A period when time passes but no bytes move, reported when it
      starts, with `bytes_done` as it was at that moment. `committing`
      means an upload's payload has been read and only the commit is left.
      Only a transfer of one file reports these events. A tree has several
      files in progress at once, so no single file's phase describes the
      whole operation.

  `op` is `get` or `put`. --no-progress turns off both forms, and neither
  form is produced for `loonfs cat` or for `loonfs get ... -`, which write
  the file itself to stdout.

Behavior notes
  `loonfs cat` always streams raw bytes to stdout

  `loonfs get ... -` streams raw bytes to stdout

  `--json` is rejected for streaming output commands

  If `loonfs put` omits the remote path, the CLI uses `/<local-filename>`

  A remote path ending in `/` is the directory that a `put`, `mv`, or `cp`
  places the item in, and the item keeps its own name

  A `mv` or `cp` destination that's already a directory means the same
  thing without the trailing slash, so `loonfs cp /report.pdf /docs`
  copies the file to `/docs/report.pdf`. A destination that doesn't exist
  is used as the exact path, and a destination that's a file follows the
  overwrite rules that --force controls

  `loonfs mkdir -p` succeeds without committing anything when the target
  is already a directory. If a file is at the target, it still fails with
  `path_conflict`

  `loonfs put -` reads standard input and needs an explicit remote path,
  because a pipe has no local name to derive one from

  `loonfs put` reads a large file or a pipe once, a piece at a time, and
  never keeps it in memory whole, so a put's memory use doesn't grow with
  the size of the upload. A file that's small enough to keep in memory is
  still uploaded in one request. `put -r` uploads every file of a tree the
  same way, so a tree that contains a file too large for this process to
  keep in memory uses no more memory than a tree of small files

  If a single-file `loonfs get` omits the local destination, the CLI writes to
  `./<remote-filename>`. If the destination ends in `/` or is an existing
  directory, the file is written there under its remote name

  A recursive get writes the directory contents directly into the destination:

    loonfs get -r /reports ./download

  This writes the contents of `/reports` under `./download`, not
  `./download/reports`. If the destination is omitted, the CLI uses the remote
  directory name:

    loonfs get -r /reports

  Existing files aren't overwritten unless --force is set. Downloads
  stream without buffering the entire file. The CLI writes to a temporary
  file and moves it into place after verification, so a failed download
  doesn't leave a partial file at the destination. For `cat`, and for
  streaming to stdout with `get ... -`, bytes that were already written
  can't be taken back, so check the exit status to confirm that
  verification passed

  Recursive put, get, and cp discover entries while the transfers run,
  with at most eight pending file operations. Discovery pauses when all
  eight slots are full. Local traversal keeps one directory handle per
  depth. Remote traversal reads the tree with one recursive listing, in
  pages of the default page size (1,000 entries), and lists a directory
  on its own only when the listing returned it with nothing below it
  (because it's empty, or because the subject can't read it). It keeps
  one page for each listing it has open. The existing path-depth limit
  bounds both. Overall totals become known when discovery finishes.
  Per-file progress starts right away, and the traversal order is
  unspecified.

  Successful results are counted right away. Failures are written to a
  local temporary file and printed incrementally, so every error is kept
  without keeping the report in memory. Temporary disk usage grows with
  the error report, and the file is removed when the command exits
  normally. If writing the report fails, the command stops and reports an
  I/O error. A listing failure later in the traversal keeps the work that
  was already done, and reports the affected directory alongside the file
  failures.

  Reads of the current state can see changes between pages (including a
  recursive copy's own commits), so use a snapshot for a stable recursive
  get. A recursive copy rejects destinations inside its source tree.

  Each file is its own commit, so a rerun after a partial failure works
  file by file. --commit-id identifies one commit, so `put -r` and
  `cp -r` reject it, and `get -r` rejects --revision for the same reason

  `loonfs mv` moves a directory in one commit and doesn't take -r

  Downloads report bytes as they arrive, for current, historical, and
  snapshot reads, through either direct or proxied transport. Streamed
  uploads report incremental progress too, and small buffered uploads
  report completion in one step. Recursive transfers use those same paths
  for each file

  Embedded profiles don't run maintenance on a schedule. During a write,
  LoonFS folds the namespace's WAL tail when the tail reaches the
  threshold or its oldest commit reaches the fold age, and compacts
  metadata after the fold. Everything else needs a one-off command:
  `loonfs maintenance metadata` folds a tail past the fold age,
  `loonfs maintenance gc` collects the namespace's garbage,
  `loonfs maintenance pool gc` collects the namespace's pool, and
  `loonfs maintenance index enable` brings the grep index up to the
  namespace head. By default, servers maintain every namespace in their
  store on a regular schedule.
```
