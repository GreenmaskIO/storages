# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The release workflow extracts the section matching the pushed tag and uses it
as the body of the draft GitHub release, so every released version must have a
`## [x.y.z]` section here before tagging.

## [Unreleased]

## [0.6.0] - 2026-12-12

### Added

- `encrypted` accepts the post-quantum hybrid age keys (`AGE-SECRET-KEY-PQ-1…`)
  that `age-keygen` makes by default since age 1.4. X25519 keys
  (`AGE-SECRET-KEY-1…`) still work. A hybrid key adds about 1.6 KiB to every
  object, against about 200 bytes for an X25519 one.
- `encrypted.ParseKey` parses one age key, as a bare line or a whole
  age-keygen key file, into an `encrypted.Key`, and `Key.Recipient` returns its
  public key. Anything else, such as a public key, two keys, a passphrase or an
  SSH key, is `encrypted.ErrInvalidKey`, and so is the zero `Key` passed to
  `encrypted.New`.
- `encrypted.ErrNoStore`: `encrypted.New` returns it for a nil store.

### Changed

- **Breaking:** `encrypted.New` takes an `encrypted.Key` instead of an
  `*age.X25519Identity`. Parse the key with `encrypted.ParseKey`.
- **Breaking:** `encrypted.Storage.Recipient` returns the public key as a
  string instead of an `*age.X25519Recipient`.
- `encrypted.ErrNoKey` reads "object is not encrypted to this key".
- `filippo.io/age` to 1.4.0.
- AWS SDK for the `s3` backend: `aws-sdk-go-v2` to 1.49.0, `service/s3` to
  1.117.1, `feature/s3/manager` to 1.23.34, `config` to 1.33.26,
  `credentials` to 1.21.7, `service/sts` to 1.54.0, `smithy-go` to 1.28.13.
- `golang.org/x/crypto` to 0.60.0 and `golang.org/x/net` to 0.63.0.
- `github.com/spf13/afero` to 1.16.1.

### Security

- The `tests/integration` module moves `github.com/klauspost/compress` to
  1.20.5 (GHSA-fpmh-frq8-7rj8). That module is not published and the package is
  not in the library's module graph.

## [0.5.2] - 2026-12-06

### Changed

- AWS SDK for the `s3` backend: `aws-sdk-go-v2` to 1.48.2, `service/s3` to
  1.116.2, `feature/s3/manager` to 1.23.30, `config` to 1.33.23,
  `credentials` to 1.21.5, `service/sts` to 1.53.2, `smithy-go` to 1.28.11.
- `github.com/pkg/sftp` to 1.13.13. The `ssh` backend's client closes the SSH
  session when `NewClient` fails, and returns an error when the server reuses
  an open handle. The release also fixes GHSA-2cq8-f6vp-3rjq, which affects
  only `sftp.RequestServer` and is not reachable from this library.

## [0.5.1] - 2026-11-18

### Changed

- AWS SDK for the `s3` backend: `aws-sdk-go-v2` to 1.48.0, `service/s3` to
  1.114.10, `feature/s3/manager` to 1.23.24, `config` to 1.33.18,
  `credentials` to 1.21.0, `service/sts` to 1.52.0, `smithy-go` to 1.28.9.

## [0.5.0] - 2026-11-11

### Changed

- **Breaking:** the module requires Go 1.26. The fixed releases of
  `golang.org/x/crypto` and `golang.org/x/net` require it, and Go 1.25 no longer
  receives security fixes.
- `github.com/Azure/azure-sdk-for-go/sdk/azcore` to 1.24.0 and `azidentity` to
  1.15.0. `azblob` stays at 1.8.0: from 1.8.1 its container package imports
  `github.com/apache/arrow-go`, which would roughly double the module graph of
  every consumer.
- `github.com/pkg/sftp` to 1.13.12. The `ssh` backend's client rejects
  malformed server replies, and `File.ReadFrom` returns the write error for a
  short final chunk.

### Security

- `golang.org/x/crypto` to 0.59.0: fixes GO-2026-6354 and GO-2026-6355, denial
  of service on a deadlocked channel in `x/crypto/ssh`, reachable from the
  `ssh` backend.
- `golang.org/x/net` to 0.62.0: fixes GO-2026-6603, GO-2026-6610, GO-2026-6611,
  GO-2026-6612 and GO-2026-6617 in HTTP/2, reachable through the `azure`
  backend's HTTP transport.

## [0.4.1] - 2026-11-06

### Security

- The `tests/integration` module moves off versions with known vulnerabilities:
  `github.com/klauspost/compress` to 1.18.7 (GHSA-259r-337f-4rfw),
  `github.com/moby/go-archive` to 0.3.0 (GHSA-hfg8-hc9c-6c3h) and
  `github.com/moby/sys/user` to 0.4.1 (GHSA-mjcv-p78q-w5fw). That module is not
  published and none of these packages are in the library's module graph, so
  the library's code and dependencies are the same as in 0.4.0.

## [0.4.0] - 2026-11-03

### Added

- `encrypted.New` wraps a storage with client-side encryption: every object is
  an age file encrypted to one X25519 identity. Sizes are reported in plaintext,
  `GetObjectRange` reads only the chunks a range covers, and copies stay
  server-side. `encrypted.ErrNoKey` and `encrypted.ErrCorruptObject` report an
  object it cannot decrypt.
- `filippo.io/age` joins the module's dependencies.

## [0.3.5] - 2026-10-18

### Added

- `ssh.Config.PrivateKeyPassphrase` decrypts an encrypted private key. An
  encrypted key without one fails with an error naming the missing passphrase.
  An unencrypted key ignores it.
- `ssh.Config.ConnectTimeout`, default 30s.

### Changed

- `ssh.New` runs `Config.Validate`, like `s3.New`, so an incomplete config or a
  negative `ConnectTimeout` fails there instead of at the first operation.

### Fixed

- The SSH connection honours the caller's ctx and `ConnectTimeout` for the TCP
  dial, the handshake and the SFTP session start alike. Before, the dial
  ignored ctx and had no timeout, so an unreachable or stalling host blocked the
  first operation, `Ping` included, until the OS gave up, and cancelling did
  nothing.
- A caller waiting on another's connection attempt gives up when its own ctx is
  done.
- A connection attempt cut short by its caller's ctx is no longer cached as the
  storage's failure; the next operation dials again.

## [0.3.4] - 2026-10-14

### Fixed

- `PutObject` on the directory, in-memory and SSH storages writes a hidden
  `.copy-*` temporary file and renames it into place, so a failed or cancelled
  put leaves the previous object intact instead of truncated. A killed put can
  leave the `.copy-*` file behind. A directory destination is refused. The file
  is replaced rather than written into, so its mode and owner are not kept and
  a symlink is replaced.
- A cancelled `PutObject` on those storages stops reading the body and returns
  only once the temporary file is removed, instead of leaving a goroutine
  reading it.
- `List` on the directory and in-memory storages no longer fails when a
  concurrent put or copy renames its temporary file away mid-walk.

## [0.3.3] - 2026-10-13

### Added

- `Storager.Copy` and `Storager.CopyAll` (via the new `Copier` interface) copy
  an object or a whole prefix within a storage, server-side on s3 and azure.
  See [docs/copy.md](docs/copy.md).
- `storages.StreamCopy`, `CopyEach` and `CopyListed`, helpers that implement
  `Copy` and `CopyAll` for other storages.
- Copy options (`WithCopy*`, `WithCopyAll*`), `CopyStat`, and
  `ErrSourceChanged` for an s3 source overwritten mid-copy.
- `ObjectStat.ETag`, filled by s3 and azure.
- `azure.Config.MaxRetries`, `CopyPollInterval` and `CopyPollMaxInterval`.

### Changed

- **Breaking:** `Storager` embeds `Copier`, so outside implementations must add
  `Copy` and `CopyAll`; `StreamCopy` and `CopyEach` implement them.
- `Storager` is split into `Reader`, `Writer`, `Deleter`, `Inspector`,
  `Navigator` and `Copier`; the method set is otherwise unchanged.
- New dependency: `golang.org/x/sync`.

## [0.3.2] - 2026-09-30

### Added

- S3 server-side encryption: `s3.Config.SSE` (`AES256`, `aws:kms` or
  `aws:kms:dsse`) is applied to every upload, multipart ones included.
  `KMSKeyARN` picks the KMS key and `BucketKeyEnabled` turns on
  [S3 Bucket Keys](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-key.html)
  to cut KMS request cost. Reads need no settings. SSE-C is not supported.
- `s3.Config.Validate()`, which `s3.New` now calls. It rejects an unknown
  `SSE`, and `KMSKeyARN` or `BucketKeyEnabled` without a KMS-backed `SSE`,
  instead of silently encrypting with a key other than the one configured.

## [0.3.1] - 2026-07-28

### Changed

-  A nonexistent dir is an empty listing, matching the ssh and s3 backends: on an object store a directory 
   holding nothing does not exist at all.


## [0.3.0] - 2026-07-27

### Added

- `directory.Config.Prefix` — an optional relative sub-path inside `RootPath`
  that the storage is rooted at, bringing the directory backend in line with s3
  (`Bucket` + `Prefix`) and ssh (host + `Prefix`). It is slash-separated on every
  OS and the key guard keeps keys inside it; a prefix that is absolute or reaches
  outside the root with `..` is refused.
- `directory.WithCreatePrefix()` — creates a missing `Prefix`, intermediate
  directories included, with mode `0750`. Without it a missing prefix is the new
  `directory.ErrPrefixNotExists`. `RootPath` is never created: an absent root
  stays an error, so a typo there cannot quietly produce a fresh empty tree.

### Changed

- **Breaking, `directory.Config`**: `Path` is replaced by `RootPath` (plus the
  new optional `Prefix`). `directory.Config{Path: p}` becomes
  `directory.Config{RootPath: p}`; the sentinel `ErrPathIsRequired` is renamed
  `ErrRootPathIsRequired`.
- `directory.NewStorage` now goes through `cfg.Validate()` rather than repeating
  the existence check inline, so both report the same thing.

## [0.2.0] - 2026-07-23

### Added

- `Storager.GetObjectRange(ctx, filePath, offset, length)` — reads a byte range
  of an object, transferring only the requested bytes: an HTTP `Range` request
  on s3 and azure, an offset read over SFTP, a section read on the filesystem
  backends. A negative `length` means "to the end of the object" and a range
  running past the end is clamped, while a range that can yield nothing —
  offset at or past the object's size, `length == 0`, negative offset — is the
  new `storages.ErrInvalidRange` sentinel (the storage-level equivalent of HTTP
  416). Azure reports an offset exactly at the end as an empty success rather
  than `InvalidRange`; the backend normalizes that onto the sentinel.
- `Storager.List(ctx, prefix)` — flat, recursive listing with sizes, in one
  paginated request per page on the object stores instead of one per directory
  level. Names are relative to the prefix, slash-separated and sorted
  lexicographically. The prefix is directory-like, so `data` never matches
  `database`, and — unlike `DeleteAll` — a prefix holding nothing is an empty
  slice with a nil error.
- `ObjectStat.Size` — the object's size in bytes, filled in by `Stat` on every
  backend as well as by `List`.
- **Key guard, on by default.** Every backend constructor now returns a storage
  that refuses a key which does not name something strictly inside it: one that
  climbs out with `..` (checked after cleaning, so an interior `a/../b` still
  passes), one that is absolute, or — on the object methods — one that names the
  storage root, which is what made `DeleteAll("")` remove the storage itself.
  The new `storages.ErrUnsafeKey` sentinel reports it, before the backend
  resolves the key. `SubStorage` and `ListDir` return guarded storages too, so
  navigating down cannot navigate out: a relative `SubStorage` path that escapes
  comes back as an error instead of a storage. Keys assembled from untrusted
  input are therefore safe to pass.
- `storages.Guard(st)` — the gate as a decorator over any `Storager`, which is
  what the constructors apply and what a backend implemented outside this module
  can apply to itself.
- `WithUnsafe()` on every backend (`directory`, `inmemory`, `s3`, `azure`,
  `ssh`) — opts out of the guard, handing back the bare backend for callers
  whose keys are all trusted or whose paths carry legitimate `..` segments.
- Conformance cases in `storagetest` for all of the above, so third-party
  backends are held to the same semantics.

### Changed

- **Breaking for implementers of `Storager`** (not for callers): the two new
  methods must be implemented. Every backend in this module already is.
- **Breaking, `SubStorage` signature**: it now returns `(Storager, error)`.
  Re-rooting itself reaches no backend and never fails, so the error is how a
  storage refuses the path — the guarded storage returns `ErrUnsafeKey` for a
  relative sub-path that walks out of it, which is the one case where no storage
  can be handed back at all.
- **Breaking for callers**: the backend constructors now return
  `storages.Storager` rather than their own `*Storage`, since the guard is a
  wrapper around the backend. Code that stores the result in a `storages.Storager`
  — the intended use — is unaffected; code naming the concrete type must switch
  to the interface (or pass `WithUnsafe()`, which hands back the bare backend).
  `inmemory.New` also takes options now.
- **Breaking for callers**, from the guard: keys that used to be accepted and
  quietly reinterpreted are now refused. An absolute key was never an escape —
  every backend resolved it inside the storage, and `azure` trimmed the leading
  slash so `/f.txt` and `f.txt` named the same blob — but it is a bug often
  enough that it is now `ErrUnsafeKey`. Likewise `DeleteAll("")` (and, on
  `azure`, `DeleteAll("/")`), which emptied the storage and, on the filesystem
  backends, removed its root directory. Both remain available via `WithUnsafe()`.
- `storagetest.Run` requires the storage its factory returns to be guarded,
  which is what the backend constructors produce. A bare backend passed to it
  fails the new `Guard*` cases; wrap it in `storages.Guard`.

## [0.1.0] - 2026-07-21

Initial release, extracted from [greenmask](https://github.com/greenmaskio/greenmask).

### Added

- `storages.Storager` — a single backend-agnostic interface for whole-object
  storage: object CRUD (`GetObject`, `PutObject`, `Delete`, `DeleteAll`,
  `Exists`, `Stat`), hierarchical navigation (`ListDir`, `SubStorage`), and
  lifecycle (`Ping`, `Close`). Object paths use forward slashes on every OS.
- Backends implementing it:
  - `directory` — local filesystem;
  - `s3` — Amazon S3 and S3-compatible stores (MinIO, Ceph/RGW, Backblaze B2),
    built on `aws-sdk-go-v2`;
  - `azure` — Azure Blob Storage;
  - `ssh` — files over SFTP, with a lazily-established connection shared by
    `SubStorage` clones and `ssh.ErrStorageClosed` for use-after-close;
  - `inmemory` — a fully conformant in-memory backend for tests.
- Uniform error semantics across all backends: `storages.ErrFileNotFound`
  sentinel; `*storages.MissingObjectsError` from `Delete`/`DeleteAll` listing
  the offending paths, with nothing deleted when any path is missing; `Exists`
  and `Stat` report a missing object as a value with a nil error.
- `storages.Walk` — recursively lists every file under a storage.
- `storagetest` — a shared conformance suite (standard library only) for
  validating third-party backends against the `Storager` contract.

[Unreleased]: https://github.com/greenmaskio/storages/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/greenmaskio/storages/releases/tag/v0.6.0
[0.5.2]: https://github.com/greenmaskio/storages/releases/tag/v0.5.2
[0.5.1]: https://github.com/greenmaskio/storages/releases/tag/v0.5.1
[0.5.0]: https://github.com/greenmaskio/storages/releases/tag/v0.5.0
[0.4.1]: https://github.com/greenmaskio/storages/releases/tag/v0.4.1
[0.4.0]: https://github.com/greenmaskio/storages/releases/tag/v0.4.0
[0.3.5]: https://github.com/greenmaskio/storages/releases/tag/v0.3.5
[0.3.4]: https://github.com/greenmaskio/storages/releases/tag/v0.3.4
[0.3.3]: https://github.com/greenmaskio/storages/releases/tag/v0.3.3
[0.3.2]: https://github.com/greenmaskio/storages/releases/tag/v0.3.2
[0.3.1]: https://github.com/greenmaskio/storages/releases/tag/v0.3.1
[0.3.0]: https://github.com/greenmaskio/storages/releases/tag/v0.3.0
[0.2.0]: https://github.com/greenmaskio/storages/releases/tag/v0.2.0
[0.1.0]: https://github.com/greenmaskio/storages/releases/tag/v0.1.0
