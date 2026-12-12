# storages

[![Go Reference](https://pkg.go.dev/badge/github.com/greenmaskio/storages.svg)](https://pkg.go.dev/github.com/greenmaskio/storages)
[![CI](https://github.com/GreenmaskIO/storages/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/GreenmaskIO/storages/actions/workflows/ci.yml)
[![GitHub Release](https://img.shields.io/github/v/release/greenmaskio/storages)](https://github.com/greenmaskio/storages/releases/latest)
[![Go Version](https://img.shields.io/github/go-mod/go-version/greenmaskio/storages)](https://github.com/greenmaskio/storages/blob/main/go.mod)
[![License](https://img.shields.io/github/license/greenmaskio/storages)](https://github.com/greenmaskio/storages/blob/main/LICENSE)
[![Discord](https://img.shields.io/discord/1179422525294399488?label=Discord&logo=discord)](https://discord.com/invite/rKBKvDECfd)

Pluggable, backend-agnostic object storage for Go. One `Storager` interface,
interchangeable backends. Object CRUD, byte-range reads and recursive listing
with sizes — no presigned URLs or other provider-specific features. Keys are
guarded by default, so none of them can address anything outside the storage.

Extracted from [greenmask](https://github.com/greenmaskio/greenmask).

## Supported backends

| Backend | Package | Use for |
|---|---|---|
| [Directory](#directory) | [`directory`](directory) | Local filesystem |
| [S3](#s3) | [`s3`](s3) | Amazon S3 and compatibles: MinIO, Ceph/RGW, Backblaze B2 |
| [Azure Blob](#azure-blob) | [`azure`](azure) | Azure Blob Storage |
| [SSH/SFTP](#sshsftp) | [`ssh`](ssh) | Remote host over SFTP |
| [In-memory](#in-memory) | [`inmemory`](inmemory) | Tests — no I/O, no services |

Any of them can be wrapped by [`encrypted`](#client-side-encryption).

Need something else? See [Writing your own backend](#writing-your-own-backend).

## Install

```sh
go get github.com/greenmaskio/storages
```

Requires Go 1.26+.

## Usage

Write your code against `storages.Storager`; pick the backend at construction:

```go
st, err := directory.NewStorage(directory.Config{RootPath: "/var/dumps"})
if err != nil {
	return err
}
defer st.Close()

err = st.PutObject(ctx, "reports/2023.txt", strings.NewReader("annual report"))
files, err := storages.Walk(ctx, st)     // -> ["reports/2023.txt"]
objects, err := st.List(ctx, "reports")  // -> [{Name: "2023.txt", Size: 13, ...}]
chunk, err := st.GetObjectRange(ctx, "reports/2023.txt", 7, 6) // -> "report"
stat, err := st.Copy(ctx, "reports/2023.txt", "archive/2023.txt") // server-side on S3/Azure; stat.Bytes == 13
stat, err = st.CopyAll(ctx, "reports", "archive/reports") // every object under the prefix; stat.Objects == 1
```

```go
// Storager, with its embedded interfaces expanded.
type Storager interface {
	// Reader
	GetObject(ctx context.Context, filePath string) (io.ReadCloser, error)
	GetObjectRange(ctx context.Context, filePath string, offset, length int64) (io.ReadCloser, error)

	// Writer
	PutObject(ctx context.Context, filePath string, body io.Reader) error

	// Deleter
	Delete(ctx context.Context, filePaths ...string) error
	DeleteAll(ctx context.Context, pathPrefix string) error

	// Inspector
	List(ctx context.Context, prefix string) ([]ObjectStat, error)
	Stat(fileName string) (*ObjectStat, error)
	Exists(ctx context.Context, fileName string) (bool, error)

	// Navigator
	GetCwd() string
	Dirname() string
	ListDir(ctx context.Context) (files []string, dirs []Storager, err error)
	SubStorage(subPath string, relative bool) (Storager, error)

	// Copier
	Copy(ctx context.Context, srcPath, dstPath string, opts ...CopyOption) (CopyStat, error)
	CopyAll(ctx context.Context, srcPrefix, dstPrefix string, opts ...CopyAllOption) (CopyStat, error)

	Ping(ctx context.Context) error
	Close() error
}
```

Code that needs only part of a storage can accept the small interface, such as
`storages.Reader` for a restore or `storages.Writer` for an upload.

Semantics, uniform across all backends:

- Object paths are relative to the storage root and use forward slashes on
  every OS. `SubStorage` returns a `Storager` rooted at a sub-path; it fails
  only when the storage refuses the path (see the key guard below).
- `Delete` is object-level and never recursive; `DeleteAll` is the recursive one.
- **Deleting a missing path is an error, not a no-op** — and nothing gets
  deleted. The error is a `*storages.MissingObjectsError` (with the offending
  paths in `.Paths`) wrapping `storages.ErrFileNotFound`. Code that retries
  deletions should treat `errors.Is(err, storages.ErrFileNotFound)` as success.
- `Stat` reports a missing object as `Exist: false` with a nil error.
- `GetObject` returns `storages.ErrFileNotFound` for a missing object.
- `GetObjectRange` transfers only the requested bytes (an HTTP `Range` on S3 and
  Azure, an offset read over SFTP). A negative `length` means "to the end"; a
  range running past the end is clamped, while one that can yield nothing at all
  — offset at or past the object's size, `length == 0`, negative offset — is
  `storages.ErrInvalidRange`.
- `List` is flat and recursive: names relative to the prefix, slash-separated,
  sorted, each with `Size`. The prefix is directory-like, so `data` never matches
  `database`, and a prefix holding nothing is an empty slice with a nil error.
- `Copy` copies an object to another key in the same storage, overwriting the
  destination; a missing source is `storages.ErrFileNotFound`. It is
  server-side on S3 and Azure, local on Directory and in-memory, and streamed
  through the client over SSH.
- `CopyAll` copies every object under a prefix to the same relative names
  under another prefix, calling `Copy` per object. It is not atomic.

  Backend behaviour, limitations and options: [docs/copy.md](docs/copy.md).

## Safety: the key guard

Storages are guarded by default: a key that escapes the storage (`../x`), is
absolute (`/etc/passwd`) or names the storage root itself is refused with
`storages.ErrUnsafeKey`, so keys can be built from untrusted input. Opt out per
backend with `WithUnsafe()`; wrap your own `Storager` with `storages.Guard`.
Runnable example: [`examples/key_guard`](examples/key_guard).

## Backends

### Directory

Local filesystem. `RootPath` is the mount point and must exist;
the optional `Prefix` is the sub-tree the storage is rooted at, and
`WithCreatePrefix()` creates it when it does not exist yet (the root is never
created, so a typo there stays an error):

```go
st, err := directory.NewStorage(directory.Config{
	RootPath: "/var/dumps",
	Prefix:   "project/session",
}, directory.WithCreatePrefix())
```

### S3

Amazon S3 and compatibles (MinIO, Ceph/RGW, Backblaze B2). A bare
`Config` is complete; defaults are filled in. For MinIO and most S3-compatible
stores set `ForcePathStyle: true` explicitly. Runnable example:
[`examples/s3_with_logger`](examples/s3_with_logger).

```go
st, err := s3.NewStorage(ctx, s3.Config{
	Bucket: "my-bucket",
	Region: "us-east-1",
	Prefix: "dumps",
})
```

Server-side encryption applies to every upload: `SSE` is `AES256` (SSE-S3),
`aws:kms` (SSE-KMS) or `aws:kms:dsse` (DSSE-KMS). `KMSKeyARN` and
`BucketKeyEnabled` need a KMS-backed mode; `New` rejects any other combination
rather than dropping the key. Reads need no settings. SSE-C is not supported.

```go
st, err := s3.NewStorage(ctx, s3.Config{
	Bucket:           "my-bucket",
	Region:           "us-east-1",
	SSE:              "aws:kms",
	KMSKeyARN:        "arn:aws:kms:us-east-1:123456789012:key/…",
	BucketKeyEnabled: true,
})
```

### Azure Blob

```go
st, err := azure.NewStorage(ctx, azure.Config{
	Container:      "my-container",
	StorageAccount: "myaccount",
	AccessKey:      os.Getenv("AZURE_STORAGE_KEY"),
})
```

### SSH/SFTP

Holds a real connection, so `Close()` matters. `SubStorage`
clones share the connection; closing any closes all. Operations on a closed
storage return `ssh.ErrStorageClosed`. The connection is opened on first use and
bounded by the caller's ctx and by `ConnectTimeout` (default 30s): the TCP dial,
the SSH handshake and the SFTP session start alike. An encrypted private key
takes `PrivateKeyPassphrase`.

```go
st, err := ssh.NewStorage(ssh.Config{
	Host:           "backup.example.com",
	User:           "deploy",
	PrivateKeyPath: "/home/deploy/.ssh/id_ed25519",
	Prefix:         "/srv/dumps",
})
```

### In-memory

A full, conformant backend for tests; no I/O, no services:

```go
st := inmemory.New("")
```

## Client-side encryption

`encrypted.New` wraps any storage so that every object it writes is an
[age](https://age-encryption.org) file encrypted to one age key, and every
object it reads is decrypted. Keys, listings and the directory tree pass
through unchanged; `Stat`, `List` and `CopyStat.Bytes` report plaintext sizes.

```go
key, err := encrypted.ParseKey(os.Getenv("STORAGE_KEY")) // AGE-SECRET-KEY-PQ-1... or AGE-SECRET-KEY-1...
if err != nil {
	return err // errors.Is(err, encrypted.ErrInvalidKey)
}
st, err := encrypted.New(s3Storage, key)
```

**Keys.** A key is one line, and whoever holds it both writes and reads.
Generate it once with `age-keygen -o storage.key` and keep the file like a
password: it cannot be recovered, and without it the objects are noise.
`encrypted.ParseKey` takes the bare line or the whole file age-keygen writes,
and accepts both kinds of native age key:

- a post-quantum hybrid key, `AGE-SECRET-KEY-PQ-1...`, which age-keygen makes
  since age 1.4;
- an X25519 key, `AGE-SECRET-KEY-1...`, which older age-keygen makes and
  `age-keygen -pq=false` still does.

Anything else, including a public key, two keys, a passphrase or an SSH key,
is `encrypted.ErrInvalidKey`. The key file also works with the age CLI, so an
object stays readable without your program. The public key (`age1pq1...` or
`age1...`, `Key.Recipient()` and `Storage.Recipient()`) is safe to log and to
store, and lets a start-up check confirm the right key was supplied. Runnable
example, including the key file's format and loading:
[`examples/encrypted_key_file`](examples/encrypted_key_file).

- **Range reads stay cheap.** `GetObjectRange` decrypts only the 64 KiB chunks
  the range covers: an object of up to 1 MiB is fetched whole, a larger one as
  its header, its final chunk (which authenticates the size) and the chunks the
  range needs, one request each. With the `Stat` that sizes it, a read costs
  two requests on a small object and four on a large one.
- **Copies stay server-side.** A ciphertext does not depend on its key, so
  `Copy` and `CopyAll` copy it as is.
- **One key per storage.** The plaintext size is computed from the stored size
  and the header length of the storage's own key: about 200 bytes of overhead
  for an X25519 key, about 1.6 KiB for a hybrid one, on every object. An object
  written with a key of the other kind reports a wrong size and may fail a
  range read as `ErrCorruptObject`; `GetObject` reports it as
  `encrypted.ErrNoKey`. Changing the key, its kind included, means another
  storage: objects are not re-encrypted. Store `Recipient()` next to the data
  to catch a wrong key before anything is written.
- **Every object is a standard age file**: `age -d -i key.txt` decrypts one.
- An object of another key is `encrypted.ErrNoKey`; one truncated, altered
  or never encrypted is `encrypted.ErrCorruptObject`. A stored size no age file
  can have is reported as is.
- Encryption hides contents, not object names, sizes or timestamps.

## Writing your own backend

Implement `Storager` and run the shared conformance suite against it
(`storagetest` depends only on the standard library and `storages`). If your
storage has no native copy, implement `Copy` by calling
`storages.StreamCopy(ctx, s, src, dst)`, which reads with `GetObject` and
writes with `PutObject`. It suits storages where one file has no second name
(symlinks, case-insensitive keys) and directories aren't objects. Implement
`CopyAll` with `storages.CopyEach(ctx, s, srcPrefix, dstPrefix, opts...)`, or
with `storages.CopyListed` if your per-object copy can use what `List` reported
(the s3 backend uses each object's size and ETag to skip a HEAD):

```go
func TestMyBackend(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storages.Storager {
		// Fresh, empty, writable — and guarded, the way your constructor should
		// hand one to your users.
		return storages.Guard(mybackend.New(t.TempDir()))
	})
}
```

## Development

```sh
make test              # main module, no Docker needed
make test-race
make lint
make test-integration  # real MinIO/Azurite/OpenSSH in containers; needs Docker
```

Integration tests live in [`tests/integration`](tests/integration), a separate
module, so `testcontainers` stays out of the published dependency graph. In the
main module `testify` is allowed only in `_test.go` files.

## License

Apache 2.0 — see [LICENSE](LICENSE).
