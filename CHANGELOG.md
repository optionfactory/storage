# version 5.0

## `storage-aws`

*   [BREAKING] **`tika-core` is no longer a dependency.** `S3Storage.store(name, file, permissions)`
    detected the content type with Tika, from the file's bytes and name; it now leaves it to the
    AWS SDK, which picks it from the file extension (`application/octet-stream` when the extension
    is missing or unknown). Files with a meaningful extension keep their content type; files
    without one, or with a misleading one, are now stored as `application/octet-stream`.
    Applications that used Tika through this library must declare `tika-core` themselves.
*   [NEW] **`S3Storage` takes a configured `S3Client`.** `new S3Storage(s3Client, bucket,
    cacheMaxAge)` uses the given client, so an application can set its own endpoint, HTTP client
    or retry policy.
*   [FIX] **`S3Storage.delete` removes the target and its children only.** It deleted every key
    starting with the target, so `delete(Path.of("a"))` also removed `ab/...`; it now removes the
    key `a` and the keys under `a/`. Deleting a path with no keys does nothing, where S3 rejected
    the empty request and the call failed with an `IllegalStateException`.
*   [FIX] **`S3Storage.store(target, inputStream, ...)` sets the content type and closes its
    temporary file.** The stream was uploaded as `application/octet-stream` whatever the target;
    the content type now follows the target's extension, as for `store(name, file, ...)`. The
    temporary file the stream is copied to is now closed before the upload.

## `storage-gcp`

*   [NEW] **`GcpStorage` takes a configured `Storage` client.** `new GcpStorage(storage, bucketId,
    uniformBucketLevelAccess)` uses the given client, so an application can set its own host,
    credentials or retry settings.

## `storage-core`

*   [BREAKING] **`Zipper` is removed, and with it the Apache Commons dependencies.** The zip
    utilities had nothing to do with storage. `storage-core` no longer brings `commons-compress`,
    nor `commons-io`, `commons-lang3` and `commons-codec` through it: applications using `Zipper`
    can use `java.util.zip`, and applications using any of these libraries must declare them.
*   [BREAKING] **`FilesystemStorage.copy` replaces an existing target.** It failed with an
    `IllegalStateException` when the target existed, while `S3Storage` and `GcpStorage` replace it
    and every `store` overwrites. Code relying on the failure to avoid overwriting a file must
    check for the target before copying. The missing directories of the target are now created,
    as `store` does, where the copy failed.
*   [FIX] **`FilesystemStorage` rejects paths escaping its base.** A relative path with `..` or an
    absolute path given to `store`, `retrieve`, `list`, `copy`, `delete` or `absoluteUrl` reached
    files outside the base directory; it now fails with an `IllegalArgumentException`.
*   [FIX] **`FilesystemStorage.absoluteUrl` joins segments with the file separator.** It used the
    path list separator, so `absoluteUrl("a", "b.txt")` pointed to a file named `a:b.txt` on
    Linux and macOS.
*   [FIX] **The deprecated `FilesystemStorage.store(name, bytes, ...)` replaces the whole file.**
    Overwriting a file with shorter content left the tail of the previous content in place.

## Dependencies

*   [DEP] **AWS SDK 2.61.5 and google-cloud-storage 2.82.0.** `storage-aws` and `storage-gcp`
    bring the newer SDKs; their APIs used by this library did not change.
*   [DEP] **slf4j-api 2.0.20.** The test dependencies are log4j 2.26.1, aligned across
    `log4j-api`, `log4j-core` and `log4j-slf4j2-impl`, and junit-jupiter 6.1.3.
