# storage

Move files between this computer and the places that hold them: an S3 bucket, a
web address, a USB disk or a shared folder. All of them are used in the same way.

The package is independent. It imports nothing from the rest of BSSIR, reads no
settings and never looks for access keys, so it can be moved to its own project.
It needs `requests`, and `boto3` only for `S3Storage`.

## First example

```python
from bssir.storage import LocalStorage

data = LocalStorage("Data")             # a folder on this computer
backup = LocalStorage("E:/backup")      # the remote, here a USB disk

cleaned = data / "HBSIR/4_cleaned"      # go into a folder

cleaned.push(backup)                    # this computer -> remote
cleaned.pull(backup)                    # remote -> this computer
cleaned.compare(backup)                 # what is the same, and what is not
```

As in git, the local folder acts and the remote is the other side.

## Keys

A file is named by its **key**, a relative path with forward slashes, such as
`HBSIR/4_cleaned/1403_food.parquet`. The key is all a storage needs to find the
file, and it is the same on both sides:

| Storage | Where the file is |
|---|---|
| `LocalStorage("Data")` | `Data/HBSIR/4_cleaned/1403_food.parquet` |
| `S3Storage("iran-open-data", ...)` | the same path in the bucket |

Names that Windows cannot store, such as `aux.txt`, `a?b` or `name.`, are refused on
every system.

`storage / "folder"` is the same storage seen from inside a folder. Do this on the
local side only; push, pull and compare then use the same folder of the remote.

## Storages

| Class | Place | Write | List files |
|---|---|---|---|
| `LocalStorage` | An existing folder | yes | yes |
| `HttpStorage` | A public web address | no | no, pass `keys` |
| `S3Storage` | An S3 bucket, with access keys | yes | yes |
| `Fallback` | Several storages with the same files | no | yes, if one of them can |

```python
from bssir.storage import Fallback, HttpStorage, S3Storage

# Read public files, without keys
arvan = HttpStorage(
    "https://s3.ir-tbz-sh1.arvanstorage.ir/iran-open-data",
    name="arvan",
    forbidden_is_missing=True,
)
amazon = HttpStorage(
    "https://iran-open-data.s3.us-east-2.amazonaws.com",
    name="amazon",
    forbidden_is_missing=True,
)

# Try Arvan first, then Amazon
public = Fallback([arvan, amazon])

cleaned = LocalStorage("Data") / "HBSIR/4_cleaned"
cleaned.pull(public, ["1403_food.parquet"])

# Write, with your own access keys
bucket = S3Storage(
    "iran-open-data",
    endpoint="https://s3.ir-tbz-sh1.arvanstorage.ir",  # not needed for Amazon
    access_key=access_key,
    secret_key=secret_key,
    public=True,  # anyone may read the files uploaded from here
)
cleaned.push(bucket)
```

`forbidden_is_missing=True` is for buckets that answer "403 Forbidden" for files
that do not exist. Without it, such an answer raises `AccessDeniedError`, because
it can also mean that the user is blocked. With it, a blocked user is told that the
file is missing.

## Moving files

Only a `LocalStorage` has these, because one side is always this computer.

| Action | What it does |
|---|---|
| `push(remote, keys=None)` | Send files to a remote |
| `pull(remote, keys=None)` | Get files from a remote |
| `compare(remote, keys=None)` | Compare by content, without downloading |

Without `keys`, they use all files in the folder. At the top of a storage, `push`
and `pull` need `keys`, so that not everything is moved by mistake.

`push` and `pull` also take `dry_run=True`, which only reports what would happen.

### When the other side has a different file

| `on_conflict` | |
|---|---|
| `"error"` (default) | Stop before anything is transferred |
| `"skip"` | Keep the file at the destination |
| `"replace"` | Replace it |

### Result of compare

| | |
|---|---|
| `same` | Same content |
| `different` | Different content |
| `unknown` | Same size, but the storage reports no hash to compare |
| `only_local`, `only_remote` | The file is on one side only |

`unknown` happens on web servers that report no hash, and for files that S3 stores
with a special encryption. It counts as a conflict, because the file may really be
different. Files that were sent to S3 in parts can be compared too: S3 reports a
checksum of the parts and their size, and it is recalculated from the local file.

### Progress

`push` and `pull` take a function that is called after each file, and a few times
per second during large ones. The package itself prints nothing. This shows a
progress bar:

```python
from tqdm import tqdm

with tqdm(unit="B", unit_scale=True) as bar:

    def show(progress):
        bar.total = progress.bytes_total
        bar.update(progress.bytes_done - bar.n)

    cleaned.pull(public, ["1402_food.parquet"], on_progress=show)
```

`progress` also has `files_done`, `files_total` and `finished`, the file that just
finished or `None`. Files that are already the same are not counted. The function
is always called from your own thread. If it raises an error, the transfer stops.

Reading local files to calculate their hashes, before a push or compare and after
a pull, is not part of the progress.

## Single files

Every storage has these. They need only a key.

| Action | What it does |
|---|---|
| `stat(key)` | Size and hashes of a file, or `None` if it is missing |
| `list()` | Keys of all files |
| `read(key)` | The content of a small file, as bytes |
| `write(key, content)` | Store the content of a small file |

### Working with local files

`LocalStorage` has three more methods, for files that you read or make with other
programs:

| | |
|---|---|
| `path(key)` | Where the file is |
| `exists(key)` | Whether it is there. Much faster than `stat`, which reads the file |
| `create(key)` | A temporary path to write to. The file appears when it is complete |

```python
import pandas as pd

if cleaned.exists("1403_food.parquet"):
    table = pd.read_parquet(cleaned.path("1403_food.parquet"))
    with cleaned.create("1403_copy.parquet") as path:
        table.to_parquet(path)
```

`create` replaces a file that is already there, but only at the end. If an error
occurs, the old file stays.

## What you can rely on

- A file that is the same on both sides is not sent again, so an interrupted push
  or pull can simply be repeated.
- An interrupted download never damages the file you already have.
- Files are checked after every transfer.
- "Missing" is a certain answer. A storage that cannot be reached raises an error.
- Nothing is ever deleted.

Pass `expected` to `pull` or `read` when you know the right content from a trusted
list. Every key must then be in that list. Otherwise a file is checked against what
the storage itself reports, and only by size if it reports no hash.

## Errors

All of them are a `StorageError`.

| Error | Meaning |
|---|---|
| `NotFoundError` | The storage works, but the file is not there |
| `UnavailableError` | The storage cannot be reached |
| `AccessDeniedError` | The storage refused access |
| `ConflictError` | The destination has a different file |
| `IntegrityError` | The file is not the expected one |
| `UnsupportedError` | This storage cannot do that, such as writing to a web address |

## Limits

- Links to other folders are followed, so a key can lead outside the folder if you
  made such a link there.
- When a transfer is stopped, a connection that does not answer can take up to 30
  seconds to end.
- An interrupted file starts again from the beginning.
- Two people who upload the same file at the same moment can replace each
  other's file. Only one person should publish at a time.

## Adding a storage

Make a subclass of `Storage` with four methods. They receive full keys.
Call `report(size)` after each part of a file, with the number of bytes so far.

```python
class MyStorage(Storage):
    def _stat(self, key): ...                # FileInfo, or None if missing
    def _list(self, prefix): ...             # all keys that start with prefix
    def _download(self, key, path, report): ...      # write the file to path
    def _upload(self, path, key, info, report): ...  # an error must keep the old file
```

Raise `UnavailableError` when the storage cannot tell whether a file exists;
never return `None` in that case. The storage can then be a remote, with all checks and
progress, without more code. The end of `local.py` is the shortest example.

## Helpers

`describe_file(path)` returns the size and hashes of a local file,
`list_files(folder)` its keys, and `check_key(key)` refuses keys that would lead
outside a folder. `replace_when_done(path)` writes a file so that nobody sees it
half-written.
