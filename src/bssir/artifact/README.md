# artifact

Observe local files, compare their contents and save the observations for later
verification. A saved observation remains usable after the original data is gone.
It contains metadata and fingerprints, so it cannot restore the original bytes.

## First comparison

Run this example in a fresh working directory with BSSIR installed. It creates
two tiny files, records the directory and reports which file changed.

```python
from pathlib import Path
from bssir import artifact

root = Path("sample-input")
root.mkdir()
food = root / "Food.csv"
food.write_bytes(b"amount\n10\n")
(root / "Income.csv").write_bytes(b"amount\n20\n")

before = artifact.inspect(root)
artifact.save(before, "observations/before.json")
food.write_bytes(b"amount\n11\n")

recorded = artifact.load("observations/before.json")
assert isinstance(recorded, artifact.FileCollection)
current = artifact.FileCollection.from_directory(root)
diff = recorded.compare(current)
assert diff.modified == {"Food.csv"}
assert diff.unchanged == {"Income.csv"}
```

Keep saved observations outside the tree they describe. Otherwise the next scan
will include the observation itself.

## Files and fingerprints

`Artifact` is the type alias `File | FileCollection`. Both are immutable, have a
`size` in bytes and expose a `fingerprint`. Use `inspect(path)` when the path
could be a file or directory. Use the specific constructors when the kind matters.

```python
file = artifact.File.from_path(food)
assert file.verify(food)
assert file.metadata_matches(food)
assert file.fingerprint == artifact.fingerprint_file(food)
assert artifact.Fingerprint.parse(str(file.fingerprint)) == file.fingerprint
```

A `File(size, modified_ns, fingerprint)` stores no name or location.
`modified_ns` is an integer count of nanoseconds since the Unix epoch.
`modified_at` displays a UTC datetime truncated to microseconds.

- `a == b` compares all recorded fields. `a.same_content_as(b)` compares size
  and fingerprint, ignoring modification time. Comparing a file with a collection
  returns `False` in either direction.
- `file.metadata_matches(path)` checks size and modification time without reading
  bytes. A same-size edit with a restored timestamp can pass this check.
- `file.verify(path)` reads the content and ignores timestamp differences.
  Both checks return `False` for a missing file and propagate other access errors.
- `Fingerprint(algorithm, value)` accepts `sha256` and a lowercase hexadecimal digest.
  Use `str(fp)` for the full portable form. Display summaries may abbreviate it.
- `fingerprint_file(path)` hashes the opened file, following file links.
  `fingerprint_stream(stream)` reads a blocking binary stream from its current
  position to EOF and leaves it open. `fingerprint_manifest(mapping)` hashes
  a mapping of relative paths to fingerprints without filesystem access.

## Collections and selection

`FileCollection` is a read-only mapping from logical paths to `File` observations.
Iteration is sorted. Use `len(collection)` for the file count and
`collection.directory_count` for distinct parent directories excluding the root.
Size counts each entry. The fingerprint includes paths, so renaming a member
changes the collection identity. Moving the root does not.

```python
paths = artifact.scan_directory(root, include="**/*.csv", exclude="temp/**")
assert paths["Food.csv"] == food
selected = artifact.FileCollection.from_directory(root, include="**/*.csv")
assert selected == artifact.FileCollection.from_paths(paths)

# Physical sources can come from unrelated folders.
named = artifact.FileCollection.from_paths({"Urban/Food.csv": food})
observed = artifact.FileCollection({"Urban/Food.csv": file})
assert named == observed
assert named.subtree("Urban")["Food.csv"] == file
assert selected.select("Food*") == selected.exclude("Income*")
```

`scan_directory` returns sorted relative keys and local `Path` values without
reading file contents. `from_directory` reads only selected files. Both accept
`include` and `exclude` as one pattern or an iterable. Omitting `include` selects
all files. An empty iterable selects none. Exclusions take precedence.
All directories are traversed even when filtering.

`select(*patterns)` keeps matches of any pattern and `exclude(*patterns)` drops
them. Both preserve keys. `subtree(path)` strips a literal directory prefix and
raises `KeyError` if no files are below it. These methods reuse existing observations.

| Pattern | Matches |
| --- | --- |
| `*.csv` | CSV files at the root, including dotfiles |
| `*/Food.csv` | Food.csv exactly one level below the root |
| `**/Food.csv` | Food.csv at any depth, including the root |
| `Urban/**` | All descendants of Urban |
| `[UR]Food?.csv` | UFood or RFood followed by one character and .csv |

Patterns are case-sensitive on all platforms and match the entire relative key.
Use forward slashes. Only a whole `**` component spans directory levels.

## Comparing observations

`before.compare(after)` returns a `CollectionDiff` holding both collections
as `before` and `after`. Each path belongs to one immutable set.

| Set | Meaning |
| --- | --- |
| `added` | Only in the later collection |
| `removed` | Only in the earlier collection |
| `modified` | Different size or fingerprint, regardless of timestamps |
| `metadata_changed` | Same content with a different modification time |
| `unchanged` | All fields match |

`content_changed` covers the first three categories. `has_changes` also counts
metadata changes. To check a directory again, repeat the original selection
and compare the observations. Saved collections do not retain the selection rule.

## Saving and loading

```python
assert artifact.File.from_dict(file.to_dict()) == file
assert artifact.FileCollection.from_dict(current.to_dict()) == current
assert artifact.loads(artifact.dumps(current)) == current
```

Use `to_dict()` and `from_dict()` for embedded data when the enclosing format
identifies the kind and version. `dumps(item)` and `loads(text)` use standalone
[version 1 JSON](FORMAT.md). `save(item, path)` creates parent directories and
atomically replaces the destination with UTF-8 JSON. This does not guarantee
durability across power loss. `load(path)` validates the document without
accessing the original files. A valid manifest alone cannot authenticate a publisher.

## Scope and portability

- Keep files stable during observation. The second directory scan checks selected
  membership, identity, size and modification times. Concurrent changes can
  still escape detection. Each new observation reads selected contents again.
- Directory scans reject links, Windows junctions and special files and propagate
  traversal errors. File observations reject symbolic links. Empty directories,
  permissions and ownership are omitted.
- Logical keys can contain names unavailable on a target filesystem. Check local
  naming rules and case collisions before materializing keys.
- The package handles local observations. Remote access, provenance, cache
  decisions and execution history belong to the calling application.
- The directory can be copied into a Python 3.11+ project and imported under
  another package name using only the standard library. Importing through
  `bssir` also runs BSSIR's own initialization and requires its dependencies.
