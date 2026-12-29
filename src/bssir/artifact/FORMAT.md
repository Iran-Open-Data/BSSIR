# Artifact JSON version 1

This specification defines the interchange format independently of the Python
package version. Readers can validate observations without fetching the data.

## Document structure

A standalone document is a UTF-8 JSON object with integer `version` equal to 1,
`type` equal to `file` or `collection`, and the corresponding observation fields
at the same level. Embedded observations omit both header fields. All fields
are required. Reject duplicate keys at every depth, extra fields, wrong types,
unknown versions and invalid values. Object order and JSON whitespace are
insignificant. Writers use two-space indentation and preserve Unicode.

| Observation | Field | Value |
| --- | --- | --- |
| File | `size` | Nonnegative integer byte count |
| File | `modified_at` | UTC timestamp with exactly nine fractional digits |
| File | `fingerprint` | SHA-256 of the file bytes |
| Collection | `files` | Object mapping relative keys to embedded file observations |
| Collection | `fingerprint` | SHA-256 of the manifest defined below |

Use the Gregorian calendar with years 0001 through 9999. The timestamp syntax
is `YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ`. Hours range from 00 to 23, minutes and
seconds from 00 to 59. Reject hour 24 even at midnight. Preserve all
nine fractional digits, including trailing zeros. Decode integers exactly.
A fingerprint is the ASCII prefix `sha256:` followed by 64 lowercase hexadecimal
digits. The enclosing observation supplies the kind. A file and a collection
are distinct even when their fingerprint and size coincide.

## Logical paths

Keys are nonempty UTF-8 strings of nonempty components separated by `/`.
Reject components `.` and `..`, backslashes and NUL. Reject any component
beginning with an ASCII letter followed by a colon, including nested components
such as `sub/a:b`. This keeps keys valid when a subtree becomes the new root.
No file may also be a parent of another file. Keys are
case-sensitive and retain their original Unicode normalization. The root name
and empty directories have no representation.

## Collection identity

1. Sort original keys lexicographically by Unicode code point, before escaping.
2. For each key, replace percent signs with `%25`, carriage returns with `%0D`
   and line feeds with `%0A`, in that order. Leave other characters unchanged.
3. Append the file's 64 hex digits without the algorithm prefix, two ASCII
   spaces, the escaped key and one LF byte. Include LF on the final line.
4. Hash the concatenated UTF-8 bytes without a byte order mark using SHA-256.
   Format the result as a fingerprint. An empty collection hashes zero bytes.

On load, recompute this fingerprint from keys and member digests and reject
any mismatch. Timestamps, sizes and document formatting do not participate.
This checks internal consistency only. Verifying the files requires their bytes.

## Test vectors

The empty file and the empty collection both have fingerprint
`sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`.

For this standalone example the file contains the five ASCII bytes `hello`
without a newline. The timestamp is one nanosecond before the Unix epoch.

```json
{
  "version": 1,
  "type": "file",
  "size": 5,
  "modified_at": "1969-12-31T23:59:59.999999999Z",
  "fingerprint": "sha256:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
}
```

The collection contains the same file as `a.txt` and the three ASCII bytes
`abc` as `sub/b.txt`. Neither file contains a newline.

```json
{
  "version": 1,
  "type": "collection",
  "fingerprint": "sha256:216f6d36e414148206f82e9c947320924dfd6d82939e5c3ce36f5ee2e429cccb",
  "files": {
    "a.txt": {
      "size": 5,
      "modified_at": "1969-12-31T23:59:59.999999999Z",
      "fingerprint": "sha256:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    },
    "sub/b.txt": {
      "size": 3,
      "modified_at": "1970-01-01T00:00:00.000000000Z",
      "fingerprint": "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    }
  }
}
```
