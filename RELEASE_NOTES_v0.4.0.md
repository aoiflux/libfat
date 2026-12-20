# libfat v0.4.0

This release closes the ways a directory walk could lose part of a volume and
still return nil. Upgrade if you compare walks, or refuse volumes whose walk
was not whole: `WalkOptions.StopOnReadError` and `WalkOptions.OnSkip` now
cover every case below.

The Go API is additive: one skip reason, one error variable and one error type
are new. libfat is still pure Go with zero dependencies, and Go 1.25 remains
the minimum.

```
go get github.com/aoiflux/libfat@v0.4.0
```

## The walk contract

With `StopOnReadError`, a walk either reports every live entry the directory
parser accepts, reachable from the root within the caller's `MaxDepth`, or
returns an error naming the directory it could not read in full.

`OnSkip` is called once for each directory the walk reported but did not read
in full, with a `SkipReason`, the path (`"/"` for the root), the entry and the
error. Only the new `SkipTruncatedListing` comes with entries: those read
before the cut, reported after `OnSkip` returns nil.

## Added

- **`SkipTruncatedListing`**, for a directory whose data stops before the
  directory does: its cluster chain runs into a free FAT entry, or the image
  ends inside it. `OnSkip` hears of it before any surviving entry is reported.
  A listing that reached its own end-of-directory record before the cut lost
  nothing live and is not reported. A truncated root is reported as `"/"` with
  the zero `DirEntry`, because the root has no record.
- **`ErrTruncatedListing`** and **`*TruncatedListingError`** (`Path`,
  `DirCluster`, `BytesRead`, `Err`), the error that comes with it.

## Fixed

The ids are those of the libvhdi v0.5.0 review that found these.

- **FAT-1: a directory chain that ran into a free FAT entry was cut there in
  silence.** A directory records no size, so the clusters the chain reached
  passed for the whole directory.
- **FAT-2: a directory cut by the end of a truncated image read as a shorter
  directory.** The missing bytes were zero-filled, and zeros are the record
  that ends a directory. A record the image cut part-way was reported at
  cluster 0 with size 0, a record that never existed.
- **FAT-3: `StopOnReadError` stepped over a live directory naming no
  data-area cluster.** It now fails the walk with a `*PathError`.
- **FAT-4: `StopOnReadError` stepped over the walk's own 4096-level depth
  cap**, used when `MaxDepth` is zero or larger. It now fails the walk with a
  `*PathError`. A `MaxDepth` you set is still a bound, reported through
  `OnSkip`.
- **The orphan scan's `ReachableWalkFailed`** now counts a truncated live
  listing as part of the tree it could not walk.

## Upgrade notes

- **Healthy volumes are unaffected.** Walks, `ReadDir` and reports return
  exactly what they did.
- **On damaged volumes, results change in three places.** A `StopOnReadError`
  walk now fails where it used to return nil (FAT-1 to FAT-4). `ReadDir`, and
  any walk, no longer return a record the image cut part-way (FAT-2). An
  orphan scan can now set `ReachableWalkFailed` where it did not.
- **An `OnSkip` callback sees a new reason.** One that refuses every reason
  except `SkipRevisit` refuses it with no change. One that returns nil for
  reasons it does not know gets the partial entries it always got, now told
  beforehand that they are partial. One that assumes `path == e.Path` should
  allow for the truncated root, which arrives with the zero `DirEntry`.
- **Still not reported:** a live record that does not parse as an entry is
  skipped without a word, as before, unless the volume is opened with
  `OpenOptions.Strict`, which fails the directory's read instead. Reports
  (`Report*`) walk without `OnSkip` or `StopOnReadError`, so no skip of any
  kind is visible in one.
- `ReportSchemaVersion` is unchanged.

See [CHANGELOG.md](CHANGELOG.md) for the full entry.
