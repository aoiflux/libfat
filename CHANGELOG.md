# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

Nothing yet.

## [0.4.0] - 2026-12-20

Walks no longer lose part of a volume without saying so. The Go API is
additive: one skip reason, one error variable and one error type are new.
Healthy volumes walk exactly as before. On a damaged volume, a walk that sets
neither `OnSkip` nor `StopOnReadError` reports what it did before, and so does
`ReadDir`, apart from one record they used to fabricate (FAT-2 below). The ids
FAT-1 to FAT-4 are those of the libvhdi v0.5.0 review that found these;
FAT-1 here is not the 0.3.3 fix that once carried the same name.

The walk contract, which these fixes close: with `StopOnReadError`, a walk
either reports every live entry the directory parser accepts, reachable from
the root within the caller's `MaxDepth`, or returns an error naming the
directory it could not read in full. `OnSkip` is called once for each
directory the walk reported but did not read in full, with a `SkipReason`, the
path (`"/"` for the root), the entry and the error. Only
`SkipTruncatedListing` comes with entries: those read before the cut, reported
after `OnSkip` returns nil. A live record that does not parse as an entry is
still skipped without a word unless the volume is opened with `Strict`.
Reports (`Report*`) set neither `OnSkip` nor `StopOnReadError`, so no skip
shows in one.

### Added

- **`SkipTruncatedListing`**: a directory was read, but its data stops before
  the directory does, so whatever follows the cut is unknown. `OnSkip` hears of
  it before any of the directory's surviving entries is reported, and once it
  returns nil they are reported and descended into, because they are real
  records. A listing that reached its own end-of-directory record before the
  cut is complete, since no live record can follow that one, and is not
  reported. The root is reported too: it has no record, so `OnSkip` gets path
  `"/"` and the zero `DirEntry`, the one exception to "only for an entry the
  walk callback was handed". An `OnSkip` that refuses every reason except
  `SkipRevisit` refuses this one with no change of its own.
- **`ErrTruncatedListing`** and **`*TruncatedListingError`** (`Path`,
  `DirCluster`, `BytesRead`, `Err`): the error that comes with
  `SkipTruncatedListing`, and the one a `StopOnReadError` walk fails with.
  `Err` says why the listing stopped, and `errors.Is` matches either.

### Fixed

- **FAT-1: a directory chain that ran into a free FAT entry was cut there in
  silence.** Without `Strict`, the chain simply ended, and a directory records
  no size to fall short of, so the walk listed the clusters it reached and
  returned nil as if they were the whole directory. A walk now reports it as
  `SkipTruncatedListing`, with `Err` matching `ErrCorruptStructure` and naming
  the cluster, and `StopOnReadError` fails on it. Under `Strict` the chain was
  already a `StrictChainFreeCluster` read error, and still is.
- **FAT-2: a directory cut by the end of a truncated image read as a shorter
  directory.** The volume's size comes from its boot sector, so clusters past
  the end of a short image passed every bounds check, and the read zero-filled
  what the image did not hold. Zeros are the record that ends a directory, so
  the listing stopped there and looked complete. Worse, a record the image cut
  part-way was parsed with its missing bytes as zeros and reported at cluster
  0 with size 0, a record that never existed. Directory reads now stop at the
  last whole record the image holds, and the walk reports the cut as
  `SkipTruncatedListing` with `Err` a `*ParseError` matching
  `io.ErrUnexpectedEOF`. `ReadDir` and option-free walks no longer return the
  fabricated half record; that is the one change to what they return. The
  FAT12 and FAT16 root region is covered too.
- **FAT-3: `StopOnReadError` stepped over a live directory naming no data-area
  cluster.** Nothing was read, so nothing failed, and the walk returned nil
  without the directory's contents. It now fails with a `*PathError` naming the
  directory and matching `ErrCorruptStructure`. A deleted directory is still
  only reported, as `SkipInvalidCluster`.
- **FAT-4: `StopOnReadError` stepped over the walk's own depth cap.** With
  `MaxDepth` zero or above 4096, the walk stops at 4096 levels; that cap is a
  backstop against crafted images, not a bound the caller chose, and the walk
  returned nil without what lay below it. With `StopOnReadError` it now fails
  there with a `*PathError` matching `ErrCorruptStructure`. A `MaxDepth` the
  caller set is still a bound, reported only through `OnSkip`.
- **The orphan scan missed truncated listings.** Its reachability pre-pass is a
  walk too, and now sets `OrphanScanResult.ReachableWalkFailed` for a live
  listing cut short, since whatever the rest of it named was not walked.

## [0.3.5] - 2026-10-29

One fix and two documentation corrections; the Go API is unchanged. A walk
with `IncludeDeleted` now reports live subtrees it used to lose. Every entry
reported before is reported as it was.

### Fixed

- **A walk including deleted records could lose a live directory's whole
  subtree.** A deleted directory claimed its first cluster in the walk's cycle
  guard before any attempt to read it. It did so even when it was never
  descended: `DescendDeletedDirectories` was off, or the cluster was allocated
  again. A live directory that had since taken that cluster was then treated
  as already walked. That is the ordinary result of removing one directory and
  creating another: the new record lands after the stale one and gets the
  freed cluster. A deleted directory now claims its cluster only once it is
  descended into, so cycles of deleted records are still stopped. `ReportDeep`
  is affected the same way. A walk without `IncludeDeleted` is unchanged. The
  same defect was found and fixed in libxfat (XFAT-U2).
- **v0.3.4 reported itself as 0.3.5.** The `Version` constant in the v0.3.4
  tag reads `0.3.5`, because the release was renumbered after its commit was
  made. Every report a v0.3.4 build writes therefore carries
  `library_version` `"0.3.5"`, and a published tag cannot be corrected. From a
  report alone the two builds cannot be told apart. A v0.3.4 build is the one
  that can omit the live subtrees described above.
- **`SkipRevisit` was documented as impossible on a valid volume.** That holds
  for a live directory, where it means a cycle or a cross-link. For a deleted
  directory it is ordinary: the deletion freed the cluster, a live directory
  created later took it, and when the live record comes first it is walked
  first. The deleted one is then reported `SkipRevisit`, whether or not
  `DescendDeletedDirectories` is set. The documentation of `SkipRevisit`,
  `OnSkip` and the package's walk section now says so. Behaviour is
  unchanged, and a test now pins it.

## [0.3.4] - 2026-10-29

Two fixes and two optional callbacks; the Go API is additive.

Listings that used to fail now succeed, and entries that used to be left out
are now listed. Every entry listed before is listed as it was. Apart from that,
`Walk`, `WalkWithOptions`, `Report` and every existing option behave exactly
as before: a caller that sets neither new callback sees the same entries, in
the same order, with the same errors.

### Added

- **`WalkOptions.OnSkip`** (FAT-U1) is called for every directory a walk
  reported but did not descend into, with a `SkipReason` and, for a failed
  read, the underlying error. Five reasons: `SkipReadError`,
  `SkipDepthLimit`, `SkipRevisit` (a cycle or cross-link, whose first cluster
  had already been walked), `SkipInvalidCluster` (a first cluster outside the
  data area, which is never read and so never fails) and
  `SkipDeletedUnrecoverable` (`DescendDeletedDirectories` was set, but the
  cluster has been reallocated or no longer begins with `.` and `..`). Until
  now the only signal was the absence of children, which is what an empty
  directory looks like too, so three kinds of subtree were lost in silence. It
  is called only for an entry the walk callback was already handed, and at most
  once for each; nothing is reported for a file, a virtual entry, a record
  `IncludeDeleted` left out, or a deleted directory left alone because
  `DescendDeletedDirectories` is off. An error it returns stops the walk and is
  returned unchanged. With `StopOnReadError` set, an unreadable directory
  aborts the walk as before and `OnSkip` is not called. Under `Strict` a
  directory that fails a check arrives as `SkipReadError` carrying the
  `*StrictError`, so a strict walk can report which directory failed which
  check without aborting.
- **`WalkOptions.OnOrphanScan`** is called once with the `*OrphanScanResult`
  that `IncludeOrphans` produced, before any orphan entry is reported. The walk
  used to report the scan's entries and discard the result, losing
  `Truncated` - a bound stopped the sweep early - and `ReachableWalkFailed` -
  part of the live tree could not be walked, so some reported orphans may in
  fact be reachable. An error it returns stops the walk and no orphan entry is
  reported.

### Fixed

- **Strict refused a directory opened through a `.` or `..` record.** Opening
  such a record with `OpenEntry` (it comes from `ReadDirOptions.IncludeDotEntries`)
  and calling `ReadDir` held the directory's `..` to the cluster of the
  directory the record was listed in. That is the directory itself for `.`
  and a child for `..`, never the parent. The listing failed with a false
  `StrictDotEntries`. A directory reached this way has no known parent, so
  Strict no longer checks its `..`. Its `.` is still checked, as is every
  other record.
- **A live entry with a byte from 0x7F up in its extension was dropped.**
  The extension was held to a stricter rule than the base: bytes from 0x7F up
  were rejected there, while the base takes them as OEM code-page
  characters, as Windows and the specification do. `ReadDir` left such an
  entry out of the listing, Strict refused it as `StrictInvalidEntry`, and
  `ValidShortName` rejected its name. All three now accept it. Deleted-entry
  and orphan recovery use the same rule, so they can now recover such
  entries too. `IsValid83Char`'s documentation no longer describes the old
  exception. This dates from 0.1.0.

## [0.3.3] - 2026-10-11

These are follow-up fixes to 0.3.2, found by checking it against the change
request it implemented. The Go API is additive: one option is new, and nothing
was removed or renamed.

Two fixes change values that earlier versions reported. On FAT12 and FAT16, an
entry whose bytes 20-21 are non-zero now reports a different `FirstCluster`;
the new one is correct. Short names that carry OEM bytes and an NTRes case bit
now keep those bytes, where they used to become U+FFFD. Reports of affected
volumes differ from earlier ones, though the volumes have not changed.

### Added

- **`OpenOptions.StrictSkipFATMirror`** (FAT-R6) leaves the FAT #1 vs #2
  comparison out of Strict and keeps every other check. Disagreements are still
  counted by `FATMirrorMismatches`. It is off by default, so Strict is exactly
  as strict as before.
- **Strict checks `..`** (FAT-R5). A subdirectory's `..` must name its parent's
  first cluster, or 0 when the parent is the root. That holds on FAT32 too:
  there the root is a real cluster, but the specification, Windows and Linux
  all write 0. Before, only `.` was checked. A wrong `..` is reported as
  `StrictDotEntries`, with a detail message naming both clusters.

### Fixed

- **NTRes lower-casing corrupted OEM bytes** (FAT-R1). With a case bit set, the
  base or extension went through `strings.ToLower`. That function treats each
  byte from 0x80 up as invalid UTF-8 and replaces it with U+FFFD. So
  `ParseShortName("\x05ABC    TXT", 0x08)` returned `"�abc.TXT"` instead
  of `"\xe5abc.TXT"`, and `ReadDir` reported the same damaged name. Only the
  ASCII letters A-Z are now lowered, which is what Windows does. Every other
  byte is left as stored.
- **FAT12 and FAT16 read the OS/2 EA index as a cluster** (FAT-R4). Bytes 20-21
  of a short entry are the high word of the first cluster only on FAT32. On
  FAT12 and FAT16 they hold the OS/2 extended-attribute index. A non-zero value
  there gave the entry a first cluster far outside the volume. The file then
  read as corrupt, and Strict reported `StrictChainCorrupt`. These bytes are
  now decoded per FAT type everywhere a first cluster is read:
  - directory parsing;
  - record validation;
  - the `.` and `..` checks;
  - the orphan sweep;
  - deleted-directory recovery;
  - Strict.
- **`Close` kept the cached FAT alive** (FAT-R3). With `CacheFAT`, up to
  256 MiB of FAT copies stayed referenced for as long as the closed `Volume`
  did. `Close` now drops them. The cache is loaded under the same lock `Close`
  takes, so a lookup racing with `Close`, or arriving after it, cannot reload
  it.
- **`IsValid83Char`'s documentation** (FAT-R2) said bytes from 0x80 up are
  valid only in the base. They are valid in both base and extension, and the
  function has always accepted them in both. The documentation now says so.
  It also notes that `ValidShortName`, judging a whole name, still rejects
  extension bytes from 0x7F up.

## [0.3.2] - 2026-10-11

The Go API is additive: no exported symbol was removed, renamed, or
re-signatured, and no JSON key was removed or renamed. Every new option is off
in the zero `OpenOptions`.

One existing behaviour changes, and it is a fix: `ReadDir` now lists empty files
whose records carry no timestamps, which it used to drop. It is described under
*Fixed*. Reports of volumes holding such files gain rows for them.

### Added

- **Strict mode.** `OpenOptions.Strict` turns the irregularities the default
  reading tolerates into errors. Each one is a `*StrictError` matching the new
  `ErrStrict`. It names the rule broken (`StrictCheck`) and locates the record
  at fault by directory cluster and entry offset, in the terms of
  `DirEntry.ParentFirstCluster` and `EntryOffset`. The rules:
  - a chain that runs into a free cluster, which otherwise ends the chain;
  - a chain that loops, reaches a bad cluster or leaves the data area;
  - a file chain whose length is not `ceil(size/cluster size)`, where a long
    chain is otherwise trimmed silently;
  - a broken long-name sequence or checksum, which otherwise falls back to the
    8.3 name;
  - `.` and `..` missing from the head of a subdirectory, or present anywhere
    else;
  - names in one directory that are equal under case folding;
  - live records after the end-of-directory marker;
  - records that do not parse;
  - FAT copies that disagree, unless FAT32's `BPB_ExtFlags` turns mirroring
    off.

  Strict applies to the live tree only. Deleted records, orphan recovery and
  the label scan at open read tolerantly whatever it is set to. A call that
  succeeds under Strict returns exactly what it returns without it. The fuzz
  target `FuzzParseDirectoryEntries` now asserts that property.
- **`ReadDirWithOptions`.** `ReadDirOptions.ExcludeDeleted` lists the live
  tree only. `IncludeDotEntries` reports the `.` and `..` records, which
  `ReadDir` drops. `ReadDir` is unchanged.
- **`Volume.Geometry()`** returns every BPB-derived value in one struct, so a
  caller can compute sector and cluster addresses without parsing the boot
  sector again. It includes the first FAT sector, FAT size, root region and
  first data sector.
- **`OpenOptions.CacheFAT`**; see *Fixed*.
- **Codecs for writers.** These are pure functions over single fields, exported
  so that software writing FAT encodes by the rules this package decodes by:
  - `EncodeDateTime` and `DecodeDateTime`. Encoding is UTC, at 10 ms, and
    clamps to 1980-2107.
  - `LFNChecksum`.
  - `ValidShortName`, which is the rule `ReadDir` applies to a live record's
    name.
  - `ParseShortName`, which handles the `0x05` lead byte and the NTRes case
    bits.
  - `IsValid83Char`.

  Nothing builds a volume, a FAT or a directory.
- **On-disk constants**, exported from values that were internal or literal:
  - attribute bits `AttrReadOnly` … `AttrLongName`;
  - `DirEntrySize`, `DefaultRootCluster`, `FAT12MaxClusters` and
    `FAT32MinClusters`;
  - FAT32 entry values `FAT32Mask`, `FAT32EOC`, `FAT32EOCMin` and `FAT32Bad`;
  - FSInfo signatures `FSInfoLeadSig`, `FSInfoStructSig` and `FSInfoTrailSig`;
  - the long-name layout `LFNCharsPerSlot`, `LFNCharOffsets`, `LFNLastFlag`,
    `MaxLFNSlots` and `MaxLongNameLen`;
  - `DeletedMarker`, `KanjiE5`, `DotEntry`, `NTResLowerBase`, `NTResLowerExt`,
    `MediaFixed` and `FAT32Signature`.

  `LFNCharOffsets` is a variable because Go has no array constants. The parser
  keeps its own copy, so assigning to it changes nothing this package reads.

### Changed

- `OpenPath` now documents how it matches:
  - it trims spaces;
  - it accepts `\` as a separator;
  - it drops a leading drive designator;
  - it cleans the path lexically;
  - it compares each component to `Name` or `ShortName` with
    `strings.EqualFold`.

  Its behaviour is unchanged.

### Fixed

- **Empty files with no timestamps were missing from listings.** A short entry
  with no cluster, no size and every time field zero was rejected as garbage.
  That is also exactly what a valid empty file looks like when the tool that
  created it does not stamp times, as some tools and embedded systems do not.
  `ReadDir` dropped such files without a trace.

  The heuristic now applies only where it belongs, to data being recovered:
  deleted records, the orphan sweep, and the surviving first cluster of a
  deleted directory. Live records are kept whenever their name and attribute
  byte are valid. Orphan-scan precision is unchanged.
- **FAT lookups were never cached.** Each step of a chain read one entry from
  each FAT copy, and `ReadDir` did the same again for every entry it listed.
  On a volume of 512-byte clusters, reading a 2 MB file took over 8,000
  reads. `OpenOptions.CacheFAT` reads each copy once, on the first lookup, and
  serves the rest from memory. The same read now takes two FAT reads, however
  long the chain.

  The cache is opt-in because it holds the whole FAT. It is skipped, silently,
  when the copies total more than 256 MiB or cannot be read in full.
  `FATMirrorMismatches` counts exactly as it does without the cache.

### Tests

- `strict_test.go` covers every strict rule. Each test builds a broken image
  with the synthetic builder, then checks that Strict rejects it with the right
  record and that the default reading is unchanged. A Windows-shaped image must
  also pass Strict end to end.
- `TestRealVolumeCodecsAgreeWithImages` re-reads every record on the real
  images and checks the codecs against what Windows and mkfs.fat wrote:
  `ParseShortName`, `ValidShortName`, `EncodeDateTime` and `LFNChecksum`.
  `TestRealWindowsVolumePassesStrict` holds the Windows-written partition to
  Strict. Both are skipped unless `LIBFAT_TEST_IMAGES` is set.

### CI

- The staticcheck job pins Go `1.26.x` and staticcheck `v0.8.1`. It used to
  float both (`stable` and `@latest`) and broke when go1.27.2 changed the
  compiler's export data to a format staticcheck v0.8.1 cannot decode. No
  library code was at fault. The test jobs still track stable Go.

## [0.3.1] - 2026-09-16

The Go API is additive: no exported symbol was removed, renamed, or
re-signatured, and no JSON key was removed or renamed. Reports gain keys, which
a consumer that ignores unknown keys is unaffected by.

One existing value changes. `Volume.VolumeLabel()`, and the report's
`volume_label`, now read the volume's label from the root directory rather than
from the boot sector, which is a fix rather than an addition and is described
under *Fixed*.

### Added

- **Configurable base offset.** `OpenOptions.BaseOffset` states where the volume
  begins inside the reader, and `Volume.BaseOffset()` reports it back. Every
  offset the library returns - `Range.StartByte`, `DirEntry.EntryAbsoluteOffset`,
  `DirEntry.LFNEntryOffset`, `BootSector.Offset`, `FATReport.StartOffset` and
  `EndOffset`, `FATMeta.Offset` and every report fragment - now includes it, so
  a volume opened at a partition offset yields whole-disk offsets directly.
- Previously the only way to open a partition was to scope the reader with an
  `io.SectionReader`, which silently yielded partition-relative offsets.
  Comparing those against whole-disk byte ranges produces a confident wrong
  answer rather than an error, which is the failure this field removes. Both
  approaches remain valid; mixing them double-counts the base, and the package
  documentation now says so.
- A negative `BaseOffset`, or one large enough that the end of the volume would
  overflow an `int64`, is rejected at open with the new `ErrInvalidBaseOffset`.
  The zero value reproduces the previous behaviour exactly.
- **File-relative offsets on runs.** `Range.FileOffset` (`file_offset`) is where
  a run begins in the file's own byte space, so mapping a changed image range
  back to a position in the file no longer requires the caller to accumulate
  lengths themselves. `Coalesce` renumbers the runs it returns.
- `Range`'s documentation now states its semantics in full: offsets are
  image-absolute, `Length` excludes cluster slack, holes do not occur, adjacent
  runs are coalesced, and the slice is sorted and gap-free.
- **Capability introspection.** `Capabilities` and `Volume.Capabilities()` report
  what FAT records as distinct from what a given volume happens to record, so a
  consumer can tell "the format does not keep that" from "that was absent here".
  `SubSecondTimestamps` is true, and its documentation carries the granularities
  that matter: creation to 10 ms, modification to 2 s, last access to the day.
  Timestamp equality is therefore not proof that nothing changed on FAT.
- `SecondFAT`, `FSInfoSector` and `BackupBootSector` are read from the volume's
  own boot record rather than being format constants.
- **Report provenance.** `FATReport` gains `SchemaVersion` (`schema_version`,
  currently `1`, exposed as `ReportSchemaVersion`), `LibraryVersion` and
  `Generated`. `Generated` is wall-clock time and is the only field that differs
  between two reports of an unchanged volume, so a consumer hashing a report to
  detect change must exclude it.
- **Paths on report rows.** `FATFile` gains `Path` (the full path, matching the
  sibling libxfat report's key) and `Name` (the basename, which the report could
  not previously express). `Filename` is unchanged and still carries the full
  path; it is retained because removing it would break existing consumers.
- **Volume label provenance.** `Volume.BootSectorVolumeLabel()` returns the boot
  sector's copy of the label on its own, and `Volume.VolumeLabelSource()` says
  which of the two copies `VolumeLabel()` used. `FATMeta` carries both as
  `boot_sector_volume_label` and `volume_label_source`. A disagreement between
  them is evidence in itself: it means the volume was labelled after it was
  formatted.

### Changed

- `FATReport.StartOffset` is now the volume's base rather than always zero, and
  `EndOffset` is the base plus the volume size. On a volume opened without a
  base offset both are unchanged.
- The package documentation and the `fragments` example no longer add the
  partition base to reported offsets by hand; the example uses `BaseOffset`.

### Fixed

- **The wrong volume label was reported.** FAT records a label twice - in the
  boot sector's `BS_VolLab` field and as a record in the root directory carrying
  the volume-ID attribute - and only the second is authoritative. libfat read
  the first. Because the boot sector's copy is written once at format time and
  never updated, and because Windows leaves it reading `NO NAME` whatever the
  volume is called, libfat reported names that no operating system and no other
  tool would show. It was found by cross-checking a real Windows-formatted FAT32
  partition against 7-Zip, which read its label as `P3_FAT32` where libfat said
  `NO NAME`.

  `VolumeLabel()` now prefers the root directory's record and falls back to the
  boot sector's copy when there is none. The root is scanned once at open,
  bounded, and a failure to read it is not an error: the boot sector's copy is
  used instead. Consumers that compare `volume_label` across reports written
  before and after this change will see a difference on affected volumes without
  the volume having changed.
- `constants.go` had no trailing newline, the only `gofmt` deviation in the tree.
- **`Version` was stale.** The constant read `0.2.0` while the repository was
  tagged `v0.3.0`. It was referenced nowhere until this release, which exposes it
  as the report's `library_version`, so every report written between that field
  landing and now names the wrong build. It now reads `0.3.1` and is part of the
  release checklist.

### Tests

- **Integration tests against real images.** `integration_test.go` and
  `integration_oracle_test.go` run against FAT12, FAT16 and FAT32 volumes written
  by `mkfs.fat` and by Windows, including a FAT32 partition sitting 2 GB inside a
  GPT disk - the case `BaseOffset` exists for, previously covered only by
  fixtures this package builds itself. They are skipped unless
  `LIBFAT_TEST_IMAGES` names a directory holding the images.
- Every entry on each volume is checked, not a sample: the `Range` invariants,
  that each entry's 32-byte record really sits at its reported
  `EntryAbsoluteOffset` and inside its parent directory's runs, and that each
  run's bytes in the image are the file's bytes at that run's position. An
  earlier sampling rule spent its budget on a few large files and walked past
  every fragmented entry on all three images, so the fragmented counts are now
  pinned in the manifest.
- `testdata/make_fat_oracle.py` generates an independent oracle with 7-Zip, whose
  FAT handler shares no code with libfat. Cross-checking against it confirmed
  agreement on every path, size and 8.3 short name, on 795 MB of file content,
  and on 3,724 modification timestamps - and is what surfaced the volume label
  defect above.
- **A synthetic corpus.** `testdata/gen_corpus.sh` builds fourteen volumes with
  `dosfstools` and `mtools`, covering what the real images cannot: FAT12 at all,
  a 4096-byte and a 1024-byte sector, a 1024-entry root region, a single-FAT
  volume, deletions on each of the three FAT types, a fragmented *regular* file,
  an orphaned directory, disagreeing FATs, a destroyed primary boot sector, and
  a boot sector label that contradicts the root directory's. Neither tool needs
  root, and mtools edits an image in place rather than mounting it, so the whole
  corpus builds under WSL.
- `corpus_test.go` pins what each volume covers and cross-checks thirteen of the
  fourteen against 7-Zip. The fourteenth has no oracle because 7-Zip cannot open
  a volume whose primary boot sector is destroyed, while libfat reads it through
  the backup.
- `TestCorpusRecoversDeletedContent` is the claim this library exists to make,
  checked end to end: a file whose record is deleted and whose FAT chain has been
  released reads back byte for byte under `FragmentOptions.AssumeContiguous`,
  against the sha256 of what the generator deleted. Two of the three deleted
  files per volume also have their long names recovered from the orphaned slots.

### Note for the sibling libxfat

`libfat.Range` and `libxfat.Range` are deliberately identical field for field.
This release adds `FileOffset` to libfat's; libxfat needs the same field, with
the same name, the same `json:"file_offset"` tag and the same meaning, populated
by its `FragmentOffsets`. Until that lands the two types differ by one field.

## [0.3.0] - 2026-09-10

The Go API is additive: no exported symbol was removed, renamed, or
re-signatured. The *JSON* output of the previously untagged exported structs
does change, which is called out under *Changed*.

### Added

- **Recursive walk.** `Volume.Walk(ctx, fn)` and
  `Volume.WalkWithOptions(ctx, opts, fn)` call
  `fn(path, parentFirstCluster, entry)` for every entry in the tree, depth first
  and in the order records appear on disk. Callers no longer hand-roll recursion
  over `ReadDir`. The root is not reported: it has no directory record anywhere
  on the volume, and synthesising one would fabricate a structure that does not
  exist.
- `WalkOptions` selects deleted records (`IncludeDeleted`,
  `DescendDeletedDirectories`) and unreachable directory data (`IncludeOrphans`,
  `OrphanScan`), and bounds the walk (`MaxDepth`, `StopOnReadError`). The zero
  value is the live reachable tree, so one pass can serve both change detection
  and recovery without either silently becoming the other.
- Descending into a deleted directory reads only its first cluster, requires
  that cluster to still be free in the FAT and to still begin with `.` and `..`
  pointing at itself, and never walks the FAT - the same rule
  `FragmentOffsets` applies to deleted files, for the same reason.
- **Composite file identity.** `FileID{ParentFirstCluster, EntrySlotIndex}`,
  `Volume.FileID(entry) (FileID, bool)`, the new `DirEntry.ParentFirstCluster`
  field, and the `FixedRootCluster` constant for the FAT12/16 root region, which
  is not cluster-addressed.
- The identity is documented as what it is: an address, not an identity. FAT has
  no inode and no reuse counter, so a slot reused after a deletion carries its
  previous occupant's `FileID` exactly, and a rename that changes the number of
  long-name slots moves the entry to a different one. It survives the parent
  directory being relocated, which `EntryAbsoluteOffset` does not. Rename
  detection on FAT is inference, never proof; see the *File identity* section of
  the package documentation for the corroborating signals.
- **Cancellation.** `Volume.ScanOrphansContext(ctx, opts)`, with `ScanOrphans`
  now a one-line delegate. Cancellation reaches all three phases of a scan - the
  reachability pre-pass, the cluster sweep and the continuation-run gather -
  paced by one counter spanning the whole operation. A cancelled scan returns
  its partial `*OrphanScanResult` with `Truncated` set alongside `ctx.Err()`.
  New sentinels `ErrNilContext` and `ErrNilCallback`.
- **JSON report.** `Volume.Report`, `ReportDeep`, `ReportWithOptions` and
  `ReportWithOptionsContext`, with the matching `WriteReport` quartet writing
  indented JSON to an `io.Writer`. `FATReport` carries `FATMeta` and `FATFile`
  rows in the shape the sibling filesystem libraries emit.
- `FileFragment` is the report's extent type, converted from `Range`, with an
  exclusive `EndOffset` and the FAT-native cluster addressing alongside the byte
  offsets. `FragmentProvenance` carries `FragmentResult`'s `ChainWalked`,
  `Assumed`, `Truncated`, `ChainBroken`, `LoopDetected` and
  `FirstClusterReallocated` into every row, none of them omitted when false: a
  hypothesised extent must never be indistinguishable from a verified one.
- `ReportDeep` widens the search but never relaxes the evidence. It does not set
  `AssumeContiguous`, because a report labelled deep that silently contained
  hypotheses would be the worst possible default.
- `FATReportSummary` and the `Summary` / `FilterFiles` / `FilesByType` /
  `DeletedFiles` / `OrphanedFiles` / `FragmentedFiles` / `AssumedFiles` query
  helpers on `*FATReport`.
- `Timestamps` groups an entry's times for serialisation, with `DirEntry.Timestamps()`.
- `NameSource` marshals as its label rather than its number, and round-trips.
- Fuzz targets `FuzzWalk` and `FuzzReport`, bringing the total to seven. `Walk`
  is the first API here that recurses on attacker-controlled structure, with
  three independent termination arguments that all have to hold at once.
- Package documentation gains *Walking the tree*, *File identity*,
  *Cancellation* and *JSON reports*.

### Changed

- **The JSON field names of the exported structs changed.** `Range`,
  `FragmentResult`, `FragmentOptions`, `DirEntry`, `BootSector`, `FAT32FSInfo`,
  `OpenOptions`, `OrphanScanOptions`, `OrphanDirectory` and `OrphanScanResult`
  gained snake_case tags, so a caller already marshalling them sees `name` where
  it previously saw `Name`. Timestamps an entry never recorded are now absent
  rather than rendered as `0001-01-01T00:00:00Z`, and `NameSource` marshals as
  `"recovered-lfn"` rather than `2`. The Go types are unchanged, except that a
  caller converting `DirEntry` to an identically-shaped untagged struct will no
  longer compile, since struct tags participate in type identity.
- `Volume.Walk` does not report deleted entries by default, unlike `File.ReadDir`
  which has always returned them unconditionally. A directory listing that hid
  them would hide the point of this package; a walk is a different operation and
  makes the choice explicit.

## [0.2.0] - 2026-07-28

Every change is additive: no exported symbol was removed, renamed, or
re-signatured. Two behaviour changes are called out under *Fixed* and *Changed*
because they alter what existing callers observe at runtime.

### Added

- **Fragment / data-run export.** `Volume.FragmentOffsets(entry)` returns the
  absolute image byte ranges a file occupies, so callers can compute image
  offsets without re-walking the FAT. Consecutive clusters are coalesced and the
  final run is trimmed to the entry size, so the ranges sum to the file's size
  and a single run means the file is contiguous.
- `Volume.FragmentOffsetsWithOptions` returning `*FragmentResult`, which reports
  how the ranges were derived: `ChainWalked`, `Truncated`, `Assumed`,
  `ChainBroken`, `LoopDetected`, `FirstClusterReallocated`, `ClustersWalked`.
- `FragmentOptions` with `AssumeContiguous`, `MaxRuns`, and `MaxClusters`.
  Contiguity reconstruction for deleted files is opt-in so that callers never
  receive fabricated offsets they did not ask for.
- `Range` type (`StartByte`, `Length`, `Sparse`, `StartCluster`,
  `ClusterCount`). `Sparse` is always false on FAT and exists for parity with
  filesystems that have holes.
- `Volume.ClusterChainFragments`, `Volume.RootDirectoryFragments`,
  `Volume.ClusterChain`, `Volume.SlackRange`.
- `File.Fragments`, `File.FragmentsWithOptions`, `File.Slack`,
  `File.SetFragmentOptions`.
- `File.IsFragmented`, `Volume.IsFragmented(entry)`, and package-level
  `IsFragmented(ranges)`, `TotalLength(ranges)`, `Coalesce(ranges)`.
- `File.Reader`, `File.ReaderAt`, and `File.SectionReader` for fragment-aware
  streaming reads that do not buffer the whole file.
- `DirEntry.EntryAbsoluteOffset`: the image offset of the 32-byte directory
  entry, resolved through the parent directory's own fragment list so that it is
  correct for fragmented directories. `DirEntry.LFNEntryOffset` locates the
  first long-name slot.
- `DirEntry.NameSource` and `DirEntry.FirstCharRecovered`, reporting how a name
  was determined.
- `OpenOptions.RecoverDeletedLongNames` reconstructs long names for deleted
  entries and recovers the first character that deletion overwrites. Off by
  default, since enabling it changes the `Name` of deleted entries.
- **Orphan-file recovery.** `Volume.ScanOrphans(OrphanScanOptions)` sweeps the
  data area for directory clusters that cannot be reached from the root,
  recovering the children of deleted directories whose entries survive in place.
  Returns `*OrphanScanResult` with per-directory `Ranges`, `FirstCluster`,
  `ParentCluster` (from the `..` record) and `HasDotEntries`. Options:
  `ScanAllocatedClusters`, `AllowMissingDotEntries`, `OnlyFirstCluster`,
  `MinValidEntries`, `MaxClusters`, `MaxDirectories`, `MaxDepth`. The zero value
  is the precision-first configuration. Adds `DirEntry.Orphaned` and the
  `OrphanPath` constant.
- `Volume.OpenEntry(DirEntry) (*File, error)` opens an entry obtained from
  `ReadDir` or `ScanOrphans`. `OpenPath` refuses deleted and orphaned entries
  because no live path leads to them, which previously left no public way to
  read their content through the `File` API.
- Sentinel errors `ErrTruncatedChain`, `ErrFragmented`, `ErrNoDataClusters`.
- Test image builder placing files at explicitly chosen clusters, a
  fragmentation matrix across FAT12/16/32, adversarial corpus (cluster loops,
  bad-cluster markers, out-of-range links, reallocated deleted clusters), and
  four fuzz targets asserting panic-freedom and range containment.

### Fixed

- **`File.ReadAt` could panic.** Reads were bounded against the directory
  entry's recorded size rather than the number of bytes the cluster chain
  actually covers. For a deleted entry, whose chain is freed, any offset between
  the end of the first cluster and the recorded size sliced past the end of the
  buffer. Such offsets now return an error wrapping `ErrTruncatedChain`.
  Callers that previously relied on the panic-free path for intact files are
  unaffected.
- `Volume.ClusterToOffset` accepted cluster numbers past the end of the data
  area and returned offsets outside the volume. It now rejects them.
- `ReadUint16LE` and `ReadUint32LE`, both exported, panicked on short input.
  They now return 0.
- `0x05` as the first byte of a short name, which encodes a literal `0xE5`, is
  now decoded back to `0xE5` instead of being reported as `0x05`.
- Removed an unused `sync.RWMutex` field on `Volume` that implied a locking
  discipline the type did not have.

### Changed

- `File.ReadAll` returns the recovered prefix together with an error wrapping
  `ErrTruncatedChain` when the chain covers fewer bytes than the entry's size.
  It previously returned the short buffer with a nil error, which made a
  partially recoverable deleted file indistinguishable from a small intact one.
- `File.ReadAt` no longer reads and buffers the entire file on every call; it
  resolves the file's runs once and reads only the clusters it needs.
- Reading a file whose first cluster is below 2 now reports `ErrNoDataClusters`
  rather than `ErrCorruptStructure`.
- `DirEntry` gained fields. Code using unkeyed composite literals for it will
  no longer compile; keyed literals are unaffected.
- `DirEntry.EntryOffset` is unchanged but now documented as
  directory-buffer-relative. Callers treating it as an image offset should move
  to `EntryAbsoluteOffset`.

## [0.1.0]

- Initial release: FAT12/16/32 boot sector parsing, directory traversal,
  deleted-entry enumeration, LFN assembly, FAT mirror comparison, FAT32 FSInfo.
