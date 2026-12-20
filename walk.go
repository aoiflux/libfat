package libfat

import (
	"context"
	"errors"
	"fmt"
)

// maxWalkDepth bounds how deep a walk descends.
//
// The cycle guard already stops a directory being entered twice, so this is the
// backstop for a crafted tree that is deep without repeating, which would
// otherwise grow the stack without limit. The cap is far past anything a real
// filesystem produces.
const maxWalkDepth = 4096

// SkipReason names why a walk reported a directory but did not descend into
// it, or did not read all of it. It is passed to WalkOptions.OnSkip, which is
// the only way to observe a skip: the alternative signal, a directory reported
// without children or with fewer than it holds, is what an empty or smaller
// directory looks like too.
type SkipReason string

const (
	// SkipReadError: the directory's contents could not be read. The
	// underlying error is passed to OnSkip alongside this reason. Under
	// OpenOptions.Strict it is a *StrictError naming the record at fault, so a
	// strict walk can learn which directory failed which check without
	// aborting.
	SkipReadError SkipReason = "read-error"
	// SkipDepthLimit: the directory sits on WalkOptions.MaxDepth, so it is
	// reported but not read.
	SkipDepthLimit SkipReason = "depth-limit"
	// SkipRevisit: the directory's first cluster had already been walked - a
	// live directory counts once its read was attempted, a deleted one once it
	// was descended into. For a live directory a valid FAT volume cannot
	// produce this: it is a cycle or a cross-link, and the record naming it is
	// still reported as evidence. For a deleted directory it is ordinary: the
	// cluster was freed by the deletion and handed to a live directory whose
	// record came earlier and was walked first.
	SkipRevisit SkipReason = "revisit"
	// SkipInvalidCluster: the first cluster is not a data-area cluster, so
	// there is nothing to read and no read to fail.
	SkipInvalidCluster SkipReason = "invalid-cluster"
	// SkipDeletedUnrecoverable: DescendDeletedDirectories was set, but the
	// deleted directory's first cluster is no longer free in the FAT or no
	// longer begins with "." and ".." pointing at itself. See
	// DescendDeletedDirectories for why both conditions are required before a
	// descent happens at all.
	SkipDeletedUnrecoverable SkipReason = "deleted-unrecoverable"
	// SkipTruncatedListing: the directory was read, but its data stops before
	// the directory does, so any record after the cut is unknown. Either its
	// cluster chain reaches a free FAT entry before an end-of-chain marker, or
	// the image ends inside its data. err is a *TruncatedListingError saying
	// how far the listing got and why it stopped.
	//
	// Unlike every other reason, this one comes with entries: once OnSkip
	// returns nil, the records read before the cut are reported and descended
	// into as usual, because they are real records. OnSkip is called before
	// the first of them, so a caller that refuses partial listings sees none.
	//
	// A listing that reached the record ending the directory (first byte 0x00)
	// before the cut is complete and is not reported: no live record can
	// follow that one. Slack after it - deleted records IncludeDeleted would
	// recover - is recovery material, as orphan runs are, and its loss is not
	// a skip.
	//
	// The root is reported too, although it has no record: path is "/" and e
	// is the zero DirEntry. Under OpenOptions.Strict a chain that reaches a
	// free entry fails the read with StrictChainFreeCluster and arrives as
	// SkipReadError instead.
	SkipTruncatedListing SkipReason = "truncated-listing"
)

// WalkOptions tunes a walk.
//
// The zero value is the precision-first configuration, matching
// OrphanScanOptions: the live, reachable tree only. Deleted records and orphan
// runs are evidence a caller must ask for, because including them changes what
// a change-detection pass sees and a caller who did not ask should not silently
// receive records for files that are not there.
//
// Note that this is deliberately not ReadDir's behaviour. ReadDir has always
// returned deleted entries unconditionally, since a directory listing that hid
// them would hide the thing this package exists to show. A walk is a different
// operation with a different default, and the difference is called out here
// because it is the one place the two disagree.
type WalkOptions struct {
	// IncludeDeleted reports entries whose first byte is the 0xE5 deletion
	// marker. They are reported at the slot they physically occupy, so a
	// deleted entry appears among its live siblings in disk order rather than
	// appended at the end.
	IncludeDeleted bool

	// DescendDeletedDirectories walks into a deleted directory and reports the
	// children whose records survive in its clusters. It has no effect unless
	// IncludeDeleted is set, since the directory itself would not be reported.
	//
	// A deleted directory's FAT chain has been freed, so there is no chain to
	// follow and this reads exactly one cluster: the first, which is the only
	// location the surviving parent entry records. It never assumes contiguity
	// and never walks the FAT, for the same reason FragmentOffsets does not - if
	// the cluster has been reallocated, the FAT now describes its new owner.
	//
	// Two further conditions must hold before the descent happens at all. The
	// first cluster must still be free in the FAT, which DirEntry.ClusterAllocated
	// reports, and it must still begin with the "." and ".." records with "."
	// pointing back at the cluster it was found in. That last check is the orphan
	// scanner's stale-copy guard, and it is what separates surviving directory
	// data from a later file that happens to start there.
	//
	// A deleted directory counts as walked, for the cycle guard, only once it
	// has been descended into. Until then its first cluster is not its own to
	// claim, and the likeliest owner is a live directory created after it was
	// removed: the new record is written after the stale one and handed the freed
	// cluster. That live directory is walked whether or not the deleted one came
	// first.
	DescendDeletedDirectories bool

	// IncludeOrphans appends the entries ScanOrphans recovers, after the whole
	// reachable tree has been reported. Their paths are rooted at OrphanPath and
	// their parent cluster is the first cluster of the orphan run they were
	// found in.
	//
	// This costs considerably more than a plain walk: the scan performs its own
	// reachability pre-pass over the live tree and then sweeps the data area.
	// The two traversals are kept separate rather than shared because they
	// compute different sets - this walk tracks directory first clusters, while
	// the scan needs every cluster of every live directory chain.
	//
	// With DescendDeletedDirectories, one record can be reported twice: once
	// under the path its deleted parent still names, and once under OrphanPath
	// because the sweep found the same cluster unreferenced. Those are two
	// genuinely different findings - one recovers the record's path, the other
	// establishes that nothing reaches its cluster - so neither is suppressed.
	// They carry the same FileID, which is how a caller that wants one row per
	// record collapses them.
	IncludeOrphans bool

	// OrphanScan is passed through to the scan when IncludeOrphans is set. Its
	// zero value is the precision-first configuration described on
	// OrphanScanOptions.
	OrphanScan OrphanScanOptions

	// MaxDepth is the number of directory levels reported, counting the root's
	// children as the first. A MaxDepth of 1 reports the root's children and
	// descends no further; 2 adds their children, and so on. Zero selects
	// maxWalkDepth, and larger values are clamped to it: the constant is a
	// ceiling on stack growth, not a default to be raised.
	//
	// A directory sitting on the limit is still reported; only its contents are
	// not read. Exceeding the limit is not an error, because a crafted image
	// that nests a million directories should truncate a walk rather than fail
	// it - unless StopOnReadError is set and the limit is maxWalkDepth's own
	// rather than one the caller chose; see StopOnReadError. Set OnSkip to
	// learn which directories were truncated this way: the only other signal is
	// the absence of children under a directory the callback was handed, which
	// is indistinguishable from an empty one.
	MaxDepth int

	// StopOnReadError makes a walk fail rather than report less than the live
	// tree. A directory that cannot be read aborts the walk with the underlying
	// error. By default such a directory is reported - its own record is real
	// evidence whether or not what it points at survives - its contents are
	// skipped, and the walk continues, which is the same choice FragmentResult
	// makes when it returns the runs it managed to walk. OnSkip reports those
	// directories without aborting anything.
	//
	// It aborts the walk in three more cases, none of them a failed read. A
	// directory whose listing was cut short (SkipTruncatedListing) fails it with
	// the *TruncatedListingError, before any of that directory's entries are
	// reported. A live directory whose first cluster is outside the data area
	// (SkipInvalidCluster), and a live directory sitting on the depth cap that a
	// zero or out-of-range MaxDepth falls back to (SkipDepthLimit), fail it with
	// a *PathError naming the directory and matching ErrCorruptStructure: the
	// first has contents that cannot be located, and no real volume nests deep
	// enough to reach the second. A MaxDepth the caller chose is a bound, not a
	// failure, and deleted directories are recovery material, not the live tree:
	// both are still only reported through OnSkip.
	//
	// So with it set, a walk that returns nil reported every live entry the
	// directory parser accepts, reachable from the root within the caller's
	// MaxDepth. A live directory reached a second time (SkipRevisit) does not
	// fail it, since its entries were reported the first time. A live record
	// that does not parse as an entry is skipped by the parser without a word,
	// as it always has been; open the volume with OpenOptions.Strict to have such
	// a record fail the directory's read instead.
	StopOnReadError bool

	// OnSkip is called for every directory the walk reported but did not read
	// in full: one it did not descend into, with the reason and, for
	// SkipReadError, the error the read failed with; and one whose listing was
	// cut short, with SkipTruncatedListing and a *TruncatedListingError. It is
	// how a caller tells an empty or whole directory from a truncated one, which
	// is otherwise impossible: both are reported with no children, or with the
	// children that could be read.
	//
	// It is only ever called for an entry already handed to the walk callback,
	// and at most once for each, with one exception: the root has no record, so
	// a truncated root is reported with path "/" and the zero DirEntry, before
	// any root entry is. The conditions are tested in the order SkipDepthLimit,
	// SkipInvalidCluster, SkipRevisit, SkipReadError, SkipTruncatedListing,
	// SkipDeletedUnrecoverable, and the first that holds is the one reported.
	// SkipTruncatedListing alone comes with entries: the ones read before the
	// cut are reported, and descended into, after OnSkip returns nil. A live
	// directory named twice whose first read failed is reported SkipReadError
	// and then SkipRevisit, because a live directory's cycle guard is marked
	// before the attempt.
	//
	// Nothing is reported for a file, for a virtual entry - which names no
	// directory data - for a deleted record IncludeDeleted left out, or for a
	// deleted directory not descended because DescendDeletedDirectories is off:
	// that last is the caller's own choice rather than something the walk
	// decided. An earlier condition still wins, so such a deleted directory is
	// reported when it sits on MaxDepth, names no data-area cluster, or names a
	// cluster already walked.
	//
	// With StopOnReadError set, a directory the walk would report as
	// SkipReadError or SkipTruncatedListing aborts the walk instead, and so does
	// a live one it would report as SkipInvalidCluster, or as SkipDepthLimit on
	// the implicit cap. OnSkip is not called for it, because nothing was
	// skipped: the walk failed.
	//
	// An error returned by OnSkip stops the walk immediately and is returned
	// unchanged, exactly as the walk callback's own error is.
	OnSkip func(path string, e DirEntry, reason SkipReason, err error) error

	// OnOrphanScan is called once with the result of the scan IncludeOrphans
	// performs, before any orphan entry is reported, and only when the scan
	// returned a result. It exists because the walk reports the scan's entries
	// but otherwise discards its provenance: OrphanScanResult.Truncated says a
	// bound in OrphanScan stopped the sweep before the data area was exhausted,
	// and ReachableWalkFailed says part of the live tree could not be walked, so
	// some reported orphans may in fact be reachable.
	//
	// An error returned from it stops the walk with that error, and no orphan
	// entry is reported. The walk does not use the result afterwards, so the
	// callback may keep it.
	OnOrphanScan func(result *OrphanScanResult) error
}

// Walk calls fn for every entry in the volume's directory tree, depth first and
// in disk order.
//
// It is WalkWithOptions with the zero WalkOptions: the live, reachable tree,
// without deleted records or orphan runs.
func (v *Volume) Walk(ctx context.Context,
	fn func(path string, parentFirstCluster uint32, e DirEntry) error,
) error {
	return v.walk(ctx, WalkOptions{}, fn)
}

// WalkWithOptions calls fn for every entry the options select.
//
// # Order
//
// Pre-order and depth first. Within a directory, entries are reported in the
// order their 32-byte records appear in the directory's concatenated clusters -
// disk order, not sorted order - because that order is itself evidence: a
// deleted record's position tells you which live records were written around
// it. A subdirectory is reported and then immediately descended into, so its
// whole subtree precedes its next sibling.
//
// # The root
//
// The root directory is not reported. It has no 32-byte record anywhere on the
// volume: no name, no timestamps, no attributes, no parent. Synthesising a
// DirEntry for it would be fabricating a structure that does not exist. The
// walk begins by reading the root and reporting its children.
//
// # The callback's arguments
//
// path always equals e.Path, and parentFirstCluster always equals
// e.ParentFirstCluster. Both are passed separately so that a caller who wants
// only the path, or only the identity, need not reach into the entry, and so
// that the shape matches the walk callbacks in the sibling filesystem
// libraries.
//
// parentFirstCluster is FixedRootCluster (0) for the children of a FAT12 or
// FAT16 root, which is a fixed region and not cluster-addressed. Cluster
// numbers start at 2, so 0 cannot collide with a real directory. With
// e.EntryOffset it forms the entry's FileID.
//
// # What is reported
//
// Deleted records and orphan runs are opt-in; see WalkOptions. Virtual entries
// ($MBR, $FAT1, $FAT2, $OrphanFiles) are reported when, and only when, the
// volume was opened with OpenOptions.IncludeVirtualRootEntries - the walk does
// not second-guess that choice - and are never descended into, since they name
// no directory data. Volume-label records likewise follow
// OpenOptions.IncludeVolumeLabelEntries. The "." and ".." records are never
// reported; the parser drops them.
//
// A child of a deleted directory carries the path it had, because the chain of
// names leading to it is intact and only the records are marked deleted.
// Pre-order guarantees the deleted parent was reported first, so a caller can
// mark the whole subtree. This is unlike an orphan, whose path really was lost
// with the directory chain that named it and which is reported under
// OrphanPath.
//
// # Errors and limits
//
// An error returned by fn stops the walk immediately and is returned unchanged;
// there are no SkipDir or SkipAll sentinels. A directory that cannot be read is
// skipped and the walk continues unless StopOnReadError is set; a root that
// cannot be read is always an error, since there is then nothing to walk. A
// directory whose data stops before the directory does - its chain runs into a
// free FAT entry, or the image ends inside it - is reported as far as it could
// be read, unless StopOnReadError is set, which fails the walk instead. A
// directory reachable more than once - which a valid FAT volume cannot produce
// - is reported each time it is named but descended into only once, keyed on
// its first cluster. Depth is capped; see WalkOptions.MaxDepth.
//
// Set WalkOptions.OnSkip to learn about every directory the walk did not read
// in full - unreadable, depth-capped, already walked, naming a cluster outside
// the data area, a deleted directory whose surviving data the stale-copy guard
// refused, or a listing cut short, the root's included - with the reason and
// the error if there was one. Without it a skipped directory is not otherwise
// observable: this package has no warning sink, so a walk that stepped over an
// unreadable directory, or read only part of one, returns the same nil a clean
// one does. ReadDir does not tell either: it returns the underlying error for
// an unreadable directory, but a truncated listing as if it were whole.
//
// With IncludeOrphans, WalkOptions.OnOrphanScan likewise reports what the
// orphan scan itself could not cover.
//
// Cancelling ctx stops the walk and returns ctx.Err() unchanged. Entries
// already handed to fn are the partial result. A nil ctx or a nil fn is an
// error.
func (v *Volume) WalkWithOptions(ctx context.Context, opts WalkOptions,
	fn func(path string, parentFirstCluster uint32, e DirEntry) error,
) error {
	return v.walk(ctx, opts, fn)
}

// fatWalk is the state of one traversal. Both exported shapes go through it, so
// the cycle guard, the depth cap, the pacing of cancellation checks and the
// order entries are reported in cannot drift apart between them.
type fatWalk struct {
	v    *Volume
	opts WalkOptions
	fn   func(string, uint32, DirEntry) error
	prog *scanProgress
	// seen holds the first cluster of every directory already descended into,
	// and of every live directory whose read was attempted.
	seen     map[uint32]struct{}
	maxDepth int
	// implicitDepthCap is set when maxDepth is maxWalkDepth because the
	// caller's MaxDepth was zero or above it, rather than a bound they chose.
	implicitDepthCap bool
}

func (v *Volume) walk(ctx context.Context, opts WalkOptions,
	fn func(path string, parentFirstCluster uint32, e DirEntry) error,
) error {
	if v.IsClosed() {
		return ErrVolumeClosed
	}
	if ctx == nil {
		return ErrNilContext
	}
	if fn == nil {
		return ErrNilCallback
	}

	depth := opts.MaxDepth
	implicitDepthCap := depth <= 0 || depth > maxWalkDepth
	if implicitDepthCap {
		depth = maxWalkDepth
	}

	root, err := v.GetRootDirectory()
	if err != nil {
		return err
	}

	w := &fatWalk{
		v:        v,
		opts:     opts,
		fn:       fn,
		prog:     &scanProgress{ctx: ctx},
		seen:     make(map[uint32]struct{}),
		maxDepth: depth,

		implicitDepthCap: implicitDepthCap,
	}
	// Only FAT32 has a root with a cluster number of its own. On FAT12 and
	// FAT16 rootCluster holds the placeholder 2, and seeding that would make a
	// real directory at cluster 2 look like a cycle.
	if v.fatType == FATType32 {
		w.seen[v.rootCluster] = struct{}{}
	}

	entries, err := root.readDir(ReadDirOptions{})
	var truncated *TruncatedListingError
	if err != nil && !errors.As(err, &truncated) {
		// A root that cannot be read leaves nothing to walk, so unlike any other
		// directory this is always fatal.
		return err
	}
	if truncated != nil {
		if opts.StopOnReadError {
			return err
		}
		// The root has no record of its own to hand over, so OnSkip gets the
		// zero DirEntry and the error carries the root's identity.
		if serr := w.skip(root.Path(), DirEntry{}, SkipTruncatedListing, err); serr != nil {
			return serr
		}
	}
	if err := w.report(entries, root.identityCluster(), 0); err != nil {
		return err
	}

	if opts.IncludeOrphans {
		return w.orphans(ctx)
	}
	return nil
}

// report hands one directory's entries to the callback and descends into the
// subdirectories among them.
func (w *fatWalk) report(entries []DirEntry, parent uint32, depth int) error {
	for _, e := range entries {
		if err := w.prog.check(); err != nil {
			return err
		}
		if e.Deleted && !w.opts.IncludeDeleted {
			continue
		}

		if err := w.fn(e.Path, parent, e); err != nil {
			return err
		}

		if !e.IsDirectory || e.Virtual {
			continue
		}
		// StopOnReadError promises the live tree in full, so the two
		// conditions below fail it for a live directory, though neither is a
		// failed read: the walk's own depth cap, which the caller never chose,
		// and a first cluster naming no data that could hold the contents.
		strictLive := w.opts.StopOnReadError && !e.Deleted
		if depth+1 >= w.maxDepth {
			if strictLive && w.implicitDepthCap {
				return wrapPathError("walk", e.Path, e.Name, fmt.Errorf(
					"%w: directory sits at the %d-level depth cap", ErrCorruptStructure, maxWalkDepth))
			}
			if serr := w.skip(e.Path, e, SkipDepthLimit, nil); serr != nil {
				return serr
			}
			continue
		}
		if e.FirstCluster < DefaultRootCluster || e.FirstCluster > w.v.maxClusterNumber() {
			if strictLive {
				return wrapPathError("walk", e.Path, e.Name, fmt.Errorf(
					"%w: first cluster %d is outside the data area", ErrCorruptStructure, e.FirstCluster))
			}
			if serr := w.skip(e.Path, e, SkipInvalidCluster, nil); serr != nil {
				return serr
			}
			continue
		}
		if _, done := w.seen[e.FirstCluster]; done {
			if serr := w.skip(e.Path, e, SkipRevisit, nil); serr != nil {
				return serr
			}
			continue
		}

		// A live directory is marked before the attempt, not after it: a corrupt
		// image can name the same unreadable cluster many times, and one failed
		// read of it is enough. A deleted one is marked only once it is descended
		// into, because until then the cluster may belong to a live directory
		// created after it was removed - see DescendDeletedDirectories - whose
		// subtree a stale claim would hide.
		if !e.Deleted {
			w.seen[e.FirstCluster] = struct{}{}
		}

		children, ok, err := w.children(e)
		var truncated *TruncatedListingError
		if err != nil && !errors.As(err, &truncated) {
			if w.opts.StopOnReadError {
				return err
			}
			if serr := w.skip(e.Path, e, SkipReadError, err); serr != nil {
				return serr
			}
			continue
		}
		if truncated != nil {
			// The entries read before the cut are real records and are reported
			// below, but only once the caller has heard they are not the whole
			// directory, so that one refusing partial listings sees none.
			if w.opts.StopOnReadError {
				return err
			}
			if serr := w.skip(e.Path, e, SkipTruncatedListing, err); serr != nil {
				return serr
			}
		}
		if !ok {
			// children reports false only for a deleted directory. With the
			// option off the caller chose not to descend, which is not the
			// walk's finding to report; with it on, the stale-copy guard
			// refused, which is.
			if w.opts.DescendDeletedDirectories {
				if serr := w.skip(e.Path, e, SkipDeletedUnrecoverable, nil); serr != nil {
					return serr
				}
			}
			continue
		}
		if e.Deleted {
			w.seen[e.FirstCluster] = struct{}{}
		}
		if err := w.report(children, e.FirstCluster, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// skip reports a directory the walk did not read in full, if the caller asked
// to hear about them. The nil check lives here so that every call site reads
// the same way. path is passed separately from e because the root has no
// record to take it from.
func (w *fatWalk) skip(path string, e DirEntry, reason SkipReason, err error) error {
	if w.opts.OnSkip == nil {
		return nil
	}
	return w.opts.OnSkip(path, e, reason, err)
}

// children reads a directory entry's contents. The boolean is false when the
// entry is a deleted directory that the options or the surviving evidence do
// not permit descending into, which is not an error. A live directory whose
// listing was cut short comes back as the entries read before the cut together
// with its *TruncatedListingError.
func (w *fatWalk) children(e DirEntry) ([]DirEntry, bool, error) {
	if !e.Deleted {
		entries, err := w.v.openDirEntry(e).readDir(ReadDirOptions{})
		return entries, true, err
	}
	if !w.opts.DescendDeletedDirectories {
		return nil, false, nil
	}
	return w.v.deletedDirectoryChildren(e)
}

// orphans reports the entries recovered from directory data that no path
// reaches, after the whole reachable tree.
func (w *fatWalk) orphans(ctx context.Context) error {
	result, err := w.v.ScanOrphansContext(ctx, w.opts.OrphanScan)
	if result == nil {
		return err
	}
	// The scan's own account of what it could not cover, which the entries
	// alone do not carry. Before the entries, so that a caller refusing a
	// truncated or blind scan refuses it whole.
	if w.opts.OnOrphanScan != nil {
		if herr := w.opts.OnOrphanScan(result); herr != nil {
			return herr
		}
	}
	for _, dir := range result.Directories {
		for _, e := range dir.Entries {
			if perr := w.prog.check(); perr != nil {
				return perr
			}
			// IncludeDeleted governs the reachable tree only. An orphan run's
			// records are recovery material in their entirety, and filtering
			// them by the deletion marker would drop exactly the entries the
			// scan exists to find.
			if ferr := w.fn(e.Path, dir.FirstCluster, e); ferr != nil {
				return ferr
			}
		}
	}
	// A cancelled or bounded scan still yields what it found.
	return err
}
