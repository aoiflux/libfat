package libfat

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// The tests here cover directory listings that stop before the directory does
// - a chain that runs into a free FAT entry (FAT-1), an image that ends inside
// the directory's data (FAT-2) - and the two cases StopOnReadError used to
// step over (FAT-3, FAT-4). On v0.3.5 every one of them walked a damaged
// volume, lost part of it, and returned the same nil a clean walk does.

// fileRecords returns n live, timestamped file records named <prefix>000.TXT
// onwards, each naming no cluster, so that a directory can be filled to an
// exact number of records.
func fileRecords(prefix string, n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = makeTimestampedEntry(fmt.Sprintf("%s%03d", prefix, i), "TXT", AttrArchive, 0, 0)
	}
	return out
}

// childPaths names the first n records fileRecords made, as children of dir.
func childPaths(dir, prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s/%s%03d.TXT", strings.TrimSuffix(dir, "/"), prefix, i)
	}
	return out
}

// cutChainDir is the directory whose chain cutChainDirImage cuts.
const cutChainDir = "/SUB"

// cutChainDirImage is fullDirImage with cluster 11's FAT entry zeroed, so
// /SUB's chain reads as 10, 11: the dot records and F000-F029 fill those two
// clusters, F030-F039 sit in cluster 12 where nothing reaches them, and no
// end-of-directory record was read before the cut.
func cutChainDirImage(t *testing.T) *testImage {
	t.Helper()
	im := fullDirImage(t)
	im.setFATEntry(11, 0)
	return im
}

// cutChainDirSurvivors is how many of /SUB's records the cut chain still
// reaches: two clusters of records less the two dot records.
const cutChainDirSurvivors = 2*512/DirEntrySize - 2

// cutChainRootImage is a FAT32 volume whose root chain 2, 3, 4 holds 40 file
// records, with cluster 3's FAT entry zeroed: the root reads as clusters 2 and
// 3, 32 records, none of them the end-of-directory record.
func cutChainRootImage(t *testing.T) *testImage {
	t.Helper()
	im := newTestImage(t, FATType32)
	im.linkChain([]uint32{2, 3, 4}, true)
	im.addRootRaw(fileRecords("R", 40)...)
	im.setFATEntry(3, 0)
	return im
}

// requireTruncatedListing checks that err is the *TruncatedListingError for
// the named directory, and returns it.
func requireTruncatedListing(t *testing.T, err error, path string, dirCluster uint32, bytesRead int64) *TruncatedListingError {
	t.Helper()
	var tle *TruncatedListingError
	if !errors.As(err, &tle) {
		t.Fatalf("want *TruncatedListingError for %s, got %v", path, err)
	}
	if !errors.Is(err, ErrTruncatedListing) {
		t.Fatalf("%v does not match ErrTruncatedListing", err)
	}
	if tle.Path != path || tle.DirCluster != dirCluster || tle.BytesRead != bytesRead {
		t.Fatalf("got %s at directory cluster %d after %d bytes, want %s at %d after %d: %v",
			tle.Path, tle.DirCluster, tle.BytesRead, path, dirCluster, bytesRead, err)
	}
	if tle.Err == nil {
		t.Fatalf("%v carries no cause", err)
	}
	return tle
}

// requireOneTruncation checks that a walk with OnSkip reported exactly one
// skip, the truncated listing of path, and returns it.
func requireOneTruncation(t *testing.T, skips []skipRecord, path string, dirCluster uint32, bytesRead int64) skipRecord {
	t.Helper()
	if len(skips) != 1 {
		t.Fatalf("got %d skips %v, want exactly one for %s", len(skips), skipPaths(skips), path)
	}
	s := skips[0]
	if s.path != path || s.reason != SkipTruncatedListing {
		t.Fatalf("got %s %s, want %s %s", s.reason, s.path, SkipTruncatedListing, path)
	}
	requireTruncatedListing(t, s.err, path, dirCluster, bytesRead)
	return s
}

// walkEvents walks with OnSkip and returns every callback in the order it
// ran: a path for the walk callback, "skip <reason> <path>" for OnSkip.
func walkEvents(t *testing.T, v *Volume, opts WalkOptions) []string {
	t.Helper()
	var events []string
	opts.OnSkip = func(p string, _ DirEntry, reason SkipReason, _ error) error {
		events = append(events, "skip "+string(reason)+" "+p)
		return nil
	}
	err := v.WalkWithOptions(context.Background(), opts, func(p string, _ uint32, _ DirEntry) error {
		events = append(events, p)
		return nil
	})
	if err != nil {
		t.Fatalf("WalkWithOptions failed: %v", err)
	}
	return events
}

// requireStopOnTruncation checks that StopOnReadError turns the truncated
// listing of path into the walk's error, before any of the directory's entries
// are reported and without calling OnSkip, and returns that error.
func requireStopOnTruncation(t *testing.T, im *testImage, path string, dirCluster uint32, bytesRead int64) error {
	t.Helper()
	v := im.volume()
	defer v.Close()

	var walked []string
	skips := 0
	err := v.WalkWithOptions(context.Background(), WalkOptions{
		StopOnReadError: true,
		OnSkip: func(string, DirEntry, SkipReason, error) error {
			skips++
			return nil
		},
	}, func(p string, _ uint32, _ DirEntry) error {
		walked = append(walked, p)
		return nil
	})
	requireTruncatedListing(t, err, path, dirCluster, bytesRead)
	if skips != 0 {
		t.Fatalf("OnSkip ran %d times; an aborted walk skipped nothing", skips)
	}
	for _, p := range walked {
		if path == "/" || strings.HasPrefix(p, path+"/") {
			t.Fatalf("%s was reported before the walk failed on its truncated parent; walked %v", p, walked)
		}
	}
	return err
}

func TestWalkChainIntoFreeClusterIsTruncatedListing(t *testing.T) {
	im := cutChainDirImage(t)
	v := im.volume()
	defer v.Close()

	records, skips := collectWalkAndSkips(t, v, WalkOptions{})
	s := requireOneTruncation(t, skips, cutChainDir, 10, 2*512)
	if s.entry.Path != cutChainDir || s.entry.FirstCluster != 10 || !s.entry.IsDirectory {
		t.Fatalf("OnSkip was handed %+v, want the /SUB record", s.entry)
	}
	if !errors.Is(s.err, ErrCorruptStructure) {
		t.Fatalf("the cause of a chain cut by a free entry should match ErrCorruptStructure: %v", s.err)
	}
	if !containsPath(records, "/AFTER.TXT") {
		t.Fatalf("the walk did not continue past the truncated directory; walked %v", walkPaths(records))
	}
}

// TestWalkTruncatedListingDeliversEntriesReadBeforeTheCut pins the order the
// partial listing arrives in: the directory, then OnSkip, then its surviving
// children, so a caller that refuses partial listings sees none of them.
func TestWalkTruncatedListingDeliversEntriesReadBeforeTheCut(t *testing.T) {
	im := cutChainDirImage(t)
	v := im.volume()
	defer v.Close()

	got := walkEvents(t, v, WalkOptions{})
	want := []string{cutChainDir, "skip " + string(SkipTruncatedListing) + " " + cutChainDir}
	want = append(want, childPaths(cutChainDir, "F", cutChainDirSurvivors)...)
	want = append(want, "/AFTER.TXT")
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("walked\n%v\nwant\n%v", got, want)
	}
}

func TestWalkStopOnReadErrorFailsOnTruncatedListing(t *testing.T) {
	t.Run("chain into a free cluster", func(t *testing.T) {
		err := requireStopOnTruncation(t, cutChainDirImage(t), cutChainDir, 10, 2*512)
		if !errors.Is(err, ErrCorruptStructure) {
			t.Fatalf("%v does not match ErrCorruptStructure", err)
		}
	})
	t.Run("image ends inside the directory", func(t *testing.T) {
		err := requireStopOnTruncation(t, truncatedDirImage(t, 5*DirEntrySize), "/SUB",
			truncatedDirCluster, 5*DirEntrySize)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("%v does not match io.ErrUnexpectedEOF", err)
		}
	})
}

func TestWalkOnSkipErrorStopsAtTruncatedListing(t *testing.T) {
	im := cutChainDirImage(t)
	v := im.volume()
	defer v.Close()

	sentinel := errors.New("refuse partial listings")
	calls := 0
	var walked []string
	err := v.WalkWithOptions(context.Background(), WalkOptions{
		OnSkip: func(string, DirEntry, SkipReason, error) error {
			calls++
			return sentinel
		},
	}, func(p string, _ uint32, _ DirEntry) error {
		walked = append(walked, p)
		return nil
	})
	if err != sentinel {
		t.Fatalf("WalkWithOptions returned %v, want OnSkip's own error unchanged", err)
	}
	if calls != 1 {
		t.Fatalf("OnSkip ran %d times, want 1", calls)
	}
	if !reflect.DeepEqual(walked, []string{cutChainDir}) {
		t.Fatalf("walked %v; nothing after the refused directory should be reported", walked)
	}
}

// requireTruncatedRoot checks a volume whose root listing is cut short: OnSkip
// hears of it once, as "/" with the zero DirEntry because the root has no
// record, before any root entry is reported; and StopOnReadError fails the
// walk before any is reported.
func requireTruncatedRoot(t *testing.T, im *testImage, dirCluster uint32, bytesRead int64, survivors []string) {
	t.Helper()
	v := im.volume()
	defer v.Close()

	records, skips := collectWalkAndSkips(t, v, WalkOptions{})
	s := requireOneTruncation(t, skips, "/", dirCluster, bytesRead)
	if !reflect.DeepEqual(s.entry, DirEntry{}) {
		t.Fatalf("the root has no record, so OnSkip should get the zero DirEntry; got %+v", s.entry)
	}
	if !reflect.DeepEqual(walkPaths(records), survivors) {
		t.Fatalf("walked %v, want the surviving root entries %v", walkPaths(records), survivors)
	}

	events := walkEvents(t, v, WalkOptions{})
	if len(events) == 0 || !strings.HasPrefix(events[0], "skip ") {
		t.Fatalf("OnSkip should run before any root entry is reported; events %v", events)
	}

	requireStopOnTruncation(t, im, "/", dirCluster, bytesRead)
}

func TestWalkTruncatedRootIsReportedWithZeroEntry(t *testing.T) {
	t.Run("FAT32 root chain into a free cluster", func(t *testing.T) {
		requireTruncatedRoot(t, cutChainRootImage(t), 2, 2*512, childPaths("/", "R", 2*512/DirEntrySize))
	})
	t.Run("FAT16 root region cut by the image end", func(t *testing.T) {
		requireTruncatedRoot(t, truncatedRootImage(t), FixedRootCluster, 3*DirEntrySize, childPaths("/", "R", 3))
	})
}

// TestScanOrphansFlagsTruncatedListingAsReachableWalkFailed covers the orphan
// scan's reachability pre-pass, which is a walk of its own: a listing it could
// only partly read is part of the live tree it could not walk.
func TestScanOrphansFlagsTruncatedListingAsReachableWalkFailed(t *testing.T) {
	im := cutChainDirImage(t)
	v := im.volume()
	defer v.Close()

	result, err := v.ScanOrphans(OrphanScanOptions{})
	if err != nil {
		t.Fatalf("ScanOrphans failed: %v", err)
	}
	if !result.ReachableWalkFailed {
		t.Fatal("a truncated live listing should set ReachableWalkFailed")
	}
}

// TestWalkConcurrentOnSkipDoesNotMix runs walks with different options over
// one Volume at once. Each must hear exactly its own skip: nothing about a
// walk is kept on the volume.
func TestWalkConcurrentOnSkipDoesNotMix(t *testing.T) {
	im := cutChainDirImage(t)
	v := im.volume()
	defer v.Close()

	const walkers = 8
	got := make([][]string, walkers)
	errs := make([]error, walkers)
	var wg sync.WaitGroup
	for i := range walkers {
		wg.Go(func() {
			opts := WalkOptions{OnSkip: func(p string, _ DirEntry, reason SkipReason, _ error) error {
				got[i] = append(got[i], string(reason)+" "+p)
				return nil
			}}
			if i%2 == 0 {
				opts.MaxDepth = 1
			}
			errs[i] = v.WalkWithOptions(context.Background(), opts, func(string, uint32, DirEntry) error { return nil })
		})
	}
	wg.Wait()

	for i := range walkers {
		want := string(SkipTruncatedListing) + " " + cutChainDir
		if i%2 == 0 {
			want = string(SkipDepthLimit) + " " + cutChainDir
		}
		if errs[i] != nil || !reflect.DeepEqual(got[i], []string{want}) {
			t.Errorf("walker %d: err %v, skips %v, want [%s]", i, errs[i], got[i], want)
		}
	}
}

// truncatedDirCluster is where truncatedDirImage places /SUB: far enough in
// that the image can end inside it with the FAT, the root and /AFTER.TXT's
// data all intact.
const truncatedDirCluster = 100

// truncatedDirImage holds /SUB at cluster 100 with ten file records, then
// /AFTER.TXT in the root, and ends the image cutAt bytes into /SUB's cluster.
// Each record names cluster 50+i and size 100+i, so a record whose tail the
// image lost cannot pass for a real one.
func truncatedDirImage(t *testing.T, cutAt int64) *testImage {
	t.Helper()
	im := newTestImage(t, FATType16)
	records := make([][]byte, 10)
	for i := range records {
		records[i] = makeTimestampedEntry(fmt.Sprintf("T%03d", i), "TXT", AttrArchive, uint32(50+i), uint32(100+i))
	}
	im.addSubdir("SUB", []uint32{truncatedDirCluster}, records...)
	im.addFile(testFile{base: "AFTER", ext: "TXT", clusters: []uint32{5}, size: 4, terminate: true})
	im.data = im.data[:im.clusterOffset(truncatedDirCluster)+cutAt]
	return im
}

// truncatedRootImage is a FAT16 volume with five root records whose image ends
// after the third, inside the fixed root region.
func truncatedRootImage(t *testing.T) *testImage {
	t.Helper()
	im := newTestImage(t, FATType16)
	im.addRootRaw(fileRecords("R", 5)...)
	im.data = im.data[:im.rootDirOffset()+3*DirEntrySize]
	return im
}

// TestWalkImageEndInsideDirectoryIsTruncatedListing is FAT-2's reproduction:
// v0.3.5 zero-filled the part of the cluster past the end of the image, the
// zeros parsed as the record that ends a directory, and the walk returned a
// shorter /SUB as if it were whole.
func TestWalkImageEndInsideDirectoryIsTruncatedListing(t *testing.T) {
	im := truncatedDirImage(t, 5*DirEntrySize)
	v := im.volume()
	defer v.Close()

	records, skips := collectWalkAndSkips(t, v, WalkOptions{})
	s := requireOneTruncation(t, skips, "/SUB", truncatedDirCluster, 5*DirEntrySize)
	if !errors.Is(s.err, io.ErrUnexpectedEOF) {
		t.Fatalf("the cause of an image that ends should match io.ErrUnexpectedEOF: %v", s.err)
	}
	var pe *ParseError
	if !errors.As(s.err, &pe) || pe.Offset != im.clusterOffset(truncatedDirCluster)+5*DirEntrySize {
		t.Fatalf("want a *ParseError at the offset the image ends, got %v", s.err)
	}
	want := append([]string{"/SUB"}, childPaths("/SUB", "T", 3)...)
	want = append(want, "/AFTER.TXT")
	if !reflect.DeepEqual(walkPaths(records), want) {
		t.Fatalf("walked %v, want %v", walkPaths(records), want)
	}
}

// TestWalkDoesNotFabricateRecordCutByImageEnd: the image ends 20 bytes into
// T003's record. v0.3.5 parsed it with its last 12 bytes zero-filled, which
// reported T003 at cluster 0 with size 0 - a record that never existed.
func TestWalkDoesNotFabricateRecordCutByImageEnd(t *testing.T) {
	im := truncatedDirImage(t, 5*DirEntrySize+20)
	v := im.volume()
	defer v.Close()

	records, skips := collectWalkAndSkips(t, v, WalkOptions{})
	for _, r := range records {
		if r.path == "/SUB/T003.TXT" {
			t.Fatalf("a record cut by the image end was reported as %+v", r.entry)
		}
	}
	requireOneTruncation(t, skips, "/SUB", truncatedDirCluster, 5*DirEntrySize)
}

func TestWalkImageEndBeforeDirectoryData(t *testing.T) {
	im := truncatedDirImage(t, 0)
	v := im.volume()
	defer v.Close()

	records, skips := collectWalkAndSkips(t, v, WalkOptions{})
	requireOneTruncation(t, skips, "/SUB", truncatedDirCluster, 0)
	if want := []string{"/SUB", "/AFTER.TXT"}; !reflect.DeepEqual(walkPaths(records), want) {
		t.Fatalf("walked %v, want %v", walkPaths(records), want)
	}
}

// invalidClusterDirImage names a directory at cluster 60000, past the end of
// the data area (9888 clusters here) and below the FAT16 end-of-chain and
// bad-cluster values, so its record parses; /AFTER.TXT follows it. When deleted
// is set the directory's record carries the deletion marker.
func invalidClusterDirImage(t *testing.T, deleted bool) *testImage {
	t.Helper()
	im := newTestImage(t, FATType16)
	record := makeTimestampedEntry("FARDIR", "", AttrDirectory, 60000, 0)
	if deleted {
		record[0] = DeletedMarker
	}
	im.addRootRaw(record)
	im.addFile(testFile{base: "AFTER", ext: "TXT", clusters: []uint32{5}, size: 4, terminate: true})
	return im
}

// walkStoppingOnReadError walks with StopOnReadError and OnSkip and returns
// the skips reported and the walk's error.
func walkStoppingOnReadError(v *Volume, opts WalkOptions) ([]skipRecord, error) {
	var skips []skipRecord
	opts.StopOnReadError = true
	opts.OnSkip = func(p string, e DirEntry, reason SkipReason, err error) error {
		skips = append(skips, skipRecord{path: p, entry: e, reason: reason, err: err})
		return nil
	}
	err := v.WalkWithOptions(context.Background(), opts, func(string, uint32, DirEntry) error { return nil })
	return skips, err
}

// abbreviate shortens a string for a failure message, keeping both ends, so
// that a path thousands of levels deep does not bury the message.
func abbreviate(s string) string {
	const keep = 80
	if len(s) <= keep {
		return s
	}
	return s[:keep/2] + "..." + s[len(s)-keep/2:]
}

// requireWalkPathError checks that err is the *PathError a StopOnReadError
// walk returns for a live directory it could not read at all, naming path.
func requireWalkPathError(t *testing.T, err error, path string) {
	t.Helper()
	var pe *PathError
	if !errors.As(err, &pe) || pe.Path != path {
		t.Fatalf("want a *PathError naming %s, got %v", abbreviate(path), err)
	}
	if !errors.Is(err, ErrCorruptStructure) {
		t.Fatalf("%s does not match ErrCorruptStructure", abbreviate(err.Error()))
	}
}

// TestWalkStopOnReadErrorFailsOnInvalidFirstCluster is FAT-3: a live
// directory naming no data-area cluster has contents that cannot be located,
// which StopOnReadError used to step over and return nil.
func TestWalkStopOnReadErrorFailsOnInvalidFirstCluster(t *testing.T) {
	t.Run("live directory", func(t *testing.T) {
		v := invalidClusterDirImage(t, false).volume()
		defer v.Close()

		skips, err := walkStoppingOnReadError(v, WalkOptions{})
		requireWalkPathError(t, err, "/FARDIR")
		if len(skips) != 0 {
			t.Fatalf("OnSkip ran for %v; an aborted walk skipped nothing", skipPaths(skips))
		}
	})
	// A deleted directory is recovery material, not part of the live tree a
	// StopOnReadError walk promises in full, so it is still only reported.
	t.Run("deleted directory", func(t *testing.T) {
		v := invalidClusterDirImage(t, true).volume()
		defer v.Close()

		skips, err := walkStoppingOnReadError(v, WalkOptions{IncludeDeleted: true})
		if err != nil {
			t.Fatalf("a deleted directory failed the walk: %v", err)
		}
		if len(skips) != 1 || skips[0].reason != SkipInvalidCluster || skips[0].path != "/_ARDIR" {
			t.Fatalf("got %v, want one %s for /_ARDIR", skipPaths(skips), SkipInvalidCluster)
		}
	})
}

// deepTreeImage nests levels one-cluster directories, each named D and holding
// the next: /D, /D/D, and so on, on clusters 10 onwards.
func deepTreeImage(t *testing.T, levels int) *testImage {
	t.Helper()
	im := newTestImage(t, FATType16)
	const firstCluster = 10
	for level := levels; level >= 1; level-- {
		cluster := uint32(firstCluster + level - 1)
		var children [][]byte
		if level < levels {
			children = append(children, makeTimestampedEntry("D", "", AttrDirectory, cluster+1, 0))
		}
		if level == 1 {
			im.addSubdir("D", []uint32{cluster}, children...)
			continue
		}
		im.writeSubdir([]uint32{cluster}, cluster-1, children...)
	}
	return im
}

// deepTreePath is the path of the directory at level in deepTreeImage.
func deepTreePath(level int) string {
	return strings.Repeat("/D", level)
}

// TestWalkStopOnReadErrorFailsAtImplicitDepthCap is FAT-4: the walk's own
// 4096-level cap is a backstop the caller never chose, so a StopOnReadError
// walk that reaches it fails rather than returning nil without what lies
// below. A MaxDepth the caller did choose stays a bound, reported only through
// OnSkip.
func TestWalkStopOnReadErrorFailsAtImplicitDepthCap(t *testing.T) {
	im := deepTreeImage(t, maxWalkDepth+1)
	v := im.volumeWithOptions(OpenOptions{CacheFAT: true})
	defer v.Close()
	atCap := deepTreePath(maxWalkDepth)

	for _, maxDepth := range []int{0, maxWalkDepth + 1} {
		skips, err := walkStoppingOnReadError(v, WalkOptions{MaxDepth: maxDepth})
		requireWalkPathError(t, err, atCap)
		if len(skips) != 0 {
			t.Fatalf("MaxDepth %d: OnSkip ran %d times; an aborted walk skipped nothing", maxDepth, len(skips))
		}
	}

	skips, err := walkStoppingOnReadError(v, WalkOptions{MaxDepth: maxWalkDepth})
	if err != nil {
		t.Fatalf("a MaxDepth the caller set failed the walk: %v", err)
	}
	if len(skips) != 1 || skips[0].reason != SkipDepthLimit || skips[0].path != atCap {
		t.Fatalf("got %d skips, want one %s at level %d", len(skips), SkipDepthLimit, maxWalkDepth)
	}
}

// The tests below are guards rather than regressions: they pass on v0.3.5 as
// well, and pin what the fix must not change.

// TestWalkImageEndAfterEndMarkerIsNotTruncated: the image ends inside /SUB's
// cluster, but after the record that ends the directory, so nothing live was
// lost and nothing is reported.
func TestWalkImageEndAfterEndMarkerIsNotTruncated(t *testing.T) {
	im := truncatedDirImage(t, 13*DirEntrySize)
	v := im.volume()
	defer v.Close()

	records, skips := collectWalkAndSkips(t, v, WalkOptions{})
	if len(skips) != 0 {
		t.Fatalf("got %v, want no skips: the listing reached its end marker", skipPaths(skips))
	}
	want := append([]string{"/SUB"}, childPaths("/SUB", "T", 10)...)
	want = append(want, "/AFTER.TXT")
	if !reflect.DeepEqual(walkPaths(records), want) {
		t.Fatalf("walked %v, want %v", walkPaths(records), want)
	}
}

// fullDirImage is cutChainDirImage before the damage: /SUB fills clusters 10
// and 11 and part of 12, and its chain ends where it should.
func fullDirImage(t *testing.T) *testImage {
	t.Helper()
	im := newTestImage(t, FATType16)
	im.addSubdir("SUB", []uint32{10, 11, 12}, fileRecords("F", 40)...)
	im.addFile(testFile{base: "AFTER", ext: "TXT", clusters: []uint32{5}, size: 4, terminate: true})
	return im
}

// TestWalkHealthyVolumeReportsNoSkips: a well-formed volume is walked exactly
// as before, whichever of the two options is set, and nothing is reported.
func TestWalkHealthyVolumeReportsNoSkips(t *testing.T) {
	fullDirPaths := append([]string{"/SUB"}, childPaths("/SUB", "F", 40)...)
	fullDirPaths = append(fullDirPaths, "/AFTER.TXT")

	for _, tc := range []struct {
		name  string
		build func(*testing.T) *testImage
		want  []string // nil to compare against the plain walk alone
	}{
		{"Windows-shaped FAT16", func(t *testing.T) *testImage { return windowsShapedImage(t, FATType16) }, nil},
		{"Windows-shaped FAT32", func(t *testing.T) *testImage { return windowsShapedImage(t, FATType32) }, nil},
		{"directory spanning three clusters", fullDirImage, fullDirPaths},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := tc.build(t).volume()
			defer v.Close()

			plain := collectWalk(t, v, WalkOptions{})
			if tc.want != nil && !reflect.DeepEqual(walkPaths(plain), tc.want) {
				t.Fatalf("walked %v, want %v", walkPaths(plain), tc.want)
			}

			var checked []walkRecord
			var skips []string
			err := v.WalkWithOptions(context.Background(), WalkOptions{
				StopOnReadError: true,
				OnSkip: func(p string, _ DirEntry, reason SkipReason, _ error) error {
					skips = append(skips, string(reason)+" "+p)
					return nil
				},
			}, func(p string, parent uint32, e DirEntry) error {
				checked = append(checked, walkRecord{path: p, parent: parent, entry: e})
				return nil
			})
			if err != nil {
				t.Fatalf("StopOnReadError failed a healthy volume: %v", err)
			}
			if len(skips) != 0 {
				t.Fatalf("a healthy volume reported skips %v", skips)
			}
			if !reflect.DeepEqual(checked, plain) {
				t.Fatal("the options changed what a healthy walk reports")
			}
		})
	}
}

// TestWalkChainCutAfterEndMarkerIsNotTruncated: the chain is cut, but the
// directory's end-of-directory record was read before the cut, so no live
// record can be missing and nothing is reported.
func TestWalkChainCutAfterEndMarkerIsNotTruncated(t *testing.T) {
	im := newTestImage(t, FATType16)
	im.addSubdir("SUB", []uint32{10, 11}, fileRecords("F", 3)...)
	im.setFATEntry(11, 0)
	v := im.volume()
	defer v.Close()

	records, skips := collectWalkAndSkips(t, v, WalkOptions{})
	if len(skips) != 0 {
		t.Fatalf("got %v, want no skips: the listing reached its end marker", skipPaths(skips))
	}
	want := append([]string{"/SUB"}, childPaths("/SUB", "F", 3)...)
	if !reflect.DeepEqual(walkPaths(records), want) {
		t.Fatalf("walked %v, want %v", walkPaths(records), want)
	}
	if err := v.WalkWithOptions(context.Background(), WalkOptions{StopOnReadError: true},
		func(string, uint32, DirEntry) error { return nil }); err != nil {
		t.Fatalf("StopOnReadError failed a complete listing: %v", err)
	}
}

// TestWalkStrictChainIntoFreeClusterStaysReadError: under Strict the same
// chain is a violation, so the directory is unreadable rather than partly
// read, and arrives as SkipReadError carrying the *StrictError.
func TestWalkStrictChainIntoFreeClusterStaysReadError(t *testing.T) {
	im := cutChainDirImage(t)
	v := strictVolume(t, im)
	defer v.Close()

	records, skips := collectWalkAndSkips(t, v, WalkOptions{})
	if len(skips) != 1 || skips[0].reason != SkipReadError {
		t.Fatalf("got %v, want one %s", skipPaths(skips), SkipReadError)
	}
	requireStrict(t, skips[0].err, StrictChainFreeCluster, FixedRootCluster, 0)
	for _, r := range records {
		if strings.HasPrefix(r.path, cutChainDir+"/") {
			t.Fatalf("a strict read that failed still delivered %s", r.path)
		}
	}
}

// TestReadDirKeepsTolerantResultForTruncatedListing: ReadDir is not a walk and
// keeps its tolerant result, the entries the chain reaches and no error.
func TestReadDirKeepsTolerantResultForTruncatedListing(t *testing.T) {
	im := cutChainDirImage(t)
	v := im.volume()
	defer v.Close()

	dir, err := v.OpenPath(cutChainDir)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := dir.ReadDir()
	if err != nil {
		t.Fatalf("tolerant ReadDir: %v", err)
	}
	if len(entries) != cutChainDirSurvivors {
		t.Fatalf("ReadDir listed %d entries, want %d", len(entries), cutChainDirSurvivors)
	}
}
