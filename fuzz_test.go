package libfat

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"testing"
)

// The fuzz targets assert one property: no input may cause a panic, an
// unbounded allocation, or a hang. Correctness of the parse is covered by the
// table-driven tests; these guard the panic-free requirement against images
// that no builder would produce.

func seedImages(f *testing.F) {
	f.Helper()

	im := newFuzzImage(f, FATType12)
	f.Add(im)
	f.Add(newFuzzImage(f, FATType16))

	// Structurally interesting mutations of a real image.
	truncated := make([]byte, len(im)/2)
	copy(truncated, im)
	f.Add(truncated)

	zeroed := make([]byte, 4096)
	copy(zeroed, im[:512])
	f.Add(zeroed)

	f.Add([]byte{})
	f.Add(make([]byte, 512))
	f.Add(bytes.Repeat([]byte{0xFF}, 1024))
}

// newFuzzImage builds a seed image without a *testing.T, which f.Add callers
// cannot supply.
func newFuzzImage(f *testing.F, fatType string) []byte {
	f.Helper()
	var im *testImage
	t := &testing.T{}
	im = newTestImage(t, fatType)
	im.addFile(testFile{
		base: "SEED", ext: "BIN",
		clusters: []uint32{10, 11, 30}, size: 1200,
		content: patternBytes(1200, 0x5A), terminate: true,
	})
	im.addFile(testFile{
		base: "DELSE~1", ext: "TXT", longName: "deleted seed.txt",
		clusters: []uint32{40}, size: 4096,
		content: patternBytes(512, 0x6B), deleted: true,
	})
	if t.Failed() {
		f.Fatal("failed to build seed image")
	}
	return im.data
}

func FuzzOpen(f *testing.F) {
	seedImages(f)

	f.Fuzz(func(t *testing.T, data []byte) {
		v, err := OpenWithOptions(bytes.NewReader(data), OpenOptions{
			IncludeVolumeLabelEntries: true,
			RecoverDeletedLongNames:   true,
		})
		if err != nil {
			return
		}
		defer v.Close()

		root, err := v.GetRootDirectory()
		if err != nil {
			return
		}
		entries, err := root.ReadDir()
		if err != nil {
			return
		}

		// Bound the walk: a corrupt image may describe an enormous directory.
		for i, entry := range entries {
			if i >= 64 {
				break
			}
			_, _ = v.FragmentOffsets(entry)
			_, _ = v.FragmentOffsetsWithOptions(entry, FragmentOptions{AssumeContiguous: true, MaxRuns: 16})
			_, _, _ = v.SlackRange(entry)
			_, _ = v.IsFragmented(entry)

			if entry.IsDirectory || entry.Size > 1<<20 {
				continue
			}
			file := v.openDirEntry(entry)
			buf := make([]byte, 512)
			_, _ = file.ReadAt(buf, 0)
			_, _ = file.ReadAt(buf, int64(entry.Size)/2)
			_, _ = file.ReadAll()
		}
	})
}

func FuzzParseDirectoryEntries(f *testing.F) {
	im := newFuzzImage(f, FATType16)
	rootStart := int64(81) * 512
	f.Add(im[rootStart : rootStart+1024])
	f.Add(make([]byte, 32))
	f.Add([]byte{})
	f.Add(bytes.Repeat([]byte{0xE5}, 320))
	f.Add(bytes.Repeat([]byte{0x0F}, 320))

	f.Fuzz(func(t *testing.T, data []byte) {
		for _, recover := range []bool{false, true} {
			ctx := &dirParseContext{
				dirPath:             "/",
				includeVolumeLabels: true,
				recoverDeletedLFN:   recover,
			}
			entries := parseDirectoryEntries(data, ctx)
			for _, e := range entries {
				if e.EntryAbsoluteOffset != -1 {
					t.Fatalf("absolute offset must be -1 without a mapper, got %d", e.EntryAbsoluteOffset)
				}
				if e.EntryOffset < 0 || e.EntryOffset >= int64(len(data)) {
					t.Fatalf("entry offset %d outside the %d-byte buffer", e.EntryOffset, len(data))
				}
			}
		}

		// Beyond panic-freedom, this target holds Strict to its contract: it
		// may refuse a directory but never alter one, so whenever it accepts,
		// its listing is exactly the tolerant listing.
		const rootBytes = 512 * DirEntrySize
		img := append([]byte(nil), im...)
		region := img[rootStart : rootStart+rootBytes]
		clear(region)
		copy(region, data)
		list := func(opts OpenOptions) ([]DirEntry, error) {
			v, err := OpenWithOptions(bytes.NewReader(img), opts)
			if err != nil {
				t.Fatalf("the seed volume no longer opens: %v", err)
			}
			root, err := v.GetRootDirectory()
			if err != nil {
				t.Fatal(err)
			}
			return root.ReadDir()
		}
		tolerant, err := list(OpenOptions{})
		if err != nil {
			t.Fatalf("tolerant ReadDir failed: %v", err)
		}
		strict, err := list(OpenOptions{Strict: true})
		if err != nil {
			if !errors.Is(err, ErrStrict) {
				t.Fatalf("strict ReadDir failed with a non-strict error: %v", err)
			}
			return
		}
		if !reflect.DeepEqual(strict, tolerant) {
			t.Fatalf("strict accepted the directory but listed it differently:\nstrict   %+v\ntolerant %+v", strict, tolerant)
		}
	})
}

func FuzzFragmentOffsets(f *testing.F) {
	im := newFuzzImage(f, FATType16)
	f.Add(im, uint32(10), uint64(1200), false)
	f.Add(im, uint32(0), uint64(0), true)
	f.Add(im, uint32(0xFFFFFFFF), uint64(1<<40), true)
	f.Add(im[:1024], uint32(2), uint64(512), false)

	f.Fuzz(func(t *testing.T, data []byte, cluster uint32, size uint64, assume bool) {
		v, err := Open(bytes.NewReader(data))
		if err != nil {
			return
		}
		defer v.Close()

		entry := DirEntry{
			Name:         "FUZZ",
			Path:         "/FUZZ",
			Size:         size,
			FirstCluster: cluster,
		}
		result, err := v.FragmentOffsetsWithOptions(entry, FragmentOptions{
			AssumeContiguous: assume,
			MaxRuns:          64,
			MaxClusters:      4096,
		})
		if err != nil {
			return
		}

		// Every returned range must lie inside the volume: these offsets are
		// handed to callers as image coordinates, so an out-of-bounds range
		// would send them reading arbitrary parts of the disk.
		for _, r := range result.Ranges {
			if r.StartByte < 0 || r.Length < 0 {
				t.Fatalf("negative range %v", r)
			}
			if uint64(r.StartByte)+uint64(r.Length) > v.VolumeSize() {
				t.Fatalf("range %v extends past the %d-byte volume", r, v.VolumeSize())
			}
			if r.Sparse {
				t.Fatalf("FAT has no sparse runs, got %v", r)
			}
		}
		if TotalLength(result.Ranges) != result.BytesCovered {
			t.Fatalf("BytesCovered %d disagrees with the ranges (%d)",
				result.BytesCovered, TotalLength(result.Ranges))
		}
		if !result.Truncated && size > 0 && result.BytesCovered != int64(size) {
			t.Fatalf("untruncated result covers %d of %d bytes", result.BytesCovered, size)
		}
	})
}

func FuzzScanOrphans(f *testing.F) {
	f.Add(newFuzzImage(f, FATType16), false, false, false, uint32(0))
	f.Add(newFuzzImage(f, FATType12), true, true, true, uint32(64))
	f.Add(make([]byte, 512), false, true, false, uint32(0))

	f.Fuzz(func(t *testing.T, data []byte, allocated, looseDots, firstOnly bool, maxClusters uint32) {
		v, err := Open(bytes.NewReader(data))
		if err != nil {
			return
		}
		defer v.Close()

		result, err := v.ScanOrphans(OrphanScanOptions{
			ScanAllocatedClusters:  allocated,
			AllowMissingDotEntries: looseDots,
			OnlyFirstCluster:       firstOnly,
			// Bound the scan so a large synthesised volume cannot dominate the
			// fuzz budget; the property under test is safety, not coverage.
			MaxClusters:    maxClusters%4096 + 1,
			MaxDirectories: 32,
		})
		if err != nil {
			return
		}

		for _, dir := range result.Directories {
			for _, r := range dir.Ranges {
				if r.StartByte < 0 || r.Length < 0 {
					t.Fatalf("negative range %v", r)
				}
				if uint64(r.StartByte)+uint64(r.Length) > v.VolumeSize() {
					t.Fatalf("orphan range %v extends past the %d-byte volume", r, v.VolumeSize())
				}
			}
			for _, e := range dir.Entries {
				if !e.Orphaned {
					t.Fatalf("entry %q from a scan is not marked Orphaned", e.Name)
				}
				if e.EntryAbsoluteOffset >= 0 && uint64(e.EntryAbsoluteOffset)+DirEntrySize > v.VolumeSize() {
					t.Fatalf("entry offset %d lies outside the volume", e.EntryAbsoluteOffset)
				}
			}
		}
	})
}

func FuzzOpenPath(f *testing.F) {
	im := newFuzzImage(f, FATType16)
	f.Add("/SEED.BIN")
	f.Add("")
	f.Add("/")
	f.Add("C:\\SEED.BIN")
	f.Add("../../../etc/passwd")
	f.Add("/././//SEED.BIN/../")

	v, err := Open(bytes.NewReader(im))
	if err != nil {
		f.Fatalf("seed image failed to open: %v", err)
	}

	f.Fuzz(func(t *testing.T, path string) {
		file, err := v.OpenPath(path)
		if err != nil {
			return
		}
		if file.IsDirectory() {
			_, _ = file.ReadDir()
			return
		}
		_, _ = file.Fragments()
		_, _ = file.IsFragmented()
	})
}

// FuzzWalk exercises the first API in this package that recurses on
// attacker-controlled structure. Walk has three independent termination
// arguments - the cycle guard, the depth cap and cancellation - and all three
// have to hold at once on an adversarial tree. FuzzScanOrphans does not cover
// it: the orphan sweep is linear and never recurses on the contents of an
// entry.
func FuzzWalk(f *testing.F) {
	f.Add(newFuzzImage(f, FATType16), false, false, false, uint8(0))
	f.Add(newFuzzImage(f, FATType12), true, true, false, uint8(3))
	f.Add(newFuzzImage(f, FATType16), true, false, true, uint8(0))
	f.Add(make([]byte, 512), true, true, true, uint8(1))

	// errBudget bounds the walk so that a synthesised volume with an enormous
	// tree cannot dominate the fuzz budget. Returning it also exercises the
	// contract that a callback error is returned unchanged.
	errBudget := errors.New("fuzz budget exhausted")

	f.Fuzz(func(t *testing.T, data []byte, includeDeleted, descendDeleted, includeOrphans bool, maxDepth uint8) {
		v, err := Open(bytes.NewReader(data))
		if err != nil {
			return
		}
		defer v.Close()

		calls := 0
		skips := 0
		walkErr := v.WalkWithOptions(context.Background(), WalkOptions{
			IncludeDeleted:            includeDeleted,
			DescendDeletedDirectories: descendDeleted,
			IncludeOrphans:            includeOrphans,
			OrphanScan:                OrphanScanOptions{MaxClusters: 4096, MaxDirectories: 32},
			MaxDepth:                  int(maxDepth),
			OnSkip: func(path string, e DirEntry, reason SkipReason, err error) error {
				skips++
				if skips > 4096 {
					return errBudget
				}
				switch reason {
				case SkipReadError:
					if err == nil {
						t.Fatalf("%s: %s reported without an error", path, reason)
					}
				case SkipDepthLimit, SkipRevisit, SkipInvalidCluster, SkipDeletedUnrecoverable:
					if err != nil {
						t.Fatalf("%s: %s reported with an error %v; no read was attempted",
							path, reason, err)
					}
				case SkipTruncatedListing:
					var tle *TruncatedListingError
					if !errors.As(err, &tle) || tle.Path != path {
						t.Fatalf("%s: %s reported with %v, want its *TruncatedListingError", path, reason, err)
					}
					if tle.BytesRead%DirEntrySize != 0 {
						t.Fatalf("%s: %d bytes read is not a whole number of records", path, tle.BytesRead)
					}
				default:
					t.Fatalf("%s: unknown skip reason %q", path, reason)
				}
				if path == "" || path[0] != '/' {
					t.Fatalf("skipped path %q is not rooted", path)
				}
				// The root has no record, so a truncated root arrives with the
				// zero DirEntry; every other skip names the entry it skipped.
				if path == "/" && reason == SkipTruncatedListing {
					if !reflect.DeepEqual(e, DirEntry{}) {
						t.Fatalf("the truncated root was reported with entry %+v, want the zero DirEntry", e)
					}
					return nil
				}
				if path != e.Path {
					t.Fatalf("skipped path %q != entry.Path %q", path, e.Path)
				}
				if !e.IsDirectory {
					t.Fatalf("%s was reported skipped but is not a directory", path)
				}
				return nil
			},
			OnOrphanScan: func(result *OrphanScanResult) error {
				if result == nil {
					t.Fatal("OnOrphanScan was called with no result")
				}
				return nil
			},
		}, func(path string, parent uint32, e DirEntry) error {
			calls++
			if calls > 4096 {
				return errBudget
			}
			if path == "" || path[0] != '/' {
				t.Fatalf("path %q is not rooted", path)
			}
			// The two documented redundancies must hold for every entry.
			if path != e.Path {
				t.Fatalf("path %q != entry.Path %q", path, e.Path)
			}
			if parent != e.ParentFirstCluster {
				t.Fatalf("parent %d != entry.ParentFirstCluster %d", parent, e.ParentFirstCluster)
			}
			if parent != FixedRootCluster && (parent < DefaultRootCluster || parent > v.maxClusterNumber()) {
				t.Fatalf("parent cluster %d is neither the root sentinel nor a valid cluster", parent)
			}
			if id, ok := v.FileID(e); ok {
				if int64(id.EntrySlotIndex)*DirEntrySize != e.EntryOffset {
					t.Fatalf("slot %d does not correspond to entry offset %d",
						id.EntrySlotIndex, e.EntryOffset)
				}
			}
			return nil
		})
		if walkErr != nil && !errors.Is(walkErr, errBudget) {
			// Any other error is a legitimate outcome on a corrupt image; the
			// property under test is that the walk terminates without panicking.
			return
		}
	})
}

// liveKey identifies a live entry in a walk: the slot it occupies and the path
// it was reported under.
type liveKey struct {
	parent uint32
	offset int64
	path   string
}

// liveListing walks with opts and returns every live, non-virtual entry
// reported.
func liveListing(v *Volume, opts WalkOptions) (map[liveKey]struct{}, error) {
	got := make(map[liveKey]struct{})
	err := v.WalkWithOptions(context.Background(), opts, func(p string, parent uint32, e DirEntry) error {
		if !e.Deleted && !e.Virtual {
			got[liveKey{parent: parent, offset: e.EntryOffset, path: p}] = struct{}{}
		}
		return nil
	})
	return got, err
}

// missingFrom lists the keys of want absent from got, for a failure message.
func missingFrom(want, got map[liveKey]struct{}) []string {
	var missing []string
	for k := range want {
		if _, ok := got[k]; !ok {
			missing = append(missing, k.path)
		}
	}
	return missing
}

// wholeWalkFixture is an undamaged image, the live listing a walk of it
// reports, and the clusters of its directory and file chains, whose FAT
// entries FuzzWalkIsWholeOrReported may free.
type wholeWalkFixture struct {
	im        *testImage
	reference map[liveKey]struct{}
	chains    []uint32
}

// The mutations FuzzWalkIsWholeOrReported applies, selected by bits of its
// mutate argument.
const (
	mutateTruncate = 1 << iota
	mutateZeroFAT
)

// newWholeWalkFixture lays out multi-cluster directories, nested and not, and
// files with chains of their own:
//
//	/ROOTA.BIN         clusters 30, 31
//	/SUB               clusters 10, 11, 12: 40 records, end marker in 12
//	/NEST              cluster 20
//	/NEST/INNER        clusters 22, 23: 25 records, end marker in 23
//	/ROOTB.TXT         cluster 40
func newWholeWalkFixture(f *testing.F, fatType string) wholeWalkFixture {
	f.Helper()
	t := &testing.T{}
	im := newTestImage(t, fatType)
	im.addFile(testFile{base: "ROOTA", ext: "BIN", clusters: []uint32{30, 31}, size: 600,
		content: patternBytes(600, 0x21), terminate: true})
	im.addSubdir("SUB", []uint32{10, 11, 12}, fileRecords("F", 40)...)
	im.writeSubdir([]uint32{22, 23}, 20, fileRecords("G", 25)...)
	nest := append([][]byte{makeTimestampedEntry("INNER", "", AttrDirectory, 22, 0)}, fileRecords("N", 3)...)
	im.addSubdir("NEST", []uint32{20}, nest...)
	im.addFile(testFile{base: "ROOTB", ext: "TXT", clusters: []uint32{40}, size: 10, terminate: true})
	if t.Failed() {
		f.Fatal("failed to build the whole-walk fixture")
	}

	v, err := Open(&mockReaderAt{data: im.data})
	if err != nil {
		f.Fatalf("opening the whole-walk fixture: %v", err)
	}
	defer v.Close()
	reference, err := liveListing(v, WalkOptions{StopOnReadError: true})
	if err != nil {
		f.Fatalf("walking the whole-walk fixture: %v", err)
	}
	return wholeWalkFixture{
		im:        im,
		reference: reference,
		chains:    []uint32{10, 11, 12, 20, 22, 23, 30, 31, 40},
	}
}

// FuzzWalkIsWholeOrReported holds the walk to its contract on a damaged
// volume, which is more than the panic-freedom the other targets check: with
// StopOnReadError a walk that returns nil reported every live entry, and with
// OnSkip a walk that reported nothing (a revisit aside) did too.
//
// The damage is confined to the two kinds a walk can detect: a chain cut by a
// freed FAT entry, and an image that ends early. Other damage - a record
// marked deleted, an end-of-chain marker written early - leaves a valid,
// smaller volume that no reader could tell from an undamaged one.
func FuzzWalkIsWholeOrReported(f *testing.F) {
	fat12 := newWholeWalkFixture(f, FATType12)
	fat16 := newWholeWalkFixture(f, FATType16)

	f.Add(true, uint32(0), uint8(0), uint8(0))
	f.Add(false, uint32(0), uint8(0), uint8(0))
	// SUB's chain cut after cluster 11, and INNER's after cluster 22.
	f.Add(true, uint32(0), uint8(1), uint8(mutateZeroFAT))
	f.Add(false, uint32(0), uint8(4), uint8(mutateZeroFAT))
	// The image ends inside SUB's second cluster, and inside the FAT12 root.
	f.Add(true, uint32(fat16.im.clusterOffset(11)+100), uint8(0), uint8(mutateTruncate))
	f.Add(false, uint32(fat12.im.rootDirOffset()+2*DirEntrySize), uint8(0), uint8(mutateTruncate))

	f.Fuzz(func(t *testing.T, useFAT16 bool, truncateAt uint32, zeroFAT uint8, mutate uint8) {
		fx := fat12
		if useFAT16 {
			fx = fat16
		}
		data := append([]byte(nil), fx.im.data...)
		if mutate&mutateZeroFAT != 0 {
			damaged := *fx.im
			damaged.data = data
			damaged.setFATEntry(fx.chains[int(zeroFAT)%len(fx.chains)], 0)
		}
		if mutate&mutateTruncate != 0 {
			data = data[:truncateAt%uint32(len(data))]
		}

		v, err := Open(&mockReaderAt{data: data})
		if err != nil {
			return
		}
		defer v.Close()

		got, err := liveListing(v, WalkOptions{StopOnReadError: true})
		if err == nil && !maps.Equal(got, fx.reference) {
			t.Fatalf("StopOnReadError returned nil having reported %d of %d live entries; missing %v",
				len(got), len(fx.reference), missingFrom(fx.reference, got))
		}

		reported := false
		got, err = liveListing(v, WalkOptions{
			OnSkip: func(_ string, _ DirEntry, reason SkipReason, _ error) error {
				if reason != SkipRevisit {
					reported = true
				}
				return nil
			},
		})
		if err == nil && !reported && !maps.Equal(got, fx.reference) {
			t.Fatalf("a walk that reported no skip returned %d of %d live entries; missing %v",
				len(got), len(fx.reference), missingFrom(fx.reference, got))
		}
	})
}

// FuzzReport reaches Walk, ScanOrphans and the fragment resolver in one call,
// and additionally drives the JSON encoder over names decoded from arbitrary
// UTF-16, which is where an encoding failure would surface.
func FuzzReport(f *testing.F) {
	f.Add(newFuzzImage(f, FATType16), false, false)
	f.Add(newFuzzImage(f, FATType12), true, true)
	f.Add(make([]byte, 512), true, false)

	f.Fuzz(func(t *testing.T, data []byte, deep, assumeContiguous bool) {
		v, err := Open(bytes.NewReader(data))
		if err != nil {
			return
		}
		defer v.Close()

		opts := ReportOptions{
			OrphanScan: OrphanScanOptions{MaxClusters: 4096, MaxDirectories: 32},
			Fragments:  FragmentOptions{AssumeContiguous: assumeContiguous, MaxRuns: 256, MaxClusters: 4096},
			MaxDepth:   8,
		}
		if deep {
			opts.IncludeDeleted = true
			opts.DescendDeletedDirectories = true
			opts.IncludeOrphans = true
		}

		// A bounded or degraded scan still yields a report, and the partial
		// result is exactly as worth checking as a complete one.
		report, _ := v.ReportWithOptions("fuzz", opts)
		if report == nil {
			return
		}
		if _, err := json.Marshal(report); err != nil {
			t.Fatalf("a report failed to marshal: %v", err)
		}

		volumeSize := v.VolumeSize()
		for _, row := range report.Files {
			for _, frag := range row.Fragments {
				if frag.Sparse {
					t.Fatalf("%s: FAT has no sparse allocation", row.Filename)
				}
				if frag.StartOffset < 0 || frag.Length < 0 {
					t.Fatalf("%s: negative fragment %+v", row.Filename, frag)
				}
				if frag.EndOffset != frag.StartOffset+frag.Length {
					t.Fatalf("%s: EndOffset %d is not exclusive of a %d-byte run at %d",
						row.Filename, frag.EndOffset, frag.Length, frag.StartOffset)
				}
				if uint64(frag.EndOffset) > volumeSize {
					t.Fatalf("%s: fragment ends at %d, past the %d-byte volume",
						row.Filename, frag.EndOffset, volumeSize)
				}
			}
		}
	})
}

// FuzzOpenWithBaseOffset exercises the offset rebasing added for BaseOffset
// against malformed geometry. The arithmetic that makes a reported offset
// image-absolute runs on numbers read from the boot sector, so a torn one must
// still produce an error rather than a panic or a nonsensical offset.
func FuzzOpenWithBaseOffset(f *testing.F) {
	seedImages(f)

	f.Fuzz(func(t *testing.T, data []byte) {
		for _, base := range []int64{0, 512, 1 << 20, 1<<62 - 1} {
			func() {
				// The image is placed at base inside a sparse reader, so a
				// correctly rebased read finds it and an unrebased one does not.
				r := &rebasingReaderAt{data: data, base: base}
				v, err := OpenWithOptions(r, OpenOptions{BaseOffset: base})
				if err != nil {
					return
				}
				defer v.Close()

				if got := v.BaseOffset(); got != base {
					t.Fatalf("BaseOffset() = %d, want %d", got, base)
				}
				// Every offset the volume reports must lie inside the volume's
				// own extent, which is what being image-absolute means.
				lo, hi := v.BaseOffset(), v.BaseOffset()+int64(v.VolumeSize())
				if hi < lo {
					t.Fatalf("volume extent [%d,%d) wrapped", lo, hi)
				}

				root, err := v.GetRootDirectory()
				if err != nil {
					return
				}
				entries, err := root.ReadDir()
				if err != nil {
					return
				}
				for _, e := range entries {
					if e.EntryAbsoluteOffset != -1 &&
						(e.EntryAbsoluteOffset < lo || e.EntryAbsoluteOffset >= hi) {
						t.Fatalf("entry offset %d outside the volume extent [%d,%d)",
							e.EntryAbsoluteOffset, lo, hi)
					}
					ranges, ferr := v.FragmentOffsets(e)
					if ferr != nil {
						continue
					}
					var want int64
					for _, rg := range ranges {
						if rg.StartByte < lo || rg.EndByte() > hi {
							t.Fatalf("range [%d,%d) outside the volume extent [%d,%d)",
								rg.StartByte, rg.EndByte(), lo, hi)
						}
						if rg.FileOffset != want {
							t.Fatalf("FileOffset = %d, want %d", rg.FileOffset, want)
						}
						want += rg.Length
					}
				}
			}()
		}
	})
}
