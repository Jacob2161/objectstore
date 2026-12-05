package filestore

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/jacob2161/objectstore"
	"github.com/jacob2161/objectstore/objectstoretest"
)

func directoryStore(t *testing.T, directory string) *DirectoryStore {
	t.Helper()
	expected, err := os.Stat(directory)
	if err != nil {
		t.Fatal(err)
	}
	return NewDirectoryStore(func() (*os.Root, error) {
		root, err := os.OpenRoot(directory)
		if err != nil {
			return nil, err
		}
		opened, err := root.Stat(".")
		if err == nil && !os.SameFile(opened, expected) {
			err = errors.New("directory changed")
		}
		if err != nil {
			return nil, errors.Join(err, root.Close())
		}
		return root, nil
	})
}

func TestDirectoryConditionalWrites(t *testing.T) {
	store := directoryStore(t, t.TempDir())
	objectstoretest.CheckConcurrentCreates(t, store)
	tag, err := store.PutIfAbsent(t.Context(), "document", strings.NewReader("first"), 5)
	if err != nil {
		t.Fatal(err)
	}
	var edits sync.WaitGroup
	outcomes := make(chan error, 16)
	for i := range 16 {
		edits.Go(func() {
			content := fmt.Sprint(i)
			_, err := store.PutIfMatch(t.Context(), "document", strings.NewReader(content), int64(len(content)), tag)
			outcomes <- err
		})
	}
	edits.Wait()
	close(outcomes)
	won := 0
	for err := range outcomes {
		if err == nil {
			won++
		} else if !errors.Is(err, objectstore.ErrPrecondition) {
			t.Fatal(err)
		}
	}
	if won != 1 {
		t.Fatalf("%d writers replaced one version", won)
	}
}

func TestDirectoryDiskChange(t *testing.T) {
	parent := t.TempDir()
	disk := filepath.Join(parent, "mount")
	if err := os.Mkdir(disk, 0700); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(parent, "original")
	store := directoryStore(t, disk)
	// Pause an upload after the handle is validated. Replace the path, then
	// finish that upload and start fresh uploads, deletes and listings.
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- store.Put(t.Context(), "items/upload", struct {
			io.Reader
			io.Seeker
		}{reader, nil}, 8)
	}()
	if _, err := writer.Write([]byte("part")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(disk, old); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(disk, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("done")); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "items/next", strings.NewReader("next"), 4); err == nil {
		t.Fatal("replacement accepted write")
	}
	if err := store.Delete(t.Context(), "items/upload"); err == nil {
		t.Fatal("replacement accepted delete")
	}
	for _, err := range store.List(t.Context(), "", "") {
		if err == nil {
			t.Fatal("replacement listed")
		}
	}
	entries, err := os.ReadDir(disk)
	if err != nil || len(entries) != 0 {
		t.Fatalf("replacement has %v, %v", entries, err)
	}
	if err := os.Remove(disk); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(old, disk); err != nil {
		t.Fatal(err)
	}
	body, err := store.Get(t.Context(), "items/upload")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil || string(data) != "partdone" {
		t.Fatalf("restored disk returned %q, %v", data, err)
	}
}

func TestDirectoryPrefix(t *testing.T) {
	disk := t.TempDir()
	store := directoryStore(t, disk)
	for _, key := range []string{"a/x", "a/z", "a-x", "a.a", "aa", "b/y"} {
		if err := store.Put(t.Context(), key, bytes.NewReader(nil), 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(disk, "external")); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "external/x", bytes.NewReader(nil), 0); err == nil {
		t.Fatal("write escaped root")
	}
	var listed []string
	for obj, err := range store.List(t.Context(), "a", "a-x") {
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, obj.Key)
	}
	if !slices.Equal(listed, []string{"a.a", "a/x", "a/z", "aa"}) {
		t.Fatal(listed)
	}
}

func TestDirectoryLargeObject(t *testing.T) {
	const size = 128 << 20
	source, err := os.CreateTemp(t.TempDir(), "content")
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if err := source.Truncate(size); err != nil {
		t.Fatal(err)
	}
	store := directoryStore(t, t.TempDir())
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	etag, err := store.PutIfAbsent(t.Context(), "large", source, size)
	if err != nil {
		t.Fatal(err)
	}
	body, readTag, err := store.GetWithETag(t.Context(), "large")
	if err != nil {
		t.Fatal(err)
	}
	count, err := io.Copy(io.Discard, body)
	if err := errors.Join(err, body.Close()); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	if count != size || etag != readTag || allocated > 8<<20 {
		t.Fatalf("copied %d bytes, etag match %t, allocated %d bytes", count, etag == readTag, allocated)
	}
	t.Logf("copied %d bytes in each direction, allocated %d bytes", count, allocated)
}

// Run on a private size-limited mount supplied by the test runner.
func TestDirectoryDiskFull(t *testing.T) {
	mount := os.Getenv("OBJECTSTORE_TEST_SMALL_FILESYSTEM")
	if mount == "" {
		t.Skip("requires a private mount smaller than 32 MiB")
	}
	disk, err := os.MkdirTemp(mount, "test-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(disk)
	store := directoryStore(t, disk)
	if err := store.Put(t.Context(), "saved", strings.NewReader("before"), 6); err != nil {
		t.Fatal(err)
	}
	f, err := os.CreateTemp(t.TempDir(), "source")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(32 << 20); err != nil {
		t.Fatal(err)
	}
	err = store.Put(t.Context(), "saved", f, 32<<20)
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("write to full mount: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(disk, "saved"))
	entries, listErr := os.ReadDir(disk)
	if string(content) != "before" || err != nil || listErr != nil || len(entries) != 1 {
		t.Fatalf("after disk full: %q %v %v %v", content, err, entries, listErr)
	}
}

func BenchmarkDirectoryList(b *testing.B) {
	directory := b.TempDir()
	for i := range 1000 {
		prefix := filepath.Join(directory, fmt.Sprintf("group-%04d", i))
		if err := os.Mkdir(prefix, 0700); err != nil {
			b.Fatal(err)
		}
		for j := range 50 {
			if err := os.WriteFile(filepath.Join(prefix, fmt.Sprint(j)), nil, 0600); err != nil {
				b.Fatal(err)
			}
		}
	}
	store := NewDirectoryStore(func() (*os.Root, error) { return os.OpenRoot(directory) })
	for _, prefix := range []string{"", "group-0500/"} {
		b.Run("prefix="+prefix, func(b *testing.B) {
			for b.Loop() {
				count := 0
				for _, err := range store.List(b.Context(), prefix, "") {
					if err != nil {
						b.Fatal(err)
					}
					count++
				}
				if prefix == "" && count != 50000 || prefix != "" && count != 50 {
					b.Fatal(count)
				}
			}
		})
	}
}

func TestCleanUploads(t *testing.T) {
	disk := t.TempDir()
	root, err := os.OpenRoot(disk)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	name := ".upload-" + strings.Repeat("A", 26)
	file, err := createUpload(t.Context(), root, name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	store := directoryStore(t, disk)
	if err := store.CleanUploads(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Stat(name); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.CleanUploads(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Stat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("abandoned upload: %v", err)
	}
}
