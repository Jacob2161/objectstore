package filestore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/jacob2161/objectstore"
)

// DirectoryStore uses a freshly verified directory handle for every operation.
// The opener must open an existing directory, validate its identity through that
// handle, and transfer ownership to the caller. An opener error stops the
// operation before any object access. The filesystem must support flock,
// atomic rename, and directory fsync. Keep the directory private to the store.
type DirectoryStore struct {
	open func() (*os.Root, error)
}

// NewDirectoryStore creates a store whose I/O is confined to the root from open.
func NewDirectoryStore(open func() (*os.Root, error)) *DirectoryStore {
	return &DirectoryStore{open: open}
}

// Put writes exactly size bytes and atomically replaces the object.
func (s *DirectoryStore) Put(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	_, err := s.write(ctx, key, body, size, nil, false)
	return err
}

// PutIfAbsent creates the object if absent and returns its content hash.
func (s *DirectoryStore) PutIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) (string, error) {
	return s.write(ctx, key, body, size, nil, true)
}

// PutIfMatch replaces the object if its content hash still matches etag.
func (s *DirectoryStore) PutIfMatch(ctx context.Context, key string, body io.ReadSeeker, size int64, etag string) (string, error) {
	return s.write(ctx, key, body, size, &etag, true)
}

func (s *DirectoryStore) write(ctx context.Context, key string, body io.ReadSeeker, size int64, match *string, conditional bool) (string, error) {
	if !ValidKey(key) || size < 0 {
		return "", fmt.Errorf("invalid object key %q or size %d", key, size)
	}
	root, err := s.open()
	if err != nil {
		return "", err
	}
	defer root.Close()
	// Stage in the root so independent uploads stream concurrently. The root
	// lock protects only the condition check, directory creation and commit.
	tmp := ".upload-" + rand.Text()
	file, err := createUpload(ctx, root, tmp)
	if err != nil {
		return "", err
	}
	defer file.Close()
	defer root.Remove(tmp)
	var destination io.Writer = file
	hash := sha256.New()
	if conditional {
		destination = io.MultiWriter(file, hash)
	}
	copied, err := io.CopyN(destination, &contextReader{ctx, body}, size)
	if err == nil {
		var extra [1]byte
		n, readErr := io.ReadFull(body, extra[:])
		if n != 0 {
			err = fmt.Errorf("body exceeds %d bytes", size)
		} else if !errors.Is(readErr, io.EOF) {
			err = readErr
		}
	} else {
		err = fmt.Errorf("writing %d of %d bytes: %w", copied, size, err)
	}
	if err == nil {
		err = file.Sync()
	}
	if err != nil {
		return "", err
	}

	lock, err := lockRoot(ctx, root)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	if match != nil {
		current, etag, err := openWithETag(ctx, root, key)
		if errors.Is(err, objectstore.ErrNotFound) {
			return "", objectstore.ErrPrecondition
		}
		if err != nil {
			return "", err
		}
		if err := current.Close(); err != nil {
			return "", err
		}
		if etag != *match {
			return "", objectstore.ErrPrecondition
		}
	}
	directory := path.Dir(key)
	if err := root.MkdirAll(directory, 0700); err != nil {
		return "", err
	}
	if conditional && match == nil {
		err = root.Link(tmp, key)
		if errors.Is(err, os.ErrExist) {
			return "", objectstore.ErrPrecondition
		}
	} else {
		err = root.Rename(tmp, key)
	}
	if err != nil {
		return "", err
	}
	// Persist the object and every new ancestor entry before reporting success.
	for directory != "." {
		parent, err := root.Open(directory)
		if err != nil {
			return "", err
		}
		if err := errors.Join(parent.Sync(), parent.Close()); err != nil {
			return "", err
		}
		directory = path.Dir(directory)
	}
	if err := lock.Sync(); err != nil {
		return "", err
	}
	if conditional {
		return hex.EncodeToString(hash.Sum(nil)), nil
	}
	return "", nil
}

// createUpload makes the staging file and locks it before a cleaner can open it.
func createUpload(ctx context.Context, root *os.Root, name string) (*os.File, error) {
	lock, err := lockRoot(ctx, root)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockDirectory(ctx, file); err != nil {
		return nil, errors.Join(err, root.Remove(name), file.Close())
	}
	return file, nil
}

// CleanUploads removes abandoned staging files in the store's private directory.
// Active writers keep an exclusive file lock until publication or rollback.
func (s *DirectoryStore) CleanUploads(ctx context.Context) error {
	root, err := s.open()
	if err != nil {
		return err
	}
	defer root.Close()
	lock, err := lockRoot(ctx, root)
	if err != nil {
		return err
	}
	defer lock.Close()
	for {
		names, err := lock.Readdirnames(128)
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			suffix, ok := strings.CutPrefix(name, ".upload-")
			if !ok || len(suffix) < 26 || strings.Trim(suffix, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") != "" {
				continue
			}
			if err := cleanUpload(root, name); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func cleanUpload(root *os.Root, name string) error {
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return err
	}
	file, err := root.OpenFile(name, os.O_RDONLY|nonblock, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	locked, err := tryUploadLock(file)
	if err != nil || !locked {
		return err
	}
	err = root.Remove(name)
	if errors.Is(err, os.ErrNotExist) {
		// The writer can unlink its staging file between open and flock.
		return nil
	}
	return err
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

func lockRoot(ctx context.Context, root *os.Root) (*os.File, error) {
	file, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	if err := lockDirectory(ctx, file); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

func openObject(root *os.Root, key string) (*os.File, error) {
	if !ValidKey(key) {
		return nil, fmt.Errorf("invalid key %q", key)
	}
	file, err := root.OpenFile(key, os.O_RDONLY|nonblock, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, objectstore.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = fmt.Errorf("%s is not a regular file", key)
	}
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

// Get opens a regular file in the verified directory.
func (s *DirectoryStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	root, err := s.open()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openObject(root, key)
}

// GetWithETag returns the same open file whose contents it hashed.
func (s *DirectoryStore) GetWithETag(ctx context.Context, key string) (io.ReadCloser, string, error) {
	root, err := s.open()
	if err != nil {
		return nil, "", err
	}
	defer root.Close()
	return openWithETag(ctx, root, key)
}

func openWithETag(ctx context.Context, root *os.Root, key string) (*os.File, string, error) {
	file, err := openObject(root, key)
	if err != nil {
		return nil, "", err
	}
	hash := sha256.New()
	_, err = io.Copy(hash, &contextReader{ctx, file})
	if err == nil {
		_, err = file.Seek(0, io.SeekStart)
	}
	if err != nil {
		return nil, "", errors.Join(err, file.Close())
	}
	return file, hex.EncodeToString(hash.Sum(nil)), nil
}

// List yields matching keys in byte order and skips subtrees outside the range.
func (s *DirectoryStore) List(ctx context.Context, prefix, startAfter string) iter.Seq2[objectstore.Object, error] {
	return func(yield func(objectstore.Object, error) bool) {
		root, err := s.open()
		if err != nil {
			yield(objectstore.Object{}, err)
			return
		}
		defer root.Close()
		_, err = walkKeys(ctx, root, "", prefix, startAfter, yield)
		if err != nil {
			yield(objectstore.Object{}, err)
		}
	}
}

func walkKeys(ctx context.Context, root *os.Root, parent, prefix, after string, yield func(objectstore.Object, error) bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// A complete segment in the prefix identifies one directory exactly.
	// Looking it up directly avoids scanning every sibling on a narrow list.
	if rest, ok := strings.CutPrefix(prefix, parent); ok {
		child, _, nested := strings.Cut(rest, "/")
		if nested {
			if !ValidKey(child) {
				return true, nil
			}
			directory := parent + child
			info, err := root.Lstat(directory)
			if errors.Is(err, os.ErrNotExist) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			if !info.IsDir() {
				return true, nil
			}
			return walkKeys(ctx, root, directory+"/", prefix, after, yield)
		}
	}
	entries, err := fs.ReadDir(root.FS(), path.Clean(parent))
	if err != nil {
		return false, err
	}
	// A directory sorts as "name/". A sibling such as "name-1" precedes its children.
	sortKey := func(e fs.DirEntry) string {
		if e.IsDir() {
			return e.Name() + "/"
		}
		return e.Name()
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(sortKey(a), sortKey(b)) })
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if !ValidKey(entry.Name()) {
			continue
		}
		key := parent + sortKey(entry)
		if entry.IsDir() {
			if !strings.HasPrefix(key, prefix) && !strings.HasPrefix(prefix, key) {
				continue
			}
			if key < after && !strings.HasPrefix(after, key) {
				continue
			}
			more, err := walkKeys(ctx, root, key, prefix, after, yield)
			if !more || err != nil {
				return false, err
			}
		} else if entry.Type().IsRegular() && strings.HasPrefix(key, prefix) && key > after {
			info, err := root.Lstat(key)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return false, err
			}
			if info.Mode().IsRegular() && !yield(objectstore.Object{Key: key, Size: info.Size(), Modified: info.ModTime()}, nil) {
				return false, nil
			}
		}
	}
	return true, nil
}

// Delete removes an object. A missing object succeeds.
func (s *DirectoryStore) Delete(ctx context.Context, key string) error {
	if !ValidKey(key) {
		return fmt.Errorf("invalid key %q", key)
	}
	root, err := s.open()
	if err != nil {
		return err
	}
	defer root.Close()
	lock, err := lockRoot(ctx, root)
	if err != nil {
		return err
	}
	defer lock.Close()
	info, err := root.Lstat(key)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular object", key)
	}
	return removeEntry(root, key)
}

func removeEntry(root *os.Root, key string) error {
	if err := root.Remove(key); err != nil {
		return err
	}
	parent, err := root.Open(path.Dir(key))
	if err != nil {
		return err
	}
	return errors.Join(parent.Sync(), parent.Close())
}

// RemoveEmptyPrefix removes an empty directory left by a bucket probe.
func (s *DirectoryStore) RemoveEmptyPrefix(ctx context.Context, prefix string) error {
	key := strings.TrimSuffix(prefix, "/")
	if !ValidKey(key) {
		return fmt.Errorf("invalid prefix %q", prefix)
	}
	root, err := s.open()
	if err != nil {
		return err
	}
	defer root.Close()
	lock, err := lockRoot(ctx, root)
	if err != nil {
		return err
	}
	defer lock.Close()
	info, err := root.Lstat(key)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.IsDir() {
		return err
	}
	err = removeEntry(root, key)
	if directoryNotEmpty(err) {
		return nil
	}
	return err
}

// DeleteMany removes keys in order, verifying the directory on each delete.
func (s *DirectoryStore) DeleteMany(ctx context.Context, keys []string) ([]string, error) {
	return objectstore.DeleteEach(ctx, s, keys)
}

// Versioning reports that the directory retains no older object versions.
func (s *DirectoryStore) Versioning(ctx context.Context) (objectstore.Versioning, error) {
	root, err := s.open()
	if err != nil {
		return objectstore.VersioningUnknown, err
	}
	return objectstore.VersioningDisabled, root.Close()
}
