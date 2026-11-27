package app

import (
	"bytes"
	"errors"
	"fmt"
	"hash"
	"io"
)

var (
	// ErrBadDigest reports a checksum that the uploaded parts do not match.
	ErrBadDigest = errors.New("a checksum does not match the uploaded data")
	// ErrObjectSizeMismatch reports a declared size that the parts do not add
	// up to.
	ErrObjectSizeMismatch = errors.New("the parts do not add up to the declared object size")
)

// PartDigest is a digest the client declared for one part.
type PartDigest struct {
	New func() hash.Hash
	Sum []byte
}

// ObjectDigest is a checksum the client declared for the assembled object.
type ObjectDigest struct {
	New func() hash.Hash
	Sum []byte
	// AllowFull accepts Sum as the digest of the whole content, AllowComposite
	// as the digest of the concatenated digests of the parts.
	AllowFull, AllowComposite bool
}

// CompletionChecks are the promises of a CompleteMultipartUpload request about
// the object. All are verified before anything is committed.
type CompletionChecks struct {
	// Size is the declared object size, or nil.
	Size   *int64
	Digest *ObjectDigest
}

// objectDigestState accumulates the digests of the assembled object while it is
// read.
type objectDigestState struct {
	declared    *ObjectDigest
	full, part  hash.Hash
	partDigests []byte
}

func newObjectDigestState(declared *ObjectDigest) *objectDigestState {
	if declared == nil {
		return nil
	}
	return &objectDigestState{declared: declared, full: declared.New(), part: declared.New()}
}

func (s *objectDigestState) verify() error {
	if s.declared.AllowFull && bytes.Equal(s.full.Sum(nil), s.declared.Sum) {
		return nil
	}
	if s.declared.AllowComposite {
		composite := s.declared.New()
		composite.Write(s.partDigests)
		if bytes.Equal(composite.Sum(nil), s.declared.Sum) {
			return nil
		}
	}
	return fmt.Errorf("%w: the object checksum differs", ErrBadDigest)
}

// verifiedObjectReader replaces the io.EOF of the assembled parts with an error
// unless the object digest matches, so the write is never committed.
type verifiedObjectReader struct {
	source io.Reader
	state  *objectDigestState
}

func (r *verifiedObjectReader) Read(buffer []byte) (int, error) {
	n, err := r.source.Read(buffer)
	r.state.full.Write(buffer[:n])
	if errors.Is(err, io.EOF) {
		if failure := r.state.verify(); failure != nil {
			return n, failure
		}
	}
	return n, err
}
