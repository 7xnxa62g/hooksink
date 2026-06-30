package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

const (
	filePrefix = "hooks-"
	fileSuffix = ".log"
)

// Sink appends newline-delimited payloads to size-bounded files.
type Sink struct {
	mu       sync.Mutex
	dir      string
	maxBytes int64
	file     *os.File
	seq      int
	size     int64
}

// NewSink prepares a directory and finds the next file sequence.
func NewSink(dir string, maxBytes int64) (*Sink, error) {
	if maxBytes <= 0 {
		return nil, errors.New("max-bytes must be positive")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create dir: %w", err)
	}
	next, err := nextSeq(dir)
	if err != nil {
		return nil, err
	}
	return &Sink{dir: dir, maxBytes: maxBytes, seq: next}, nil
}

// Write appends one payload and returns the file that received it.
func (s *Sink) Write(payload []byte) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	record := make([]byte, 0, len(payload)+1)
	record = append(record, payload...)
	record = append(record, '\n')

	if s.file != nil && s.size+int64(len(record)) > s.maxBytes {
		if err := s.rotateLocked(); err != nil {
			return "", err
		}
	}
	if s.file == nil {
		if err := s.openLocked(); err != nil {
			return "", err
		}
	}
	if _, err := s.file.Write(record); err != nil {
		return "", fmt.Errorf("append payload: %w", err)
	}
	s.size += int64(len(record))
	return s.pathLocked(), nil
}

// Close releases the active file handle.
func (s *Sink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

func (s *Sink) rotateLocked() error {
	if s.file != nil {
		if err := s.file.Close(); err != nil {
			return fmt.Errorf("close rotated file: %w", err)
		}
		s.file = nil
	}
	s.seq++
	s.size = 0
	return s.openLocked()
}

func (s *Sink) openLocked() error {
	path := s.pathLocked()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open sink file: %w", err)
	}
	s.file = file
	s.size = 0
	return nil
}

func (s *Sink) pathLocked() string {
	return filepath.Join(s.dir, fmt.Sprintf("%s%06d%s", filePrefix, s.seq, fileSuffix))
}

func nextSeq(dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("read dir: %w", err)
	}
	max := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, filePrefix) || !strings.HasSuffix(name, fileSuffix) {
			continue
		}
		raw := strings.TrimSuffix(strings.TrimPrefix(name, filePrefix), fileSuffix)
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			continue
		}
		if n > max {
			max = n
		}
	}
	return max + 1, nil
}
