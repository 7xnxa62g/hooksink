package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestSinkRotatesAtLimit(t *testing.T) {
	dir := t.TempDir()
	sink, err := NewSink(dir, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()

	first, err := sink.Write([]byte("abc"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := sink.Write([]byte("def"))
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("expected same file, got %s and %s", first, second)
	}
	third, err := sink.Write([]byte("ghi"))
	if err != nil {
		t.Fatal(err)
	}
	if third == first {
		t.Fatalf("expected rotation, got %s", third)
	}
	data, err := os.ReadFile(first)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "abc\ndef\n" {
		t.Fatalf("unexpected first file: %q", data)
	}
}

func TestOversizePayloadGetsOwnFile(t *testing.T) {
	dir := t.TempDir()
	sink, err := NewSink(dir, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()

	first, err := sink.Write([]byte("abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := sink.Write([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatalf("expected oversized payload to close file, got %s", first)
	}
}

func TestConcurrentWritesStayInOneFile(t *testing.T) {
	dir := t.TempDir()
	sink, err := NewSink(dir, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()

	var wg sync.WaitGroup
	paths := make(chan string, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			path, err := sink.Write([]byte("event"))
			if err != nil {
				t.Errorf("write failed: %v", err)
				return
			}
			paths <- path
		}()
	}
	wg.Wait()
	close(paths)

	unique := map[string]bool{}
	for path := range paths {
		unique[path] = true
	}
	if len(unique) != 1 {
		t.Fatalf("expected one file, got %d", len(unique))
	}
	path := ""
	for p := range unique {
		path = p
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if lines := strings.Count(string(data), "\n"); lines != 32 {
		t.Fatalf("expected 32 lines, got %d", lines)
	}
}

func TestRestartUsesNextSequence(t *testing.T) {
	dir := t.TempDir()
	sink, err := NewSink(dir, 64)
	if err != nil {
		t.Fatal(err)
	}
	first, err := sink.Write([]byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}

	restarted, err := NewSink(dir, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	second, err := restarted.Write([]byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatalf("restart reused file %s", first)
	}
	if filepath.Dir(first) != filepath.Dir(second) {
		t.Fatalf("unexpected directories: %s %s", first, second)
	}
}
