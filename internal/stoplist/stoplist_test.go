package stoplist

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

var testLogger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

func TestAdd(t *testing.T) {
	sl := New("", testLogger)

	if !sl.Add("bad word") {
		t.Error("expected Add to return true for new word")
	}
	if sl.Add("bad word") {
		t.Error("expected Add to return false for duplicate")
	}
	if sl.Add("  BAD WORD  ") {
		t.Error("expected Add to return false for normalized duplicate")
	}
}

func TestRemove(t *testing.T) {
	sl := New("", testLogger)
	sl.Add("test")

	if !sl.Remove("test") {
		t.Error("expected Remove to return true")
	}
	if sl.Remove("test") {
		t.Error("expected Remove to return false for non-existent word")
	}
}

func TestContains(t *testing.T) {
	sl := New("", testLogger)
	sl.Add("blocked")

	if !sl.Contains("blocked") {
		t.Error("expected Contains to return true")
	}
	if !sl.Contains("BLOCKED") {
		t.Error("expected Contains to be case-insensitive")
	}
	if sl.Contains("allowed") {
		t.Error("expected Contains to return false for non-existent word")
	}
}

func TestList(t *testing.T) {
	sl := New("", testLogger)
	sl.Add("word1")
	sl.Add("word2")
	sl.Add("word3")

	list := sl.List()
	if len(list) != 3 {
		t.Errorf("expected 3 words, got %d", len(list))
	}
}

func TestGetWords(t *testing.T) {
	sl := New("", testLogger)
	sl.Add("test1")
	sl.Add("test2")

	words := sl.GetWords()
	if len(words) != 2 {
		t.Errorf("expected 2 words, got %d", len(words))
	}

	// Verify it's a copy (modifying shouldn't affect original)
	words["test3"] = struct{}{}
	if sl.Contains("test3") {
		t.Error("GetWords should return a copy")
	}
}

func TestEmptyInput(t *testing.T) {
	sl := New("", testLogger)

	if sl.Add("") {
		t.Error("should not add empty string")
	}
	if sl.Add("   ") {
		t.Error("should not add whitespace-only string")
	}
}

func TestPersistence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "stoplist.txt")

	// Create and populate
	sl1 := New(path, testLogger)
	sl1.Add("word1")
	sl1.Add("word2")
	sl1.Add("word3")

	// Load from file
	sl2 := New(path, testLogger)
	if !sl2.Contains("word1") {
		t.Error("expected word1 to be loaded from file")
	}
	if !sl2.Contains("word2") {
		t.Error("expected word2 to be loaded from file")
	}
	if !sl2.Contains("word3") {
		t.Error("expected word3 to be loaded from file")
	}

	// Remove and verify persistence
	sl2.Remove("word2")
	sl3 := New(path, testLogger)
	if sl3.Contains("word2") {
		t.Error("word2 should have been removed from persisted file")
	}
	if !sl3.Contains("word1") {
		t.Error("word1 should still be in persisted file")
	}
}
