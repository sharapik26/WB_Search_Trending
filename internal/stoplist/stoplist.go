package stoplist

import (
	"bufio"
	"log/slog"
	"os"
	"strings"
	"sync"
)

type StopList struct {
	mu       sync.RWMutex
	words    map[string]struct{}
	filePath string
	logger   *slog.Logger
}

func New(filePath string, logger *slog.Logger) *StopList {
	sl := &StopList{
		words:    make(map[string]struct{}),
		filePath: filePath,
		logger:   logger,
	}
	if filePath != "" {
		sl.loadFromFile()
	}
	return sl
}

func (s *StopList) Add(word string) bool {
	normalized := normalize(word)
	if normalized == "" {
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.words[normalized]; exists {
		return false
	}
	s.words[normalized] = struct{}{}
	s.persistLocked()
	return true
}

func (s *StopList) Remove(word string) bool {
	normalized := normalize(word)
	if normalized == "" {
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.words[normalized]; !exists {
		return false
	}
	delete(s.words, normalized)
	s.persistLocked()
	return true
}

func (s *StopList) Contains(word string) bool {
	normalized := normalize(word)

	s.mu.RLock()
	defer s.mu.RUnlock()

	_, exists := s.words[normalized]
	return exists
}

func (s *StopList) List() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]string, 0, len(s.words))
	for w := range s.words {
		result = append(result, w)
	}
	return result
}

func (s *StopList) GetWords() map[string]struct{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cp := make(map[string]struct{}, len(s.words))
	for k, v := range s.words {
		cp[k] = v
	}
	return cp
}

func (s *StopList) loadFromFile() {
	f, err := os.Open(s.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		s.logger.Warn("Failed to load stop list file", "path", s.filePath, "error", err)
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		word := normalize(scanner.Text())
		if word != "" {
			s.words[word] = struct{}{}
		}
	}
	s.logger.Info("Loaded stop list", "count", len(s.words), "path", s.filePath)
}

func (s *StopList) persistLocked() {
	if s.filePath == "" {
		return
	}

	f, err := os.Create(s.filePath)
	if err != nil {
		s.logger.Error("Failed to persist stop list", "path", s.filePath, "error", err)
		return
	}
	defer f.Close()

	w := bufio.NewWriter(f)
	for word := range s.words {
		w.WriteString(word)
		w.WriteString("\n")
	}
	w.Flush()
}

func normalize(word string) string {
	return strings.ToLower(strings.TrimSpace(word))
}
