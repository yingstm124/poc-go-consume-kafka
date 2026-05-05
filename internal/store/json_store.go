package store

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"activity-log-consumer/internal/model"
)

// JSONStore writes activity logs to a newline-delimited JSON file (NDJSON).
// Each line in the file = one ActivityLog record.
// Thread-safe — multiple goroutines can call Write concurrently.
type JSONStore struct {
	file  *os.File
	mu    sync.Mutex // protects concurrent writes to the file
	count int        // total records written this session
}

// NewJSONStore opens (or creates) the output file for appending.
func NewJSONStore(path string) (*JSONStore, error) {
	dir := filepath.Dir(path)
	if dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("cannot create output directory %s: %w", dir, err)
		}
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("cannot open output file %s: %w", path, err)
	}

	return &JSONStore{file: f}, nil
}

// Write serializes the ActivityLog and appends it as one line to the file.
func (s *JSONStore) Write(log *model.ActivityLog) error {
	line, err := json.Marshal(log)
	if err != nil {
		return fmt.Errorf("cannot serialize log id=%s: %w", log.ID, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := fmt.Fprintf(s.file, "%s\n", line); err != nil {
		return fmt.Errorf("cannot write to file: %w", err)
	}

	s.count++
	return nil
}

// WriteBatch writes multiple logs in one lock — more efficient under high volume.
func (s *JSONStore) WriteBatch(logs []*model.ActivityLog) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, log := range logs {
		line, err := json.Marshal(log)
		if err != nil {
			// log the error but continue — do not lose the whole batch for one bad record
			fmt.Printf("[store] cannot serialize log id=%s: %v — skipping\n", log.ID, err)
			continue
		}

		if _, err := fmt.Fprintf(s.file, "%s\n", line); err != nil {
			return fmt.Errorf("cannot write batch to file: %w", err)
		}

		s.count++
	}

	return nil
}

// Count returns total records written this session.
func (s *JSONStore) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

// Close flushes and closes the file.
func (s *JSONStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file.Close()
}
