package scheduler

import (
	"bufio"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// ReopeningCSV writes CSV rows to a path and recreates the parent directory,
// file, and header if the file or directory is deleted while the process runs.
type ReopeningCSV struct {
	mu            sync.Mutex
	path          string
	header        string
	bufSize       int
	checkInterval time.Duration
	lastCheck     time.Time
	file          *os.File
	buf           *bufio.Writer
	closed        bool
}

// NewReopeningCSV creates the parent directory and opens path with header.
// bufSize > 0 uses a bufio.Writer of that size; bufSize <= 0 writes directly.
func NewReopeningCSV(path, header string, bufSize int, checkInterval time.Duration) (*ReopeningCSV, error) {
	c := &ReopeningCSV{
		path:          path,
		header:        header,
		bufSize:       bufSize,
		checkInterval: checkInterval,
	}
	if err := c.reopenLocked(); err != nil {
		return nil, err
	}
	c.lastCheck = time.Now()
	return c, nil
}

// Ensure checks immediately whether the file or its parent directory was
// deleted or replaced and recreates it with its header if needed.
func (c *ReopeningCSV) Ensure() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	return c.ensureLocked(true)
}

// Write acquires the writer lock, checks for deletion at most once per
// checkInterval, and passes the active writer to fn.
func (c *ReopeningCSV) Write(fn func(w io.Writer)) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	if err := c.ensureLocked(false); err != nil {
		return err
	}
	if c.buf != nil {
		fn(c.buf)
	} else if c.file != nil {
		fn(c.file)
	}
	return nil
}

// WriteString writes s to the CSV. When checkReopen is false, it skips the
// deletion check so idle background ticks do not recreate a deleted directory.
func (c *ReopeningCSV) WriteString(s string, checkReopen bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	if checkReopen {
		if err := c.ensureLocked(false); err != nil {
			return err
		}
	}
	if c.buf != nil {
		_, err := c.buf.WriteString(s)
		return err
	}
	if c.file != nil {
		_, err := c.file.WriteString(s)
		return err
	}
	return nil
}

// Flush flushes any buffered rows without recreating a deleted file.
func (c *ReopeningCSV) Flush() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.buf == nil {
		return nil
	}
	return c.buf.Flush()
}

// Close flushes buffered rows and closes the underlying file.
func (c *ReopeningCSV) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var firstErr error
	if c.buf != nil {
		if err := c.buf.Flush(); err != nil && firstErr == nil {
			firstErr = err
		}
		c.buf = nil
	}
	if c.file != nil {
		if err := c.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		c.file = nil
	}
	return firstErr
}

func (c *ReopeningCSV) ensureLocked(force bool) error {
	now := time.Now()
	if !force && c.checkInterval > 0 && !c.lastCheck.IsZero() && now.Sub(c.lastCheck) < c.checkInterval {
		return nil
	}
	c.lastCheck = now
	if !fileNeedsReopen(c.path, c.file) {
		return nil
	}
	return c.reopenLocked()
}

func (c *ReopeningCSV) reopenLocked() error {
	c.buf = nil
	if c.file != nil {
		_ = c.file.Close()
		c.file = nil
	}
	if dir := filepath.Dir(c.path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(c.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	c.file = f
	if c.bufSize > 0 {
		c.buf = bufio.NewWriterSize(f, c.bufSize)
		if c.header != "" {
			if _, err := c.buf.WriteString(c.header); err != nil {
				return err
			}
			return c.buf.Flush()
		}
		return nil
	}
	if c.header != "" {
		_, err = c.file.WriteString(c.header)
		return err
	}
	return nil
}

func fileNeedsReopen(path string, current *os.File) bool {
	if current == nil {
		return true
	}
	pathInfo, err := os.Stat(path)
	if err != nil {
		return true
	}
	fdInfo, err := current.Stat()
	if err != nil {
		return true
	}
	return !os.SameFile(pathInfo, fdInfo)
}
