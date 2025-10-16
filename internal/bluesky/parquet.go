package bluesky

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/xitongsys/parquet-go-source/local"
	"github.com/xitongsys/parquet-go/writer"
)

// Post represents a Bluesky post record
type Post struct {
	URI       string `parquet:"name=uri, type=BYTE_ARRAY, convertedtype=UTF8"`
	CID       string `parquet:"name=cid, type=BYTE_ARRAY, convertedtype=UTF8"`
	Author    string `parquet:"name=author, type=BYTE_ARRAY, convertedtype=UTF8"`
	Text      string `parquet:"name=text, type=BYTE_ARRAY, convertedtype=UTF8"`
	CreatedAt string `parquet:"name=created_at, type=BYTE_ARRAY, convertedtype=UTF8"`
	ReplyTo   string `parquet:"name=reply_to, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	Likes     int64  `parquet:"name=likes, type=INT64"`
	Reposts   int64  `parquet:"name=reposts, type=INT64"`
	Replies   int64  `parquet:"name=replies, type=INT64"`
}

// ParquetWriter handles writing Bluesky data to Parquet files
type ParquetWriter struct {
	outputDir string
	writer    *writer.ParquetWriter
	file      *local.LocalFile
}

// NewParquetWriter creates a new ParquetWriter for the specified output directory
func NewParquetWriter(outputDir string) (*ParquetWriter, error) {
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create output directory: %w", err)
	}

	return &ParquetWriter{
		outputDir: outputDir,
	}, nil
}

// OpenFile opens a new Parquet file for writing
func (pw *ParquetWriter) OpenFile(filename string) error {
	if pw.writer != nil {
		return fmt.Errorf("file already open, call Close() first")
	}

	filepath := filepath.Join(pw.outputDir, filename)
	fw, err := local.NewLocalFileWriter(filepath)
	if err != nil {
		return fmt.Errorf("failed to create file: %w", err)
	}

	// pw.file = fw
	pw.writer, err = writer.NewParquetWriter(fw, new(Post), 4)
	if err != nil {
		fw.Close()
		return fmt.Errorf("failed to create parquet writer: %w", err)
	}

	return nil
}

// WritePost writes a single post to the Parquet file
func (pw *ParquetWriter) WritePost(post *Post) error {
	if pw.writer == nil {
		return fmt.Errorf("no file open, call OpenFile() first")
	}

	if err := pw.writer.Write(post); err != nil {
		return fmt.Errorf("failed to write post: %w", err)
	}

	return nil
}

// WritePosts writes multiple posts to the Parquet file
func (pw *ParquetWriter) WritePosts(posts []*Post) error {
	for _, post := range posts {
		if err := pw.WritePost(post); err != nil {
			return err
		}
	}
	return nil
}

// Close closes the current Parquet file
func (pw *ParquetWriter) Close() error {
	if pw.writer == nil {
		return nil
	}

	if err := pw.writer.WriteStop(); err != nil {
		pw.file.Close()
		return fmt.Errorf("failed to finalize parquet file: %w", err)
	}

	if err := pw.file.Close(); err != nil {
		return fmt.Errorf("failed to close file: %w", err)
	}

	pw.writer = nil
	pw.file = nil

	return nil
}
