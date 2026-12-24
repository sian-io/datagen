package s3

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/sian-io/datagen/internal/preset"
	"github.com/sian-io/datagen/internal/sink"
	"github.com/sian-io/datagen/internal/sink/file"
)

type Options struct {
	URI         string
	Endpoint    string
	Region      string
	Format      string
	Compression string
	Preset      string
	Columns     []string
	AccessKey   string
	SecretKey   string
}

type S3Sink struct {
	ctx      context.Context
	bucket   string
	key      string
	tempPath string
	stage    sink.Sink
	client   *awss3.Client
	bytes    atomic.Int64
	closed   bool
}

func ParseS3URI(uri string) (bucket, key string, err error) {
	if !strings.HasPrefix(uri, "s3://") {
		return "", "", fmt.Errorf("invalid s3 URI %q: must start with s3://", uri)
	}
	rest := strings.TrimPrefix(uri, "s3://")
	bucket, key, ok := strings.Cut(rest, "/")
	if !ok || bucket == "" || key == "" {
		return "", "", fmt.Errorf("invalid s3 URI %q: expected s3://<bucket>/<key>", uri)
	}
	return bucket, key, nil
}

func New(ctx context.Context, opts Options) (*S3Sink, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	bucket, key, err := ParseS3URI(opts.URI)
	if err != nil {
		return nil, err
	}
	switch opts.Format {
	case "ndjson", "csv", "parquet":
	default:
		return nil, fmt.Errorf("unsupported s3 format %q", opts.Format)
	}

	region := opts.Region
	if region == "" {
		region = "us-east-1"
	}

	loadOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(region),
	}
	if opts.AccessKey != "" && opts.SecretKey != "" {
		loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(opts.AccessKey, opts.SecretKey, ""),
		))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	client := awss3.NewFromConfig(awsCfg, func(o *awss3.Options) {
		if opts.Endpoint != "" {
			o.BaseEndpoint = aws.String(opts.Endpoint)
			o.UsePathStyle = true
			// Avoid aws-chunked body framing incompatibilities on MinIO/httptest servers.
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		}
	})

	tmpFile, err := os.CreateTemp("", "datagen-s3-*."+opts.Format)
	if err != nil {
		return nil, fmt.Errorf("create staging temp file: %w", err)
	}
	tempPath := tmpFile.Name()
	_ = tmpFile.Close()

	var stage sink.Sink
	switch opts.Format {
	case "ndjson":
		stage, err = file.NewNDJSONSink(tempPath, opts.Compression)
	case "csv":
		stage, err = file.NewCSVSink(tempPath, opts.Columns, opts.Compression)
	case "parquet":
		stage, err = file.NewParquetSink(tempPath, opts.Preset, opts.Compression)
	}
	if err != nil {
		_ = os.Remove(tempPath)
		return nil, err
	}

	return &S3Sink{
		ctx:      ctx,
		bucket:   bucket,
		key:      key,
		tempPath: tempPath,
		stage:    stage,
		client:   client,
	}, nil
}

func (s *S3Sink) Write(ev preset.Event) error {
	if s.closed {
		return os.ErrClosed
	}
	return s.stage.Write(ev)
}

func (s *S3Sink) Flush() error {
	if s.closed {
		return os.ErrClosed
	}
	return s.stage.Flush()
}

func (s *S3Sink) Abort() error {
	if s.closed {
		return nil
	}
	s.closed = true
	defer os.Remove(s.tempPath)
	return s.stage.Close()
}

func (s *S3Sink) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	defer os.Remove(s.tempPath)

	if err := s.stage.Close(); err != nil {
		return fmt.Errorf("close staging file: %w", err)
	}

	f, err := os.Open(s.tempPath)
	if err != nil {
		return fmt.Errorf("open staging file for upload: %w", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat staging file: %w", err)
	}

	uploadCtx, cancel := context.WithTimeout(context.WithoutCancel(s.ctx), 2*time.Minute)
	defer cancel()

	_, err = s.client.PutObject(uploadCtx, &awss3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.key),
		Body:          f,
		ContentLength: aws.Int64(info.Size()),
	})
	if err != nil {
		return fmt.Errorf("s3 PutObject s3://%s/%s: %w", s.bucket, s.key, err)
	}
	s.bytes.Store(info.Size())
	return nil
}

func (s *S3Sink) BytesWritten() int64 {
	return s.bytes.Load()
}
