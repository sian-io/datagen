//go:build integration

package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/parquet-go/parquet-go"

	"github.com/sian-io/datagen/internal/preset"
)

func TestS3Sink_IntegrationMinIOParquet(t *testing.T) {
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://localhost:9000"
	}
	bucket := "raw-zone"
	key := fmt.Sprintf("integration/iot-%d.parquet", time.Now().UnixNano())

	ctx := context.Background()
	cfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("minioadmin", "minioadmin", "")),
	)
	if err != nil {
		t.Fatal(err)
	}
	client := awss3.NewFromConfig(cfg, func(o *awss3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		var owned *types.BucketAlreadyOwnedByYou
		var exists *types.BucketAlreadyExists
		if !errors.As(err, &owned) && !errors.As(err, &exists) {
			t.Fatalf("CreateBucket(%s): %v", bucket, err)
		}
	}

	s, err := New(ctx, Options{
		URI:         "s3://" + bucket + "/" + key,
		Endpoint:    endpoint,
		Region:      "us-east-1",
		Format:      "parquet",
		Compression: "snappy",
		Preset:      "iot",
		AccessKey:   "minioadmin",
		SecretKey:   "minioadmin",
	})
	if err != nil {
		t.Fatalf("s3.New: %v", err)
	}

	ts := time.Now().UTC()
	for i := range 10 {
		if err := s.Write(preset.Event{
			Preset:     "iot",
			EventID:    fmt.Sprintf("evt-%d", i),
			EventTime:  ts,
			IngestedAt: ts,
			Fields: map[string]any{
				"device_id":      "dev-0001",
				"sensor_type":    "hvac",
				"temperature_c":  21.5,
				"humidity_pct":   48.0,
				"vibration_mm_s": 0.9,
				"battery_pct":    95.0,
			},
		}); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	resp, err := client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.CreateTemp(t.TempDir(), "dl-*.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	rows, err := parquet.ReadFile[preset.IoTRecord](f.Name())
	if err != nil {
		t.Fatalf("parquet.ReadFile: %v", err)
	}
	if len(rows) != 10 {
		t.Fatalf("expected 10 rows from MinIO parquet, got %d", len(rows))
	}
}
