package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Remote copies have an independent lifecycle. A local retention policy or
// delete action must never turn into a DeleteObject call.
type backupStore interface {
	Put(ctx context.Context, entry backupEntry, file *os.File) error
	Get(ctx context.Context, id, path string) error
}

type s3BackupStore struct {
	client                   *s3.Client
	bucket, prefix, endpoint string
}

const maxBackupObject int64 = 5 << 30 // single PutObject, no multipart state

var (
	storeID       = regexp.MustCompile(`^[A-Z2-7]{26,64}$`)
	storeBucket   = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	storeRegion   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	storePathPart = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
)

func newBackupStore() (backupStore, string) {
	env := func(name string) string { return strings.TrimSpace(os.Getenv("DATADECK_S3_" + name)) }
	endpoint, bucket, region, prefix := env("ENDPOINT"), env("BUCKET"), env("REGION"), env("PREFIX")
	access, secret, session := env("ACCESS_KEY"), env("SECRET_KEY"), env("SESSION_TOKEN")
	if endpoint == "" && bucket == "" && access == "" && secret == "" && session == "" && region == "" && prefix == "" {
		return nil, ""
	}
	if endpoint == "" || bucket == "" || access == "" || secret == "" {
		return nil, "请配置 S3 端点、存储桶和访问凭据"
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(endpoint, "?#") || u.Path != "" && u.Path != "/" {
		return nil, "请使用不含路径、凭据和查询参数的 S3 端点"
	}
	local := net.ParseIP(u.Hostname()).IsLoopback() || strings.EqualFold(u.Hostname(), "localhost")
	if u.Scheme != "https" && !(local && u.Scheme == "http") {
		return nil, "S3 端点必须使用 HTTPS，仅本机回环允许 HTTP"
	}
	if region == "" {
		region = "us-east-1"
	}
	if !storeRegion.MatchString(region) || !storeBucket.MatchString(bucket) || strings.Contains(bucket, "..") || net.ParseIP(bucket) != nil {
		return nil, "S3 区域或存储桶名称无效"
	}
	if prefix == "" {
		prefix = "datadeck"
	}
	prefix = strings.Trim(prefix, "/")
	for _, part := range strings.Split(prefix, "/") {
		if !storePathPart.MatchString(part) || part == "." || part == ".." || len(prefix) > 950 {
			return nil, "S3 前缀需为字母、数字、点、短横线或下划线组成的相对目录"
		}
	}
	// Explicit options avoid loading shared profiles, instance metadata or
	// ambient AWS_* credentials. Do not forward signed requests on redirects.
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(strings.TrimSuffix(endpoint, "/")),
		Region:       region, UsePathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider(access, secret, session),
		Retryer:     aws.NopRetryer{},
		HTTPClient:  &http.Client{Timeout: 30 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		// Avoid automatic aws-chunked encoding on non-AWS endpoints. The
		// archive is additionally verified by its catalog digest on recovery.
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
	return &s3BackupStore{client: client, bucket: bucket, prefix: prefix, endpoint: strings.TrimSuffix(endpoint, "/")}, ""
}

func (s *s3BackupStore) key(id string) (*string, error) {
	if !storeID.MatchString(id) {
		return nil, errors.New("备份 ID 无效")
	}
	return aws.String(s.prefix + "/" + id + ".ddbak"), nil
}

// Pin the exact object without storing endpoint names or credentials. Older
// catalogs have no binding until a full checksum verifies the configured copy.
func remoteObjectRef(store backupStore, id string) string {
	s, ok := store.(*s3BackupStore)
	if !ok {
		return ""
	}
	key, err := s.key(id)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(s.endpoint+"\x00"+s.bucket+"\x00"+*key)))
}

func (e backupEntry) matchesStore(store backupStore) bool {
	return e.RemoteRef == "" || e.RemoteRef == remoteObjectRef(store, e.ID)
}

// AWS and transport errors can include URLs, account data, request IDs,
// bucket names and response text. Expose only the numeric status.
func storeError(op string, err error) error {
	var status interface{ HTTPStatusCode() int }
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("S3 %s已取消", op)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("S3 %s超时，请核实对象状态", op)
	case errors.As(err, &status):
		return fmt.Errorf("S3 %s失败（HTTP %d）", op, status.HTTPStatusCode())
	default:
		return fmt.Errorf("S3 %s失败，请检查网络、端点、凭据和权限", op)
	}
}

func (s *s3BackupStore) Put(ctx context.Context, entry backupEntry, file *os.File) error {
	key, err := s.key(entry.ID)
	if err != nil {
		return err
	}
	digest, err := hex.DecodeString(entry.SHA256)
	if err != nil || len(digest) != 32 {
		return errArchive
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxBackupObject {
		return errors.New("S3 单次上传仅支持非空且不超过 5 GiB 的备份文件")
	}
	_, err = s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket, Key: key, Body: file, ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(digest)), ContentLength: aws.Int64(info.Size()),
		ContentType: aws.String("application/octet-stream"), IfNoneMatch: aws.String("*"),
	})
	if err != nil {
		return storeError("上传", err)
	}
	return nil
}

func (s *s3BackupStore) Get(ctx context.Context, id, path string) error {
	key, err := s.key(id)
	if err != nil {
		return err
	}
	obj, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: key})
	if err != nil {
		return storeError("下载", err)
	}
	defer obj.Body.Close()
	if obj.ContentLength != nil && (*obj.ContentLength == 0 || *obj.ContentLength > maxBackupObject) {
		return errors.New("S3 备份长度异常或超过 5 GiB")
	}
	// Only ever publish a fully received, private file. The caller supplies
	// a staging path and verifies its digest before accepting the archive.
	f, err := os.CreateTemp(filepath.Dir(path), ".s3-*")
	if err != nil {
		return errors.New("无法创建备份下载文件")
	}
	defer os.Remove(f.Name())
	n, err := io.Copy(f, io.LimitReader(obj.Body, maxBackupObject+1))
	closeErr := f.Close()
	if err != nil {
		return storeError("下载", err)
	}
	if n == 0 || n > maxBackupObject || obj.ContentLength != nil && n != *obj.ContentLength {
		return errors.New("S3 备份下载不完整或超过 5 GiB")
	}
	if err := ctx.Err(); err != nil {
		return storeError("下载", err)
	}
	if closeErr != nil || os.Rename(f.Name(), path) != nil {
		return errors.New("无法保存已下载的备份")
	}
	return nil
}
