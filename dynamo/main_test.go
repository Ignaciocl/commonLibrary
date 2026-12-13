package dynamo_test

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	gdynamo "github.com/guregu/dynamo/v2"
)

// The tests run against a real DynamoDB Local.
//   - DYNAMODB_TEST_ENDPOINT set (CI uses the amazon/dynamodb-local service
//     container): use that endpoint.
//   - Otherwise: download DynamoDB Local once into the user cache dir and run it
//     with Java 17+. Set DYNAMODB_LOCAL_JAVA to choose the java binary.
const (
	dynamoLocalURL      = "https://d1ni2b6xgvw0s0.cloudfront.net/v2.x/dynamodb_local_latest.tar.gz"
	dynamoLocalChecksum = dynamoLocalURL + ".sha256"
)

var endpoint string

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	endpoint = os.Getenv("DYNAMODB_TEST_ENDPOINT")
	if endpoint == "" {
		stop, url, err := startDynamoLocal()
		if err != nil {
			fmt.Fprintln(os.Stderr, "start DynamoDB Local:", err)
			return 1
		}
		defer stop()
		endpoint = url
	}
	if err := waitForPort(endpoint, 30*time.Second); err != nil {
		fmt.Fprintln(os.Stderr, "DynamoDB Local not reachable:", err)
		return 1
	}
	return m.Run()
}

func startDynamoLocal() (stop func(), url string, err error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return nil, "", err
	}
	dir := filepath.Join(cache, "commonlib", "dynamodb-local")
	if err := ensureDynamoLocal(dir); err != nil {
		return nil, "", err
	}
	java, err := findJava()
	if err != nil {
		return nil, "", err
	}
	port, err := freePort()
	if err != nil {
		return nil, "", err
	}
	cmd := exec.Command(java,
		"-Djava.library.path="+filepath.Join(dir, "DynamoDBLocal_lib"),
		"-jar", filepath.Join(dir, "DynamoDBLocal.jar"),
		"-inMemory", "-port", fmt.Sprint(port))
	cmd.Dir = dir
	if err := cmd.Start(); err != nil {
		return nil, "", fmt.Errorf("run %s: %w", java, err)
	}
	stop = func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}
	return stop, fmt.Sprintf("http://127.0.0.1:%d", port), nil
}

// ensureDynamoLocal downloads and extracts DynamoDB Local into dir unless it
// is already there, verifying the archive against AWS's published SHA-256.
func ensureDynamoLocal(dir string) error {
	if _, err := os.Stat(filepath.Join(dir, "DynamoDBLocal.jar")); err == nil {
		return nil
	}
	want, err := fetchChecksum()
	if err != nil {
		return err
	}
	resp, err := http.Get(dynamoLocalURL)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download %s: %s", dynamoLocalURL, resp.Status)
	}
	archive, err := os.CreateTemp("", "dynamodb-local-*.tar.gz")
	if err != nil {
		return err
	}
	defer os.Remove(archive.Name())
	defer archive.Close()
	sum := sha256.New()
	if _, err := io.Copy(io.MultiWriter(archive, sum), resp.Body); err != nil {
		return err
	}
	if got := hex.EncodeToString(sum.Sum(nil)); got != want {
		return fmt.Errorf("DynamoDB Local checksum mismatch: got %s, want %s", got, want)
	}
	if _, err := archive.Seek(0, io.SeekStart); err != nil {
		return err
	}
	// Extract into a temp dir, then rename, so an interrupted run never leaves
	// a half-extracted cache behind.
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(filepath.Dir(dir), "extract-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := extractTarGz(archive, tmp); err != nil {
		return err
	}
	return os.Rename(tmp, dir)
}

func fetchChecksum() (string, error) {
	resp, err := http.Get(dynamoLocalChecksum)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s: %s", dynamoLocalChecksum, resp.Status)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(body))
	if len(fields) == 0 {
		return "", fmt.Errorf("empty checksum file")
	}
	return strings.ToLower(fields[0]), nil
}

func extractTarGz(r io.Reader, dest string) error {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		target := filepath.Join(dest, hdr.Name)
		if !strings.HasPrefix(target, filepath.Clean(dest)+string(os.PathSeparator)) {
			return fmt.Errorf("archive entry escapes destination: %s", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, hdr.FileInfo().Mode().Perm())
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, tr); err != nil {
				f.Close()
				return err
			}
			if err := f.Close(); err != nil {
				return err
			}
		}
	}
}

// findJava returns a java binary that can run DynamoDB Local (Java 17+).
func findJava() (string, error) {
	if java := os.Getenv("DYNAMODB_LOCAL_JAVA"); java != "" {
		return java, nil
	}
	if runtime.GOOS == "darwin" {
		if out, err := exec.Command("/usr/libexec/java_home", "-v", "17+").Output(); err == nil {
			return filepath.Join(strings.TrimSpace(string(out)), "bin", "java"), nil
		}
	}
	if home := os.Getenv("JAVA_HOME"); home != "" {
		return filepath.Join(home, "bin", "java"), nil
	}
	if java, err := exec.LookPath("java"); err == nil {
		return java, nil
	}
	return "", fmt.Errorf("no java found: DynamoDB Local needs Java 17+ (or set DYNAMODB_TEST_ENDPOINT)")
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func waitForPort(url string, timeout time.Duration) error {
	host := strings.TrimPrefix(strings.TrimPrefix(url, "http://"), "https://")
	deadline := time.Now().Add(timeout)
	for {
		conn, err := net.DialTimeout("tcp", host, time.Second)
		if err == nil {
			conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// newDB returns a client for the DynamoDB Local endpoint.
func newDB(url string) *gdynamo.DB {
	return gdynamo.New(aws.Config{
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		BaseEndpoint: aws.String(url),
	})
}

// tableName gives each (sub)test its own table so cases are independent.
func tableName(t *testing.T) string {
	h := fnv.New64a()
	h.Write([]byte(t.Name()))
	return fmt.Sprintf("t_%x", h.Sum64())
}
