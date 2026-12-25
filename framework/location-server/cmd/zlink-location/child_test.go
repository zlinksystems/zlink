package main

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	rpc "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/auth"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type childServer struct {
	*server
	stdout *output
}

func launch(t *testing.T, folder, input string, closed bool) *childServer {
	t.Helper()
	cmd := exec.Command(executable, "--config", "-")
	cmd.Dir = folder
	cmd.Stdin = strings.NewReader(input)
	out := newOutput()
	cmd.Stdout = out
	if closed {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		r.Close()
		defer w.Close()
		cmd.Stdout = w
	}
	s := runServer(t, cmd, newOutput())
	t.Cleanup(func() {
		s.kill()
		if strings.Contains(s.output.String()+out.String(), "test-private-value") {
			t.Error("password appeared in output")
		}
	})
	return &childServer{s, out}
}

func (s *childServer) address() string {
	s.t.Helper()
	line := s.waitFor(s.stdout, "\n")
	var msg map[string]string
	if err := json.Unmarshal([]byte(line), &msg); err != nil || len(msg) != 2 || msg["version"] != "dev" || !strings.HasSuffix(line, "\n") {
		s.t.Fatalf("invalid readiness %q", line)
	}
	addr, err := netip.ParseAddrPort(msg["listen"])
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
		s.t.Fatalf("address %v: %v", addr, err)
	}
	s.t.Cleanup(func() {
		s.kill()
		if s.stdout.String() != line {
			s.t.Error("extra output after readiness")
		}
		if !strings.Contains(s.output.String(), `"version": "dev"`) || !strings.Contains(s.output.String(), addr.String()) {
			s.t.Error("missing version or bound address in log")
		}
	})
	return addr.String()
}

func inputFor(data, user, password string) string {
	cfg := map[string]any{"data": data, "listen": "127.0.0.1:0"}
	if user != "" {
		cfg["credentials"] = map[string]string{"username": user, "password": password}
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func TestReadyPortsAndStdin(t *testing.T) {
	folder := t.TempDir()
	var addresses []string
	for _, data := range []string{"첫 자료 폴더", "둘째 자료 폴더"} {
		child := launch(t, folder, inputFor(data, "", ""), false)
		addr := child.address()
		addresses = append(addresses, addr)
		client := connect(t, addr, nil)
		if storeTime(t, client) == 0 {
			t.Fatal("namespace incomplete on first read")
		}
		if _, err := client.Put(deadline(t), "sample", "value"); err != nil {
			t.Fatal(err)
		}
		if read(t, client, "sample") != "value" {
			t.Fatal("first write not visible")
		}
		if _, err := os.Stat(filepath.Join(folder, data, "initialized")); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			child.kill()
			if strings.Count(child.stdout.String(), "\n") != 1 {
				t.Errorf("extra stdout: %q", child.stdout.String())
			}
		})
	}
	if addresses[0] == addresses[1] {
		t.Fatal("identical listeners")
	}
}

func TestClosedReadyPipe(t *testing.T) {
	folder := t.TempDir()
	address := freeAddress(t)
	s := launch(t, folder, fmt.Sprintf(`{"data":"d","listen":%q}`, address), true)
	s.waitReady()
	client := connect(t, address, nil)
	waitForLaterStoreTime(t, client, storeTime(t, client))
}

func TestBadStdinAndFolder(t *testing.T) {
	folder := t.TempDir()
	for _, input := range []string{`{"credentials":{"password":"hidden-test-text"},`, `{"data":"d","hidden-test-text":true}`, `{"data":"d"} "hidden-test-text"`} {
		s := launch(t, folder, input, false)
		if s.waitExit() != 1 || len(s.stdout.String()) != 0 || strings.Contains(s.output.String(), "hidden-test-text") {
			t.Fatal("bad stdin was accepted or repeated")
		}
	}
	if err := os.WriteFile(filepath.Join(folder, "file"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if code := launch(t, folder, inputFor("file", "", ""), false).waitExit(); code != 6 {
		t.Fatalf("file: %d", code)
	}
	if runtime.GOOS == "windows" {
		path := filepath.Join(folder, "readonly")
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		lock := filepath.Join(path, "zlink-location.lock")
		if err := os.WriteFile(lock, nil, 0400); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(lock, 0600)
		if code := launch(t, folder, inputFor(path, "", ""), false).waitExit(); code != 6 {
			t.Fatalf("read-only lock: %d", code)
		}
	} else {
		dir := t.TempDir()
		if err := os.Chmod(dir, 0500); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(dir, 0700)
		probe, err := os.CreateTemp(dir, "probe")
		if errors.Is(err, os.ErrPermission) {
			if code := launch(t, folder, inputFor(dir, "", ""), false).waitExit(); code != 6 {
				t.Fatalf("permission: %d", code)
			}
		} else if err == nil {
			probe.Close()
		} else {
			t.Fatal(err)
		}
	}
}

func TestDamagedDatabase(t *testing.T) {
	folder := t.TempDir()
	input := inputFor("d", "", "")
	child := launch(t, folder, input, false)
	child.address()
	child.kill()
	db := filepath.Join(folder, "d", "etcd", "member", "snap", "db")
	if err := os.WriteFile(db, []byte("broken database"), 0600); err != nil {
		t.Fatal(err)
	}
	s := launch(t, folder, input, false)
	if code := s.waitExit(); code != 6 || len(s.stdout.String()) != 0 {
		t.Fatalf("database: %d", code)
	}
}

func account(t *testing.T, address, user, password string) (*clientv3.Client, error) {
	t.Helper()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{address}, Username: user, Password: password, DialTimeout: 5 * time.Second, Logger: zap.NewNop()})
	if err == nil {
		t.Cleanup(func() { client.Close() })
	}
	return client, err
}

func denied(t *testing.T, address, user, password string) {
	t.Helper()
	c, err := account(t, address, user, password)
	if err == nil {
		_, err = c.Get(deadline(t), clockKey)
	}
	if user == "root" {
		if err == nil || status.Convert(err).Message() != auth.ErrNoPasswordUser.Error() {
			t.Fatalf("root must be configured without a password: %v", err)
		}
		return
	}
	if !errors.Is(err, rpctypes.ErrAuthFailed) && !errors.Is(err, rpctypes.ErrUserEmpty) && !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Fatalf("expected authentication or permission denial: %v", err)
	}
}

func TestCredentialsOnRestart(t *testing.T) {
	folder := t.TempDir()
	const data = "자료 저장 위치"
	const secret = "test-private-value"
	var saved uint64
	for _, pair := range [][2]string{{"app", secret}, {"app", secret + "-two"}, {"next", secret + "-three"}} {
		s := launch(t, folder, inputFor(data, pair[0], pair[1]), false)
		address := s.address()
		c, err := account(t, address, pair[0], pair[1])
		if err != nil {
			t.Fatal(err)
		}
		now := storeTime(t, c)
		id := clusterID(t, c)
		if saved != 0 && id != saved {
			t.Fatal("a different store")
		}
		saved = id
		if _, err := c.Put(deadline(t), "zlink\x00p\x00test", "value"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Txn(deadline(t)).If(clientv3.Compare(clientv3.Version("zlink\x00p\x00test"), ">", 0)).Then(clientv3.OpGet(clockKey)).Commit(); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"zlink", "zlink-other\x00c", "other\x00c", "zlink\x01"} {
			if _, err := c.Put(deadline(t), key, "v"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
				t.Fatalf("outside write %q: %v", key, err)
			}
			if _, err := c.Get(deadline(t), key); !errors.Is(err, rpctypes.ErrPermissionDenied) {
				t.Fatalf("outside read %q: %v", key, err)
			}
		}
		denied(t, address, "", "")
		denied(t, address, pair[0], "wrong")
		denied(t, address, "root", secret)
		if pair[1] != secret {
			denied(t, address, "app", secret)
		}
		if pair[0] == "next" {
			denied(t, address, "app", secret+"-two")
		}
		waitForLaterStoreTime(t, c, now)
		c.Close()
		s.kill()
		if strings.Contains(s.output.String()+s.stdout.String(), secret) {
			t.Fatal("password appeared in output")
		}
	}
	open := launch(t, folder, inputFor(data, "", ""), false)
	if id := clusterID(t, connect(t, open.address(), nil)); id != saved {
		t.Fatal("different store without credentials")
	}
}

func TestRestartDuringAuthentication(t *testing.T) {
	folder := t.TempDir()
	first := launch(t, folder, inputFor("d", "old", "first-password"), false)
	first.address()
	first.kill()
	for try := 1; ; try++ {
		interrupted := launch(t, folder, inputFor("d", "app", "second-password"), false)
		interrupted.waitFor(interrupted.output, "namespace permission is set")
		interrupted.kill()
		if len(interrupted.stdout.String()) == 0 {
			break
		}
		// On a busy computer the server can finish before it is killed.
		if try == 20 {
			t.Fatal("did not interrupt authentication before readiness")
		}
	}
	last := launch(t, folder, inputFor("d", "final", "third-password"), false)
	address := last.address()
	c, err := account(t, address, "final", "third-password")
	if err != nil {
		t.Fatal(err)
	}
	storeTime(t, c)
	denied(t, address, "old", "first-password")
	denied(t, address, "app", "second-password")
}

func TestCertificateAndPassword(t *testing.T) {
	folder := t.TempDir()
	ca := newAuthority(t, folder, "ca")
	ca.issue(t, folder, "server")
	settings := map[string]any{
		"data": "d", "listen": "127.0.0.1:0",
		"tls":         map[string]string{"ca": "ca.pem", "cert": "server.pem", "key": "server-key.pem"},
		"credentials": map[string]string{"username": "app", "password": "test-private-value"},
	}
	input, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	s := launch(t, folder, string(input), false)
	address := s.address()
	for _, name := range []string{"app", "root"} {
		transport := &tls.Config{RootCAs: ca.pool(), Certificates: []tls.Certificate{ca.issue(t, folder, name)}}
		if _, err := connect(t, address, transport).Get(deadline(t), clockKey); !errors.Is(err, rpctypes.ErrUserEmpty) && !errors.Is(err, rpctypes.ErrPermissionDenied) {
			t.Fatalf("certificate without password %s: %v", name, err)
		}
		client, err := clientv3.New(clientv3.Config{Endpoints: []string{address}, TLS: transport, Username: "app", Password: "test-private-value", Logger: zap.NewNop(), DialTimeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		storeTime(t, client)
		client.Close()
	}
}

func TestCleanupWithCredentials(t *testing.T) {
	folder := t.TempDir()
	s := launch(t, folder, inputFor("d", "app", "cleanup-password"), false)
	c, err := account(t, s.address(), "app", "cleanup-password")
	if err != nil {
		t.Fatal(err)
	}
	meta := make([]byte, 14)
	meta[0], meta[1] = 1, 1
	binary.BigEndian.PutUint64(meta[2:], uint64(storeTime(t, c)))
	binary.BigEndian.PutUint32(meta[10:], 1)
	const key = "zlink\x00m\x00expires"
	const payload = "zlink\x00p\x00expires"
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	put, err := c.Txn(ctx).Then(clientv3.OpPut(key, string(meta)), clientv3.OpPut(payload, "x")).Commit()
	if err != nil {
		t.Fatal(err)
	}
	for {
		r, err := c.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Kvs) == 0 {
			if r.Header.Revision <= put.Header.Revision {
				t.Fatal("unexpected revision")
			}
			other, err := c.Get(ctx, payload)
			if err != nil || len(other.Kvs) > 0 {
				t.Fatalf("payload: %v, %v", other, err)
			}
			return
		}
		clock := storeTime(t, c)
		waitForLaterStoreTime(t, c, clock)
	}
}

func TestNoReadinessAfterDataLoss(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "initialized"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	s := launch(t, dir, inputFor(".", "", ""), false)
	if code := s.waitExit(); code != 3 || len(s.stdout.String()) != 0 {
		t.Fatalf("lost store returned %d with stdout %q", code, s.stdout.String())
	}
}

func TestNoReadinessIfAuthenticationFails(t *testing.T) {
	dir := t.TempDir()
	// The settings are valid but the user entry exceeds the embedded server's request limit.
	s := launch(t, dir, inputFor("d", strings.Repeat("a", 16<<20), "test-private-value"), false)
	if code := s.waitExit(); code != 4 || s.stdout.String() != "" || !strings.Contains(s.output.String(), "create the application user") {
		t.Fatalf("authentication failure: code=%d stdout=%q", code, s.stdout.String())
	}
	next := launch(t, dir, inputFor("d", "app", "new-password"), false)
	address := next.address()
	c, err := account(t, address, "app", "new-password")
	if err != nil {
		t.Fatal(err)
	}
	storeTime(t, c)
	denied(t, address, "", "")
}

// The application account may call only what the application needs.
func TestTheApplicationAccountIsLimitedToRecords(t *testing.T) {
	address := freeAddress(t)
	path := writeConfig(t, map[string]any{"data": t.TempDir(), "listen": address, "credentials": map[string]string{"username": "app", "password": "test-private-value"}})
	s := start(t, "--config", path)
	s.waitReady()
	c, err := account(t, address, "app", "test-private-value")
	if err != nil {
		t.Fatal(err)
	}
	conn := c.ActiveConnection()
	_, err = rpc.NewLeaseClient(conn).LeaseGrant(deadline(t), &rpc.LeaseGrantRequest{TTL: 10})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("LeaseGrant: %v", err)
	}
	stream, err := rpc.NewWatchClient(conn).Watch(deadline(t))
	if err == nil {
		stream.Send(&rpc.WatchRequest{RequestUnion: &rpc.WatchRequest_CreateRequest{CreateRequest: &rpc.WatchCreateRequest{Key: []byte(clockKey)}}})
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("Watch: %v", err)
	}
}

func TestAServerOnEveryAddressAnswersOnLoopback(t *testing.T) {
	address := freeAddress(t)
	path := writeConfig(t, map[string]any{"data": t.TempDir(), "listen": strings.Replace(address, "127.0.0.1", "0.0.0.0", 1), "allowPlaintext": true})
	s := start(t, "--config", path)
	s.waitReady()
	c := connect(t, address, nil)
	if _, err := c.Put(deadline(t), "record", "value"); err != nil {
		t.Fatal(err)
	}
	if read(t, c, "record") != "value" {
		t.Fatal("wrong value")
	}
}
