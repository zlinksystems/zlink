package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
	"github.com/zlinksystems/zlink/framework/location-server/internal/etcdnode"
)

// These tests start the built executable and talk to it as an application does.
var executable string

func TestMain(m *testing.M) {
	if runHelper() {
		return
	}
	os.Exit(runWithExecutable(m))
}

func runWithExecutable(m *testing.M) int {
	folder, err := os.MkdirTemp("", "location-server-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(folder)
	executable = filepath.Join(folder, "zlink-location")
	if runtime.GOOS == "windows" {
		executable += ".exe"
	}
	if output, err := exec.Command("go", "build", "-o", executable, ".").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "%s\n", output)
		return 1
	}
	return m.Run()
}

const (
	startTimeout = 30 * time.Second
	clockKey     = "zlink\x00c"
	ownerCounter = "zlink\x00p\x00zlink:v11:owner-counter"
	floorCounter = "zlink\x00p\x00zlink:v12:generation-floor"

	createdMessage = "initialized a new namespace"
)

type output struct {
	changed chan struct{}
	mutex   sync.Mutex
	text    bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	n, err := o.text.Write(p)
	select {
	case o.changed <- struct{}{}:
	default:
	}
	return n, err
}

func (o *output) String() string {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return o.text.String()
}

type server struct {
	t      *testing.T
	cmd    *exec.Cmd
	output *output
	exited chan struct{}
}

func start(t *testing.T, args ...string) *server {
	t.Helper()
	cmd := exec.Command(executable, args...)
	out := newOutput()
	cmd.Stdout = out
	return runServer(t, cmd, out)
}

func newOutput() *output { return &output{changed: make(chan struct{}, 1)} }

func runServer(t *testing.T, cmd *exec.Cmd, log *output) *server {
	t.Helper()
	s := &server{t: t, cmd: cmd, output: log, exited: make(chan struct{})}
	cmd.Stderr = log
	isolate(s.cmd)
	if err := s.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = s.cmd.Wait()
		close(s.exited)
	}()
	t.Cleanup(func() {
		_ = s.cmd.Process.Kill()
		<-s.exited
		if t.Failed() {
			t.Logf("%q wrote:\n%s", s.cmd.Args[1:], s.output)
		}
	})
	return s
}

func (s *server) waitReady() {
	s.t.Helper()
	s.waitFor(s.output, "\tready")
}

func (s *server) waitFor(out *output, marker string) string {
	s.t.Helper()
	timeout := time.After(startTimeout)
	for {
		if value := out.String(); strings.Contains(value, marker) {
			return value
		}
		select {
		case <-s.exited:
			s.t.Fatalf("exit %d before %q", s.cmd.ProcessState.ExitCode(), marker)
		case <-out.changed:
		case <-timeout:
			s.t.Fatalf("timeout waiting for %q", marker)
		}
	}
}

func (s *server) waitExit() int {
	s.t.Helper()
	select {
	case <-s.exited:
		return s.cmd.ProcessState.ExitCode()
	case <-time.After(startTimeout):
		s.t.Fatal("did not end in time")
		return -1
	}
}

func (s *server) kill() {
	_ = s.cmd.Process.Kill()
	<-s.exited
}

// lastPort counts up below the ports that every OS hands out by itself, so neither a connection nor
// another test can take the address of a server between two starts.
var lastPort atomic.Uint32

func freeAddress(t *testing.T) string {
	t.Helper()
	for range 1000 {
		address := fmt.Sprintf("127.0.0.1:%d", 20000+(uint32(os.Getpid())*50+lastPort.Add(1))%10000)
		if listener, err := net.Listen("tcp", address); err == nil {
			listener.Close()
			return address
		}
	}
	t.Fatal("no free port")
	return ""
}

func writeConfig(t *testing.T, settings map[string]any) string {
	t.Helper()
	content, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "location.json")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func connect(t *testing.T, address string, security *tls.Config) *clientv3.Client {
	t.Helper()
	client, err := clientv3.New(clientv3.Config{
		Endpoints: []string{address}, TLS: security, Logger: zap.NewNop(),
		MaxCallSendMsgSize: 32 << 20, MaxCallRecvMsgSize: 32 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func deadline(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func storeTime(t *testing.T, client *clientv3.Client) int64 {
	t.Helper()
	response, err := client.Get(deadline(t), clockKey)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Kvs) != 1 || len(response.Kvs[0].Value) != 8 {
		t.Fatalf("the Store time is %v", response.Kvs)
	}
	return int64(binary.BigEndian.Uint64(response.Kvs[0].Value))
}

func clusterID(t *testing.T, client *clientv3.Client) uint64 {
	t.Helper()
	response, err := client.Get(deadline(t), clockKey)
	if err != nil {
		t.Fatal(err)
	}
	return response.Header.ClusterId
}

func waitForLaterStoreTime(t *testing.T, client *clientv3.Client, than int64) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); storeTime(t, client) <= than; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the Store time does not advance")
		}
	}
}

// 3.1: --data alone creates the folder and listens only on 127.0.0.1:2379, even when 2380 is taken.
func TestDataAloneListensOnlyOnTheDefaultAddress(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:2379")
	if err != nil {
		t.Skipf("another program uses the default port: %v", err)
	}
	probe.Close()
	if peer, err := net.Listen("tcp", "127.0.0.1:2380"); err == nil {
		defer peer.Close()
	}
	data := filepath.Join(t.TempDir(), "new", "location-data")
	s := start(t, "--data", data)
	s.waitReady()
	started := storeTime(t, connect(t, "127.0.0.1:2379", nil))
	if ahead := started - time.Now().UnixMilli(); ahead > 0 || ahead < -30_000 {
		t.Errorf("the Store time starts %d ms from the wall clock", ahead)
	}
	if runtime.GOOS == "linux" {
		if got := listening(t, s.cmd.Process.Pid); len(got) != 1 || got[0] != "0100007F:094B" {
			t.Errorf("listens on %v", got)
		}
	}
}

// listening returns the local addresses of the listening TCP sockets of a process, as /proc shows them.
func listening(t *testing.T, pid int) []string {
	t.Helper()
	folder := fmt.Sprintf("/proc/%d/fd", pid)
	descriptors, err := os.ReadDir(folder)
	if err != nil {
		t.Fatal(err)
	}
	owned := map[string]bool{}
	for _, descriptor := range descriptors {
		if target, err := os.Readlink(filepath.Join(folder, descriptor.Name())); err == nil {
			owned[target] = true
		}
	}
	var addresses []string
	for _, table := range []string{"tcp", "tcp6"} {
		content, err := os.ReadFile(fmt.Sprintf("/proc/%d/net/%s", pid, table))
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(content), "\n")[1:] {
			if fields := strings.Fields(line); len(fields) > 9 && fields[3] == "0A" && owned["socket:["+fields[9]+"]"] {
				addresses = append(addresses, fields[1])
			}
		}
	}
	return addresses
}

func TestRestartKeepsTheRecordsAndTheStoreTime(t *testing.T) {
	t.Parallel()
	address := freeAddress(t)
	path := writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address})
	s := start(t, "--config", path)
	s.waitReady()
	client := connect(t, address, nil)
	written, err := client.Put(deadline(t), "record", "value")
	if err != nil {
		t.Fatal(err)
	}
	waitForLaterStoreTime(t, client, storeTime(t, client))
	before := storeTime(t, client)
	stop(t, s, os.Interrupt)

	s = start(t, "--config", path)
	s.waitReady()
	stored, err := client.Get(deadline(t), "record")
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.Kvs) != 1 || string(stored.Kvs[0].Value) != "value" || stored.Kvs[0].ModRevision != written.Header.Revision {
		t.Errorf("read %v", stored.Kvs)
	}
	if stored.Header.ClusterId != written.Header.ClusterId {
		t.Error("the cluster ID changed")
	}
	if after := storeTime(t, client); after < before {
		t.Errorf("the Store time went back by %d ms", before-after)
	}
	waitForLaterStoreTime(t, client, before)
	if strings.Contains(s.output.String(), createdMessage) {
		t.Error("the namespace was initialized again")
	}
}

func read(t *testing.T, client *clientv3.Client, key string) string {
	t.Helper()
	response, err := client.Get(deadline(t), key)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Kvs) != 1 {
		t.Fatalf("%q is missing", key)
	}
	return string(response.Kvs[0].Value)
}

// Draft 6.4: the numbers of a store that replaces a lost one are higher than those already issued.
func TestAStoreInANewFolderStartsWithHigherNumbers(t *testing.T) {
	t.Parallel()
	data, address := filepath.Join(t.TempDir(), "d"), freeAddress(t)
	path := writeConfig(t, map[string]any{"data": data, "listen": address})
	var issued int64
	for range 2 {
		s := start(t, "--config", path)
		s.waitReady()
		client := connect(t, address, nil)
		first := read(t, client, ownerCounter)
		if floor := read(t, client, floorCounter); floor != first {
			t.Errorf("objects start at %s and owners at %s", floor, first)
		}
		number, err := strconv.ParseInt(first, 10, 64)
		if err != nil || number <= issued {
			t.Errorf("starts at %q after %d was issued, %v", first, issued, err)
		}
		for issued = number; issued < number+100; issued++ { // Issue numbers as the Framework does.
			if _, err := client.Put(deadline(t), ownerCounter, strconv.FormatInt(issued+1, 10)); err != nil {
				t.Fatal(err)
			}
		}
		s.kill()
		if err := os.RemoveAll(data); err != nil {
			t.Fatal(err)
		}
	}
}

// Draft 6.2: neither the running server nor a later start initializes a namespace that lost its records.
func TestAWipedNamespaceIsNotInitializedAgain(t *testing.T) {
	for name, wipe := range map[string][]clientv3.OpOption{
		"every record": {clientv3.WithPrefix()}, "the Store time": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			address := freeAddress(t)
			path := writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address})
			s := start(t, "--config", path)
			s.waitReady()
			client := connect(t, address, nil)
			key := clockKey
			if wipe != nil {
				key = "zlink\x00"
			}
			if _, err := client.Delete(deadline(t), key, wipe...); err != nil {
				t.Fatal(err)
			}
			for end := time.Now().Add(20 * time.Second); !strings.Contains(s.output.String(), "maintenance ended"); time.Sleep(50 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("the loss was not reported")
				}
			}
			left := count(t, client)
			time.Sleep(2 * time.Second)
			if got := count(t, client); got != left {
				t.Errorf("the running server turned %d keys into %d", left, got)
			}
			s.kill()

			s = start(t, "--config", path)
			if code := s.waitExit(); code != 3 {
				t.Errorf("the next start ended with code %d", code)
			}
			cfg, err := config.Parse([]string{"--config", path})
			if err != nil {
				t.Fatal(err)
			}
			node, err := etcdnode.Start(t.Context(), cfg, zap.NewNop())
			if err != nil {
				t.Fatal(err)
			}
			defer node.Close()
			if got := count(t, node.KV()); got != left {
				t.Errorf("the next start turned %d keys into %d", left, got)
			}
		})
	}
}

// Draft 6.1: the data folder remembers a store even when the store itself is gone.
func TestALostStoreInAKnownFolderIsNotReplaced(t *testing.T) {
	t.Parallel()
	data, address := filepath.Join(t.TempDir(), "d"), freeAddress(t)
	path := writeConfig(t, map[string]any{"data": data, "listen": address})
	s := start(t, "--config", path)
	s.waitReady()
	s.kill()
	if err := os.RemoveAll(filepath.Join(data, "etcd")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		s = start(t, "--config", path)
		if code := s.waitExit(); code != 3 {
			t.Errorf("ended with code %d", code)
		}
		if strings.Contains(s.output.String(), createdMessage) {
			t.Error("the namespace was initialized again")
		}
	}
}

// count returns the number of keys of the namespace.
func count(t *testing.T, kv interface {
	Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error)
}) int64 {
	t.Helper()
	response, err := kv.Get(deadline(t), "zlink\x00", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	return response.Count
}

func TestEveryNewStoreHasItsOwnClusterID(t *testing.T) {
	seen := map[uint64]bool{}
	for range 2 {
		address := freeAddress(t)
		start(t, "--config", writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address})).waitReady()
		response, err := connect(t, address, nil).Get(deadline(t), "any")
		if err != nil {
			t.Fatal(err)
		}
		seen[response.Header.ClusterId] = true
	}
	if len(seen) != 2 {
		t.Errorf("cluster IDs %v", seen)
	}
}

// stop ends the server in the orderly way.
func stop(t *testing.T, s *server, signal os.Signal) {
	t.Helper()
	if err := interrupt(s.cmd.Process, signal); err != nil {
		t.Fatal(err)
	}
	if code := s.waitExit(); code != 0 {
		t.Errorf("%v ended it with code %d", signal, code)
	}
	if output := s.output.String(); strings.Contains(output, "\tERROR\t") || !strings.Contains(output, "\tINFO\tstopped") {
		t.Errorf("an orderly end wrote:\n%s", output)
	}
}

// Etcd spec 12: the Store time does not make up for 60 seconds in which the server was off or frozen.
func TestAPauseIsNotMadeUpFor(t *testing.T) {
	const pause = 60 * time.Second
	for name, stopAndContinue := range map[string]func(*server, string) *server{
		"off": func(s *server, path string) *server {
			s.kill()
			time.Sleep(pause)
			s = start(s.t, "--config", path)
			s.waitReady()
			return s
		},
		"frozen": func(s *server, _ string) *server {
			if err := freeze(s.cmd.Process, true); err != nil {
				s.t.Fatal(err)
			}
			time.Sleep(pause)
			if err := freeze(s.cmd.Process, false); err != nil {
				s.t.Fatal(err)
			}
			return s
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			address := freeAddress(t)
			path := writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address})
			s := start(t, "--config", path)
			s.waitReady()
			client := connect(t, address, nil)
			waitForLaterStoreTime(t, client, storeTime(t, client))
			begin := time.Now()
			before := storeTime(t, client)
			stopAndContinue(s, path)
			for range 20 {
				gained := storeTime(t, client) - before
				running := time.Since(begin) - pause
				if limit := int64(1.01*1.0005*float64(running.Milliseconds())) + 1010; gained > limit {
					t.Fatalf("gained %d ms, the limit for %v of running is %d", gained, running, limit)
				}
				time.Sleep(250 * time.Millisecond)
			}
			waitForLaterStoreTime(t, client, storeTime(t, client))
			t.Logf("gained %d ms in %v", storeTime(t, client)-before, time.Since(begin))
		})
	}
}

func TestSignalsEndTheServer(t *testing.T) {
	for _, signal := range []os.Signal{os.Interrupt, syscall.SIGTERM} {
		t.Run(signal.String(), func(t *testing.T) {
			address := freeAddress(t)
			s := start(t, "--config", writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address}))
			s.waitReady()
			storeTime(t, connect(t, address, nil)) // An open connection does not hold it.
			stop(t, s, signal)
		})
	}
}

func TestASecondServerOnTheSameFolderEndsWithCode5(t *testing.T) {
	t.Parallel()
	data, address := filepath.Join(t.TempDir(), "d"), freeAddress(t)
	start(t, "--config", writeConfig(t, map[string]any{"data": data, "listen": address})).waitReady()
	second := start(t, "--config", writeConfig(t, map[string]any{"data": data, "listen": freeAddress(t)}))
	if code := second.waitExit(); code != 5 {
		t.Errorf("the second server ended with code %d", code)
	}
	client := connect(t, address, nil)
	if _, err := client.Put(deadline(t), "record", "value"); err != nil {
		t.Errorf("the first server: %v", err)
	}
	waitForLaterStoreTime(t, client, storeTime(t, client))
}

func TestAUsedPortEndsTheStart(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	s := start(t, "--config", writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": listener.Addr().String()}))
	if code := s.waitExit(); code != 4 {
		t.Errorf("ended with code %d", code)
	}
}

// Draft 6.2: the server ends with an error when etcd cannot go on. Here every write to its log fails.
func TestTheServerEndsWhenEtcdCannotWrite(t *testing.T) {
	t.Parallel()
	data, address := filepath.Join(t.TempDir(), "d"), freeAddress(t)
	s := start(t, "--config", writeConfig(t, map[string]any{"data": data, "listen": address}))
	s.waitReady()
	breakWrites(t, s, data)
	if code := s.waitExit(); code != 4 {
		t.Errorf("ended with code %d", code)
	}
	if output := s.output.String(); !strings.Contains(output, "\tERROR\t") && !strings.Contains(output, "\tFATAL\t") {
		t.Errorf("the reason was not reported:\n%s", output)
	}
}

// fillLimit is the most fill writes, in MiB. etcd checks the quota against the size of its last
// flush, so a fast computer writes far more than the quota before the first refusal.
const fillLimit = 100

// fill writes records of 1 MiB until the store refuses one.
func fill(t *testing.T, client *clientv3.Client, key func(int) string) {
	t.Helper()
	for i := range fillLimit {
		_, err := client.Put(deadline(t), key(i), strings.Repeat("v", 1<<20))
		if isFull(err) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("the store does not fill up")
}

func isFull(err error) bool {
	return err != nil && strings.Contains(err.Error(), "database space exceeded")
}

// Draft 6.2: a full store rejects writes, also that of the Store time, and the server goes on.
func TestAFullStoreDoesNotEndTheServer(t *testing.T) {
	t.Parallel()
	address := freeAddress(t)
	s := start(t, "--config", writeConfig(t, map[string]any{
		"data": filepath.Join(t.TempDir(), "d"), "listen": address, "quotaBytes": 20 << 20,
	}))
	s.waitReady()
	client := connect(t, address, nil)
	fill(t, client, func(i int) string { return fmt.Sprint("record", i) })
	for end := time.Now().Add(20 * time.Second); !strings.Contains(s.output.String(), "trying again"); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the failure to write the Store time was not reported")
		}
	}
	if stored, err := client.Get(deadline(t), "record0", clientv3.WithCountOnly()); err != nil || stored.Count != 1 {
		t.Errorf("reading from the full store: %v, %v", stored, err)
	}
}

// A store that old revisions have filled accepts writes after a restart, before a client can meet it full.
func TestAFullStoreIsWritableAfterARestart(t *testing.T) {
	t.Run("without credentials", func(t *testing.T) { restartFullStore(t, false) })
	t.Run("with credentials", func(t *testing.T) { restartFullStore(t, true) })
}

// connectAs connects as the application account if the server was started with credentials.
func connectAs(t *testing.T, address string, login bool) *clientv3.Client {
	t.Helper()
	if !login {
		return connect(t, address, nil)
	}
	client, err := account(t, address, "app", "test-private-value")
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func restartFullStore(t *testing.T, login bool) {
	t.Parallel()
	address := freeAddress(t)
	cfg := map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address, "quotaBytes": 20 << 20}
	if login {
		cfg["credentials"] = map[string]string{"username": "app", "password": "test-private-value"}
	}
	path := writeConfig(t, cfg)
	s := start(t, "--config", path)
	s.waitReady()
	client := connectAs(t, address, login)
	if _, err := client.Put(deadline(t), "zlink\x00record", "value"); err != nil {
		t.Fatal(err)
	}
	fill(t, client, func(int) string { return "zlink\x00rewritten" })
	before := storeTime(t, client)
	s.kill()

	ctx, cancel := context.WithCancel(t.Context())
	first := make(chan error, 1)
	go func() {
		for {
			attempt, done := context.WithTimeout(ctx, 5*time.Second)
			_, err := client.Put(attempt, "zlink\x00after", "value")
			done()
			if err == nil || isFull(err) || ctx.Err() != nil {
				first <- err
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	t.Cleanup(cancel)
	s = start(t, "--config", path)
	s.waitReady()
	if err := <-first; err != nil {
		t.Errorf("the first answer after the restart: %v", err)
	}
	if !strings.Contains(s.output.String(), "accepts writes again") {
		t.Error("freeing the space was not reported")
	}
	if got := read(t, client, "zlink\x00record"); got != "value" {
		t.Errorf("the record became %q", got)
	}
	if got := read(t, client, "zlink\x00rewritten"); got != strings.Repeat("v", 1<<20) {
		t.Errorf("the rewritten record has %d bytes", len(got))
	}
	if got := storeTime(t, client); got < before {
		t.Errorf("the Store time went back by %d ms", before-got)
	}
	waitForLaterStoreTime(t, client, before)
	s.kill()

	s = start(t, "--config", path)
	s.waitReady()
	if strings.Contains(s.output.String(), "freeing space") {
		t.Error("a store that is not full was rewritten")
	}
}

// Records that do not fit keep the store full, readable and running until quotaBytes is increased.
func TestAStoreWithTooManyRecordsStaysFull(t *testing.T) {
	t.Run("without credentials", func(t *testing.T) { restartWithTooManyRecords(t, false) })
	t.Run("with credentials", func(t *testing.T) { restartWithTooManyRecords(t, true) })
}

func restartWithTooManyRecords(t *testing.T, login bool) {
	t.Parallel()
	data, address := filepath.Join(t.TempDir(), "d"), freeAddress(t)
	startWith := func(quotaBytes int) *server {
		cfg := map[string]any{"data": data, "listen": address, "quotaBytes": quotaBytes}
		if login {
			cfg["credentials"] = map[string]string{"username": "app", "password": "test-private-value"}
		}
		s := start(t, "--config", writeConfig(t, cfg))
		s.waitReady()
		return s
	}
	s := startWith(20 << 20)
	client := connectAs(t, address, login)
	fill(t, client, func(i int) string { return fmt.Sprint("zlink\x00record", i) })
	s.kill()

	s = startWith(10 << 20)
	if output := s.output.String(); strings.Count(output, "increase quotaBytes") != 1 || strings.Contains(output, "accepts writes again") {
		t.Errorf("a store that stays full wrote:\n%s", output)
	}
	if _, err := client.Put(deadline(t), "zlink\x00after", "value"); !isFull(err) {
		t.Errorf("writing to the full store: %v", err)
	}
	if got := read(t, client, "zlink\x00record0"); len(got) != 1<<20 {
		t.Errorf("the record has %d bytes", len(got))
	}
	s.kill()

	startWith(2 * fillLimit << 20)
	if _, err := client.Put(deadline(t), "zlink\x00after", "value"); err != nil {
		t.Errorf("writing after quotaBytes was increased: %v", err)
	}
	if got := read(t, client, "zlink\x00record0"); len(got) != 1<<20 {
		t.Errorf("the record has %d bytes", len(got))
	}
}

func TestAWrongConfigurationEndsBeforeTheFolderIsTouched(t *testing.T) {
	for name, settings := range map[string]map[string]any{
		"plaintext outside this computer": {"listen": "0.0.0.0:2379"},
		"three servers":                   {"members": map[string]any{"a": map[string]any{}}},
		"unknown field":                   {"fsync": false},
	} {
		t.Run(name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "d")
			settings["data"] = data
			if code := start(t, "--config", writeConfig(t, settings)).waitExit(); code != 1 {
				t.Errorf("ended with code %d", code)
			}
			if _, err := os.Stat(data); !os.IsNotExist(err) {
				t.Errorf("the data folder: %v", err)
			}
		})
	}
}

// 6.1: a server that ended after etcd was created and before the namespace was initialized starts normally.
func TestAFolderWithoutInitializationIsContinued(t *testing.T) {
	t.Parallel()
	data, address := filepath.Join(t.TempDir(), "d"), freeAddress(t)
	path := writeConfig(t, map[string]any{"data": data, "listen": address})
	cfg, err := config.Parse([]string{"--config", path})
	if err != nil {
		t.Fatal(err)
	}
	node, err := etcdnode.Start(t.Context(), cfg, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	node.Close()
	s := start(t, "--config", path)
	s.waitReady()
	if !strings.Contains(s.output.String(), createdMessage) {
		t.Error("the namespace was not initialized")
	}
}

// An application that already tries to connect must not write into a namespace without a Store time.
func TestAnEarlyApplicationFindsAnInitializedNamespace(t *testing.T) {
	t.Parallel()
	address := freeAddress(t)
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{address}, Logger: zap.NewNop(), DialOptions: []grpc.DialOption{
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoff.Config{BaseDelay: time.Millisecond, Multiplier: 1, MaxDelay: time.Millisecond}, MinConnectTimeout: 20 * time.Second}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	type answer struct {
		clocks int64
		err    error
	}
	first := make(chan answer, 1)
	ctx := deadline(t)
	go func() {
		for {
			stored, err := client.Get(ctx, clockKey)
			if err == nil {
				first <- answer{stored.Count, nil}
				return
			}
			if ctx.Err() != nil {
				first <- answer{0, err}
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	s := start(t, "--config", writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address}))
	if got := <-first; got.err != nil || got.clocks != 1 {
		t.Errorf("the first read found %d Store times: %v", got.clocks, got.err)
	}
	s.waitReady()
}

func TestAServerKilledDuringItsFirstStartStartsAgain(t *testing.T) {
	for round := range 16 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			t.Parallel()
			address := freeAddress(t)
			path := writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address})
			s := start(t, "--config", path)
			time.Sleep(time.Duration(round*25) * time.Millisecond)
			s.kill()
			s = start(t, "--config", path)
			s.waitReady()
			client := connect(t, address, nil)
			waitForLaterStoreTime(t, client, storeTime(t, client))
		})
	}
}

// Draft 10: 100 kills, ten in each of ten folders.
func TestAcknowledgedWritesSurviveKill(t *testing.T) {
	const folders, rounds = 10, 10
	for folder := range folders {
		t.Run(fmt.Sprint(folder), func(t *testing.T) {
			t.Parallel()
			address := freeAddress(t)
			path := writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address})
			acknowledged := map[string]string{}
			for round := range rounds {
				s := start(t, "--config", path)
				s.waitReady()
				before := len(acknowledged)
				writeUntilKilled(t, s, address, round, acknowledged)
				if len(acknowledged) == before {
					t.Fatalf("round %d wrote nothing", round)
				}

				s = start(t, "--config", path)
				s.waitReady()
				stored, err := connect(t, address, nil).Get(deadline(t), "r/", clientv3.WithPrefix())
				if err != nil {
					t.Fatal(err)
				}
				found := map[string]string{}
				for _, record := range stored.Kvs {
					found[string(record.Key)] = string(record.Value)
				}
				for key, value := range acknowledged {
					if found[key] != value {
						t.Fatalf("round %d lost %s", round, key)
					}
				}
				s.kill()
			}
			t.Logf("%d acknowledged writes, all kept", len(acknowledged))
		})
	}
}

// writeUntilKilled kills the server at a random moment after its first acknowledged write and adds
// all acknowledged writes. A busy disk can hold the first one back for seconds.
func writeUntilKilled(t *testing.T, s *server, address string, round int, acknowledged map[string]string) {
	t.Helper()
	client := connect(t, address, nil)
	ctx, cancel := context.WithCancel(t.Context())
	var mutex sync.Mutex
	var group sync.WaitGroup
	first := make(chan struct{}, 4)
	for writer := range 4 {
		group.Go(func() {
			for i := 0; ; i++ {
				key, value := fmt.Sprintf("r/%d/%d/%d", round, writer, i), strconv.FormatUint(mathrand.Uint64(), 10)
				if _, err := client.Put(ctx, key, value); err != nil {
					return
				}
				mutex.Lock()
				acknowledged[key] = value
				mutex.Unlock()
				if i == 0 {
					first <- struct{}{}
				}
			}
		})
	}
	select {
	case <-first:
		time.Sleep(time.Duration(mathrand.IntN(1000)) * time.Millisecond)
	case <-time.After(startTimeout):
	}
	s.kill()
	cancel()
	group.Wait()
}

// 9.1 and 9.2: the largest batch of the Location Store fits in one transaction, and nothing much larger does.
func TestTheLargestBatchIsApplied(t *testing.T) {
	t.Parallel()
	address := freeAddress(t)
	start(t, "--config", writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address})).waitReady()
	client := connect(t, address, nil)
	batch := func(keys, valueBytes int) ([]clientv3.Cmp, []clientv3.Op, int) {
		var conditions []clientv3.Cmp
		var changes []clientv3.Op
		size := 0
		value := strings.Repeat("v", valueBytes)
		for i := range keys {
			key := fmt.Sprintf("%01024d", i)
			metadata, payload := strings.Repeat("n", 64)+"\x00m\x00"+key, strings.Repeat("n", 64)+"\x00p\x00"+key
			conditions = append(conditions, clientv3.Compare(clientv3.ModRevision(metadata), "=", 0))
			changes = append(changes, clientv3.OpPut(metadata, "12345678901234"), clientv3.OpPut(payload, value))
			size += 2*len(metadata) + 14 + len(payload) + len(value)
		}
		return conditions, changes, size
	}
	conditions, changes, size := batch(2048, 2048)
	conditions = append(conditions,
		clientv3.Compare(clientv3.CreateRevision(clockKey), "!=", 0), clientv3.Compare(clientv3.Version(clockKey), ">", 0))
	response, err := client.Txn(deadline(t)).If(conditions...).Then(changes...).Commit()
	if err != nil || !response.Succeeded {
		t.Fatalf("%v, %v", response, err)
	}
	t.Logf("%d conditions and %d writes with %d bytes of keys and values", len(conditions), len(changes), size)
	if size < 10_500_000 {
		t.Errorf("the batch has only %d bytes", size)
	}

	if _, err := client.Txn(deadline(t)).Then(append(changes, clientv3.OpPut("one more", ""))...).Commit(); err == nil || !strings.Contains(err.Error(), "too many operations") {
		t.Errorf("4,097 writes: %v", err)
	}
	_, changes, _ = batch(16, 17<<20/16)
	if _, err := client.Txn(deadline(t)).Then(changes...).Commit(); err == nil || !strings.Contains(err.Error(), "too large") && !strings.Contains(err.Error(), "larger than max") {
		t.Errorf("17 MiB: %v", err)
	}
	waitForLaterStoreTime(t, client, storeTime(t, client))
}

// 9.2: the settings are in effect in the running server, and the environment variables of etcd do not change them.
func TestEtcdSettingsAreInEffect(t *testing.T) {
	t.Setenv("ETCD_UNSAFE_NO_FSYNC", "true")
	t.Setenv("ETCD_QUOTA_BACKEND_BYTES", "1")
	t.Setenv("ETCD_ENABLE_PPROF", "true")
	address := freeAddress(t)
	start(t, "--config", writeConfig(t, map[string]any{
		"data": filepath.Join(t.TempDir(), "d"), "listen": address, "quotaBytes": 100 << 20,
	})).waitReady()
	metric := func(name string) float64 {
		for _, line := range strings.Split(fetch(t, "http://"+address+"/metrics", 200), "\n") {
			if value, found := strings.CutPrefix(line, name+" "); found {
				number, err := strconv.ParseFloat(value, 64)
				if err != nil {
					t.Fatal(err)
				}
				return number
			}
		}
		t.Fatalf("no metric %s", name)
		return 0
	}
	if got := metric("etcd_server_quota_backend_bytes"); got != 100<<20 {
		t.Errorf("quota %v", got)
	}
	client := connect(t, address, nil)
	before := metric("etcd_disk_wal_fsync_duration_seconds_count")
	for range 20 {
		if _, err := client.Put(deadline(t), "record", "value"); err != nil {
			t.Fatal(err)
		}
	}
	if got := metric("etcd_disk_wal_fsync_duration_seconds_count") - before; got < 20 {
		t.Errorf("20 writes one after another did %v fsyncs", got)
	}
	fetch(t, "http://"+address+"/debug/pprof/", 404)
	fetch(t, "http://"+address+"/v3/kv/range", 404)
	fetch(t, "http://"+address+"/v2/keys", 404)
}

func fetch(t *testing.T, url string, status int) string {
	t.Helper()
	response, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != status {
		t.Errorf("%s: %d", url, response.StatusCode)
	}
	return string(body)
}

// The Store time advances although TLS and etcd authentication reject everyone without credentials.
func TestTLSAndAuthenticationDoNotStopTheMaintenance(t *testing.T) {
	t.Parallel()
	folder, address := t.TempDir(), freeAddress(t)
	ca := newAuthority(t, folder, "ca")
	ca.issue(t, folder, "server")
	other := newAuthority(t, folder, "other-ca")
	start(t, "--config", writeConfig(t, map[string]any{
		"data": filepath.Join(folder, "d"), "listen": address,
		"tls": map[string]string{
			"ca": filepath.Join(folder, "ca.pem"), "cert": filepath.Join(folder, "server.pem"), "key": filepath.Join(folder, "server-key.pem"),
		},
	})).waitReady()
	client := connect(t, address, &tls.Config{RootCAs: ca.pool(), Certificates: []tls.Certificate{ca.issue(t, folder, "client")}})
	waitForLaterStoreTime(t, client, storeTime(t, client))

	for name, security := range map[string]*tls.Config{
		"no certificate":            {RootCAs: ca.pool()},
		"certificate of another CA": {RootCAs: ca.pool(), Certificates: []tls.Certificate{other.issue(t, folder, "stranger")}},
		"no TLS":                    nil,
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		if _, err := connect(t, address, security).Get(ctx, clockKey); err == nil {
			t.Errorf("%s: accepted", name)
		}
		cancel()
	}

	if _, err := client.UserAdd(deadline(t), "root", "password"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.UserGrantRole(deadline(t), "root", "root"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.AuthEnable(deadline(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Get(deadline(t), clockKey); err == nil {
		t.Error("a request without a user was accepted")
	}
	root, err := clientv3.New(clientv3.Config{
		Endpoints: []string{address}, Username: "root", Password: "password", Logger: zap.NewNop(),
		TLS: &tls.Config{RootCAs: ca.pool(), Certificates: []tls.Certificate{ca.issue(t, folder, "root")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	waitForLaterStoreTime(t, root, storeTime(t, root))
}

type authority struct {
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
}

func newAuthority(t *testing.T, folder, name string) authority {
	template := certificateTemplate(name)
	template.IsCA, template.BasicConstraintsValid, template.KeyUsage = true, true, x509.KeyUsageCertSign
	certificate, key := sign(t, folder, name, template, nil)
	return authority{certificate, key}
}

func (a authority) pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(a.certificate)
	return pool
}

func (a authority) issue(t *testing.T, folder, name string) tls.Certificate {
	template := certificateTemplate(name)
	template.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
	template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	certificate, key := sign(t, folder, name, template, &a)
	return tls.Certificate{Certificate: [][]byte{certificate.Raw}, PrivateKey: key}
}

func certificateTemplate(name string) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber: big.NewInt(mathrand.Int64()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
}

// sign writes name.pem and name-key.pem. A nil issuer signs with the new key itself.
func sign(t *testing.T, folder, name string, template *x509.Certificate, issuer *authority) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if issuer == nil {
		issuer = &authority{template, key}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, issuer.certificate, &key.PublicKey, issuer.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	for file, block := range map[string]*pem.Block{
		name + ".pem": {Type: "CERTIFICATE", Bytes: der}, name + "-key.pem": {Type: "PRIVATE KEY", Bytes: keyDER},
	} {
		if err := os.WriteFile(filepath.Join(folder, file), pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return certificate, key
}
