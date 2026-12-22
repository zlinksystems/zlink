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
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
	"github.com/zlinksystems/zlink/framework/location-server/internal/etcdnode"
)

// These tests start the built executable and talk to it as an application does.
var executable string

func TestMain(m *testing.M) { os.Exit(runWithExecutable(m)) }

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
)

type output struct {
	mutex sync.Mutex
	text  bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mutex.Lock()
	defer o.mutex.Unlock()
	return o.text.Write(p)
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
	s := &server{t: t, cmd: exec.Command(executable, args...), output: &output{}, exited: make(chan struct{})}
	s.cmd.Stdout, s.cmd.Stderr = s.output, s.output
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
			t.Logf("%q wrote:\n%s", args, s.output)
		}
	})
	return s
}

func (s *server) waitReady() {
	s.t.Helper()
	for deadline := time.Now().Add(startTimeout); !strings.Contains(s.output.String(), "\tready"); {
		select {
		case <-s.exited:
			s.t.Fatalf("ended with code %d before it was ready", s.cmd.ProcessState.ExitCode())
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			s.t.Fatal("not ready in time")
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

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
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
	read, err := client.Get(deadline(t), "record")
	if err != nil {
		t.Fatal(err)
	}
	if len(read.Kvs) != 1 || string(read.Kvs[0].Value) != "value" || read.Kvs[0].ModRevision != written.Header.Revision {
		t.Errorf("read %v", read.Kvs)
	}
	if read.Header.ClusterId != written.Header.ClusterId {
		t.Error("the cluster ID changed")
	}
	if after := storeTime(t, client); after < before {
		t.Errorf("the Store time went back by %d ms", before-after)
	}
	waitForLaterStoreTime(t, client, before)
	if strings.Contains(s.output.String(), "created the Store time") {
		t.Error("the Store time was created again")
	}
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

func stop(t *testing.T, s *server, signal os.Signal) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Go cannot send Ctrl+C to one process on Windows")
	}
	if err := s.cmd.Process.Signal(signal); err != nil {
		t.Fatal(err)
	}
	if code := s.waitExit(); code != 0 {
		t.Errorf("%v ended it with code %d", signal, code)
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

// Draft 6.2: the server ends with an error when etcd cannot go on. Here its disk refuses every write.
func TestTheServerEndsWhenEtcdCannotWrite(t *testing.T) {
	t.Parallel()
	prlimit, err := exec.LookPath("prlimit")
	if err != nil {
		t.Skip("prlimit is needed to make writes fail")
	}
	address := freeAddress(t)
	s := start(t, "--config", writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address}))
	s.waitReady()
	if output, err := exec.Command(prlimit, "--pid", strconv.Itoa(s.cmd.Process.Pid), "--fsize=1").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, output)
	}
	if code := s.waitExit(); code != 4 {
		t.Errorf("ended with code %d", code)
	}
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
	var full error
	for i := 0; i < 40 && full == nil; i++ {
		_, full = client.Put(deadline(t), fmt.Sprint("record", i), strings.Repeat("v", 1<<20))
	}
	if full == nil || !strings.Contains(full.Error(), "database space exceeded") {
		t.Fatalf("filling the store gave %v", full)
	}
	for end := time.Now().Add(20 * time.Second); !strings.Contains(s.output.String(), "trying again"); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the failure to write the Store time was not reported")
		}
	}
	if stored, err := client.Get(deadline(t), "record0", clientv3.WithCountOnly()); err != nil || stored.Count != 1 {
		t.Errorf("reading from the full store: %v, %v", stored, err)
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

// 6.1: a server that ended after etcd was created and before the Store time was created starts normally.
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
	if !strings.Contains(s.output.String(), "created the Store time") {
		t.Error("the Store time was not created")
	}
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

func TestAcknowledgedWritesSurviveKill(t *testing.T) {
	t.Parallel()
	const rounds, writers = 10, 4
	address := freeAddress(t)
	path := writeConfig(t, map[string]any{"data": filepath.Join(t.TempDir(), "d"), "listen": address})
	acknowledged := map[string]string{}
	for round := range rounds {
		s := start(t, "--config", path)
		s.waitReady()
		client := connect(t, address, nil)
		ctx, cancel := context.WithCancel(t.Context())
		var mutex sync.Mutex
		var group sync.WaitGroup
		for writer := range writers {
			group.Go(func() {
				for i := 0; ; i++ {
					key, value := fmt.Sprintf("r/%d/%d/%d", round, writer, i), strconv.FormatUint(mathrand.Uint64(), 10)
					if _, err := client.Put(ctx, key, value); err != nil {
						return
					}
					mutex.Lock()
					acknowledged[key] = value
					mutex.Unlock()
				}
			})
		}
		before := len(acknowledged)
		time.Sleep(time.Duration(300+mathrand.IntN(700)) * time.Millisecond)
		s.kill()
		cancel()
		group.Wait()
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
