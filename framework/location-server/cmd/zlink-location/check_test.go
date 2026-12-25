package main

import (
	"net"
	"path/filepath"
	"strings"
	"testing"
)

func checked(t *testing.T, arguments ...string) int {
	t.Helper()
	return start(t, append([]string{"check"}, arguments...)...).waitExit()
}

func TestCheckFollowsTheServer(t *testing.T) {
	t.Parallel()
	address := freeAddress(t)
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	for name, listen := range map[string]string{"loopback": address, "every address": "0.0.0.0:" + port} {
		t.Run(name, func(t *testing.T) {
			settings := writeConfig(t, map[string]any{
				"data": filepath.Join(t.TempDir(), "d"), "listen": listen, "allowPlaintext": true,
			})
			if code := checked(t, "--config", settings); code != 1 {
				t.Errorf("before the start: %d", code)
			}
			s := start(t, "--config", settings)
			s.waitReady()
			if code := checked(t, "--config", settings); code != 0 {
				t.Errorf("while the server runs: %d", code)
			}
			if warned := strings.Contains(s.output.String(), "can read and change the store"); warned != (listen != address) {
				t.Errorf("warned about an exposed store: %v", warned)
			}
			s.kill()
			if code := checked(t, "--config", settings); code != 1 {
				t.Errorf("after the end: %d", code)
			}
		})
	}
}

// A listener without an answer is what a server shows while it initializes its namespace.
func TestCheckFailsWithoutAnAnswer(t *testing.T) {
	t.Parallel()
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	settings := writeConfig(t, map[string]any{"data": t.TempDir(), "listen": silent.Addr().String()})
	if code := checked(t, "--config", settings); code != 1 {
		t.Errorf("ended with code %d", code)
	}
}

func TestCheckNeedsNoClientCertificate(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	newAuthority(t, folder, "ca").issue(t, folder, "server")
	settings := writeConfig(t, map[string]any{
		"data": filepath.Join(folder, "d"), "listen": freeAddress(t),
		"tls": map[string]string{
			"ca": filepath.Join(folder, "ca.pem"), "cert": filepath.Join(folder, "server.pem"), "key": filepath.Join(folder, "server-key.pem"),
		},
	})
	if code := checked(t, "--config", settings); code != 1 {
		t.Errorf("before the start: %d", code)
	}
	start(t, "--config", settings).waitReady()
	if code := checked(t, "--config", settings); code != 0 {
		t.Errorf("while the server runs: %d", code)
	}
}

func TestCheckNamesAWrongConfiguration(t *testing.T) {
	t.Parallel()
	for message, settings := range map[string]map[string]any{
		"data is required": {"listen": "127.0.0.1:2379"},
		"port 0":           {"data": "d", "listen": "127.0.0.1:0"},
	} {
		s := start(t, "check", "--config", writeConfig(t, settings))
		if code := s.waitExit(); code != 1 || !strings.Contains(s.output.String(), message) {
			t.Errorf("ended with code %d instead of naming %q: %s", code, message, s.output)
		}
	}
}
