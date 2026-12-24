package config

import (
	"errors"
	"flag"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func parseFile(t *testing.T, content string) (Config, string, error) {
	t.Helper()
	folder := t.TempDir()
	path := filepath.Join(folder, "location.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Parse([]string{"--config", path})
	return cfg, folder, err
}

func TestDataAloneUsesTheDefaults(t *testing.T) {
	cfg, err := Parse([]string{"--data", "location-data"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Data != "location-data" || cfg.Namespace != "zlink" || cfg.Listen.String() != "127.0.0.1:2379" ||
		cfg.TLS != nil || cfg.QuotaBytes != 2147483648 {
		t.Errorf("%+v", cfg)
	}
}

func TestFileValuesAndPathsRelativeToTheFile(t *testing.T) {
	cfg, folder, err := parseFile(t, `{"data":"d","namespace":"게임","listen":"0.0.0.0:4000","quotaBytes":1048576,"allowPlaintext":true}`)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Data != filepath.Join(folder, "d") || cfg.Namespace != "게임" || cfg.Listen.String() != "0.0.0.0:4000" || cfg.QuotaBytes != 1048576 {
		t.Errorf("%+v", cfg)
	}
}

func TestLoopbackNeedsNeitherTLSNorPermission(t *testing.T) {
	for _, listen := range []string{"127.0.0.1:0", "127.0.0.1:1", "127.8.8.8:1", "[::1]:1"} {
		if _, _, err := parseFile(t, `{"data":"d","listen":"`+listen+`"}`); err != nil {
			t.Errorf("%s: %v", listen, err)
		}
	}
}

func TestOnlyAnOpenAddressWithoutTLSAndCredentialsIsExposed(t *testing.T) {
	outside := netip.MustParseAddrPort("0.0.0.0:2379")
	for name, test := range map[string]struct {
		config  Config
		exposed bool
	}{
		"nothing":     {Config{Listen: outside}, true},
		"tls":         {Config{Listen: outside, TLS: &TLS{}}, false},
		"credentials": {Config{Listen: outside, Credentials: &Credentials{}}, false},
		"loopback":    {Config{Listen: netip.MustParseAddrPort("[::ffff:127.0.0.1]:2379")}, false},
	} {
		if got := test.config.Exposed(); got != test.exposed {
			t.Errorf("%s: %v", name, got)
		}
	}
}

func TestWrongFilesAreRejected(t *testing.T) {
	for name, test := range map[string]struct{ content, message string }{
		"not JSON":                   {`{`, "location.json"},
		"content after JSON":         {`{"data":"d"} {}`, "unexpected content"},
		"unknown field":              {`{"data":"d","maxTxnOps":1}`, "maxTxnOps"},
		"unknown field in tls":       {`{"data":"d","tls":{"ca":"a","cert":"b","key":"c","insecure":true}}`, "insecure"},
		"members":                    {`{"data":"d","members":{}}`, "not supported yet"},
		"cluster token":              {`{"data":"d","clusterToken":"x"}`, "not supported yet"},
		"no data":                    {`{}`, "data is required"},
		"empty namespace":            {`{"data":"d","namespace":""}`, "namespace"},
		"long namespace":             {`{"data":"d","namespace":"` + strings.Repeat("n", 65) + `"}`, "namespace"},
		"NUL in namespace":           {`{"data":"d","namespace":"a\u0000b"}`, "namespace"},
		"zero quota":                 {`{"data":"d","quotaBytes":0}`, "quotaBytes"},
		"negative quota":             {`{"data":"d","quotaBytes":-1}`, "quotaBytes"},
		"listen without port":        {`{"data":"d","listen":"127.0.0.1"}`, "listen"},
		"port above 65535":           {`{"data":"d","listen":"127.0.0.1:65536"}`, "listen"},
		"null credentials":           {`{"data":"d","credentials":null}`, "username"},
		"unknown credential field":   {`{"data":"d","credentials":{"username":"app","password":"secret","other":1}}`, "credentials"},
		"too long password":          {`{"data":"d","credentials":{"username":"app","password":"` + strings.Repeat("a", 73) + `"}}`, "password"},
		"reserved user":              {`{"data":"d","credentials":{"username":"root","password":"secret"}}`, "username"},
		"missing password":           {`{"data":"d","credentials":{"username":"app"}}`, "password"},
		"missing username":           {`{"data":"d","credentials":{"password":"secret"}}`, "username"},
		"plaintext with credentials": {`{"data":"d","listen":"10.0.0.1:0","credentials":{"username":"app","password":"secret"}}`, "allowPlaintext"},
		"listen on a name":           {`{"data":"d","listen":"localhost:2379"}`, "listen"},
		"listen on a zone":           {`{"data":"d","listen":"[fe80::1%eth0]:2379"}`, "listen"},
		"every IPv4 address":         {`{"data":"d","listen":"0.0.0.0:2379"}`, "allowPlaintext"},
		"every IPv6 address":         {`{"data":"d","listen":"[::]:2379"}`, "allowPlaintext"},
		"mapped IPv4 address":        {`{"data":"d","listen":"[::ffff:10.0.0.1]:2379"}`, "allowPlaintext"},
		"plaintext not allowed":      {`{"data":"d","listen":"10.0.0.1:2379","allowPlaintext":false}`, "allowPlaintext"},
		"incomplete tls":             {`{"data":"d","tls":{"ca":"a","cert":"b"}}`, "tls requires"},
		"missing tls file":           {`{"data":"d","tls":{"ca":"a","cert":"b","key":"c"}}`, "tls.ca"},
	} {
		if _, _, err := parseFile(t, test.content); err == nil || !strings.Contains(err.Error(), test.message) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestTLSErrorsDoNotShowFileContent(t *testing.T) {
	folder := t.TempDir()
	for _, name := range []string{"ca.pem", "cert.pem", "key.pem"} {
		if err := os.WriteFile(filepath.Join(folder, name), []byte("TOP-SECRET"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	_, err := TLS{CA: "ca.pem", Cert: "cert.pem", Key: "key.pem"}.check(folder)
	if err == nil || strings.Contains(err.Error(), "TOP-SECRET") {
		t.Errorf("%v", err)
	}
}

func TestWrongArgumentsAreRejected(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"--data", "d", "--config", "f"},
		{"--data", "d", "extra"},
		{"--unknown"},
		{"--data"},
		{"--config", filepath.Join(t.TempDir(), "missing.json")},
	} {
		if _, err := Parse(args); err == nil || errors.Is(err, flag.ErrHelp) {
			t.Errorf("%q: %v", args, err)
		}
	}
	if _, err := Parse([]string{"--help"}); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("--help: %v", err)
	}
}
