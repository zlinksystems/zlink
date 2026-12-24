// Package config turns the command line and the configuration file into one checked value.
package config

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
)

// Usage is the command line help.
const Usage = `Usage:
  zlink-location --data <folder>
  zlink-location --config <file.json>
  zlink-location --config -  (read JSON from standard input, paths relative to the working directory)
  zlink-location check <the same arguments>  (ends with 0 when that server answers, otherwise with 1)
      With tls it only checks that the server accepts connections, not that it answers a read.
`

const (
	defaultListen     = "127.0.0.1:2379"
	defaultNamespace  = "zlink"
	defaultQuotaBytes = 2 << 30
	maxNamespaceBytes = 64
)

// Config is a checked configuration. Every path in it can be used as is.
type Config struct {
	Data        string
	Namespace   string
	Listen      netip.AddrPort
	TLS         *TLS
	QuotaBytes  int64
	Credentials *Credentials
}

// TLS names the PEM files of the server. Clients must present a certificate issued by CA.
type TLS struct {
	CA   string `json:"ca"`
	Cert string `json:"cert"`
	Key  string `json:"key"`
}

// Credentials identifies the application account.
type Credentials struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// Exposed reports whether another computer can use the store without proving who it is.
func (c Config) Exposed() bool { return !loopback(c.Listen) && c.TLS == nil && c.Credentials == nil }

func loopback(listen netip.AddrPort) bool { return listen.Addr().Unmap().IsLoopback() }

// NamespacePrefix is the shared key prefix from the etcd specification, section 3.1.
func NamespacePrefix(namespace string) string { return namespace + "\x00" }

// file is the JSON form. A pointer tells a missing field from an empty one.
type file struct {
	Data           string          `json:"data"`
	Namespace      *string         `json:"namespace"`
	Listen         *string         `json:"listen"`
	TLS            *TLS            `json:"tls"`
	QuotaBytes     *int64          `json:"quotaBytes"`
	Credentials    json.RawMessage `json:"credentials"`
	AllowPlaintext bool            `json:"allowPlaintext"`

	Members      json.RawMessage `json:"members"`
	ClusterToken json.RawMessage `json:"clusterToken"`
}

// Parse reads the arguments after the program name. It returns flag.ErrHelp when help was asked for.
func Parse(args []string) (Config, error) {
	flags := flag.NewFlagSet("zlink-location", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	data := flags.String("data", "", "")
	path := flags.String("config", "", "")
	if err := flags.Parse(args); err != nil {
		return Config{}, err
	}
	if flags.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if (*data == "") == (*path == "") {
		return Config{}, errors.New("give either --data <folder> or --config <file>")
	}
	if *path == "" {
		return file{Data: *data}.check(".")
	}
	if *path == "-" {
		settings, err := read(os.Stdin)
		if err != nil {
			return Config{}, errors.New("invalid JSON configuration on standard input")
		}
		return settings.check(".")
	}
	input, err := os.Open(*path)
	if err != nil {
		return Config{}, err
	}
	defer input.Close()
	settings, err := read(input)
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", *path, err)
	}
	return settings.check(filepath.Dir(*path))
}

func read(input io.Reader) (file, error) {
	var settings file
	decoder := json.NewDecoder(input)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&settings); err != nil {
		return settings, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return settings, errors.New("unexpected content after the configuration object")
	}
	return settings, nil
}

// check applies the defaults and resolves relative paths against folder.
func (f file) check(folder string) (Config, error) {
	if f.Members != nil || f.ClusterToken != nil {
		return Config{}, errors.New("members and clusterToken: three-server clusters are not supported yet")
	}
	if f.Data == "" {
		return Config{}, errors.New("data is required")
	}
	config := Config{
		Data:       resolve(folder, f.Data),
		Namespace:  valueOr(f.Namespace, defaultNamespace),
		QuotaBytes: valueOr(f.QuotaBytes, defaultQuotaBytes),
	}
	if n := len(config.Namespace); n < 1 || n > maxNamespaceBytes || strings.Contains(config.Namespace, "\x00") {
		return Config{}, fmt.Errorf("namespace must be 1..%d UTF-8 bytes without NUL", maxNamespaceBytes)
	}
	// etcd reads 0 as its own default and a negative value as "no limit".
	if config.QuotaBytes <= 0 {
		return Config{}, errors.New("quotaBytes must be greater than 0")
	}
	if f.Credentials != nil {
		var c Credentials
		decoder := json.NewDecoder(bytes.NewReader(f.Credentials))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&c); err != nil {
			return Config{}, errors.New("credentials must contain only username and password strings")
		}
		if c.Username == "" || c.Username == "root" {
			return Config{}, errors.New("credentials.username must be nonempty and different from root")
		}
		if len(c.Password) == 0 || len(c.Password) > 72 {
			return Config{}, errors.New("credentials.password must contain 1..72 bytes")
		}
		config.Credentials = &c
	}
	var err error
	config.Listen, err = netip.ParseAddrPort(valueOr(f.Listen, defaultListen))
	if err != nil || config.Listen.Addr().Zone() != "" {
		return Config{}, errors.New("listen must be an IP address and a port, for example 127.0.0.1:2379")
	}
	if f.TLS != nil {
		if config.TLS, err = f.TLS.check(folder); err != nil {
			return Config{}, err
		}
	}
	if !loopback(config.Listen) && config.TLS == nil && !f.AllowPlaintext {
		return Config{}, fmt.Errorf("listen %s is reachable from other computers: set tls, or allowPlaintext: true", config.Listen)
	}
	return config, nil
}

// check loads the files once so that a mistake ends the start instead of every later connection.
// Its errors name fields and paths, never file content.
func (t TLS) check(folder string) (*TLS, error) {
	if t.CA == "" || t.Cert == "" || t.Key == "" {
		return nil, errors.New("tls requires ca, cert and key")
	}
	checked := TLS{CA: resolve(folder, t.CA), Cert: resolve(folder, t.Cert), Key: resolve(folder, t.Key)}
	ca, err := os.ReadFile(checked.CA)
	if err != nil {
		return nil, fmt.Errorf("tls.ca: %w", err)
	}
	if !x509.NewCertPool().AppendCertsFromPEM(ca) {
		return nil, errors.New("tls.ca has no PEM certificate")
	}
	if _, err := tls.LoadX509KeyPair(checked.Cert, checked.Key); err != nil {
		if unreadable := (*os.PathError)(nil); errors.As(err, &unreadable) {
			return nil, fmt.Errorf("tls: %w", unreadable)
		}
		return nil, errors.New("tls.cert and tls.key are not a matching PEM certificate and private key")
	}
	return &checked, nil
}

func resolve(folder, path string) string {
	if filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(folder, path)
}

func valueOr[T any](value *T, fallback T) T {
	if value == nil {
		return fallback
	}
	return *value
}
