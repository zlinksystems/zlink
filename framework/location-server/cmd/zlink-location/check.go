package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"time"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
)

const checkTimeout = 5 * time.Second

// check ends with 0 when the server that runs with the same arguments answers and with 1 otherwise.
// A container image without a shell uses it as its health check.
func check(args []string) int {
	cfg, err := config.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Print(config.Usage)
		return 0
	}
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), checkTimeout)
		defer cancel()
		err = answers(ctx, cfg)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "zlink-location check: %v\n", err)
		return 1
	}
	return 0
}

func answers(ctx context.Context, cfg config.Config) error {
	if cfg.Listen.Port() == 0 {
		return errors.New("listen has port 0, so only the server knows its port: give it a fixed port")
	}
	address := reachable(cfg.Listen)
	if cfg.TLS != nil {
		// The server asks for a client certificate, which this command does not have. So only the
		// handshake is checked. Nothing is sent, so it does not matter who answers.
		dialer := tls.Dialer{Config: &tls.Config{InsecureSkipVerify: true}}
		connection, err := dialer.DialContext(ctx, "tcp", address)
		if err != nil {
			return err
		}
		return connection.Close()
	}
	// etcd answers this only after the clients were let in and a read reached the store.
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/readyz", nil)
	if err != nil {
		return err
	}
	// A proxy of the environment must not see this request.
	response, err := (&http.Transport{}).RoundTrip(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("not ready: %s", response.Status)
	}
	return nil
}

// reachable replaces an address that means every interface by the loopback address of its family.
func reachable(listen netip.AddrPort) string {
	switch listen.Addr() {
	case netip.IPv4Unspecified():
		return net.JoinHostPort("127.0.0.1", fmt.Sprint(listen.Port()))
	case netip.IPv6Unspecified():
		return net.JoinHostPort("::1", fmt.Sprint(listen.Port()))
	}
	return listen.String()
}
