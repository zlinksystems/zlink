// Command zlink-location is the ZLink Location server: one etcd that also keeps its Store time and
// removes expired records.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
	"github.com/zlinksystems/zlink/framework/location-server/internal/etcdnode"
	"github.com/zlinksystems/zlink/framework/location-server/internal/store"
)

const (
	exitConfig = 1 // the arguments or the configuration are wrong
	exitEtcd   = 4 // etcd did not start or stopped on its own
	exitInUse  = 5 // another server uses the data folder
)

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	cfg, err := config.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Print(config.Usage)
		return 0
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "zlink-location: %v\n%s", err, config.Usage)
		return exitConfig
	}

	log := newLogger()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // A second signal ends the process at once.

	node, err := etcdnode.Start(ctx, cfg, log)
	switch {
	case errors.Is(err, context.Canceled):
		return 0
	case errors.Is(err, etcdnode.ErrInUse):
		log.Error("not started", zap.Error(err), zap.String("data", cfg.Data))
		return exitInUse
	case err != nil:
		log.Error("not started", zap.Error(err))
		return exitEtcd
	}
	log.Info("etcd is open", zap.Stringer("listen", cfg.Listen), zap.Bool("tls", cfg.TLS != nil),
		zap.String("namespace", cfg.Namespace), zap.String("data", cfg.Data))

	managing, stopManaging := context.WithCancel(ctx)
	managed := make(chan struct{})
	go func() {
		defer close(managed)
		manager := store.New(node.KV(), store.NewSystemTime(), cfg.Namespace, log)
		if err := manager.Run(managing); err != nil {
			log.Error("store maintenance ended, every request of the application fails", zap.Error(err))
		}
	}()

	err = node.Wait(ctx)
	stopManaging()
	<-managed
	node.Close()
	if err != nil {
		log.Error("stopped", zap.Error(err))
		return exitEtcd
	}
	log.Info("stopped")
	return 0
}

func newLogger() *zap.Logger {
	format := zap.NewProductionEncoderConfig()
	format.EncodeTime = zapcore.ISO8601TimeEncoder
	format.EncodeLevel = zapcore.CapitalLevelEncoder
	format.CallerKey = zapcore.OmitKey
	format.StacktraceKey = zapcore.OmitKey
	core := zapcore.NewCore(zapcore.NewConsoleEncoder(format), zapcore.Lock(os.Stderr), zap.InfoLevel)
	return zap.New(core, zap.WithFatalHook(fatalExit{}))
}

// fatalExit ends the process when etcd logs a fatal error. zap would use the code of a configuration error.
type fatalExit struct{}

func (fatalExit) OnWrite(*zapcore.CheckedEntry, []zapcore.Field) { os.Exit(exitEtcd) }
