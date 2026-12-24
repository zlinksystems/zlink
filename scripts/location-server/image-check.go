// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func check(endpoint string) error {
	const key, value = "/location-server-ci/smoke", "read-after-write"
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if len(os.Args) == 2 {
		if _, err := client.Put(ctx, key, value); err != nil {
			return fmt.Errorf("put: %w", err)
		}
	}
	result, err := client.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("get: %w", err)
	}
	if len(result.Kvs) != 1 || string(result.Kvs[0].Value) != value {
		return fmt.Errorf("unexpected value for %s", key)
	}
	return nil
}

func main() {
	if len(os.Args) != 2 && (len(os.Args) != 3 || os.Args[2] != "read") {
		log.Fatal("usage: image-check ENDPOINT [read]")
	}
	if err := check(os.Args[1]); err != nil {
		log.Fatal(err)
	}
	fmt.Println("Location Server value verified")
}
