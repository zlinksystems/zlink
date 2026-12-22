package store

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"testing"
)

// goldenFile is the file that the provider tests of the other languages read.
const goldenFile = "../../../runtime/wire/golden/location-store-etcd-v1.json"

type hexBytes []byte

func (b *hexBytes) UnmarshalText(text []byte) (err error) {
	*b, err = hex.DecodeString(string(text))
	return err
}

type golden struct {
	KeyVectors []struct {
		Name         string
		Namespace    string
		FrameworkKey hexBytes `json:"frameworkKeyHex"`
		MetadataKey  hexBytes `json:"metadataKeyHex"`
		PayloadKey   hexBytes `json:"payloadKeyHex"`
		ClockKey     hexBytes `json:"clockKeyHex"`
	}
	MetadataVectors []struct {
		Name          string
		ExpiresAtMs   string
		HasExpiry     bool
		PayloadLength uint32
		Metadata      hexBytes `json:"metadataHex"`
	}
	ClockVectors []struct {
		Value string
		Hex   hexBytes
	}
	CorruptRecords []struct {
		Name     string
		Metadata *hexBytes `json:"metadataHex"`
		Clock    *hexBytes `json:"clockHex"`
	}
}

func readGolden(t *testing.T) golden {
	t.Helper()
	content, err := os.ReadFile(goldenFile)
	if err != nil {
		t.Fatalf("%v\nrun bash scripts/wire/fetch-wire.sh", err)
	}
	var vectors golden
	if err := json.Unmarshal(content, &vectors); err != nil {
		t.Fatal(err)
	}
	if len(vectors.KeyVectors) == 0 || len(vectors.MetadataVectors) == 0 || len(vectors.ClockVectors) == 0 || len(vectors.CorruptRecords) == 0 {
		t.Fatal("the golden file has no vectors")
	}
	return vectors
}

func number(t *testing.T, text string) int64 {
	t.Helper()
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// encodeMetadata writes what a provider writes. The server only reads metadata.
func encodeMetadata(m metadata) string {
	flags := byte(0)
	if m.expires {
		flags = flagExpiry
	}
	value := binary.BigEndian.AppendUint64([]byte{metadataFormat, flags}, uint64(m.expiresAtMs))
	return string(binary.BigEndian.AppendUint32(value, m.payloadLength))
}

func TestKeysMatchTheGoldenFile(t *testing.T) {
	for _, vector := range readGolden(t).KeyVectors {
		keys := keysOf(vector.Namespace)
		if got := keys.metadata + string(vector.FrameworkKey); got != string(vector.MetadataKey) {
			t.Errorf("%s: metadata key %x", vector.Name, got)
		}
		if got := keys.payload + string(vector.FrameworkKey); got != string(vector.PayloadKey) {
			t.Errorf("%s: payload key %x", vector.Name, got)
		}
		if keys.clock != string(vector.ClockKey) {
			t.Errorf("%s: clock key %x", vector.Name, keys.clock)
		}
	}
}

func TestMetadataMatchesTheGoldenFile(t *testing.T) {
	for _, vector := range readGolden(t).MetadataVectors {
		want := metadata{vector.HasExpiry, number(t, vector.ExpiresAtMs), vector.PayloadLength}
		if got, err := decodeMetadata(vector.Metadata); err != nil || got != want {
			t.Errorf("%s: decoded %+v, %v", vector.Name, got, err)
		}
		if got := encodeMetadata(want); got != string(vector.Metadata) {
			t.Errorf("%s: encoded %x", vector.Name, got)
		}
	}
}

func TestClockMatchesTheGoldenFile(t *testing.T) {
	for _, vector := range readGolden(t).ClockVectors {
		value := number(t, vector.Value)
		if got, err := encodeClock(value); err != nil || got != string(vector.Hex) {
			t.Errorf("%d: encoded %x, %v", value, got, err)
		}
		if got, err := decodeClock(vector.Hex); err != nil || got != value {
			t.Errorf("%d: decoded %d, %v", value, got, err)
		}
	}
}

func TestDamagedGoldenValuesAreRejected(t *testing.T) {
	// The other record vectors have valid metadata and a payload that does not fit it.
	damaged := map[string]bool{"expiry-above-cap": true, "expiry-uint64-max": true, "unknown-format-tag": true, "unused-flag-bit": true}
	clocks := 0
	for _, vector := range readGolden(t).CorruptRecords {
		if vector.Clock != nil {
			clocks++
			if _, err := decodeClock(*vector.Clock); !errors.Is(err, errClockLost) {
				t.Errorf("%s: %v", vector.Name, err)
			}
		}
		if vector.Metadata != nil {
			if _, err := decodeMetadata(*vector.Metadata); (err != nil) != damaged[vector.Name] {
				t.Errorf("%s: %v", vector.Name, err)
			}
			delete(damaged, vector.Name)
		}
	}
	if clocks == 0 || len(damaged) > 0 {
		t.Errorf("the golden file has %d damaged clocks and lacks %v", clocks, damaged)
	}
}

func TestStoreTimeHasAnUpperLimit(t *testing.T) {
	for _, value := range []int64{-1, maxTimeMs + 1} {
		if _, err := encodeClock(value); err == nil {
			t.Errorf("encoded %d", value)
		}
	}
}
