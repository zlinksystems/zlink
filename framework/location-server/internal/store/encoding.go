package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
)

// The key and value bytes of etcd spec §3. The provider of every language shares this format.
const (
	maxTimeMs       = 9_223_372_036_854
	maxPayloadBytes = 1 << 20

	clockBytes     = 8
	storeIDBytes   = 16
	metadataBytes  = 14
	metadataFormat = 1
	flagExpiry     = 1
)

// Framework keys of the numbers that the Framework issues next (Location Store SPI §8).
const (
	generationFloorKey = "zlink:v12:generation-floor"
	ownerCounterKey    = "zlink:v11:owner-counter"
)

var errMetadata = errors.New("record metadata is not in the known format")

type keys struct {
	namespace string // prefix of every key of the namespace
	metadata  string // prefix of the metadata keys
	payload   string // prefix of the payload keys
	clock     string
	storeID   string
}

func keysOf(namespace string) keys {
	prefix := config.NamespacePrefix(namespace)
	return keys{
		namespace: prefix,
		metadata:  prefix + "m\x00",
		payload:   prefix + "p\x00",
		clock:     prefix + "c",
		storeID:   prefix + "i",
	}
}

func encodeClock(ms int64) (string, error) {
	if ms < 0 || ms > maxTimeMs {
		return "", fmt.Errorf("time %d ms is outside the range of the Store format", ms)
	}
	return string(binary.BigEndian.AppendUint64(nil, uint64(ms))), nil
}

func decodeClock(value []byte) (int64, error) {
	if len(value) != clockBytes || binary.BigEndian.Uint64(value) > maxTimeMs {
		return 0, fmt.Errorf("%w: the Store time is damaged", ErrLost)
	}
	return int64(binary.BigEndian.Uint64(value)), nil
}

// encodeCounter returns the payload of a number. 0 is not a number the Framework may read.
func encodeCounter(value int64) (string, error) {
	if value < 1 {
		return "", fmt.Errorf("%d cannot be a first number", value)
	}
	return strconv.FormatInt(value, 10), nil
}

type metadata struct {
	expires       bool
	expiresAtMs   int64
	payloadLength uint32
}

func decodeMetadata(value []byte) (metadata, error) {
	if len(value) != metadataBytes || value[0] != metadataFormat || value[1]&^flagExpiry != 0 {
		return metadata{}, errMetadata
	}
	expires := value[1] == flagExpiry
	expiresAtMs := binary.BigEndian.Uint64(value[2:10])
	payloadLength := binary.BigEndian.Uint32(value[10:])
	if expiresAtMs > maxTimeMs || (!expires && expiresAtMs != 0) || payloadLength > maxPayloadBytes {
		return metadata{}, errMetadata
	}
	return metadata{expires: expires, expiresAtMs: int64(expiresAtMs), payloadLength: payloadLength}, nil
}

func encodeMetadata(m metadata) string {
	flags := byte(0)
	if m.expires {
		flags = flagExpiry
	}
	value := binary.BigEndian.AppendUint64([]byte{metadataFormat, flags}, uint64(m.expiresAtMs))
	return string(binary.BigEndian.AppendUint32(value, m.payloadLength))
}
