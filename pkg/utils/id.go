package utils

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// GenerateID generates a unique ID
func GenerateID(prefix string) string {
	b := make([]byte, 8)
	rand.Read(b)
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b))
}

// GenerateRequestID generates a request ID
func GenerateRequestID() string {
	return GenerateID("req")
}

// GenerateEventID generates an event ID
func GenerateEventID() string {
	return GenerateID("evt")
}

// GenerateStreamID generates a stream ID
func GenerateStreamID() string {
	return GenerateID("stream")
}

// GenerateConsumerID generates a consumer ID
func GenerateConsumerID() string {
	return GenerateID("consumer")
}