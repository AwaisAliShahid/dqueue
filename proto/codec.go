// Package proto provides the gRPC service definitions for DQueue's Raft protocol.
//
// This package uses a JSON codec instead of protobuf, allowing the service to
// work without a protoc build step. The .proto file is kept for documentation
// and future migration if protobuf encoding is needed.
package proto

import (
	"encoding/json"

	"google.golang.org/grpc/encoding"
)

func init() {
	// Register a JSON codec that replaces the default "proto" codec.
	// This allows our plain Go structs to be used with gRPC without
	// implementing the proto.Message interface.
	encoding.RegisterCodec(JSONCodec{})
}

// JSONCodec is a gRPC codec that uses JSON for serialization.
// Named "proto" to override the default protobuf codec.
type JSONCodec struct{}

func (JSONCodec) Marshal(v interface{}) ([]byte, error) {
	return json.Marshal(v)
}

func (JSONCodec) Unmarshal(data []byte, v interface{}) error {
	return json.Unmarshal(data, v)
}

// Name returns "proto" to override the default gRPC protobuf codec.
func (JSONCodec) Name() string {
	return "proto"
}
