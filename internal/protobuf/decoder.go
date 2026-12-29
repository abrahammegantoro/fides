// Package protobuf turns Protobuf payloads into readable JSON, using compiled
// .proto definitions that are loaded when Fides starts.
package protobuf

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protopath"
	"google.golang.org/protobuf/reflect/protorange"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// maxDepth stops a hostile payload from producing endless nesting.
const maxDepth = 100

// ErrUnknownType means no loaded definition describes the message.
var ErrUnknownType = errors.New("message type is not in the loaded definitions")

// Decoder decodes the message types it has definitions for.
type Decoder struct {
	files *protoregistry.Files
	types *dynamicpb.Types
	count int
}

// Load reads descriptor files made with:
//
//	protoc --include_imports --descriptor_set_out=events.binpb events.proto
func Load(paths []string) (*Decoder, error) {
	merged := &descriptorpb.FileDescriptorSet{}
	seen := map[string]*descriptorpb.FileDescriptorProto{}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var set descriptorpb.FileDescriptorSet
		if err := proto.Unmarshal(data, &set); err != nil || len(set.File) == 0 {
			return nil, fmt.Errorf("%s is not a descriptor file; make one with protoc --include_imports --descriptor_set_out", path)
		}
		for _, file := range set.File {
			file.SourceCodeInfo = nil // comments, which may differ between files
			if earlier, ok := seen[file.GetName()]; ok {
				if !proto.Equal(earlier, file) {
					return nil, fmt.Errorf("%s has a different version of %s from an earlier descriptor file", path, file.GetName())
				}
				continue
			}
			seen[file.GetName()] = file
			merged.File = append(merged.File, file)
		}
	}
	files, err := protodesc.NewFiles(merged)
	if err != nil {
		return nil, fmt.Errorf("read Protobuf definitions (were they made with --include_imports?): %w", err)
	}
	d := &Decoder{files: files, types: dynamicpb.NewTypes(files)}
	files.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		if file.Package() != "google.protobuf" {
			d.count += countMessages(file.Messages())
		}
		return true
	})
	return d, nil
}

func countMessages(messages protoreflect.MessageDescriptors) int {
	n := 0
	for i := range messages.Len() {
		if m := messages.Get(i); !m.IsMapEntry() {
			n += 1 + countMessages(m.Messages())
		}
	}
	return n
}

// Count returns how many message types can be decoded.
func (d *Decoder) Count() int { return d.count }

// Decode returns the payload as indented JSON with the field names from the
// .proto file. unknown is true when the payload has fields that the loaded
// definition doesn't, which usually means the definition is out of date.
func (d *Decoder) Decode(messageType string, payload []byte) (text string, unknown bool, err error) {
	found, err := d.files.FindDescriptorByName(protoreflect.FullName(messageType))
	descriptor, ok := found.(protoreflect.MessageDescriptor)
	if err != nil || !ok {
		return "", false, ErrUnknownType
	}
	message := dynamicpb.NewMessage(descriptor)
	if err := (proto.UnmarshalOptions{Resolver: d.types, RecursionLimit: maxDepth}).Unmarshal(payload, message); err != nil {
		return "", false, err
	}
	encoded, err := protojson.MarshalOptions{UseProtoNames: true, EmitDefaultValues: true, Resolver: d.types}.Marshal(message)
	if err != nil {
		return "", false, err
	}
	// protojson varies its spacing on purpose, so set it here.
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, encoded, "", "  "); err != nil {
		return "", false, err
	}
	return pretty.String(), hasUnknownFields(message), nil
}

func hasUnknownFields(message proto.Message) bool {
	found := false
	_ = protorange.Range(message.ProtoReflect(), func(p protopath.Values) error {
		if m, ok := p.Index(-1).Value.Interface().(protoreflect.Message); ok && len(m.GetUnknown()) > 0 {
			found = true
			return protorange.Terminate
		}
		return nil
	})
	return found
}
