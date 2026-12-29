package protobuf

import (
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func field(name string, number int32, kind descriptorpb.FieldDescriptorProto_Type, typeName string) *descriptorpb.FieldDescriptorProto {
	f := &descriptorpb.FieldDescriptorProto{Name: &name, Number: &number, Type: &kind, Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()}
	if typeName != "" {
		f.TypeName = &typeName
	}
	return f
}

const (
	str = descriptorpb.FieldDescriptorProto_TYPE_STRING
	i64 = descriptorpb.FieldDescriptorProto_TYPE_INT64
	msg = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
)

// shopFile describes: message Order { string order_id = 1; int64 cents = 2;
// google.protobuf.Timestamp placed_at = 3; Order parent = 4; message Line {} }
func shopFile() *descriptorpb.FileDescriptorProto {
	return &descriptorpb.FileDescriptorProto{
		Name: proto.String("shop.proto"), Package: proto.String("shop.v1"), Syntax: proto.String("proto3"),
		Dependency: []string{"google/protobuf/timestamp.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Order"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("order_id", 1, str, ""), field("cents", 2, i64, ""),
				field("placed_at", 3, msg, ".google.protobuf.Timestamp"), field("parent", 4, msg, ".shop.v1.Order"),
			},
			NestedType: []*descriptorpb.DescriptorProto{{Name: proto.String("Line")}},
		}},
	}
}

func timestampFile() *descriptorpb.FileDescriptorProto {
	return protodesc.ToFileDescriptorProto(timestamppb.File_google_protobuf_timestamp_proto)
}

func write(t *testing.T, files ...*descriptorpb.FileDescriptorProto) string {
	t.Helper()
	data, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: files})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "events.binpb")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func shop(t *testing.T) *Decoder {
	t.Helper()
	d, err := Load([]string{write(t, timestampFile(), shopFile())})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func text(b []byte, number protowire.Number, value string) []byte {
	return protowire.AppendString(protowire.AppendTag(b, number, protowire.BytesType), value)
}

func TestDecode(t *testing.T) {
	d := shop(t)
	if d.Count() != 2 {
		t.Errorf("count = %d, want Order and Line", d.Count())
	}
	placed, _ := proto.Marshal(&timestamppb.Timestamp{Seconds: 1767225600})
	payload := text(text(nil, 1, "o-1"), 3, string(placed))
	got, unknown, err := d.Decode("shop.v1.Order", payload)
	want := `{
  "order_id": "o-1",
  "cents": "0",
  "placed_at": "2026-01-01T00:00:00Z"
}`
	if err != nil || unknown || got != want {
		t.Errorf("got %s (unknown=%v, %v)\nwant %s", got, unknown, err, want)
	}

	// A field added after the definition was compiled, also inside another message.
	for name, payload := range map[string][]byte{"top": text(nil, 99, "new"), "nested": text(nil, 4, string(text(nil, 99, "new")))} {
		if _, unknown, err := d.Decode("shop.v1.Order", payload); err != nil || !unknown {
			t.Errorf("%s: unknown = %v (%v), want the new field noticed", name, unknown, err)
		}
	}
}

func TestDecodeRefuses(t *testing.T) {
	d := shop(t)
	for _, name := range []string{"", "shop.v1.Missing", "shop.v1", "shop.v1.Order.cents", "not a name!"} {
		if _, _, err := d.Decode(name, nil); !errors.Is(err, ErrUnknownType) {
			t.Errorf("type %q: error = %v, want ErrUnknownType", name, err)
		}
	}
	deep := []byte{}
	for range maxDepth + 50 {
		deep = text(nil, 4, string(deep))
	}
	for name, payload := range map[string][]byte{"cut short": {0x0a, 0x05, 'a'}, "invalid text": text(nil, 1, "\xff"), "too deep": deep} {
		if _, _, err := d.Decode("shop.v1.Order", payload); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestDecodeSurvivesRandomBytes(t *testing.T) {
	d := shop(t)
	random := rand.New(rand.NewPCG(1, 2))
	for range 50_000 {
		payload := make([]byte, random.IntN(40))
		for i := range payload {
			payload[i] = byte(random.IntN(256))
		}
		_, _, _ = d.Decode("shop.v1.Order", payload) // must not panic
	}
}

func TestLoad(t *testing.T) {
	if d, err := Load(nil); err != nil || d.Count() != 0 {
		t.Errorf("no files: %v", err)
	}
	// Two services' files often share imports.
	other := &descriptorpb.FileDescriptorProto{Name: proto.String("other.proto"), Package: proto.String("other"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Thing")}}}
	if d, err := Load([]string{write(t, timestampFile(), shopFile()), write(t, timestampFile(), other)}); err != nil || d.Count() != 3 {
		t.Errorf("shared import: %v", err)
	}

	changed := shopFile()
	changed.MessageType[0].Field = changed.MessageType[0].Field[:1]
	garbage := filepath.Join(t.TempDir(), "events.proto")
	if err := os.WriteFile(garbage, []byte(`syntax = "proto3";`), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		paths []string
		want  string
	}{
		"missing file":       {[]string{"nope.binpb"}, "nope.binpb"},
		"a .proto file":      {[]string{garbage}, "not a descriptor file"},
		"without imports":    {[]string{write(t, shopFile())}, "--include_imports"},
		"different versions": {[]string{write(t, timestampFile(), shopFile()), write(t, timestampFile(), changed)}, "different version of shop.proto"},
	} {
		if _, err := Load(tt.paths); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: error = %v, want it to mention %q", name, err, tt.want)
		}
	}
}
