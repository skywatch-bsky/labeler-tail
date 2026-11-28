package relay

import (
	"bytes"
	"io"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/events"
)

func fixture(t *testing.T, name, kind string) *bytes.Reader {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name + ".bin")
	if err != nil {
		t.Fatal(err)
	}
	r := bytes.NewReader(data)
	var h events.EventHeader
	if err := h.UnmarshalCBOR(r); err != nil {
		t.Fatal(err)
	}
	op := int64(1)
	if name == "error" {
		op = -1
	}
	if h.Op != op || h.MsgType != kind {
		t.Fatalf("header: %+v", h)
	}
	return r
}
func expectedLabels() Labels {
	exp := "2027-01-01T00:00:00Z"
	neg := true
	return Labels{Seq: 42, Src: "did:plc:fixture", UpstreamSeq: 17, Labels: []*comatproto.LabelDefs_Label{
		{Src: "did:plc:fixture", Uri: "at://did:plc:subject/app.bsky.feed.post/one", Val: "spam", Cts: "2026-11-28T00:00:00Z", Exp: &exp},
		{Src: "did:plc:fixture", Uri: "did:plc:subject", Val: "spam", Cts: "2026-11-28T00:01:00Z", Neg: &neg},
	}}
}
func TestFixtureDecodeLabels(t *testing.T) {
	for _, name := range []string{"labels", "labels-empty"} {
		t.Run(name, func(t *testing.T) {
			r := fixture(t, name, "#labels")
			var got Labels
			if err := got.UnmarshalCBOR(r); err != nil {
				t.Fatal(err)
			}
			want := expectedLabels()
			if name == "labels-empty" {
				want = Labels{Seq: 43, Src: "did:plc:fixture", UpstreamSeq: 18, Labels: []*comatproto.LabelDefs_Label{}}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
			if r.Len() != 0 {
				t.Fatal("body not fully consumed")
			}
		})
	}
}
func TestFixtureDecodeService(t *testing.T) {
	r := fixture(t, "service", "#service")
	var got Service
	if err := got.UnmarshalCBOR(r); err != nil {
		t.Fatal(err)
	}
	want := Service{Seq: 44, Src: "did:plc:fixture", Op: "update", Collection: "app.bsky.labeler.service"}
	if got != want || r.Len() != 0 {
		t.Fatalf("got %+v, unread %d", got, r.Len())
	}
}
func TestServiceFixtureRecordKeyIgnored(t *testing.T) { TestFixtureDecodeService(t) }
func TestFixtureDecodeInfo(t *testing.T) {
	for _, name := range []string{"info", "info-no-message"} {
		t.Run(name, func(t *testing.T) {
			r := fixture(t, name, "#info")
			var got Info
			if err := got.UnmarshalCBOR(r); err != nil {
				t.Fatal(err)
			}
			if got.Name != "OutdatedCursor" || r.Len() != 0 {
				t.Fatal(got)
			}
			if name == "info" {
				if got.Message == nil || *got.Message != "cursor predates retained history" {
					t.Fatal(got)
				}
			} else if got.Message != nil {
				t.Fatal(got)
			}
		})
	}
}
func TestFixtureDecodeErrorFrame(t *testing.T) {
	r := fixture(t, "error", "")
	var got events.ErrorFrame
	if err := got.UnmarshalCBOR(r); err != nil {
		t.Fatal(err)
	}
	if got.Error != "FutureCursor" || got.Message != "cursor is ahead of relay head" || r.Len() != 0 {
		t.Fatal(got)
	}
}
func TestUnknownMapKeySkipped(t *testing.T) {
	// An unknown nested map/array precedes a known field, with a second CBOR
	// object after the body to detect accidentally consuming the next object.
	data := []byte{0xa2, 0x61, 'x', 0xa1, 0x61, 'y', 0x82, 0x01, 0xf5, 0x64, 'n', 'a', 'm', 'e', 0x61, 'n', 0x01}
	r := bytes.NewReader(data)
	var got Info
	if err := got.UnmarshalCBOR(r); err != nil {
		t.Fatal(err)
	}
	if got.Name != "n" || r.Len() != 1 {
		t.Fatalf("got %+v, unread %d", got, r.Len())
	}
}

type cborValue interface {
	MarshalCBOR(io.Writer) error
	UnmarshalCBOR(io.Reader) error
}

func TestRoundTripAllTypes(t *testing.T) {
	empty := ""
	message := "hello"
	labels := expectedLabels()
	cases := []struct {
		value  cborValue
		fresh  func() cborValue
		fields byte
	}{
		{&labels, func() cborValue { return new(Labels) }, 4},
		{&Labels{Seq: math.MinInt64, UpstreamSeq: math.MaxInt64, Labels: []*comatproto.LabelDefs_Label{}}, func() cborValue { return new(Labels) }, 4},
		{&Service{Seq: -1, Src: "did:plc:test", Op: "delete"}, func() cborValue { return new(Service) }, 3},
		{&Service{Collection: "app.bsky.labeler.service"}, func() cborValue { return new(Service) }, 4},
		{&Info{Name: "name"}, func() cborValue { return new(Info) }, 1},
		{&Info{Name: "name", Message: &empty}, func() cborValue { return new(Info) }, 2},
		{&Info{Name: "name", Message: &message}, func() cborValue { return new(Info) }, 2},
	}
	for _, tc := range cases {
		var buf bytes.Buffer
		if err := tc.value.MarshalCBOR(&buf); err != nil {
			t.Fatal(err)
		}
		if buf.Bytes()[0] != 0xa0+tc.fields {
			t.Fatal("wrong map field count")
		}
		got := tc.fresh()
		if err := got.UnmarshalCBOR(&buf); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, tc.value) {
			t.Fatalf("got %+v want %+v", got, tc.value)
		}
	}
}
func TestRequiredFields(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fields []string
		values [][]byte
		fresh  func() cborValue
		want   cborValue
	}{
		{
			name: "labels", fields: []string{"seq", "src", "upstreamSeq", "labels"},
			values: [][]byte{{0x00}, {0x60}, {0x00}, {0x80}},
			fresh: func() cborValue {
				return &Labels{Seq: 99, Src: "old", UpstreamSeq: 99, Labels: expectedLabels().Labels}
			},
			want: &Labels{Labels: []*comatproto.LabelDefs_Label{}},
		},
		{
			name: "service", fields: []string{"seq", "src", "op"},
			values: [][]byte{{0x00}, {0x60}, {0x60}},
			fresh:  func() cborValue { return &Service{Seq: 99, Src: "old", Op: "old", Collection: "old"} },
			want:   &Service{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encode := func(omit int, replace int, value []byte) []byte {
				count := len(tc.fields)
				if omit >= 0 {
					count--
				}
				data := []byte{0xa0 + byte(count)}
				for i, field := range tc.fields {
					if i == omit {
						continue
					}
					data = append(data, 0x60+byte(len(field)))
					data = append(data, field...)
					if i == replace {
						data = append(data, value...)
					} else {
						data = append(data, tc.values[i]...)
					}
				}
				return data
			}
			t.Run("explicit zero and empty values", func(t *testing.T) {
				got := tc.fresh()
				r := bytes.NewReader(append(encode(-1, -1, nil), 0x01))
				if err := got.UnmarshalCBOR(r); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got, tc.want) || r.Len() != 1 {
					t.Fatalf("got %+v, want %+v; unread %d", got, tc.want, r.Len())
				}
			})
			for i, field := range tc.fields {
				t.Run("missing "+field, func(t *testing.T) {
					err := tc.fresh().UnmarshalCBOR(bytes.NewReader(encode(i, -1, nil)))
					if err == nil || !strings.Contains(err.Error(), "missing required field "+field) {
						t.Fatalf("got %v, want missing field %s", err, field)
					}
				})
				for _, malformed := range []struct {
					name  string
					value []byte
				}{
					{"null", []byte{0xf6}},
					{"wrong type", []byte{0xf5}},
					{"truncated", nil},
				} {
					t.Run(field+" "+malformed.name, func(t *testing.T) {
						err := tc.fresh().UnmarshalCBOR(bytes.NewReader(encode(-1, i, malformed.value)))
						if err == nil || strings.Contains(err.Error(), "missing required field") {
							t.Fatalf("got %v, want malformed value error", err)
						}
					})
				}
			}
			t.Run("empty map", func(t *testing.T) {
				if err := tc.fresh().UnmarshalCBOR(bytes.NewReader([]byte{0xa0})); err == nil {
					t.Fatal("accepted empty map")
				}
			})
		})
	}
}

func TestMalformedInputFails(t *testing.T) {
	for _, fresh := range []func() cborValue{func() cborValue { return new(Labels) }, func() cborValue { return new(Service) }, func() cborValue { return new(Info) }} {
		for _, data := range [][]byte{nil, {0xa1}, {0x01}, {0xa1, 0x01, 0x01}} {
			if err := fresh().UnmarshalCBOR(bytes.NewReader(data)); err == nil {
				t.Fatalf("accepted %x", data)
			}
		}
	}
	cases := []struct {
		value cborValue
		data  []byte
	}{
		{new(Labels), []byte{0xa1, 0x63, 's', 'e', 'q', 0x61, 'x'}},
		{new(Labels), []byte{0xa1, 0x66, 'l', 'a', 'b', 'e', 'l', 's', 0x01}},
		{new(Service), []byte{0xa1, 0x62, 'o', 'p', 0x01}},
		{new(Info), []byte{0xa1, 0x64, 'n', 'a', 'm', 'e', 0x01}},
	}
	for _, tc := range cases {
		if err := tc.value.UnmarshalCBOR(bytes.NewReader(tc.data)); err == nil {
			t.Fatalf("accepted %x", tc.data)
		}
	}
	for _, name := range []string{"labels", "service", "info"} {
		data, err := os.ReadFile("testdata/" + name + ".bin")
		if err != nil {
			t.Fatal(err)
		}
		for n := 0; n < len(data); n++ {
			r := bytes.NewReader(data[:n])
			var h events.EventHeader
			if h.UnmarshalCBOR(r) != nil {
				continue
			}
			var value cborValue
			switch name {
			case "labels":
				value = new(Labels)
			case "service":
				value = new(Service)
			default:
				value = new(Info)
			}
			if value.UnmarshalCBOR(r) == nil {
				t.Fatalf("accepted truncated %s at %d", name, n)
			}
		}
	}
}
