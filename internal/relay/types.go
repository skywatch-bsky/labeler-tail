// pattern: Imperative Shell
package relay

import (
	"fmt"
	"io"
	"math"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	cbg "github.com/whyrusleeping/cbor-gen"
)

type Labels struct {
	Seq         int64                         `cborgen:"seq"`
	Src         string                        `cborgen:"src"`
	UpstreamSeq int64                         `cborgen:"upstreamSeq"`
	Labels      []*comatproto.LabelDefs_Label `cborgen:"labels"`
}

// Service deliberately omits record: this consumer only needs stream progress.
type Service struct {
	Seq        int64  `cborgen:"seq"`
	Src        string `cborgen:"src"`
	Op         string `cborgen:"op"`
	Collection string `cborgen:"collection,omitempty"`
}

type Info struct {
	Name    string  `cborgen:"name"`
	Message *string `cborgen:"message,omitempty"`
}

type ResolvedLabeler struct {
	DID, Endpoint   string
	LastUpstreamSeq *int64
}

const maxCBORLength = 8192

func writeText(w *cbg.CborWriter, value string) error {
	if len(value) > maxCBORLength {
		return fmt.Errorf("cbor string exceeds %d bytes", maxCBORLength)
	}
	if err := w.WriteMajorTypeHeader(cbg.MajTextString, uint64(len(value))); err != nil {
		return err
	}
	_, err := w.WriteString(value)
	return err
}

func writeInt(w *cbg.CborWriter, value int64) error {
	if value >= 0 {
		return w.WriteMajorTypeHeader(cbg.MajUnsignedInt, uint64(value))
	}
	return w.WriteMajorTypeHeader(cbg.MajNegativeInt, uint64(-(value + 1)))
}

func readInt(r *cbg.CborReader) (int64, error) {
	major, value, err := r.ReadHeader()
	if err != nil {
		return 0, err
	}
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("cbor integer overflows int64")
	}
	switch major {
	case cbg.MajUnsignedInt:
		return int64(value), nil
	case cbg.MajNegativeInt:
		return -1 - int64(value), nil
	}
	return 0, fmt.Errorf("expected cbor integer, got major type %d", major)
}

// readMap consumes exactly one object, leaving any following frame untouched.
func readMap(r io.Reader, field func(*cbg.CborReader, string) (bool, error)) (err error) {
	cr := cbg.NewCborReader(r)
	defer func() {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
	}()
	major, count, err := cr.ReadHeader()
	if err != nil {
		return err
	}
	if major != cbg.MajMap {
		return fmt.Errorf("expected cbor map, got major type %d", major)
	}
	if count > maxCBORLength {
		return fmt.Errorf("cbor map exceeds %d entries", maxCBORLength)
	}
	for i := uint64(0); i < count; i++ {
		key, err := cbg.ReadString(cr)
		if err != nil {
			return err
		}
		known, err := field(cr, key)
		if err != nil {
			return fmt.Errorf("decode %s: %w", key, err)
		}
		if !known {
			if err := new(cbg.Deferred).UnmarshalCBOR(cr); err != nil {
				return err
			}
		}
	}
	return nil
}

func (t *Labels) MarshalCBOR(w io.Writer) error {
	if t == nil {
		_, err := w.Write(cbg.CborNull)
		return err
	}
	cw := cbg.NewCborWriter(w)
	if err := cw.WriteMajorTypeHeader(cbg.MajMap, 4); err != nil {
		return err
	}
	if err := writeText(cw, "seq"); err != nil {
		return err
	}
	if err := writeInt(cw, t.Seq); err != nil {
		return err
	}
	if err := writeText(cw, "src"); err != nil {
		return err
	}
	if err := writeText(cw, t.Src); err != nil {
		return err
	}
	if err := writeText(cw, "upstreamSeq"); err != nil {
		return err
	}
	if err := writeInt(cw, t.UpstreamSeq); err != nil {
		return err
	}
	if err := writeText(cw, "labels"); err != nil {
		return err
	}
	if len(t.Labels) > maxCBORLength {
		return fmt.Errorf("cbor labels exceeds %d entries", maxCBORLength)
	}
	if err := cw.WriteMajorTypeHeader(cbg.MajArray, uint64(len(t.Labels))); err != nil {
		return err
	}
	for _, label := range t.Labels {
		if err := label.MarshalCBOR(cw); err != nil {
			return err
		}
	}
	return nil
}

func (t *Labels) UnmarshalCBOR(r io.Reader) error {
	*t = Labels{}
	var seen [4]bool
	err := readMap(r, func(cr *cbg.CborReader, key string) (bool, error) {
		var err error
		switch key {
		case "seq":
			seen[0] = true
			t.Seq, err = readInt(cr)
		case "src":
			seen[1] = true
			t.Src, err = cbg.ReadString(cr)
		case "upstreamSeq":
			seen[2] = true
			t.UpstreamSeq, err = readInt(cr)
		case "labels":
			seen[3] = true
			var major byte
			var count uint64
			major, count, err = cr.ReadHeader()
			if err != nil {
				break
			}
			if major != cbg.MajArray || count > maxCBORLength {
				return true, fmt.Errorf("invalid labels array")
			}
			t.Labels = make([]*comatproto.LabelDefs_Label, int(count))
			for i := range t.Labels {
				t.Labels[i] = new(comatproto.LabelDefs_Label)
				if err = t.Labels[i].UnmarshalCBOR(cr); err != nil {
					break
				}
			}
		default:
			return false, nil
		}
		return true, err
	})
	if err != nil {
		return err
	}
	for i, field := range [...]string{"seq", "src", "upstreamSeq", "labels"} {
		if !seen[i] {
			return fmt.Errorf("missing required field %s", field)
		}
	}
	return nil
}

func (t *Service) MarshalCBOR(w io.Writer) error {
	if t == nil {
		_, err := w.Write(cbg.CborNull)
		return err
	}
	cw := cbg.NewCborWriter(w)
	count := uint64(3)
	if t.Collection != "" {
		count++
	}
	if err := cw.WriteMajorTypeHeader(cbg.MajMap, count); err != nil {
		return err
	}
	if err := writeText(cw, "seq"); err != nil {
		return err
	}
	if err := writeInt(cw, t.Seq); err != nil {
		return err
	}
	for _, field := range [][2]string{{"src", t.Src}, {"op", t.Op}} {
		if err := writeText(cw, field[0]); err != nil {
			return err
		}
		if err := writeText(cw, field[1]); err != nil {
			return err
		}
	}
	if t.Collection != "" {
		if err := writeText(cw, "collection"); err != nil {
			return err
		}
		return writeText(cw, t.Collection)
	}
	return nil
}

func (t *Service) UnmarshalCBOR(r io.Reader) error {
	*t = Service{}
	var seen [3]bool
	err := readMap(r, func(cr *cbg.CborReader, key string) (bool, error) {
		var err error
		switch key {
		case "seq":
			seen[0] = true
			t.Seq, err = readInt(cr)
		case "src":
			seen[1] = true
			t.Src, err = cbg.ReadString(cr)
		case "op":
			seen[2] = true
			t.Op, err = cbg.ReadString(cr)
		case "collection":
			t.Collection, err = cbg.ReadString(cr)
		default:
			return false, nil
		}
		return true, err
	})
	if err != nil {
		return err
	}
	for i, field := range [...]string{"seq", "src", "op"} {
		if !seen[i] {
			return fmt.Errorf("missing required field %s", field)
		}
	}
	return nil
}

func (t *Info) MarshalCBOR(w io.Writer) error {
	if t == nil {
		_, err := w.Write(cbg.CborNull)
		return err
	}
	cw := cbg.NewCborWriter(w)
	count := uint64(1)
	if t.Message != nil {
		count++
	}
	if err := cw.WriteMajorTypeHeader(cbg.MajMap, count); err != nil {
		return err
	}
	if err := writeText(cw, "name"); err != nil {
		return err
	}
	if err := writeText(cw, t.Name); err != nil {
		return err
	}
	if t.Message != nil {
		if err := writeText(cw, "message"); err != nil {
			return err
		}
		return writeText(cw, *t.Message)
	}
	return nil
}

func (t *Info) UnmarshalCBOR(r io.Reader) error {
	*t = Info{}
	return readMap(r, func(cr *cbg.CborReader, key string) (bool, error) {
		switch key {
		case "name":
			value, err := cbg.ReadString(cr)
			t.Name = value
			return true, err
		case "message":
			value, err := cbg.ReadString(cr)
			t.Message = &value
			return true, err
		default:
			return false, nil
		}
	})
}
