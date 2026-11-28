// pattern: Imperative Shell
package consumer

import (
	"fmt"
	"io"
	"math"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	cbg "github.com/whyrusleeping/cbor-gen"
)

const maxCBORLength = 8192

func decodeDirectLabels(r io.Reader) (seq int64, labels []*comatproto.LabelDefs_Label, err error) {
	cr := cbg.NewCborReader(r)
	defer func() {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
	}()
	major, count, err := cr.ReadHeader()
	if err != nil {
		return 0, nil, err
	}
	if major != cbg.MajMap {
		return 0, nil, fmt.Errorf("expected cbor map, got major type %d", major)
	}
	if count > maxCBORLength {
		return 0, nil, fmt.Errorf("cbor map exceeds %d entries", maxCBORLength)
	}
	var seqSeen, labelsSeen bool
	for i := uint64(0); i < count; i++ {
		key, err := cbg.ReadString(cr)
		if err != nil {
			return 0, nil, err
		}
		switch key {
		case "seq":
			seq, err = readDirectInt(cr)
			if err != nil {
				return 0, nil, fmt.Errorf("decode seq: %w", err)
			}
			seqSeen = true
		case "labels":
			major, length, err := cr.ReadHeader()
			if err != nil {
				return 0, nil, err
			}
			if major != cbg.MajArray || length > maxCBORLength {
				return 0, nil, fmt.Errorf("invalid labels array")
			}
			labels = make([]*comatproto.LabelDefs_Label, int(length))
			for j := range labels {
				labels[j] = new(comatproto.LabelDefs_Label)
				if err := labels[j].UnmarshalCBOR(cr); err != nil {
					return 0, nil, fmt.Errorf("decode labels: %w", err)
				}
			}
			labelsSeen = true
		default:
			if err := new(cbg.Deferred).UnmarshalCBOR(cr); err != nil {
				return 0, nil, err
			}
		}
	}
	if !seqSeen {
		return 0, nil, fmt.Errorf("missing required field seq")
	}
	if !labelsSeen {
		return 0, nil, fmt.Errorf("missing required field labels")
	}
	return seq, labels, nil
}

func readDirectInt(r *cbg.CborReader) (int64, error) {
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
	default:
		return 0, fmt.Errorf("expected cbor integer, got major type %d", major)
	}
}
