package avro

import (
	"fmt"
	"unsafe"

	"github.com/modern-go/reflect2"
)

func createDefaultDecoder(d *decoderContext, field *Field, typ reflect2.Type) ValDecoder {
	key := fieldKey{field: field, rtype: typ.RType()}
	if dec, ok := d.defaults[key]; ok {
		return dec
	}
	cfg := d.cfg
	fn := func(def any) ([]byte, error) {
		defaultType := reflect2.TypeOf(def)
		if defaultType == nil {
			defaultType = reflect2.TypeOf((*null)(nil))
		}
		defaultEncoder := encoderOfType(newEncoderContext(cfg), field.Type(), defaultType)
		if defaultType.LikePtr() {
			defaultEncoder = &onePtrEncoder{defaultEncoder}
		}
		w := cfg.borrowWriter()
		defer cfg.returnWriter(w)

		defaultEncoder.Encode(reflect2.PtrOf(def), w)
		if w.Error != nil {
			return nil, w.Error
		}
		b := w.Buffer()
		data := make([]byte, len(b))
		copy(data, b)

		return data, nil
	}

	var (
		b   []byte
		err error
	)
	if cfg.typeConverters.HasAny() {
		// The field keeps the bytes of its default for every Config. What type
		// converters make of it is for theirs alone.
		b, err = fn(field.Default())
	} else {
		b, err = field.encodeDefault(fn)
	}
	if err != nil {
		return &errorDecoder{err: fmt.Errorf("decode default: %w", err)}
	}
	dec := &defaultDecoder{
		data:    b,
		decoder: decoderOfType(d, field.Type(), typ),
	}
	d.defaults[key] = dec
	return dec
}

type defaultDecoder struct {
	data    []byte
	decoder ValDecoder
}

// Decode implements ValDecoder.
func (d *defaultDecoder) Decode(ptr unsafe.Pointer, r *Reader) {
	rr := r.cfg.borrowReader(d.data)
	defer r.cfg.returnReader(rr)

	d.decoder.Decode(ptr, rr)
	if rr.Error != nil && r.Error == nil {
		r.Error = fmt.Errorf("decode default: %w", rr.Error)
	}
}

var _ ValDecoder = &defaultDecoder{}
