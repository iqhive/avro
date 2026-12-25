package avro

import (
	"fmt"
	"math/big"
	"slices"
	"sync"
	"time"

	"github.com/modern-go/reflect2"
)

// TypeResolver resolves types by name.
type TypeResolver struct {
	names   sync.Map // map[string]reflect2.Type
	types   sync.Map // map[int][]string
	typesMu sync.Mutex
}

// NewTypeResolver creates a new type resolver with all primitive types
// registered.
func NewTypeResolver() *TypeResolver {
	r := &TypeResolver{}

	// Register basic types
	r.Register(string(Null), &null{})
	r.Register(string(Int), int8(0))
	r.Register(string(Int), int16(0))
	r.Register(string(Int), int32(0))
	r.Register(string(Int), int(0))
	r.Register(string(Long), int(0))
	r.Register(string(Long), int64(0))
	r.Register(string(Float), float32(0))
	r.Register(string(Double), float64(0))
	r.Register(string(String), "")
	r.Register(string(Bytes), []byte{})
	r.Register(string(Boolean), true)

	// Register logical types. Under a union with several of the types for a
	// time.Time or a time.Duration, the value goes to the first of them here
	// that can hold it. So the type that keeps the most of a value comes first:
	// a finer unit before a coarser one, a timestamp before a date, and one that
	// holds the instant before a local one, which holds what a clock shows.
	r.Register(string(Long)+"."+string(TimestampNanos), time.Time{})
	r.Register(string(Long)+"."+string(TimestampMicros), time.Time{})
	r.Register(string(Long)+"."+string(TimestampMillis), time.Time{})
	r.Register(string(Long)+"."+string(LocalTimestampNanos), time.Time{})
	r.Register(string(Long)+"."+string(LocalTimestampMicros), time.Time{})
	r.Register(string(Long)+"."+string(LocalTimestampMillis), time.Time{})
	r.Register(string(Int)+"."+string(Date), time.Time{})
	r.Register(string(Long)+"."+string(TimeMicros), time.Duration(0))
	r.Register(string(Int)+"."+string(TimeMillis), time.Duration(0))
	r.Register(string(Bytes)+"."+string(Decimal), big.NewRat(1, 1))
	r.Register(string(String)+"."+string(UUID), "")

	return r
}

// Register registers names to their types for resolution.
func (r *TypeResolver) Register(name string, obj any) {
	typ := reflect2.TypeOf(obj)
	rtype := typ.RType()

	r.names.Store(name, typ)

	r.typesMu.Lock()
	defer r.typesMu.Unlock()

	raw, ok := r.types.Load(rtype)
	if !ok {
		r.types.Store(rtype, []string{name})
		return
	}
	names := slices.Clone(raw.([]string))
	names = append(names, name)
	r.types.Store(rtype, names)
}

// Name gets the name for a type, or an error.
func (r *TypeResolver) Name(typ reflect2.Type) ([]string, error) {
	rtype := typ.RType()

	names, ok := r.types.Load(rtype)
	if !ok {
		return nil, fmt.Errorf("avro: unable to resolve type %s", typ.String())
	}

	return slices.Clone(names.([]string)), nil
}

// Type gets the type for a name, or an error.
func (r *TypeResolver) Type(name string) (reflect2.Type, error) {
	typ, ok := r.names.Load(name)
	if !ok {
		return nil, fmt.Errorf("avro: unable to resolve type with name %s", name)
	}

	return typ.(reflect2.Type), nil
}

// Register registers names to their types for resolution. All primitive types are pre-registered.
func Register(name string, obj any) {
	DefaultConfig.Register(name, obj)
}
