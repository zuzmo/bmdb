package crdt

import (
	"encoding/binary"
	"errors"
)

// A compact wire format for Op:
// 1 byte  - type length (T)
// T bytes - type string
// 2 bytes - key length (K) big-endian
// K bytes - key
// 4 bytes - value length (V) big-endian
// V bytes - value
// 1 byte  - actor length (A)
// A bytes - actor
// 8 bytes - seq (uint64 big-endian)

func MarshalOp(op Op) ([]byte, error) {
	t := []byte(op.Type)
	k := []byte(op.Key)
	v := op.Value
	a := []byte(op.Actor)

	if len(t) > 255 || len(a) > 255 || len(k) > 0xFFFF || len(v) > 0xFFFFFFFF {
		return nil, errors.New("field too large")
	}

	buf := make([]byte, 1+len(t)+2+len(k)+4+len(v)+1+len(a)+8)
	idx := 0
	buf[idx] = byte(len(t))
	idx++
	copy(buf[idx:], t)
	idx += len(t)
	binary.BigEndian.PutUint16(buf[idx:], uint16(len(k)))
	idx += 2
	copy(buf[idx:], k)
	idx += len(k)
	binary.BigEndian.PutUint32(buf[idx:], uint32(len(v)))
	idx += 4
	copy(buf[idx:], v)
	idx += len(v)
	buf[idx] = byte(len(a))
	idx++
	copy(buf[idx:], a)
	idx += len(a)
	binary.BigEndian.PutUint64(buf[idx:], op.Seq)
	idx += 8

	return buf, nil
}

func UnmarshalOp(b []byte) (Op, error) {
	var op Op
	idx := 0
	if idx >= len(b) {
		return op, errors.New("truncated")
	}
	tlen := int(b[idx])
	idx++
	if idx+tlen > len(b) {
		return op, errors.New("truncated type")
	}
	op.Type = string(b[idx : idx+tlen])
	idx += tlen
	if idx+2 > len(b) {
		return op, errors.New("truncated keylen")
	}
	klen := int(binary.BigEndian.Uint16(b[idx:]))
	idx += 2
	if idx+klen > len(b) {
		return op, errors.New("truncated key")
	}
	op.Key = string(b[idx : idx+klen])
	idx += klen
	if idx+4 > len(b) {
		return op, errors.New("truncated vallen")
	}
	vlen := int(binary.BigEndian.Uint32(b[idx:]))
	idx += 4
	if idx+vlen > len(b) {
		return op, errors.New("truncated val")
	}
	if vlen > 0 {
		op.Value = make([]byte, vlen)
		copy(op.Value, b[idx:idx+vlen])
	}
	idx += vlen
	if idx >= len(b) {
		return op, errors.New("truncated actorlen")
	}
	alen := int(b[idx])
	idx++
	if idx+alen > len(b) {
		return op, errors.New("truncated actor")
	}
	op.Actor = string(b[idx : idx+alen])
	idx += alen
	if idx+8 > len(b) {
		return op, errors.New("truncated seq")
	}
	op.Seq = binary.BigEndian.Uint64(b[idx:])
	idx += 8
	return op, nil
}
