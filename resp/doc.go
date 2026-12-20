// Package resp implements the Redis serialization protocol (RESP) for servers:
// a [Parser] that splits client requests into arguments and a [Writer] that
// encodes replies in RESP2 or RESP3.
//
// Neither allocates on the hot path. The parser returns arguments as
// sub-slices of its input, and the writer appends to a byte slice the caller
// owns and reuses.
package resp
