package main

import "core:testing"

test_report :: proc() -> Report {
	return Report{opts = Options{max_header = DEFAULT_MAX_HEADER, max_per_code = DEFAULT_MAX_PER_CODE}}
}

run_header :: proc(r: ^Report, json: string, data_len: u64) -> ^File_Summary {
	s := new_summary(r, "fixture.safetensors", .Shard)
	header := transmute([]u8)json
	audit_header_bytes(r, s, header, 8 + u64(len(header)) + data_len)
	finish_file(s)
	return s
}

has_code :: proc(s: ^File_Summary, code: string) -> bool {
	for f in s.findings {
		if f.code == code {
			return true
		}
	}
	return false
}

@(test)
clean_header_has_no_errors :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"__metadata__":{"format":"pt"},"a":{"dtype":"F32","shape":[2],"data_offsets":[0,8]},"b":{"dtype":"BF16","shape":[2,2],"data_offsets":[8,16]}}`, 16)
	testing.expect_value(t, s.errors, 0)
	testing.expect_value(t, len(s.tensors), 2)
	testing.expect_value(t, s.tensor_bytes, u64(16))
	testing.expect_value(t, s.metadata_count, 1)
}

@(test)
escaped_duplicate_key_is_rejected :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"a":{"dtype":"U8","shape":[1],"data_offsets":[0,1]},"\u0061":{"dtype":"U8","shape":[1],"data_offsets":[0,1]}}`, 1)
	testing.expect(t, has_code(s, "json-duplicate-key"), "a key spelled with an escape must collide with its plain spelling")
	testing.expect(t, !s.parsed, "a header with duplicate keys must not be interpreted")
}

@(test)
gap_between_tensors_is_an_error :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"a":{"dtype":"F32","shape":[2],"data_offsets":[0,8]},"b":{"dtype":"F32","shape":[2],"data_offsets":[16,24]}}`, 24)
	testing.expect(t, has_code(s, "offset-gap"), "8 hidden bytes between a and b")
}

@(test)
overlap_is_an_error :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"a":{"dtype":"F32","shape":[2],"data_offsets":[0,8]},"b":{"dtype":"F32","shape":[2],"data_offsets":[4,12]}}`, 12)
	testing.expect(t, has_code(s, "offset-overlap"), "b aliases the tail of a")
}

@(test)
size_mismatch_is_an_error :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"a":{"dtype":"F32","shape":[3],"data_offsets":[0,8]}}`, 8)
	testing.expect(t, has_code(s, "size-mismatch"), "3 F32 values need 12 bytes, not 8")
}

@(test)
trailing_and_truncated_data :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"a":{"dtype":"F32","shape":[2],"data_offsets":[0,8]}}`, 16)
	testing.expect(t, has_code(s, "data-trailing"), "8 bytes after the last tensor")
	r2 := test_report()
	s2 := run_header(&r2, `{"a":{"dtype":"F32","shape":[2],"data_offsets":[0,8]}}`, 4)
	testing.expect(t, has_code(s2, "data-truncated"), "file is 4 bytes short")
}

@(test)
float_offsets_are_rejected :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"a":{"dtype":"F32","shape":[2],"data_offsets":[0,8.0]}}`, 8)
	testing.expect(t, has_code(s, "offsets-invalid"), "8.0 is not an integer offset")
}

@(test)
lone_surrogate_is_rejected :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"\ud800x":{"dtype":"U8","shape":[1],"data_offsets":[0,1]}}`, 1)
	testing.expect(t, has_code(s, "json-lone-surrogate"), "unpaired high surrogate")
}

@(test)
subbyte_dtype_needs_whole_bytes :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"a":{"dtype":"F4","shape":[3],"data_offsets":[0,2]}}`, 2)
	testing.expect(t, has_code(s, "subbyte-misaligned"), "3 x 4 bits is 12 bits")
	r2 := test_report()
	s2 := run_header(&r2, `{"a":{"dtype":"F4","shape":[4],"data_offsets":[0,2]}}`, 2)
	testing.expect_value(t, s2.errors, 0)
}

@(test)
nested_metadata_is_rejected :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"__metadata__":{"cfg":{"layers":2}}}`, 0)
	testing.expect(t, has_code(s, "metadata-type"), "metadata values must be strings")
}

@(test)
shape_overflow_is_caught :: proc(t: ^testing.T) {
	r := test_report()
	s := run_header(&r, `{"a":{"dtype":"F32","shape":[4294967296,4294967296,16],"data_offsets":[0,8]}}`, 8)
	testing.expect(t, has_code(s, "shape-overflow"), "2^68 elements overflow u64")
}

@(test)
invalid_utf8_is_rejected :: proc(t: ^testing.T) {
	r := test_report()
	s := new_summary(&r, "bad.safetensors", .Shard)
	header := []u8{'{', '"', 0xC0, 0x80, '"', ':', '1', '}'}
	audit_header_bytes(&r, s, header, 8 + u64(len(header)))
	testing.expect(t, has_code(s, "header-utf8"), "overlong NUL encoding")
}

@(test)
misaligned_tensor_warns :: proc(t: ^testing.T) {
	r := test_report()
	// header of 61 bytes puts the data section at file offset 69
	s := run_header(&r, `{"a":{"dtype":"F32","shape":[1],"data_offsets":[0,4]}}       `, 4)
	testing.expect(t, has_code(s, "header-unpadded"), "data start is not 8 aligned")
	testing.expect(t, has_code(s, "tensor-misaligned"), "F32 at an odd file offset")
	testing.expect_value(t, s.errors, 0)
}

@(test)
classify_counts_special_values :: proc(t: ^testing.T) {
	st: Tensor_Stats
	// F16: +0, -0, +Inf, NaN, 1.0
	f16_bytes := []u8{0x00, 0x00, 0x00, 0x80, 0x00, 0x7C, 0x01, 0x7E, 0x00, 0x3C}
	classify(.F16, f16_bytes, &st)
	testing.expect_value(t, st.count, u64(5))
	testing.expect_value(t, st.zero, u64(2))
	testing.expect_value(t, st.inf, u64(1))
	testing.expect_value(t, st.nan, u64(1))
	testing.expect_value(t, st.max_abs, f64(1.0))

	bf: Tensor_Stats
	// BF16: -Inf, NaN, -2.0
	bf16_bytes := []u8{0x80, 0xFF, 0xC0, 0x7F, 0x00, 0xC0}
	classify(.BF16, bf16_bytes, &bf)
	testing.expect_value(t, bf.inf, u64(1))
	testing.expect_value(t, bf.nan, u64(1))
	testing.expect_value(t, bf.max_abs, f64(2.0))

	e4: Tensor_Stats
	// e4m3fn: 448 is the largest finite value, 0x7F is NaN
	classify(.F8_E4M3, []u8{0x7E, 0xFF, 0x00}, &e4)
	testing.expect_value(t, e4.max_abs, f64(448.0))
	testing.expect_value(t, e4.nan, u64(1))
	testing.expect_value(t, e4.zero, u64(1))
}

@(test)
shard_paths_are_confined :: proc(t: ^testing.T) {
	testing.expect(t, safe_relative("model-00001-of-00002.safetensors"), "plain name")
	testing.expect(t, safe_relative("shards/part-1.safetensors"), "subdirectory")
	testing.expect(t, !safe_relative("../secrets.safetensors"), "parent escape")
	testing.expect(t, !safe_relative("/etc/passwd"), "absolute path")
	testing.expect(t, !safe_relative("a//b.safetensors"), "empty component")
	testing.expect(t, !safe_relative("C:\\x.safetensors"), "windows drive")
	testing.expect(t, !safe_relative(""), "empty")
}

@(test)
shard_names_parse :: proc(t: ^testing.T) {
	i, n, ok := shard_number("model-00002-of-00005.safetensors")
	testing.expect(t, ok, "standard name")
	testing.expect_value(t, i, u64(2))
	testing.expect_value(t, n, u64(5))
	_, _, ok2 := shard_number("model.safetensors")
	testing.expect(t, !ok2, "single file name has no sequence")
}

@(test)
json_integers_are_exact :: proc(t: ^testing.T) {
	src := "[18446744073709551615,18446744073709551616,-1,1e3]"
	root, _ := parse_json(transmute([]u8)src)
	testing.expect(t, root != nil, "valid JSON")
	testing.expect(t, root.items[0].is_uint && root.items[0].uint_val == max(u64), "u64 max is exact")
	testing.expect(t, !root.items[1].is_uint, "u64 max plus one does not fit")
	testing.expect(t, !root.items[2].is_uint, "negative")
	testing.expect(t, !root.items[3].is_uint, "exponent form")
}
