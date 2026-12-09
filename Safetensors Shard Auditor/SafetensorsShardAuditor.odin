package main

import "core:fmt"
import "core:os"
import "core:slice"
import "core:strings"

VERSION :: "1.0.0"

DEFAULT_MAX_HEADER :: u64(100_000_000)
DEFAULT_MAX_PER_CODE :: 20
MAX_JSON_DEPTH :: 64
MAX_INDEX_BYTES :: i64(64 << 20)
SCAN_CHUNK :: 1 << 20
MAX_SHARD_SEQUENCE :: u64(100_000)

EXIT_OK :: 0
EXIT_FINDINGS :: 1
EXIT_USAGE :: 2

// ---------------------------------------------------------------------------
// Dtypes
// ---------------------------------------------------------------------------

Float_Family :: enum u8 {
	None,
	F8_E4M3,
	F8_E5M2,
	F16,
	BF16,
	F32,
	F64,
}

Dtype_Info :: struct {
	name:   string,
	bits:   u64,
	family: Float_Family,
}

DTYPES := [?]Dtype_Info {
	{"BOOL", 8, .None},
	{"U8", 8, .None},
	{"I8", 8, .None},
	{"F8_E5M2", 8, .F8_E5M2},
	{"F8_E4M3", 8, .F8_E4M3},
	{"F8_E8M0", 8, .None},
	{"I16", 16, .None},
	{"U16", 16, .None},
	{"F16", 16, .F16},
	{"BF16", 16, .BF16},
	{"I32", 32, .None},
	{"U32", 32, .None},
	{"F32", 32, .F32},
	{"F64", 64, .F64},
	{"I64", 64, .None},
	{"U64", 64, .None},
	{"C64", 64, .None},
	{"F4", 4, .None},
	{"F6_E2M3", 6, .None},
	{"F6_E3M2", 6, .None},
}

lookup_dtype :: proc(name: string) -> (Dtype_Info, bool) {
	for d in DTYPES {
		if d.name == name {
			return d, true
		}
	}
	return {}, false
}

// ---------------------------------------------------------------------------
// Report model
// ---------------------------------------------------------------------------

Severity :: enum u8 {
	Error,
	Warning,
}

Finding :: struct {
	severity: Severity,
	code:     string,
	tensor:   string,
	message:  string,
}

File_Kind :: enum u8 {
	Shard,
	Index,
}

Tensor :: struct {
	name:       string,
	dtype:      string,
	info:       Dtype_Info,
	shape:      [dynamic]u64,
	begin:      u64,
	end:        u64,
	numel:      u64,
	nbytes:     u64,
	offsets_ok: bool,
	size_ok:    bool,
}

Tensor_Stats :: struct {
	count:   u64,
	nan:     u64,
	inf:     u64,
	zero:    u64,
	max_abs: f64,
}

Scan_Summary :: struct {
	tensors:      int,
	bytes:        u64,
	values:       u64,
	nan:          u64,
	inf:          u64,
	zero_tensors: int,
	max_abs:      f64,
}

File_Summary :: struct {
	path:               string,
	kind:               File_Kind,
	readable:           bool,
	parsed:             bool,
	file_size:          u64,
	header_len:         u64,
	data_len:           u64,
	metadata_count:     int,
	tensors:            [dynamic]Tensor,
	tensor_index:       map[string]int,
	tensor_bytes:       u64,
	scanned:            bool,
	scan_skipped:       bool,
	scan:               Scan_Summary,
	findings:           [dynamic]Finding,
	code_counts:        map[string]int,
	suppressed:         map[string]int,
	suppressed_sev:     map[string]Severity,
	errors:             int,
	warnings:           int,
	// index files only
	mapped_tensors:     int,
	shard_count:        int,
	declared_total:     u64,
	has_declared_total: bool,
}

Options :: struct {
	scan:         bool,
	json:         bool,
	strict:       bool,
	max_header:   u64,
	max_per_code: int,
}

Report :: struct {
	opts:       Options,
	files:      [dynamic]^File_Summary,
	by_path:    map[string]^File_Summary,
	io_failure: bool,
}

new_summary :: proc(r: ^Report, path: string, kind: File_Kind) -> ^File_Summary {
	s := new(File_Summary)
	s.path = path
	s.kind = kind
	append(&r.files, s)
	r.by_path[path] = s
	return s
}

add_finding :: proc(r: ^Report, s: ^File_Summary, sev: Severity, code, tensor, message: string) {
	if sev == .Error {
		s.errors += 1
	} else {
		s.warnings += 1
	}
	s.code_counts[code] += 1
	if r.opts.max_per_code > 0 && s.code_counts[code] > r.opts.max_per_code {
		s.suppressed[code] += 1
		s.suppressed_sev[code] = sev
		return
	}
	append(&s.findings, Finding{sev, code, tensor, message})
}

finish_file :: proc(s: ^File_Summary) {
	if len(s.suppressed) == 0 {
		return
	}
	for code in sorted_keys(s.suppressed) {
		msg := fmt.aprintf(
			"%d more %s findings not shown (raise --max-per-code to list them)",
			s.suppressed[code],
			code,
		)
		append(&s.findings, Finding{s.suppressed_sev[code], code, "", msg})
	}
}

string_less :: proc(a, b: string) -> bool {
	return a < b
}

sorted_keys :: proc(m: map[string]$V) -> []string {
	keys := make([dynamic]string, 0, len(m))
	for k in m {
		append(&keys, k)
	}
	slice.sort_by(keys[:], string_less)
	return keys[:]
}

// ---------------------------------------------------------------------------
// Strict JSON parser
//
// Written for the header threat model: exact u64 integers, duplicate keys
// (compared after unescaping) rejected, lone surrogates rejected, nesting
// depth bounded, raw control characters rejected.
// ---------------------------------------------------------------------------

Json_Kind :: enum u8 {
	Null,
	Bool,
	Number,
	String,
	Array,
	Object,
}

Json_Member :: struct {
	key:   string,
	value: ^Json_Value,
}

Json_Value :: struct {
	kind:     Json_Kind,
	boolean:  bool,
	is_uint:  bool,
	uint_val: u64,
	num_text: string,
	str:      string,
	items:    [dynamic]^Json_Value,
	members:  [dynamic]Json_Member,
	offset:   int,
}

Parser :: struct {
	src:       []u8,
	pos:       int,
	depth:     int,
	max_depth: int,
	err_code:  string,
	err:       string,
	err_pos:   int,
}

fail :: proc(p: ^Parser, code, msg: string) -> bool {
	if p.err_code == "" {
		p.err_code = code
		p.err = msg
		p.err_pos = p.pos
	}
	return false
}

is_ws :: proc(c: u8) -> bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

is_digit :: proc(c: u8) -> bool {
	return c >= '0' && c <= '9'
}

skip_ws :: proc(p: ^Parser) {
	for p.pos < len(p.src) && is_ws(p.src[p.pos]) {
		p.pos += 1
	}
}

parse_json :: proc(src: []u8) -> (root: ^Json_Value, p: Parser) {
	p.src = src
	p.max_depth = MAX_JSON_DEPTH
	v, ok := parse_value(&p)
	if !ok {
		return nil, p
	}
	skip_ws(&p)
	if p.pos != len(src) {
		fail(&p, "json-trailing", "bytes other than whitespace follow the JSON value")
		return nil, p
	}
	return v, p
}

parse_value :: proc(p: ^Parser) -> (^Json_Value, bool) {
	skip_ws(p)
	if p.pos >= len(p.src) {
		return nil, fail(p, "json-syntax", "unexpected end of JSON")
	}
	v := new(Json_Value)
	v.offset = p.pos
	c := p.src[p.pos]
	switch c {
	case '{':
		return v, parse_object(p, v)
	case '[':
		return v, parse_array(p, v)
	case '"':
		s, ok := parse_string(p)
		v.kind = .String
		v.str = s
		return v, ok
	case 't':
		v.kind = .Bool
		v.boolean = true
		return v, expect_literal(p, "true")
	case 'f':
		v.kind = .Bool
		return v, expect_literal(p, "false")
	case 'n':
		v.kind = .Null
		return v, expect_literal(p, "null")
	case '-', '0' ..= '9':
		return v, parse_number(p, v)
	}
	return nil, fail(p, "json-syntax", fmt.aprintf("unexpected character %q", rune(c)))
}

expect_literal :: proc(p: ^Parser, lit: string) -> bool {
	if p.pos + len(lit) > len(p.src) || string(p.src[p.pos:p.pos + len(lit)]) != lit {
		return fail(p, "json-syntax", fmt.aprintf("expected %s", lit))
	}
	p.pos += len(lit)
	return true
}

parse_object :: proc(p: ^Parser, v: ^Json_Value) -> bool {
	v.kind = .Object
	p.depth += 1
	if p.depth > p.max_depth {
		return fail(p, "json-depth", fmt.aprintf("nesting deeper than %d levels", p.max_depth))
	}
	defer {
		p.depth -= 1
	}
	p.pos += 1
	seen := make(map[string]bool)
	defer delete(seen)
	skip_ws(p)
	if p.pos < len(p.src) && p.src[p.pos] == '}' {
		p.pos += 1
		return true
	}
	for {
		skip_ws(p)
		if p.pos >= len(p.src) || p.src[p.pos] != '"' {
			return fail(p, "json-syntax", "expected a string key")
		}
		key_pos := p.pos
		key, ok := parse_string(p)
		if !ok {
			return false
		}
		if key in seen {
			p.pos = key_pos
			return fail(
				p,
				"json-duplicate-key",
				fmt.aprintf("key %q appears twice; parsers disagree on which copy wins", key),
			)
		}
		seen[key] = true
		skip_ws(p)
		if p.pos >= len(p.src) || p.src[p.pos] != ':' {
			return fail(p, "json-syntax", "expected ':' after key")
		}
		p.pos += 1
		val, vok := parse_value(p)
		if !vok {
			return false
		}
		append(&v.members, Json_Member{key, val})
		skip_ws(p)
		if p.pos >= len(p.src) {
			return fail(p, "json-syntax", "unterminated object")
		}
		switch p.src[p.pos] {
		case ',':
			p.pos += 1
		case '}':
			p.pos += 1
			return true
		case:
			return fail(p, "json-syntax", "expected ',' or '}' in object")
		}
	}
}

parse_array :: proc(p: ^Parser, v: ^Json_Value) -> bool {
	v.kind = .Array
	p.depth += 1
	if p.depth > p.max_depth {
		return fail(p, "json-depth", fmt.aprintf("nesting deeper than %d levels", p.max_depth))
	}
	defer {
		p.depth -= 1
	}
	p.pos += 1
	skip_ws(p)
	if p.pos < len(p.src) && p.src[p.pos] == ']' {
		p.pos += 1
		return true
	}
	for {
		item, ok := parse_value(p)
		if !ok {
			return false
		}
		append(&v.items, item)
		skip_ws(p)
		if p.pos >= len(p.src) {
			return fail(p, "json-syntax", "unterminated array")
		}
		switch p.src[p.pos] {
		case ',':
			p.pos += 1
		case ']':
			p.pos += 1
			return true
		case:
			return fail(p, "json-syntax", "expected ',' or ']' in array")
		}
	}
}

hex4 :: proc(p: ^Parser) -> (u32, bool) {
	if p.pos + 4 > len(p.src) {
		return 0, false
	}
	v: u32 = 0
	for k in 0 ..< 4 {
		c := p.src[p.pos + k]
		d: u32
		switch c {
		case '0' ..= '9':
			d = u32(c - '0')
		case 'a' ..= 'f':
			d = u32(c - 'a') + 10
		case 'A' ..= 'F':
			d = u32(c - 'A') + 10
		case:
			return 0, false
		}
		v = v * 16 + d
	}
	p.pos += 4
	return v, true
}

write_codepoint :: proc(b: ^strings.Builder, cp: u32) {
	switch {
	case cp < 0x80:
		strings.write_byte(b, u8(cp))
	case cp < 0x800:
		strings.write_byte(b, u8(0xC0 | (cp >> 6)))
		strings.write_byte(b, u8(0x80 | (cp & 0x3F)))
	case cp < 0x10000:
		strings.write_byte(b, u8(0xE0 | (cp >> 12)))
		strings.write_byte(b, u8(0x80 | ((cp >> 6) & 0x3F)))
		strings.write_byte(b, u8(0x80 | (cp & 0x3F)))
	case:
		strings.write_byte(b, u8(0xF0 | (cp >> 18)))
		strings.write_byte(b, u8(0x80 | ((cp >> 12) & 0x3F)))
		strings.write_byte(b, u8(0x80 | ((cp >> 6) & 0x3F)))
		strings.write_byte(b, u8(0x80 | (cp & 0x3F)))
	}
}

parse_string :: proc(p: ^Parser) -> (string, bool) {
	p.pos += 1
	start := p.pos
	b: strings.Builder
	escaped := false
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == '"' {
			p.pos += 1
			if !escaped {
				return string(p.src[start:p.pos - 1]), true
			}
			return strings.to_string(b), true
		}
		if c < 0x20 {
			return "", fail(p, "json-syntax", "raw control character inside a string")
		}
		if c != '\\' {
			if escaped {
				strings.write_byte(&b, c)
			}
			p.pos += 1
			continue
		}
		if !escaped {
			escaped = true
			b = strings.builder_make()
			strings.write_bytes(&b, p.src[start:p.pos])
		}
		if p.pos + 1 >= len(p.src) {
			return "", fail(p, "json-syntax", "unterminated escape")
		}
		e := p.src[p.pos + 1]
		p.pos += 2
		switch e {
		case '"':
			strings.write_byte(&b, '"')
		case '\\':
			strings.write_byte(&b, '\\')
		case '/':
			strings.write_byte(&b, '/')
		case 'b':
			strings.write_byte(&b, 0x08)
		case 'f':
			strings.write_byte(&b, 0x0C)
		case 'n':
			strings.write_byte(&b, '\n')
		case 'r':
			strings.write_byte(&b, '\r')
		case 't':
			strings.write_byte(&b, '\t')
		case 'u':
			cp, ok := hex4(p)
			if !ok {
				return "", fail(p, "json-syntax", "malformed \\u escape")
			}
			if cp >= 0xD800 && cp <= 0xDBFF {
				if p.pos + 2 > len(p.src) || p.src[p.pos] != '\\' || p.src[p.pos + 1] != 'u' {
					return "", fail(p, "json-lone-surrogate", "high surrogate without a low surrogate")
				}
				p.pos += 2
				lo, lok := hex4(p)
				if !lok || lo < 0xDC00 || lo > 0xDFFF {
					return "", fail(p, "json-lone-surrogate", "high surrogate without a low surrogate")
				}
				cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00)
			} else if cp >= 0xDC00 && cp <= 0xDFFF {
				return "", fail(p, "json-lone-surrogate", "low surrogate without a high surrogate")
			}
			write_codepoint(&b, cp)
		case:
			return "", fail(p, "json-syntax", "invalid escape sequence")
		}
	}
	return "", fail(p, "json-syntax", "unterminated string")
}

parse_number :: proc(p: ^Parser, v: ^Json_Value) -> bool {
	start := p.pos
	neg := false
	if p.src[p.pos] == '-' {
		neg = true
		p.pos += 1
	}
	if p.pos >= len(p.src) || !is_digit(p.src[p.pos]) {
		return fail(p, "json-syntax", "malformed number")
	}
	if p.src[p.pos] == '0' {
		p.pos += 1
		if p.pos < len(p.src) && is_digit(p.src[p.pos]) {
			return fail(p, "json-syntax", "leading zeros are not allowed in numbers")
		}
	} else {
		for p.pos < len(p.src) && is_digit(p.src[p.pos]) {
			p.pos += 1
		}
	}
	int_end := p.pos
	integral := true
	if p.pos < len(p.src) && p.src[p.pos] == '.' {
		integral = false
		p.pos += 1
		if p.pos >= len(p.src) || !is_digit(p.src[p.pos]) {
			return fail(p, "json-syntax", "malformed fraction")
		}
		for p.pos < len(p.src) && is_digit(p.src[p.pos]) {
			p.pos += 1
		}
	}
	if p.pos < len(p.src) && (p.src[p.pos] == 'e' || p.src[p.pos] == 'E') {
		integral = false
		p.pos += 1
		if p.pos < len(p.src) && (p.src[p.pos] == '+' || p.src[p.pos] == '-') {
			p.pos += 1
		}
		if p.pos >= len(p.src) || !is_digit(p.src[p.pos]) {
			return fail(p, "json-syntax", "malformed exponent")
		}
		for p.pos < len(p.src) && is_digit(p.src[p.pos]) {
			p.pos += 1
		}
	}
	v.kind = .Number
	v.num_text = string(p.src[start:p.pos])
	if integral && !neg {
		val: u64 = 0
		fits := true
		for k in start ..< int_end {
			d := u64(p.src[k] - '0')
			if val > (max(u64) - d) / 10 {
				fits = false
				break
			}
			val = val * 10 + d
		}
		v.is_uint = fits
		v.uint_val = val
	}
	return true
}

find_member :: proc(v: ^Json_Value, key: string) -> ^Json_Value {
	if v == nil || v.kind != .Object {
		return nil
	}
	for m in v.members {
		if m.key == key {
			return m.value
		}
	}
	return nil
}

json_kind_name :: proc(v: ^Json_Value) -> string {
	if v == nil {
		return "missing"
	}
	switch v.kind {
	case .Null:
		return "null"
	case .Bool:
		return "boolean"
	case .Number:
		return v.num_text
	case .String:
		return "string"
	case .Array:
		return "array"
	case .Object:
		return "object"
	}
	return "unknown"
}

// ---------------------------------------------------------------------------
// Byte helpers
// ---------------------------------------------------------------------------

valid_utf8 :: proc(b: []u8) -> (ok: bool, bad_at: int) {
	i := 0
	n := len(b)
	for i < n {
		c := b[i]
		if c < 0x80 {
			i += 1
			continue
		}
		need := 0
		lo, hi: u8 = 0x80, 0xBF
		switch {
		case c >= 0xC2 && c <= 0xDF:
			need = 1
		case c == 0xE0:
			need = 2
			lo = 0xA0
		case c >= 0xE1 && c <= 0xEC:
			need = 2
		case c == 0xED:
			need = 2
			hi = 0x9F
		case c >= 0xEE && c <= 0xEF:
			need = 2
		case c == 0xF0:
			need = 3
			lo = 0x90
		case c >= 0xF1 && c <= 0xF3:
			need = 3
		case c == 0xF4:
			need = 3
			hi = 0x8F
		case:
			return false, i
		}
		if i + need >= n {
			return false, i
		}
		if b[i + 1] < lo || b[i + 1] > hi {
			return false, i
		}
		for k in 2 ..= need {
			if b[i + k] < 0x80 || b[i + k] > 0xBF {
				return false, i
			}
		}
		i += need + 1
	}
	return true, -1
}

le_u64 :: proc(b: []u8) -> u64 {
	v: u64 = 0
	for k in 0 ..< 8 {
		v |= u64(b[k]) << (8 * u64(k))
	}
	return v
}

mul_u64 :: proc(a, b: u64) -> (u64, bool) {
	if a != 0 && b > max(u64) / a {
		return 0, true
	}
	return a * b, false
}

parse_u64 :: proc(s: string) -> (u64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	v: u64 = 0
	for i in 0 ..< len(s) {
		c := s[i]
		if !is_digit(c) {
			return 0, false
		}
		d := u64(c - '0')
		if v > (max(u64) - d) / 10 {
			return 0, false
		}
		v = v * 10 + d
	}
	return v, true
}

read_full :: proc(f: $H, buf: []u8) -> int {
	got := 0
	for got < len(buf) {
		n, _ := os.read(f, buf[got:])
		if n <= 0 {
			break
		}
		got += n
	}
	return got
}

format_shape :: proc(shape: []u64) -> string {
	b := strings.builder_make()
	strings.write_byte(&b, '[')
	for d, i in shape {
		if i > 0 {
			strings.write_string(&b, ", ")
		}
		fmt.sbprintf(&b, "%d", d)
	}
	strings.write_byte(&b, ']')
	return strings.to_string(b)
}

human_bytes :: proc(n: u64) -> string {
	units := [?]string{"B", "KiB", "MiB", "GiB", "TiB", "PiB"}
	if n < 1024 {
		return fmt.aprintf("%d B", n)
	}
	v := f64(n)
	u := 0
	for v >= 1024 && u < len(units) - 1 {
		v /= 1024
		u += 1
	}
	return fmt.aprintf("%.2f %s", v, units[u])
}

tensor_size :: proc(t: Tensor) -> u64 {
	if t.size_ok {
		return t.nbytes
	}
	if t.offsets_ok {
		return t.end - t.begin
	}
	return 0
}

// ---------------------------------------------------------------------------
// Header interpretation
// ---------------------------------------------------------------------------

audit_header_bytes :: proc(r: ^Report, s: ^File_Summary, header: []u8, file_size: u64) -> bool {
	errors_before := s.errors
	s.header_len = u64(len(header))
	s.data_len = file_size - 8 - s.header_len

	utf_ok, bad_at := valid_utf8(header)
	if !utf_ok {
		add_finding(r, s, .Error, "header-utf8", "", fmt.aprintf("header is not valid UTF-8 at header byte %d", bad_at))
		return false
	}
	if len(header) > 0 && is_ws(header[0]) {
		add_finding(
			r,
			s,
			.Warning,
			"header-leading-space",
			"",
			"header starts with whitespace; some loaders require the first byte to be '{'",
		)
	}

	root, p := parse_json(header)
	if root == nil {
		add_finding(r, s, .Error, p.err_code, "", fmt.aprintf("%s (header byte %d)", p.err, p.err_pos))
		return false
	}
	if root.kind != .Object {
		add_finding(r, s, .Error, "header-not-object", "", fmt.aprintf("header must be a JSON object, found %s", json_kind_name(root)))
		return false
	}
	s.parsed = true

	for m in root.members {
		if m.key == "__metadata__" {
			check_metadata(r, s, m.value)
			continue
		}
		interpret_tensor(r, s, m.key, m.value)
	}

	data_start := 8 + s.header_len
	if data_start % 8 != 0 {
		add_finding(
			r,
			s,
			.Warning,
			"header-unpadded",
			"",
			fmt.aprintf(
				"tensor data starts at byte %d, not a multiple of 8; the reference writer pads the header with spaces so mmap views stay aligned",
				data_start,
			),
		)
	}
	check_layout(r, s)
	check_alignment(r, s, data_start)
	if len(s.tensors) == 0 && s.data_len == 0 {
		add_finding(r, s, .Warning, "no-tensors", "", "file holds no tensors")
	}
	return s.errors == errors_before
}

check_metadata :: proc(r: ^Report, s: ^File_Summary, v: ^Json_Value) {
	if v.kind != .Object {
		add_finding(r, s, .Error, "metadata-type", "", fmt.aprintf("__metadata__ must be an object of strings, found %s", json_kind_name(v)))
		return
	}
	s.metadata_count = len(v.members)
	for m in v.members {
		if m.value.kind != .String {
			add_finding(
				r,
				s,
				.Error,
				"metadata-type",
				"",
				fmt.aprintf("__metadata__ value for %q is %s; only strings are allowed and strict loaders reject the file", m.key, json_kind_name(m.value)),
			)
		}
	}
}

check_tensor_name :: proc(r: ^Report, s: ^File_Summary, name: string) {
	if len(name) == 0 {
		add_finding(r, s, .Warning, "tensor-name-empty", "", "a tensor has an empty name")
		return
	}
	for i in 0 ..< len(name) {
		c := name[i]
		if c < 0x20 || c == 0x7F {
			add_finding(r, s, .Warning, "tensor-name-control", name, "tensor name contains a control character")
			return
		}
	}
}

interpret_tensor :: proc(r: ^Report, s: ^File_Summary, name: string, v: ^Json_Value) {
	check_tensor_name(r, s, name)
	t: Tensor
	t.name = name
	defer {
		s.tensor_index[name] = len(s.tensors)
		s.tensor_bytes += tensor_size(t)
		append(&s.tensors, t)
	}

	if v.kind != .Object {
		add_finding(r, s, .Error, "tensor-type", name, fmt.aprintf("tensor entry must be an object, found %s", json_kind_name(v)))
		return
	}
	dtype_v, shape_v, offs_v: ^Json_Value
	for m in v.members {
		switch m.key {
		case "dtype":
			dtype_v = m.value
		case "shape":
			shape_v = m.value
		case "data_offsets":
			offs_v = m.value
		case:
			add_finding(r, s, .Warning, "tensor-unknown-field", name, fmt.aprintf("unknown field %q is ignored by loaders", m.key))
		}
	}
	if dtype_v == nil || shape_v == nil || offs_v == nil {
		missing := "data_offsets"
		if dtype_v == nil {
			missing = "dtype"
		} else if shape_v == nil {
			missing = "shape"
		}
		add_finding(r, s, .Error, "tensor-field-missing", name, fmt.aprintf("required field %s is missing", missing))
		return
	}

	dtype_ok := false
	if dtype_v.kind != .String {
		add_finding(r, s, .Error, "dtype-unknown", name, fmt.aprintf("dtype must be a string, found %s", json_kind_name(dtype_v)))
	} else {
		t.dtype = dtype_v.str
		info, found := lookup_dtype(t.dtype)
		if !found {
			add_finding(r, s, .Error, "dtype-unknown", name, fmt.aprintf("unknown dtype %q", t.dtype))
		} else {
			t.info = info
			dtype_ok = true
		}
	}

	shape_ok := false
	if shape_v.kind != .Array {
		add_finding(r, s, .Error, "shape-invalid", name, fmt.aprintf("shape must be an array, found %s", json_kind_name(shape_v)))
	} else {
		shape_ok = true
		t.numel = 1
		for item in shape_v.items {
			if item.kind != .Number || !item.is_uint {
				add_finding(r, s, .Error, "shape-invalid", name, fmt.aprintf("shape entries must be non negative integers that fit in u64, found %s", json_kind_name(item)))
				shape_ok = false
				break
			}
			append(&t.shape, item.uint_val)
			prod, overflow := mul_u64(t.numel, item.uint_val)
			if overflow {
				add_finding(r, s, .Error, "shape-overflow", name, "element count overflows u64; a loader computing this size will wrap")
				shape_ok = false
				break
			}
			t.numel = prod
		}
	}

	if offs_v.kind != .Array || len(offs_v.items) != 2 || offs_v.items[0].kind != .Number || !offs_v.items[0].is_uint || offs_v.items[1].kind != .Number || !offs_v.items[1].is_uint {
		add_finding(r, s, .Error, "offsets-invalid", name, "data_offsets must be an array of exactly two non negative integers")
	} else {
		t.begin = offs_v.items[0].uint_val
		t.end = offs_v.items[1].uint_val
		if t.begin > t.end {
			add_finding(r, s, .Error, "offsets-invalid", name, fmt.aprintf("data_offsets begin %d is after end %d", t.begin, t.end))
		} else {
			t.offsets_ok = true
		}
	}

	if dtype_ok && shape_ok {
		bits, overflow := mul_u64(t.numel, t.info.bits)
		if overflow {
			add_finding(r, s, .Error, "shape-overflow", name, "byte size overflows u64")
		} else if bits % 8 != 0 {
			add_finding(
				r,
				s,
				.Error,
				"subbyte-misaligned",
				name,
				fmt.aprintf("%d elements of %s are %d bits, which is not a whole number of bytes", t.numel, t.dtype, bits),
			)
		} else {
			t.nbytes = bits / 8
			t.size_ok = true
			if t.offsets_ok && t.end - t.begin != t.nbytes {
				add_finding(
					r,
					s,
					.Error,
					"size-mismatch",
					name,
					fmt.aprintf("data_offsets span %d bytes but shape %s of %s needs %d", t.end - t.begin, format_shape(t.shape[:]), t.dtype, t.nbytes),
				)
				t.size_ok = false
			}
		}
	}
}

Span :: struct {
	begin: u64,
	end:   u64,
	idx:   int,
	name:  string,
}

span_less :: proc(a, b: Span) -> bool {
	if a.begin != b.begin {
		return a.begin < b.begin
	}
	if a.end != b.end {
		return a.end < b.end
	}
	return a.name < b.name
}

sorted_spans :: proc(s: ^File_Summary) -> (spans: []Span, all_ok: bool) {
	out := make([dynamic]Span, 0, len(s.tensors))
	all_ok = true
	for t, i in s.tensors {
		if t.offsets_ok {
			append(&out, Span{t.begin, t.end, i, t.name})
		} else {
			all_ok = false
		}
	}
	slice.sort_by(out[:], span_less)
	return out[:], all_ok
}

check_layout :: proc(r: ^Report, s: ^File_Summary) {
	spans, all_ok := sorted_spans(s)
	cursor: u64 = 0
	owner := ""
	for sp in spans {
		if sp.begin < cursor {
			add_finding(
				r,
				s,
				.Error,
				"offset-overlap",
				sp.name,
				fmt.aprintf("bytes [%d, %d) overlap %q which ends at %d; two tensors alias the same storage", sp.begin, sp.end, owner, cursor),
			)
		} else if sp.begin > cursor {
			after := "the start of the data section"
			if owner != "" {
				after = fmt.aprintf("%q", owner)
			}
			add_finding(
				r,
				s,
				.Error,
				"offset-gap",
				sp.name,
				fmt.aprintf("%d unreferenced bytes sit between %s and this tensor (offsets %d to %d)", sp.begin - cursor, after, cursor, sp.begin),
			)
		}
		if sp.end > cursor {
			cursor = sp.end
			owner = sp.name
		}
	}
	if cursor > s.data_len {
		add_finding(
			r,
			s,
			.Error,
			"data-truncated",
			owner,
			fmt.aprintf("tensors need %d data bytes but the file holds %d (%d missing); the download is incomplete or the header lies", cursor, s.data_len, cursor - s.data_len),
		)
	} else if all_ok && cursor < s.data_len {
		add_finding(
			r,
			s,
			.Error,
			"data-trailing",
			"",
			fmt.aprintf("%d bytes after the last tensor are not referenced by any tensor", s.data_len - cursor),
		)
	}
}

check_alignment :: proc(r: ^Report, s: ^File_Summary, data_start: u64) {
	for t in s.tensors {
		if !t.offsets_ok || t.info.bits < 8 || t.begin == t.end {
			continue
		}
		eb := t.info.bits / 8
		abs_off := data_start + t.begin
		if abs_off % eb != 0 {
			add_finding(
				r,
				s,
				.Warning,
				"tensor-misaligned",
				t.name,
				fmt.aprintf("file offset %d is not a multiple of %d; a zero copy view (mmap into torch or numpy) must copy or fault", abs_off, eb),
			)
		}
	}
}

// ---------------------------------------------------------------------------
// Data scan
// ---------------------------------------------------------------------------

pow2i :: proc(e: int) -> f64 {
	v := 1.0
	if e >= 0 {
		for _ in 0 ..< e {
			v *= 2
		}
	} else {
		for _ in 0 ..< -e {
			v *= 0.5
		}
	}
	return v
}

classify :: proc(fam: Float_Family, b: []u8, st: ^Tensor_Stats) {
	switch fam {
	case .None:
	case .F8_E4M3:
		// OCP e4m3fn: no infinities, S.1111.111 is NaN.
		for x in b {
			st.count += 1
			m := x & 0x7F
			if m == 0x7F {
				st.nan += 1
				continue
			}
			if m == 0 {
				st.zero += 1
				continue
			}
			e := int(m >> 3)
			mant := f64(m & 0x07)
			v: f64
			if e == 0 {
				v = mant * pow2i(-9)
			} else {
				v = (8 + mant) * pow2i(e - 10)
			}
			if v > st.max_abs {
				st.max_abs = v
			}
		}
	case .F8_E5M2:
		// e5m2 is the high byte of an IEEE half.
		for x in b {
			st.count += 1
			h := u16(x) << 8
			if (h & 0x7C00) == 0x7C00 {
				if (h & 0x03FF) == 0 {
					st.inf += 1
				} else {
					st.nan += 1
				}
				continue
			}
			if (h & 0x7FFF) == 0 {
				st.zero += 1
				continue
			}
			v := abs(f64(transmute(f16)h))
			if v > st.max_abs {
				st.max_abs = v
			}
		}
	case .F16:
		for i := 0; i + 1 < len(b); i += 2 {
			h := u16(b[i]) | (u16(b[i + 1]) << 8)
			st.count += 1
			if (h & 0x7C00) == 0x7C00 {
				if (h & 0x03FF) == 0 {
					st.inf += 1
				} else {
					st.nan += 1
				}
				continue
			}
			if (h & 0x7FFF) == 0 {
				st.zero += 1
				continue
			}
			v := abs(f64(transmute(f16)h))
			if v > st.max_abs {
				st.max_abs = v
			}
		}
	case .BF16:
		for i := 0; i + 1 < len(b); i += 2 {
			h := u16(b[i]) | (u16(b[i + 1]) << 8)
			st.count += 1
			if (h & 0x7F80) == 0x7F80 {
				if (h & 0x007F) == 0 {
					st.inf += 1
				} else {
					st.nan += 1
				}
				continue
			}
			if (h & 0x7FFF) == 0 {
				st.zero += 1
				continue
			}
			v := abs(f64(transmute(f32)(u32(h) << 16)))
			if v > st.max_abs {
				st.max_abs = v
			}
		}
	case .F32:
		for i := 0; i + 3 < len(b); i += 4 {
			u := u32(b[i]) | (u32(b[i + 1]) << 8) | (u32(b[i + 2]) << 16) | (u32(b[i + 3]) << 24)
			st.count += 1
			if (u & 0x7F80_0000) == 0x7F80_0000 {
				if (u & 0x007F_FFFF) == 0 {
					st.inf += 1
				} else {
					st.nan += 1
				}
				continue
			}
			if (u & 0x7FFF_FFFF) == 0 {
				st.zero += 1
				continue
			}
			v := abs(f64(transmute(f32)u))
			if v > st.max_abs {
				st.max_abs = v
			}
		}
	case .F64:
		for i := 0; i + 7 < len(b); i += 8 {
			u := le_u64(b[i:i + 8])
			st.count += 1
			if (u & 0x7FF0_0000_0000_0000) == 0x7FF0_0000_0000_0000 {
				if (u & 0x000F_FFFF_FFFF_FFFF) == 0 {
					st.inf += 1
				} else {
					st.nan += 1
				}
				continue
			}
			if (u & 0x7FFF_FFFF_FFFF_FFFF) == 0 {
				st.zero += 1
				continue
			}
			v := abs(transmute(f64)u)
			if v > st.max_abs {
				st.max_abs = v
			}
		}
	}
}

// Streams the data section once, in file order. Only called on files whose
// layout check passed, so tensors are contiguous and start at data byte 0.
scan_data :: proc(r: ^Report, s: ^File_Summary, f: $H) {
	spans, _ := sorted_spans(s)
	buf := make([]u8, SCAN_CHUNK)
	defer delete(buf)
	consumed: u64 = 0
	for sp in spans {
		t := &s.tensors[sp.idx]
		st: Tensor_Stats
		remaining := t.end - t.begin
		for remaining > 0 {
			want := min(remaining, u64(SCAN_CHUNK))
			got := read_full(f, buf[:int(want)])
			if u64(got) != want {
				add_finding(
					r,
					s,
					.Error,
					"scan-read",
					t.name,
					fmt.aprintf("read stopped after %d of %d data bytes; the file changed or the disk failed", consumed + u64(got), s.data_len),
				)
				return
			}
			classify(t.info.family, buf[:got], &st)
			remaining -= want
			consumed += want
		}
		if t.info.family == .None {
			continue
		}
		s.scan.tensors += 1
		s.scan.bytes += t.end - t.begin
		s.scan.values += st.count
		s.scan.nan += st.nan
		s.scan.inf += st.inf
		if st.max_abs > s.scan.max_abs {
			s.scan.max_abs = st.max_abs
		}
		if st.nan > 0 {
			add_finding(r, s, .Error, "tensor-nan", t.name, fmt.aprintf("%d of %d %s values are NaN", st.nan, st.count, t.dtype))
		}
		if st.inf > 0 {
			add_finding(r, s, .Error, "tensor-inf", t.name, fmt.aprintf("%d of %d %s values are infinite", st.inf, st.count, t.dtype))
		}
		if st.count > 0 && st.zero == st.count {
			s.scan.zero_tensors += 1
			add_finding(r, s, .Warning, "tensor-all-zero", t.name, fmt.aprintf("all %d values are zero; check for a failed merge, prune or export", st.count))
		}
	}
	s.scanned = true
}

// ---------------------------------------------------------------------------
// Shard files
// ---------------------------------------------------------------------------

audit_shard_path :: proc(r: ^Report, path: string) -> ^File_Summary {
	if existing, ok := r.by_path[path]; ok {
		return existing
	}
	s := new_summary(r, path, .Shard)
	defer finish_file(s)

	f, err := os.open(path)
	if err != nil {
		add_finding(r, s, .Error, "file-unreadable", "", fmt.aprintf("cannot open: %v", err))
		return s
	}
	defer os.close(f)

	size, serr := os.file_size(f)
	if serr != nil || size < 0 {
		add_finding(r, s, .Error, "file-unreadable", "", fmt.aprintf("cannot read the file size: %v", serr))
		return s
	}
	s.readable = true
	s.file_size = u64(size)
	if s.file_size < 8 {
		add_finding(r, s, .Error, "header-length-short", "", fmt.aprintf("file is %d bytes; a safetensors file starts with an 8 byte header length", s.file_size))
		return s
	}
	lenbuf: [8]u8
	if read_full(f, lenbuf[:]) != 8 {
		add_finding(r, s, .Error, "file-unreadable", "", "short read on the 8 byte header length")
		return s
	}
	n := le_u64(lenbuf[:])
	if n > r.opts.max_header {
		add_finding(
			r,
			s,
			.Error,
			"header-too-large",
			"",
			fmt.aprintf("declared header length %d exceeds the %d byte limit; a naive loader would try to allocate it", n, r.opts.max_header),
		)
		return s
	}
	if n > s.file_size - 8 {
		add_finding(r, s, .Error, "header-truncated", "", fmt.aprintf("header claims %d bytes but only %d follow the length prefix", n, s.file_size - 8))
		return s
	}
	header := make([]u8, int(n))
	if u64(read_full(f, header)) != n {
		add_finding(r, s, .Error, "file-unreadable", "", "short read inside the header")
		return s
	}
	clean := audit_header_bytes(r, s, header, s.file_size)
	if r.opts.scan {
		if clean {
			scan_data(r, s, f)
		} else {
			s.scan_skipped = true
		}
	}
	return s
}

// ---------------------------------------------------------------------------
// Index files (model.safetensors.index.json)
// ---------------------------------------------------------------------------

Map_Entry :: struct {
	tensor: string,
	file:   string,
}

safe_relative :: proc(p: string) -> bool {
	if len(p) == 0 || p[0] == '/' {
		return false
	}
	for i in 0 ..< len(p) {
		c := p[i]
		if c == '\\' || c == ':' || c < 0x20 {
			return false
		}
	}
	start := 0
	for i in 0 ..= len(p) {
		if i == len(p) || p[i] == '/' {
			comp := p[start:i]
			if comp == "" || comp == ".." {
				return false
			}
			start = i + 1
		}
	}
	return true
}

dir_of :: proc(path: string) -> string {
	i := strings.last_index_byte(path, '/')
	if i < 0 {
		return ""
	}
	if i == 0 {
		return "/"
	}
	return path[:i]
}

join_path :: proc(dir, name: string) -> string {
	if dir == "" {
		return name
	}
	if strings.has_suffix(dir, "/") {
		return fmt.aprintf("%s%s", dir, name)
	}
	return fmt.aprintf("%s/%s", dir, name)
}

read_small_file :: proc(path: string, limit: i64) -> (data: []u8, problem: string) {
	f, err := os.open(path)
	if err != nil {
		return nil, fmt.aprintf("cannot open: %v", err)
	}
	defer os.close(f)
	size, serr := os.file_size(f)
	if serr != nil || size < 0 {
		return nil, "cannot read the file size"
	}
	if size > limit {
		return nil, fmt.aprintf("file is %d bytes, over the %d byte limit for an index", size, limit)
	}
	data = make([]u8, int(size))
	if i64(read_full(f, data)) != size {
		return nil, "short read"
	}
	return data, ""
}

// Parses "<prefix>-00001-of-00004.safetensors" into (1, 4).
shard_number :: proc(name: string) -> (idx, total: u64, ok: bool) {
	base := name
	slash := strings.last_index_byte(base, '/')
	if slash >= 0 {
		base = base[slash + 1:]
	}
	if !strings.has_suffix(base, ".safetensors") {
		return 0, 0, false
	}
	base = base[:len(base) - len(".safetensors")]
	of := strings.last_index(base, "-of-")
	if of < 0 {
		return 0, 0, false
	}
	total_s := base[of + 4:]
	head := base[:of]
	dash := strings.last_index_byte(head, '-')
	if dash < 0 {
		return 0, 0, false
	}
	idx_s := head[dash + 1:]
	i, iok := parse_u64(idx_s)
	t, tok := parse_u64(total_s)
	if !iok || !tok {
		return 0, 0, false
	}
	return i, t, true
}

check_shard_sequence :: proc(r: ^Report, s: ^File_Summary, shards: []string) {
	declared: map[u64]bool
	seen: map[u64]bool
	defer delete(declared)
	defer delete(seen)
	for name in shards {
		i, t, ok := shard_number(name)
		if !ok {
			continue
		}
		declared[t] = true
		if i == 0 || i > t {
			add_finding(r, s, .Warning, "index-shard-sequence", "", fmt.aprintf("shard %q has number %d outside 1 to %d", name, i, t))
			continue
		}
		seen[i] = true
	}
	if len(declared) > 1 {
		add_finding(r, s, .Warning, "index-shard-sequence", "", "shard file names disagree on the total shard count")
		return
	}
	for t in declared {
		if t > MAX_SHARD_SEQUENCE {
			add_finding(r, s, .Warning, "index-shard-sequence", "", fmt.aprintf("shard names claim %d shards; not checking a sequence that long", t))
			continue
		}
		for i in 1 ..= t {
			if !seen[i] {
				add_finding(
					r,
					s,
					.Warning,
					"index-shard-sequence",
					"",
					fmt.aprintf("shard %d of %d is never referenced by weight_map; a partial upload or a stale index", i, t),
				)
			}
		}
	}
}

audit_index :: proc(r: ^Report, path: string) -> ^File_Summary {
	if existing, ok := r.by_path[path]; ok {
		return existing
	}
	s := new_summary(r, path, .Index)
	defer finish_file(s)

	data, problem := read_small_file(path, MAX_INDEX_BYTES)
	if problem != "" {
		add_finding(r, s, .Error, "file-unreadable", "", problem)
		return s
	}
	s.readable = true
	s.file_size = u64(len(data))
	utf_ok, bad_at := valid_utf8(data)
	if !utf_ok {
		add_finding(r, s, .Error, "index-json", "", fmt.aprintf("index is not valid UTF-8 at byte %d", bad_at))
		return s
	}
	root, p := parse_json(data)
	if root == nil {
		add_finding(r, s, .Error, "index-json", "", fmt.aprintf("%s: %s (byte %d)", p.err_code, p.err, p.err_pos))
		return s
	}
	wm := find_member(root, "weight_map")
	if wm == nil || wm.kind != .Object {
		add_finding(r, s, .Error, "index-shape", "", fmt.aprintf("weight_map must be an object, found %s", json_kind_name(wm)))
		return s
	}
	s.parsed = true

	meta := find_member(root, "metadata")
	if ts := find_member(meta, "total_size"); ts != nil {
		if ts.kind == .Number && ts.is_uint {
			s.declared_total = ts.uint_val
			s.has_declared_total = true
		} else {
			add_finding(r, s, .Warning, "index-total-size", "", fmt.aprintf("metadata.total_size is %s, not a non negative integer", json_kind_name(ts)))
		}
	}

	dir := dir_of(path)
	entries := make([dynamic]Map_Entry, 0, len(wm.members))
	shard_set: map[string]bool
	mapped: map[string]bool
	for m in wm.members {
		mapped[m.key] = true
		if m.value.kind != .String {
			add_finding(r, s, .Error, "index-shape", m.key, fmt.aprintf("weight_map value must be a file name, found %s", json_kind_name(m.value)))
			continue
		}
		if !safe_relative(m.value.str) {
			add_finding(
				r,
				s,
				.Error,
				"index-path-unsafe",
				m.key,
				fmt.aprintf("shard path %q is not a plain relative path inside the model directory", m.value.str),
			)
			continue
		}
		shard_set[m.value.str] = true
		append(&entries, Map_Entry{m.key, m.value.str})
	}
	s.mapped_tensors = len(wm.members)
	shards := sorted_keys(shard_set)
	s.shard_count = len(shards)

	summaries: map[string]^File_Summary
	for name in shards {
		sh := audit_shard_path(r, join_path(dir, name))
		summaries[name] = sh
		if !sh.readable {
			add_finding(r, s, .Error, "index-shard-missing", "", fmt.aprintf("referenced shard %q could not be opened", name))
		}
	}

	owner: map[string]string
	actual_total: u64 = 0
	all_parsed := true
	for name in shards {
		sh := summaries[name]
		if !sh.parsed {
			all_parsed = false
			continue
		}
		for t in sh.tensors {
			if prev, dup := owner[t.name]; dup {
				add_finding(
					r,
					s,
					.Error,
					"index-tensor-duplicate",
					t.name,
					fmt.aprintf("tensor is stored in both %q and %q; which copy loads depends on the loader", prev, name),
				)
				continue
			}
			owner[t.name] = name
			actual_total += tensor_size(t)
			if !mapped[t.name] {
				add_finding(
					r,
					s,
					.Warning,
					"index-tensor-orphan",
					t.name,
					fmt.aprintf("tensor is in %q but missing from weight_map, so sharded loaders never load it", name),
				)
			}
		}
	}

	for e in entries {
		sh := summaries[e.file]
		if sh == nil || !sh.parsed {
			continue
		}
		if _, found := sh.tensor_index[e.tensor]; !found {
			where_msg := ""
			if actual, elsewhere := owner[e.tensor]; elsewhere {
				where_msg = fmt.aprintf("; it actually lives in %q", actual)
			}
			add_finding(
				r,
				s,
				.Error,
				"index-tensor-missing",
				e.tensor,
				fmt.aprintf("weight_map points to %q but that shard has no such tensor%s", e.file, where_msg),
			)
		}
	}

	if s.has_declared_total && all_parsed && actual_total != s.declared_total {
		add_finding(
			r,
			s,
			.Warning,
			"index-total-size",
			"",
			fmt.aprintf("metadata.total_size is %d but the shards hold %d tensor bytes (difference %d)", s.declared_total, actual_total, i64(actual_total) - i64(s.declared_total)),
		)
	}
	check_shard_sequence(r, s, shards)
	return s
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

severity_label :: proc(sev: Severity) -> string {
	return sev == .Error ? "error" : "warning"
}

dtype_counts :: proc(s: ^File_Summary) -> map[string]int {
	counts: map[string]int
	for t in s.tensors {
		if t.dtype != "" {
			counts[t.dtype] += 1
		}
	}
	return counts
}

totals :: proc(r: ^Report) -> (errors, warnings: int) {
	for s in r.files {
		errors += s.errors
		warnings += s.warnings
	}
	return
}

print_text :: proc(r: ^Report, errors, warnings: int) {
	b := strings.builder_make()
	fmt.sbprintf(&b, "safetensors shard audit: %d files, %d errors, %d warnings\n", len(r.files), errors, warnings)
	for s in r.files {
		kind := s.kind == .Index ? "INDEX" : "SHARD"
		fmt.sbprintf(&b, "\n%s %s\n", kind, s.path)
		if s.kind == .Index && s.parsed {
			fmt.sbprintf(&b, "  %d mapped tensors across %d shards", s.mapped_tensors, s.shard_count)
			if s.has_declared_total {
				fmt.sbprintf(&b, ", declared total %s", human_bytes(s.declared_total))
			}
			strings.write_string(&b, "\n")
		}
		if s.kind == .Shard && s.parsed {
			fmt.sbprintf(
				&b,
				"  %s file, header %s, %d tensors, %s tensor data, %d metadata keys\n",
				human_bytes(s.file_size),
				human_bytes(s.header_len),
				len(s.tensors),
				human_bytes(s.tensor_bytes),
				s.metadata_count,
			)
			counts := dtype_counts(s)
			if len(counts) > 0 {
				strings.write_string(&b, "  dtypes")
				for k in sorted_keys(counts) {
					fmt.sbprintf(&b, " %s x%d", k, counts[k])
				}
				strings.write_string(&b, "\n")
			}
		}
		if s.scanned {
			fmt.sbprintf(
				&b,
				"  scan: %d float tensors, %d values, %d NaN, %d Inf, %d all zero, max |x| %.4e\n",
				s.scan.tensors,
				s.scan.values,
				s.scan.nan,
				s.scan.inf,
				s.scan.zero_tensors,
				s.scan.max_abs,
			)
		} else if s.scan_skipped {
			strings.write_string(&b, "  scan: skipped because the layout has errors\n")
		}
		if len(s.findings) == 0 {
			strings.write_string(&b, "  ok\n")
		}
		for f in s.findings {
			label := f.severity == .Error ? "ERROR" : "WARN"
			fmt.sbprintf(&b, "  %-5s %-22s ", label, f.code)
			if f.tensor != "" {
				fmt.sbprintf(&b, "%q: ", f.tensor)
			}
			fmt.sbprintf(&b, "%s\n", f.message)
		}
	}
	fmt.print(strings.to_string(b))
}

write_json_string :: proc(b: ^strings.Builder, s: string) {
	strings.write_byte(b, '"')
	for i in 0 ..< len(s) {
		c := s[i]
		switch c {
		case '"':
			strings.write_string(b, "\\\"")
		case '\\':
			strings.write_string(b, "\\\\")
		case '\n':
			strings.write_string(b, "\\n")
		case '\r':
			strings.write_string(b, "\\r")
		case '\t':
			strings.write_string(b, "\\t")
		case:
			if c < 0x20 || c == 0x7F {
				fmt.sbprintf(b, "\\u%04x", u32(c))
			} else {
				strings.write_byte(b, c)
			}
		}
	}
	strings.write_byte(b, '"')
}

print_json :: proc(r: ^Report, errors, warnings: int) {
	b := strings.builder_make()
	fmt.sbprintf(&b, "{\"tool\":\"safetensors-shard-auditor\",\"version\":\"%s\",\"errors\":%d,\"warnings\":%d,\"files\":[", VERSION, errors, warnings)
	for s, fi in r.files {
		if fi > 0 {
			strings.write_byte(&b, ',')
		}
		strings.write_string(&b, "{\"path\":")
		write_json_string(&b, s.path)
		fmt.sbprintf(
			&b,
			",\"kind\":\"%s\",\"readable\":%v,\"parsed\":%v,\"errors\":%d,\"warnings\":%d,\"file_size\":%d",
			s.kind == .Index ? "index" : "shard",
			s.readable,
			s.parsed,
			s.errors,
			s.warnings,
			s.file_size,
		)
		if s.kind == .Index {
			fmt.sbprintf(&b, ",\"mapped_tensors\":%d,\"shards\":%d,\"declared_total_size\":", s.mapped_tensors, s.shard_count)
			if s.has_declared_total {
				fmt.sbprintf(&b, "%d", s.declared_total)
			} else {
				strings.write_string(&b, "null")
			}
		} else {
			fmt.sbprintf(
				&b,
				",\"header_len\":%d,\"data_len\":%d,\"tensors\":%d,\"tensor_bytes\":%d,\"metadata_keys\":%d,\"dtypes\":{",
				s.header_len,
				s.data_len,
				len(s.tensors),
				s.tensor_bytes,
				s.metadata_count,
			)
			counts := dtype_counts(s)
			for k, ki in sorted_keys(counts) {
				if ki > 0 {
					strings.write_byte(&b, ',')
				}
				write_json_string(&b, k)
				fmt.sbprintf(&b, ":%d", counts[k])
			}
			strings.write_string(&b, "},\"scan\":")
			if s.scanned {
				fmt.sbprintf(
					&b,
					"{\"float_tensors\":%d,\"bytes\":%d,\"values\":%d,\"nan\":%d,\"inf\":%d,\"all_zero_tensors\":%d,\"max_abs\":%.6e}",
					s.scan.tensors,
					s.scan.bytes,
					s.scan.values,
					s.scan.nan,
					s.scan.inf,
					s.scan.zero_tensors,
					s.scan.max_abs,
				)
			} else {
				strings.write_string(&b, "null")
			}
		}
		strings.write_string(&b, ",\"findings\":[")
		for f, i in s.findings {
			if i > 0 {
				strings.write_byte(&b, ',')
			}
			fmt.sbprintf(&b, "{\"severity\":\"%s\",\"code\":", severity_label(f.severity))
			write_json_string(&b, f.code)
			strings.write_string(&b, ",\"tensor\":")
			write_json_string(&b, f.tensor)
			strings.write_string(&b, ",\"message\":")
			write_json_string(&b, f.message)
			strings.write_byte(&b, '}')
		}
		strings.write_string(&b, "]}")
	}
	strings.write_string(&b, "]}\n")
	fmt.print(strings.to_string(b))
}

USAGE :: `safetensors-shard-auditor ` + VERSION + `

Audits .safetensors model files and model.safetensors.index.json shard maps
before anything loads them.

usage:
  SafetensorsShardAuditor [options] <file.safetensors | index.json> ...

options:
  --scan               stream every tensor and count NaN, Inf and all zero tensors
  --json               print one JSON report on stdout
  --strict             exit 1 on warnings as well as errors
  --max-header=BYTES   largest header to accept (default 100000000)
  --max-per-code=N     findings listed per code per file, 0 for all (default 20)
  --version            print the version
  -h, --help           show this help

exit codes:
  0  no errors (and no warnings under --strict)
  1  findings at or above the failing severity
  2  usage error or an input file named on the command line could not be read
`

usage_error :: proc(msg: string) {
	fmt.eprintf("error: %s\n\n%s", msg, USAGE)
	os.exit(EXIT_USAGE)
}

main :: proc() {
	opts := Options {
		max_header   = DEFAULT_MAX_HEADER,
		max_per_code = DEFAULT_MAX_PER_CODE,
	}
	paths: [dynamic]string
	only_paths := false
	for arg in os.args[1:] {
		if only_paths || !strings.has_prefix(arg, "-") || arg == "-" {
			append(&paths, arg)
			continue
		}
		switch {
		case arg == "--":
			only_paths = true
		case arg == "--scan":
			opts.scan = true
		case arg == "--json":
			opts.json = true
		case arg == "--strict":
			opts.strict = true
		case arg == "-h" || arg == "--help":
			fmt.print(USAGE)
			os.exit(EXIT_OK)
		case arg == "--version":
			fmt.println(VERSION)
			os.exit(EXIT_OK)
		case strings.has_prefix(arg, "--max-header="):
			v, ok := parse_u64(arg[len("--max-header="):])
			if !ok || v == 0 {
				usage_error("--max-header needs a positive byte count")
			}
			opts.max_header = v
		case strings.has_prefix(arg, "--max-per-code="):
			v, ok := parse_u64(arg[len("--max-per-code="):])
			if !ok || v > 1_000_000 {
				usage_error("--max-per-code needs a count between 0 and 1000000")
			}
			opts.max_per_code = int(v)
		case:
			usage_error(fmt.aprintf("unknown option %s", arg))
		}
	}
	if len(paths) == 0 {
		usage_error("no input files")
	}

	r := Report {
		opts = opts,
	}
	for p in paths {
		s: ^File_Summary
		if strings.has_suffix(p, ".json") {
			s = audit_index(&r, p)
		} else {
			s = audit_shard_path(&r, p)
		}
		if !s.readable {
			r.io_failure = true
		}
	}

	errors, warnings := totals(&r)
	if opts.json {
		print_json(&r, errors, warnings)
	} else {
		print_text(&r, errors, warnings)
	}
	code := EXIT_OK
	if errors > 0 || (opts.strict && warnings > 0) {
		code = EXIT_FINDINGS
	}
	if r.io_failure {
		code = EXIT_USAGE
	}
	os.exit(code)
}
