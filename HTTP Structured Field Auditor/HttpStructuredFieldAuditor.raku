#!/usr/bin/env raku
use v6.d;

# HTTP Structured Field Auditor
# Strict RFC 9651 parser and serializer plus field aware checks for real headers.
# See README.md in this folder for the full explanation.

# ---------------------------------------------------------------------------
# Limits and registries
# ---------------------------------------------------------------------------

constant MAX-FIELD-BYTES = 65536;          # refuse to parse absurd field values
constant CLOCK-SKEW      = 60;             # seconds of tolerance for created times
constant MAX-INTEGER     = 999_999_999_999_999;
constant B64-ALPHABET    = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
constant B32-ALPHABET    = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';

my %B64-VALUE = B64-ALPHABET.ords.kv.map(-> $k, $v { $v => $k });
my %B32-VALUE = B32-ALPHABET.ords.kv.map(-> $k, $v { $v => $k });
my $TCHAR-EXTRA = set "!#\$%&'*+-.^_`|~".ords;

# ---------------------------------------------------------------------------
# Character classes, all on code points so CR LF never fuses into one grapheme
# ---------------------------------------------------------------------------

sub is-digit(Int $c --> Bool)   { 0x30 <= $c <= 0x39 }
sub is-lcalpha(Int $c --> Bool) { 0x61 <= $c <= 0x7A }
sub is-ucalpha(Int $c --> Bool) { 0x41 <= $c <= 0x5A }
sub is-alpha(Int $c --> Bool)   { is-lcalpha($c) || is-ucalpha($c) }
sub is-lchex(Int $c --> Bool)   { is-digit($c) || 0x61 <= $c <= 0x66 }
sub is-tchar(Int $c --> Bool)   { is-alpha($c) || is-digit($c) || $c (elem) $TCHAR-EXTRA }
sub is-key-char(Int $c --> Bool) {
    is-lcalpha($c) || is-digit($c) || $c == 0x5F || $c == 0x2D || $c == 0x2E || $c == 0x2A
}
sub is-int($v --> Bool) { $v ~~ Int && $v !~~ Bool }

# ---------------------------------------------------------------------------
# Data model. Raku types map onto RFC 9651 types:
#   Int -> Integer, Rat -> Decimal (exact, never a float), Str -> String,
#   Bool -> Boolean, Blob -> Byte Sequence, plus the three wrappers below.
# ---------------------------------------------------------------------------

class SF::Token {
    has Str $.value is required;
}

class SF::Date {
    has Int $.seconds is required;
}

class SF::DisplayString {
    # Stored as UTF-8 bytes so a round trip is byte exact. Raku strings are
    # normalized graphemes, so keeping only a Str would silently rewrite
    # non NFC input on the way back out.
    has Blob $.bytes is required;
    method from-str(Str $s) { self.new(bytes => $s.encode('utf8')) }
    method Str { $!bytes.decode('utf8') }
}

class SF::OrderedMap {
    has @!keys;
    has %!values;
    # Returns True when the key already existed. RFC 9651 says the later value
    # wins but the key keeps its original position.
    method set(Str $k, \v --> Bool) {
        my $dup = %!values{$k}:exists;
        @!keys.push($k) unless $dup;
        %!values{$k} = v;
        $dup
    }
    method get(Str $k) { %!values{$k} }
    method has(Str $k --> Bool) { %!values{$k}:exists }
    method keys { @!keys.List }
    method pairs { @!keys.map({ $_ => %!values{$_} }).List }
    method elems { +@!keys }
}

class SF::Item {
    has $.value is required;
    has SF::OrderedMap $.params = SF::OrderedMap.new;
}

class SF::InnerList {
    has @.items;
    has SF::OrderedMap $.params = SF::OrderedMap.new;
}

class X::SF::Parse is Exception {
    has Str $.input;
    has Int $.pos;
    has Str $.reason;
    method message { "$!reason at offset $!pos" }
    # Two line pointer under the offending character, clipped for long values.
    method caret(Int :$width = 100 --> Str) {
        my $start = max(0, $!pos - $width div 2);
        my $slice = $!input.substr($start, $width).trans(["\t", "\r", "\n"] => [' ', ' ', ' ']);
        my $prefix = $start > 0 ?? '...' !! '';
        "$prefix$slice\n" ~ (' ' x ($prefix.chars + $!pos - $start)) ~ '^'
    }
}

class X::SF::Serialize is Exception {
    has Str $.reason;
    method message { $!reason }
}

# ---------------------------------------------------------------------------
# Base64 and Base32
# ---------------------------------------------------------------------------

sub b64-encode(Blob $b --> Str) {
    my @out;
    for $b.list.rotor(3, :partial) -> @g {
        my $n = (@g[0] +< 16) +| ((@g[1] // 0) +< 8) +| (@g[2] // 0);
        my @ch = (18, 12, 6, 0).map({ B64-ALPHABET.substr(($n +> $_) +& 63, 1) });
        @ch[3] = '=' if @g < 3;
        @ch[2] = '=' if @g < 2;
        @out.push: @ch.join;
    }
    @out.join
}

sub b32-encode(Blob $b --> Str) {
    my $acc = 0;
    my $bits = 0;
    my @out;
    for $b.list -> $byte {
        $acc = ($acc +< 8) +| $byte;
        $bits += 8;
        while $bits >= 5 {
            $bits -= 5;
            @out.push: B32-ALPHABET.substr(($acc +> $bits) +& 31, 1);
        }
        $acc +&= (1 +< $bits) - 1;
    }
    @out.push: B32-ALPHABET.substr(($acc +< (5 - $bits)) +& 31, 1) if $bits > 0;
    my $s = @out.join;
    $s ~ ('=' x ((8 - $s.chars % 8) % 8))
}

sub b32-decode(Str $s --> Blob) {
    my $acc = 0;
    my $bits = 0;
    my @out;
    for $s.subst(/'='+ $/, '').uc.ords -> $c {
        die "invalid base32 character '{$c.chr}'" without %B32-VALUE{$c};
        $acc = ($acc +< 5) +| %B32-VALUE{$c};
        $bits += 5;
        if $bits >= 8 {
            $bits -= 8;
            @out.push: ($acc +> $bits) +& 0xFF;
            $acc +&= (1 +< $bits) - 1;
        }
    }
    Blob.new(@out)
}

# ---------------------------------------------------------------------------
# Parser: a direct transcription of RFC 9651 section 4.2 on code points.
# Every failure carries the offset so the CLI can point at the exact byte.
# ---------------------------------------------------------------------------

class SF::Parser {
    has Str $!src;
    has @!c;
    has Int $!i = 0;
    has @.warnings;

    submethod BUILD(Str :$input!) {
        $!src = $input;
        @!c = $input.ords;
    }

    method new(Str $input) { self.bless(:$input) }

    method !eof(--> Bool) { $!i >= @!c.elems }
    method !peek(--> Int) { $!i < @!c.elems ?? @!c[$!i] !! -1 }
    method !slice(Int $a, Int $b --> Str) { chrs(@!c[$a ..^ $b]) }
    method !fail(Str $reason, Int $pos = $!i) {
        X::SF::Parse.new(input => $!src, :$pos, :$reason).throw
    }
    method !warn(Str $code, Str $message, Int $pos = $!i) {
        @!warnings.push: %(:$code, :$message, :$pos);
    }
    method !skip-sp { $!i++ while self!peek == 0x20 }
    method !skip-ows {
        loop {
            my $c = self!peek;
            last unless $c == 0x20 || $c == 0x09;
            $!i++;
        }
    }

    method parse(Str $type) {
        self!fail("field value is {@!c.elems} characters, over the {MAX-FIELD-BYTES} limit", 0)
            if @!c.elems > MAX-FIELD-BYTES;
        for @!c.kv -> $k, $cp {
            self!fail(sprintf('non ASCII character U+%04X, structured fields are ASCII only', $cp), $k)
                if $cp > 0x7F;
        }
        self!skip-sp;
        my $out = do given $type {
            when 'list'       { self!list }
            when 'dictionary' { self!dictionary }
            when 'item'       { self!item }
            default           { die "unknown field type '$type', expected list, dictionary or item" }
        };
        self!skip-sp;
        unless self!eof {
            self!fail($type eq 'item' && self!peek == 0x2C
                ?? 'an item field cannot contain a top level comma, repeated field lines are joined with commas'
                !! "unexpected '{self!peek.chr}' after the end of the value");
        }
        $out
    }

    method !list {
        my @members;
        while !self!eof {
            @members.push: self!item-or-inner-list;
            self!skip-ows;
            return @members if self!eof;
            self!fail("expected ',' between list members, found '{self!peek.chr}'") unless self!peek == 0x2C;
            $!i++;
            self!skip-ows;
            self!fail('trailing comma at the end of a list') if self!eof;
        }
        @members
    }

    method !dictionary {
        my $dict = SF::OrderedMap.new;
        while !self!eof {
            my $at = $!i;
            my $key = self!key;
            my $member;
            if self!peek == 0x3D {
                $!i++;
                $member = self!item-or-inner-list;
            }
            else {
                $member = SF::Item.new(value => True, params => self!parameters);
            }
            self!warn('duplicate-key', "dictionary key '$key' appears more than once, only the last value is kept", $at)
                if $dict.set($key, $member);
            self!skip-ows;
            return $dict if self!eof;
            self!fail("expected ',' between dictionary members, found '{self!peek.chr}'") unless self!peek == 0x2C;
            $!i++;
            self!skip-ows;
            self!fail('trailing comma at the end of a dictionary') if self!eof;
        }
        $dict
    }

    method !item-or-inner-list {
        self!peek == 0x28 ?? self!inner-list !! self!item
    }

    method !inner-list {
        my $open = $!i;
        $!i++;
        my @items;
        while !self!eof {
            self!skip-sp;
            last if self!eof;
            if self!peek == 0x29 {
                $!i++;
                return SF::InnerList.new(:@items, params => self!parameters);
            }
            @items.push: self!item;
            my $c = self!peek;
            self!fail("expected a space or ')' inside an inner list, found {$c < 0 ?? 'end of input' !! "'{$c.chr}'"}")
                unless $c == 0x20 || $c == 0x29;
        }
        self!fail("inner list opened here is never closed", $open)
    }

    method !item {
        my $value = self!bare-item;
        SF::Item.new(:$value, params => self!parameters)
    }

    method !parameters {
        my $params = SF::OrderedMap.new;
        while self!peek == 0x3B {
            $!i++;
            self!skip-sp;
            my $at = $!i;
            my $key = self!key;
            my $value = True;
            if self!peek == 0x3D {
                $!i++;
                $value = self!bare-item;
            }
            self!warn('duplicate-param', "parameter '$key' appears more than once, only the last value is kept", $at)
                if $params.set($key, $value);
        }
        $params
    }

    method !key(--> Str) {
        my $c = self!peek;
        unless is-lcalpha($c) || $c == 0x2A {
            if is-ucalpha($c) {
                my $start = $!i;
                my $end = $start;
                $end++ while $end < @!c.elems && is-tchar(@!c[$end]);
                self!fail("keys must be lowercase, '{self!slice($start, $end)}' is not a valid key");
            }
            self!fail($c < 0 ?? 'expected a key, found end of input'
                             !! "expected a key starting with a lowercase letter or '*', found '{$c.chr}'");
        }
        my $start = $!i;
        $!i++ while is-key-char(self!peek);
        if is-ucalpha(self!peek) {
            self!fail('keys must be lowercase, uppercase letter inside a key');
        }
        self!slice($start, $!i)
    }

    method !bare-item {
        my $c = self!peek;
        return self!number   if $c == 0x2D || is-digit($c);
        return self!string   if $c == 0x22;
        return self!token    if $c == 0x2A || is-alpha($c);
        return self!bytes    if $c == 0x3A;
        return self!boolean  if $c == 0x3F;
        return self!date     if $c == 0x40;
        return self!display  if $c == 0x25;
        self!fail($c < 0 ?? 'expected a value, found end of input'
                         !! "expected a value, found '{$c.chr}'");
    }

    method !number {
        my $start = $!i;
        my $sign = 1;
        if self!peek == 0x2D {
            $!i++;
            $sign = -1;
        }
        self!fail('expected a digit') unless is-digit(self!peek);
        my $digits = $!i;
        my $dot = -1;
        loop {
            my $c = self!peek;
            if is-digit($c) {
                $!i++;
            }
            elsif $dot < 0 && $c == 0x2E {
                self!fail('decimal has more than 12 integer digits', $start) if $!i - $digits > 12;
                $dot = $!i;
                $!i++;
            }
            else {
                last;
            }
            my $len = $!i - $digits;
            self!fail('integer has more than 15 digits', $start) if $dot < 0 && $len > 15;
            self!fail('decimal is longer than 16 characters', $start) if $dot >= 0 && $len > 16;
        }
        return $sign * self!slice($digits, $!i).Int if $dot < 0;
        self!fail("decimal cannot end with '.'", $dot) if $dot == $!i - 1;
        my $frac-len = $!i - $dot - 1;
        self!fail('decimal has more than 3 fractional digits', $start) if $frac-len > 3;
        my $scale = 10 ** $frac-len;
        my $whole = self!slice($digits, $dot).Int;
        my $frac  = self!slice($dot + 1, $!i).Int;
        $sign * Rat.new($whole * $scale + $frac, $scale)
    }

    method !string {
        my $open = $!i;
        $!i++;
        my @out;
        while !self!eof {
            my $c = @!c[$!i++];
            if $c == 0x5C {
                self!fail('string ends right after a backslash') if self!eof;
                my $n = @!c[$!i++];
                self!fail('invalid escape, only \" and \\ may follow a backslash', $!i - 2)
                    unless $n == 0x22 || $n == 0x5C;
                @out.push: $n;
            }
            elsif $c == 0x22 {
                return chrs(@out);
            }
            elsif $c < 0x20 || $c > 0x7E {
                self!fail('control character inside a string', $!i - 1);
            }
            else {
                @out.push: $c;
            }
        }
        self!fail('string opened here is never closed', $open)
    }

    method !token {
        my $start = $!i;
        $!i++;
        loop {
            my $c = self!peek;
            last unless is-tchar($c) || $c == 0x3A || $c == 0x2F;
            $!i++;
        }
        SF::Token.new(value => self!slice($start, $!i))
    }

    method !bytes {
        my $open = $!i;
        $!i++;
        my $end = $!i;
        $end++ while $end < @!c.elems && @!c[$end] != 0x3A;
        self!fail('byte sequence opened here has no closing colon', $open) if $end >= @!c.elems;
        my @chars = @!c[$!i ..^ $end];
        for @chars.kv -> $k, $c {
            self!fail("invalid base64 character '{$c.chr}' in byte sequence", $!i + $k)
                unless is-alpha($c) || is-digit($c) || $c == 0x2B || $c == 0x2F || $c == 0x3D;
        }
        my $blob = self!b64-decode(@chars, $!i);
        $!i = $end + 1;
        $blob
    }

    method !b64-decode(@chars, Int $at --> Blob) {
        my $pad = 0;
        $pad++ while $pad < @chars && @chars[* - 1 - $pad] == 0x3D;
        my @data = @chars[0 ..^ (@chars - $pad)];
        for @data.kv -> $k, $c {
            self!fail("'=' padding in the middle of a byte sequence", $at + $k) if $c == 0x3D;
        }
        self!fail('base64 length is impossible (one leftover character)', $at) if @data % 4 == 1;
        my $want = (4 - @data % 4) % 4;
        if $pad == 0 && $want > 0 {
            self!warn('base64-unpadded', 'byte sequence is missing its = padding, accepted but not canonical', $at);
        }
        elsif $pad != $want {
            self!fail("byte sequence has $pad padding characters, expected $want", $at);
        }
        my $acc = 0;
        my $bits = 0;
        my @out;
        for @data -> $c {
            $acc = ($acc +< 6) +| %B64-VALUE{$c};
            $bits += 6;
            if $bits >= 8 {
                $bits -= 8;
                @out.push: ($acc +> $bits) +& 0xFF;
                $acc +&= (1 +< $bits) - 1;
            }
        }
        self!warn('base64-pad-bits', 'byte sequence has non zero padding bits, accepted but not canonical', $at)
            if $acc != 0;
        Blob.new(@out)
    }

    method !boolean {
        $!i++;
        my $c = self!peek;
        if $c == 0x31 { $!i++; return True }
        if $c == 0x30 { $!i++; return False }
        self!fail('a boolean must be ?1 or ?0');
    }

    method !date {
        my $at = $!i;
        $!i++;
        my $n = self!number;
        self!fail('a date must be a whole number of seconds', $at) unless $n ~~ Int;
        SF::Date.new(seconds => $n)
    }

    method !display {
        my $open = $!i;
        $!i++;
        self!fail("a display string must start with %\"") unless self!peek == 0x22;
        $!i++;
        my @bytes;
        while !self!eof {
            my $c = @!c[$!i++];
            if $c < 0x20 || $c > 0x7E {
                self!fail('control character inside a display string', $!i - 1);
            }
            elsif $c == 0x25 {
                self!fail('percent escape is cut off', $!i - 1) if $!i + 2 > @!c.elems;
                my $h = @!c[$!i];
                my $l = @!c[$!i + 1];
                self!fail('percent escape must be two lowercase hex digits', $!i - 1)
                    unless is-lchex($h) && is-lchex($l);
                @bytes.push: :16(chrs($h, $l));
                $!i += 2;
            }
            elsif $c == 0x22 {
                my $blob = Blob.new(@bytes);
                try { $blob.decode('utf8'); CATCH { default { self!fail('display string is not valid UTF-8', $open) } } }
                return SF::DisplayString.new(bytes => $blob);
            }
            else {
                @bytes.push: $c;
            }
        }
        self!fail('display string opened here is never closed', $open)
    }
}

sub sf-parse(Str $type, *@lines) is export {
    # RFC 9110 combines repeated field lines with a comma before parsing.
    my $p = SF::Parser.new(@lines.join(', '));
    my $value = $p.parse($type);
    ($value, $p.warnings.List)
}

# ---------------------------------------------------------------------------
# Serializer: RFC 9651 section 4.1. Refuses anything that cannot round trip.
# ---------------------------------------------------------------------------

sub round-half-even(Rational $x --> Int) {
    my $f = $x.floor;
    my $d = $x - $f;
    return $f     if $d < 1/2;
    return $f + 1 if $d > 1/2;
    $f %% 2 ?? $f !! $f + 1
}

class SF::Serializer {
    sub fail-ser(Str $reason) { X::SF::Serialize.new(:$reason).throw }

    method key(Str $k --> Str) {
        my @c = $k.ords;
        fail-ser("invalid key '$k'") unless @c && (is-lcalpha(@c[0]) || @c[0] == 0x2A) && all(@c.map(&is-key-char));
        $k
    }

    method list(@members --> Str) {
        @members.map({ self.member($_) }).join(', ')
    }

    method dictionary(SF::OrderedMap $d --> Str) {
        $d.pairs.map(-> $kv {
            my $m = $kv.value;
            ($m ~~ SF::Item && $m.value === True)
                ?? self.key($kv.key) ~ self.params($m.params)
                !! self.key($kv.key) ~ '=' ~ self.member($m)
        }).join(', ')
    }

    method member($m --> Str) {
        return self.item($m) if $m ~~ SF::Item;
        if $m ~~ SF::InnerList {
            return '(' ~ $m.items.map({ self.item($_) }).join(' ') ~ ')' ~ self.params($m.params);
        }
        fail-ser("expected an item or inner list, got {$m.^name}");
    }

    method item(SF::Item $i --> Str) { self.bare($i.value) ~ self.params($i.params) }

    method params(SF::OrderedMap $p --> Str) {
        $p.pairs.map(-> $kv {
            ';' ~ self.key($kv.key) ~ ($kv.value === True ?? '' !! '=' ~ self.bare($kv.value))
        }).join
    }

    method integer(Int $v --> Str) {
        fail-ser("integer $v is outside the RFC 9651 range") if $v.abs > MAX-INTEGER;
        ~$v
    }

    method bare($v --> Str) {
        given $v {
            when Bool { $v ?? '?1' !! '?0' }
            when Int  { self.integer($v) }
            when Rational {
                my $r = round-half-even($v * 1000);
                my $neg = $r < 0;
                $r = $r.abs;
                my $whole = $r div 1000;
                fail-ser("decimal $v has more than 12 integer digits") if $whole.chars > 12;
                my $frac = sprintf('%03d', $r % 1000).subst(/0+ $/, '') || '0';
                ($neg ?? '-' !! '') ~ $whole ~ '.' ~ $frac
            }
            when Num {
                fail-ser("floating point value $v is ambiguous, pass a Rat for a decimal or an Int");
            }
            when Str {
                my @out = '"';
                for $v.ords -> $c {
                    fail-ser("string contains a character outside printable ASCII (U+{$c.base(16)}), use a display string")
                        unless 0x20 <= $c <= 0x7E;
                    @out.push: '\\' if $c == 0x22 || $c == 0x5C;
                    @out.push: $c.chr;
                }
                @out.push: '"';
                @out.join
            }
            when SF::Token {
                my @c = $v.value.ords;
                fail-ser("invalid token '{$v.value}'")
                    unless @c && (is-alpha(@c[0]) || @c[0] == 0x2A)
                        && all(@c.map({ is-tchar($_) || $_ == 0x3A || $_ == 0x2F }));
                $v.value
            }
            when Blob { ':' ~ b64-encode($v) ~ ':' }
            when SF::Date { '@' ~ self.integer($v.seconds) }
            when SF::DisplayString {
                my @out = '%"';
                for $v.bytes.list -> $b {
                    @out.push: ($b == 0x25 || $b == 0x22 || $b < 0x20 || $b > 0x7E)
                        ?? '%' ~ sprintf('%02x', $b)
                        !! $b.chr;
                }
                @out.push: '"';
                @out.join
            }
            default { fail-ser("cannot serialize a {$v.^name} as a bare item") }
        }
    }

    method field(Str $type, $value --> Str) {
        given $type {
            when 'list'       { self.list($value.list) }
            when 'dictionary' { self.dictionary($value) }
            when 'item'       { self.item($value) }
            default           { fail-ser("unknown field type '$type'") }
        }
    }
}

sub sf-serialize(Str $type, $value --> Str) is export { SF::Serializer.field($type, $value) }

# ---------------------------------------------------------------------------
# JSON: a tiny emitter and grammar based reader. Used for --json output and
# for running the httpwg structured-field-tests JSON files.
# ---------------------------------------------------------------------------

class JRaw { has Str $.s }

sub json-str(Str $s --> Str) {
    my @out = '"';
    for $s.ords -> $c {
        if    $c == 0x22 { @out.push: '\\"' }
        elsif $c == 0x5C { @out.push: '\\\\' }
        elsif $c == 0x0A { @out.push: '\\n' }
        elsif $c < 0x20  { @out.push: sprintf('\\u%04x', $c) }
        else             { @out.push: $c.chr }
    }
    @out.push: '"';
    @out.join
}

sub to-json($v --> Str) {
    given $v {
        when JRaw       { $v.s }
        when !.defined  { 'null' }
        when Bool       { $v ?? 'true' !! 'false' }
        when Int        { ~$v }
        when Rational   { $v.denominator == 1 ?? "{$v.numerator}.0" !! $v.Str }
        when Num        { ~$v }
        when Str        { json-str($v) }
        when Associative { '{' ~ $v.keys.sort.map({ json-str($_) ~ ':' ~ to-json($v{$_}) }).join(',') ~ '}' }
        when Positional  { '[' ~ $v.list.map({ to-json($_) }).join(',') ~ ']' }
        default         { json-str(~$v) }
    }
}

sub jobj(*@pairs --> JRaw) {
    JRaw.new(s => '{' ~ @pairs.map({ json-str(.key) ~ ':' ~ to-json(.value) }).join(',') ~ '}')
}

grammar JSONGrammar {
    rule TOP { ^ <value> $ }
    rule object { '{' ~ '}' [ <pair>* % ',' ] }
    rule pair { <string> ':' <value> }
    rule array { '[' ~ ']' [ <value>* % ',' ] }
    proto token value {*}
    token value:sym<number> { '-'? [ 0 | <[1..9]> \d* ] [ '.' \d+ ]? [ <[eE]> <[+-]>? \d+ ]? }
    token value:sym<true>   { <sym> }
    token value:sym<false>  { <sym> }
    token value:sym<null>   { <sym> }
    token value:sym<object> { <object> }
    token value:sym<array>  { <array> }
    token value:sym<string> { <string> }
    token string { '"' ~ '"' [ <piece=.plain> | '\\' <piece=.escape> ]* }
    token plain  { <-["\\\x[00]..\x[1F]]>+ }
    token escape { <["\\/bfnrt]> | 'u' <xdigit> ** 4 }
}

class JSONActions {
    method TOP($/)    { make $<value>.made }
    method object($/) { make %( $<pair>.map(*.made) ) }
    method pair($/)   { make $<string>.made => $<value>.made }
    method array($/)  { make [ $<value>.map(*.made) ] }
    method value:sym<number>($/) {
        make (~$/ ~~ /<[eE]>/) ?? (+$/).Num !! (~$/).contains('.') ?? (~$/).Rat !! (~$/).Int
    }
    method value:sym<true>($/)   { make True }
    method value:sym<false>($/)  { make False }
    method value:sym<null>($/)   { make Any }
    method value:sym<object>($/) { make $<object>.made }
    method value:sym<array>($/)  { make $<array>.made }
    method value:sym<string>($/) { make $<string>.made }
    method string($/) {
        my @cp;
        for $<piece>.list -> $p {
            if $p<xdigit> {
                @cp.push: :16(~$p.substr(1));
            }
            elsif $p.chars == 1 && $p.from > 0 && $/.orig.substr($p.from - 1, 1) eq '\\' {
                @cp.push: %( b => 8, f => 12, n => 10, r => 13, t => 9, '"' => 0x22, '\\' => 0x5C, '/' => 0x2F ){~$p};
            }
            else {
                @cp.append: (~$p).ords;
            }
        }
        my @joined;
        my $k = 0;
        while $k < @cp {
            my $c = @cp[$k];
            if 0xD800 <= $c <= 0xDBFF && $k + 1 < @cp && 0xDC00 <= @cp[$k + 1] <= 0xDFFF {
                @joined.push: 0x10000 + (($c - 0xD800) +< 10) + (@cp[$k + 1] - 0xDC00);
                $k += 2;
            }
            else {
                @joined.push: $c;
                $k++;
            }
        }
        make chrs(@joined)
    }
}

sub from-json(Str $text) {
    my $m = JSONGrammar.parse($text, actions => JSONActions);
    die 'input is not valid JSON' without $m;
    $m.made
}

# SF value to the JSON shape used by the httpwg structured-field-tests suite.
sub bare-to-test($v) {
    given $v {
        when SF::Token         { %( __type => 'token', value => $v.value ) }
        when Blob              { %( __type => 'binary', value => b32-encode($v) ) }
        when SF::Date          { %( __type => 'date', value => $v.seconds ) }
        when SF::DisplayString { %( __type => 'displaystring', value => $v.Str ) }
        default                { $v }
    }
}
sub params-to-test(SF::OrderedMap $p) { [ $p.pairs.map({ [ .key, bare-to-test(.value) ] }) ] }
sub member-to-test($m) {
    $m ~~ SF::InnerList
        ?? [ [ $m.items.map({ [ bare-to-test(.value), params-to-test(.params) ] }) ], params-to-test($m.params) ]
        !! [ bare-to-test($m.value), params-to-test($m.params) ]
}
sub sf-to-test(Str $type, $value) {
    given $type {
        when 'list'       { [ $value.list.map(&member-to-test) ] }
        when 'dictionary' { [ $value.pairs.map({ [ .key, member-to-test(.value) ] }) ] }
        default           { member-to-test($value) }
    }
}

# And back, for serialization vectors.
sub bare-from-test($j) {
    if $j ~~ Associative {
        given $j<__type> {
            when 'token'         { return SF::Token.new(value => $j<value>) }
            when 'binary'        { return b32-decode($j<value>) }
            when 'date'          { return SF::Date.new(seconds => $j<value>.Int) }
            when 'displaystring' { return SF::DisplayString.from-str($j<value>) }
            default              { die "unknown __type '$_'" }
        }
    }
    $j ~~ Num ?? ($j == $j.Int ?? $j.Int !! $j.Rat) !! $j
}
sub params-from-test($j) {
    my $p = SF::OrderedMap.new;
    $p.set(.[0], bare-from-test(.[1])) for $j.list;
    $p
}
sub member-from-test($j) {
    $j[0] ~~ Positional
        ?? SF::InnerList.new(items => $j[0].map({ SF::Item.new(value => bare-from-test(.[0]), params => params-from-test(.[1])) }),
                             params => params-from-test($j[1]))
        !! SF::Item.new(value => bare-from-test($j[0]), params => params-from-test($j[1]))
}
sub sf-from-test(Str $type, $j) {
    given $type {
        when 'list' { [ $j.map(&member-from-test) ] }
        when 'dictionary' {
            my $d = SF::OrderedMap.new;
            $d.set(.[0], member-from-test(.[1])) for $j.list;
            $d
        }
        default { member-from-test($j) }
    }
}

# Normalize base32 padding so a suite that omits '=' still compares equal.
sub strip-b32-padding($j) {
    given $j {
        when Associative {
            $j<__type> && $j<__type> eq 'binary'
                ?? %( __type => 'binary', value => $j<value>.subst(/'='+ $/, '') )
                !! %( $j.kv.map(-> $k, $v { $k => strip-b32-padding($v) }) )
        }
        when Positional { [ $j.list.map(&strip-b32-padding) ] }
        default { $j }
    }
}

# ---------------------------------------------------------------------------
# Field aware checks
# ---------------------------------------------------------------------------

class Diag {
    has Str $.field;
    has Str $.severity;   # error, warn, info
    has Str $.code;
    has Str $.message;
    has Str $.detail = '';
}

sub kind-name($v --> Str) {
    given $v {
        when Bool              { 'a boolean' }
        when Int               { 'an integer' }
        when Rational          { 'a decimal' }
        when Str               { 'a string' }
        when SF::Token         { 'a token' }
        when Blob              { 'a byte sequence' }
        when SF::Date          { 'a date' }
        when SF::DisplayString { 'a display string' }
        when SF::InnerList     { 'an inner list' }
        default                { $v.^name }
    }
}

sub show($v --> Str) {
    my $s = try SF::Serializer.bare($v);
    $s.defined ?? "$s ({kind-name($v)})" !! kind-name($v)
}

# A spec is a '|' separated list of: bool true int uint pos int:A..B dec str token bytes date dstr
sub conforms($v, Str $spec --> Bool) {
    for $spec.split('|') -> $alt {
        my $ok = do given $alt {
            when 'bool'  { $v ~~ Bool }
            when 'true'  { $v === True }
            when 'int'   { is-int($v) }
            when 'uint'  { is-int($v) && $v >= 0 }
            when 'pos'   { is-int($v) && $v > 0 }
            when /^ 'int:' ('-'? \d+) '..' ('-'? \d+) $/ { is-int($v) && +$0 <= $v <= +$1 }
            when 'dec'   { $v ~~ Rational }
            when 'str'   { $v ~~ Str }
            when 'token' { $v ~~ SF::Token }
            when 'bytes' { $v ~~ Blob }
            when 'date'  { $v ~~ SF::Date }
            when 'dstr'  { $v ~~ SF::DisplayString }
            default      { die "bad value spec '$alt'" }
        };
        return True if $ok;
    }
    False
}

sub describe(Str $spec --> Str) {
    $spec.split('|').map({
        when 'bool'  { 'a boolean' }
        when 'true'  { 'a bare flag with no value' }
        when 'int'   { 'an integer' }
        when 'uint'  { 'a non negative integer' }
        when 'pos'   { 'a positive integer' }
        when /^ 'int:' ('-'? \d+) '..' ('-'? \d+) $/ { "an integer from $0 to $1" }
        when 'dec'   { 'a decimal' }
        when 'str'   { 'a string' }
        when 'token' { 'a token' }
        when 'bytes' { 'a byte sequence' }
        when 'date'  { 'a date' }
        when 'dstr'  { 'a display string' }
        default      { $_ }
    }).join(' or ')
}

sub check-params(SF::OrderedMap $p, %schema, Str $where, &r, Str :$unknown = 'info', :@required) {
    for @required -> $k {
        r('error', 'missing-param', "$where is missing required parameter '$k'") unless $p.has($k);
    }
    for $p.pairs -> $kv {
        my $spec = %schema{$kv.key};
        if $spec.defined {
            r('error', 'param-type', "$where parameter '{$kv.key}' must be {describe($spec)}, got {show($kv.value)}")
                unless conforms($kv.value, $spec);
        }
        elsif $unknown ne 'ignore' {
            r($unknown, 'unknown-param', "$where has parameter '{$kv.key}' that this field does not define");
        }
    }
}

sub expect-item($m, Str $where, &r, Str $spec?) {
    unless $m ~~ SF::Item {
        r('error', 'shape', "$where must be a single item, got {kind-name($m)}");
        return Nil;
    }
    if $spec.defined && !conforms($m.value, $spec) {
        r('error', 'value-type', "$where must be {describe($spec)}, got {show($m.value)}");
        return Nil;
    }
    $m
}

# RFC 9218 Priority
sub check-priority($d, &r) {
    for $d.pairs -> $kv {
        given $kv.key {
            when 'u' {
                my $it = expect-item($kv.value, 'u', &r) or next;
                r('error', 'priority-urgency', "u must be an integer from 0 to 7, got {show($it.value)}. "
                    ~ 'RFC 9218 recipients ignore it and fall back to urgency 3')
                    unless conforms($it.value, 'int:0..7');
            }
            when 'i' {
                my $it = expect-item($kv.value, 'i', &r) or next;
                r('error', 'priority-incremental', "i must be a boolean, got {show($it.value)}. Recipients ignore it")
                    unless $it.value ~~ Bool;
            }
            default {
                r('info', 'priority-unknown', "parameter '$_' is not defined by RFC 9218 and is ignored");
            }
        }
    }
}

# RFC 9213 CDN-Cache-Control and other targeted cache controls
my @CC-SECONDS = <max-age s-maxage stale-while-revalidate stale-if-error>;
my @CC-FLAGS = <no-store no-transform must-revalidate proxy-revalidate public immutable must-understand only-if-cached>;
sub check-targeted-cache-control($d, &r) {
    for $d.pairs -> $kv {
        my $k = $kv.key;
        if $k (elem) @CC-SECONDS {
            my $it = expect-item($kv.value, $k, &r) or next;
            unless conforms($it.value, 'uint') {
                r('error', 'cc-seconds', "$k must be a non negative integer, got {show($it.value)}. "
                    ~ 'RFC 9213 says to ignore the directive, so the CDN falls back to its default');
            }
        }
        elsif $k (elem) @CC-FLAGS {
            my $it = expect-item($kv.value, $k, &r) or next;
            r('warn', 'cc-flag-value', "$k takes no value, got {show($it.value)}")
                unless $it.value === True;
        }
        elsif $k eq 'no-cache' | 'private' {
            next if $kv.value ~~ SF::Item && $kv.value.value === True;
            next if $kv.value ~~ SF::InnerList && all($kv.value.items.map({ .value ~~ Str }));
            r('warn', 'cc-field-names', "$k should be bare or an inner list of field name strings");
        }
        else {
            r('info', 'cc-unknown', "directive '$k' is not a standard cache directive");
        }
    }
    if $d.has('no-store') && ($d.has('max-age') || $d.has('s-maxage')) {
        r('warn', 'cc-conflict', 'no-store together with a max-age makes the max-age meaningless');
    }
}

# RFC 9421 HTTP Message Signatures
my @DERIVED-COMPONENTS = <@method @target-uri @authority @scheme @request-target @path @query @query-param @status>;
my %SIG-ALG-LEN = 'ed25519' => 64, 'ecdsa-p256-sha256' => 64, 'ecdsa-p384-sha384' => 96, 'hmac-sha256' => 32;
my @SIG-ALGS = <rsa-pss-sha512 rsa-v1_5-sha256 hmac-sha256 ecdsa-p256-sha256 ecdsa-p384-sha384 ed25519>;
my %COMPONENT-PARAMS = sf => 'true', key => 'str', bs => 'true', req => 'true', tr => 'true', name => 'str';
my %SIG-PARAMS = created => 'int', expires => 'int', nonce => 'str', alg => 'str', keyid => 'str', tag => 'str';

sub check-signature-input($d, &r, Int :$now, Bool :$clock = True, Bool :$accept = False) {
    for $d.pairs -> $kv {
        my $label = $kv.key;
        my $m = $kv.value;
        unless $m ~~ SF::InnerList {
            r('error', 'sig-shape', "label '$label' must be an inner list of component identifiers, got {kind-name($m)}");
            next;
        }
        my %seen;
        my @names;
        for $m.items -> $it {
            unless $it.value ~~ Str {
                r('error', 'sig-component-type', "label '$label' covers {show($it.value)}, component identifiers must be strings");
                next;
            }
            my $name = $it.value;
            @names.push: $name;
            if $name.starts-with('@') {
                r('error', 'sig-unknown-derived', "label '$label' covers unknown derived component \"$name\"")
                    unless $name (elem) @DERIVED-COMPONENTS;
                r('error', 'sig-query-param-name', "label '$label' covers \"@query-param\" without a name parameter")
                    if $name eq '@query-param' && !$it.params.has('name');
            }
            elsif $name ne $name.lc {
                r('error', 'sig-component-case', "label '$label' covers \"$name\", field names in a signature must be lowercase");
            }
            elsif $name !~~ /^ <[a..z0..9!#$%&'*+.^_`|~-]>+ $/ {
                r('error', 'sig-component-name', "label '$label' covers \"$name\" which is not a valid field name");
            }
            check-params($it.params, %COMPONENT-PARAMS, "component \"$name\" in '$label'", &r, unknown => 'warn');
            if $it.params.has('bs') && ($it.params.has('sf') || $it.params.has('key')) {
                r('error', 'sig-bs-combined', "component \"$name\" in '$label' combines bs with sf or key");
            }
            my $identity = SF::Serializer.item($it);
            r('error', 'sig-duplicate-component', "label '$label' covers $identity twice")
                if %seen{$identity}++;
        }
        r('warn', 'sig-covers-nothing', "label '$label' covers no components, the signature only proves the parameters")
            unless $m.items;

        check-params($m.params, %SIG-PARAMS, "signature '$label'", &r, unknown => 'warn');
        next if $accept;

        my $p = $m.params;
        my $created = $p.get('created');
        my $expires = $p.get('expires');
        r('info', 'sig-no-created', "signature '$label' has no created parameter, replay windows cannot be enforced")
            unless $p.has('created');
        if is-int($created) && is-int($expires) && $expires <= $created {
            r('error', 'sig-expiry-order', "signature '$label' expires at $expires, not after created $created");
        }
        if $clock {
            r('error', 'sig-expired', "signature '$label' expired {$now - $expires}s ago (expires=$expires, now=$now)")
                if is-int($expires) && $expires < $now;
            r('warn', 'sig-created-future', "signature '$label' was created {$created - $now}s in the future, check clock skew")
                if is-int($created) && $created > $now + CLOCK-SKEW;
        }
        my $alg = $p.get('alg');
        r('warn', 'sig-unknown-alg', "signature '$label' names alg \"$alg\", which is not in the RFC 9421 registry")
            if $alg ~~ Str && $alg !(elem) @SIG-ALGS;
        my $tag = $p.get('tag');
        if $tag ~~ Str && $tag eq 'web-bot-auth' {
            for <created expires keyid> -> $need {
                r('warn', 'web-bot-auth', "signature '$label' is tagged web-bot-auth but has no $need parameter")
                    unless $p.has($need);
            }
            r('warn', 'web-bot-auth', "signature '$label' is tagged web-bot-auth but does not cover \"@authority\"")
                unless '@authority' (elem) @names;
        }
    }
}

sub check-signature($d, &r) {
    for $d.pairs -> $kv {
        expect-item($kv.value, "signature '{$kv.key}'", &r, 'bytes');
    }
}

# RFC 9530 Digest Fields
my %DIGEST-LEN = 'sha-256' => 32, 'sha-512' => 64;
my @DIGEST-DEPRECATED = <md5 sha unixsum unixcksum adler crc32c>;
sub check-digest($d, &r) {
    for $d.pairs -> $kv {
        my $alg = $kv.key;
        my $it = expect-item($kv.value, $alg, &r, 'bytes') or next;
        if %DIGEST-LEN{$alg}:exists {
            my $want = %DIGEST-LEN{$alg};
            r('error', 'digest-length', "$alg digest is {$it.value.elems} bytes, expected $want. "
                ~ 'Usually a hex digest was base64 encoded, or the digest was truncated')
                unless $it.value.elems == $want;
        }
        elsif $alg (elem) @DIGEST-DEPRECATED {
            r('warn', 'digest-deprecated', "$alg is marked deprecated in the RFC 9530 registry, send sha-256 or sha-512");
        }
        else {
            r('warn', 'digest-unknown', "$alg is not a registered digest algorithm, recipients will skip it");
        }
    }
}

sub check-want-digest($d, &r) {
    for $d.pairs -> $kv {
        expect-item($kv.value, "preference for $kv.key()", &r, 'int:0..10');
    }
}

# RFC 9211 Cache-Status
my @FWD-REASONS = <bypass method uri-miss vary-miss miss request stale partial>;
my %CACHE-STATUS-PARAMS = hit => 'true', fwd => 'token', fwd-status => 'int:100..599', ttl => 'int',
                          stored => 'true', collapsed => 'true', key => 'str', detail => 'str|token';
sub check-cache-status(@list, &r) {
    for @list.kv -> $n, $m {
        my $it = expect-item($m, "cache entry {$n + 1}", &r, 'str|token') or next;
        my $where = "cache '{$it.value ~~ SF::Token ?? $it.value.value !! $it.value}'";
        check-params($it.params, %CACHE-STATUS-PARAMS, $where, &r, unknown => 'info');
        my $fwd = $it.params.get('fwd');
        r('warn', 'cache-status-fwd', "$where uses fwd={$fwd.value}, which is not a registered forward reason")
            if $fwd ~~ SF::Token && $fwd.value !(elem) @FWD-REASONS;
        r('warn', 'cache-status-hit-fwd', "$where says both hit and fwd, a hit is not forwarded unless it was stale or partial")
            if $it.params.has('hit') && $fwd ~~ SF::Token && $fwd.value !(elem) <stale partial>;
    }
}

# RFC 9209 Proxy-Status
my %PROXY-STATUS-PARAMS = error => 'token', next-hop => 'str|token', next-protocol => 'token',
                          received-status => 'int:100..599', details => 'str';
sub check-proxy-status(@list, &r) {
    for @list.kv -> $n, $m {
        my $it = expect-item($m, "proxy entry {$n + 1}", &r, 'str|token') or next;
        check-params($it.params, %PROXY-STATUS-PARAMS, "proxy entry {$n + 1}", &r, unknown => 'info');
    }
}

# draft-ietf-httpapi-ratelimit-headers
my %RL-POLICY-PARAMS = q => 'pos', qu => 'str|token', w => 'pos', pk => 'bytes';
my %RL-PARAMS = r => 'uint', t => 'uint', pk => 'bytes';
sub check-ratelimit-policy(@list, &r) {
    my %seen;
    for @list.kv -> $n, $m {
        my $it = expect-item($m, "policy {$n + 1}", &r, 'str') or next;
        r('error', 'ratelimit-duplicate', "policy \"{$it.value}\" is declared twice") if %seen{$it.value}++;
        check-params($it.params, %RL-POLICY-PARAMS, "policy \"{$it.value}\"", &r, required => ['q'], unknown => 'info');
        my $qu = $it.params.get('qu');
        my $unit = $qu ~~ SF::Token ?? $qu.value !! $qu;
        r('warn', 'ratelimit-unit', "policy \"{$it.value}\" uses quota unit \"$unit\", expected requests, content-bytes or concurrent-requests")
            if $unit ~~ Str && $unit !(elem) <requests content-bytes concurrent-requests>;
    }
}
sub check-ratelimit(@list, &r) {
    for @list.kv -> $n, $m {
        my $it = expect-item($m, "limit {$n + 1}", &r, 'str') or next;
        check-params($it.params, %RL-PARAMS, "limit \"{$it.value}\"", &r, required => ['r'], unknown => 'info');
    }
}

# Client hints
sub check-token-list(@list, &r) {
    for @list.kv -> $n, $m {
        expect-item($m, "entry {$n + 1}", &r, 'token');
    }
}
sub check-brand-list(@list, &r) {
    for @list.kv -> $n, $m {
        my $it = expect-item($m, "brand {$n + 1}", &r, 'str') or next;
        check-params($it.params, %( v => 'str' ), "brand \"{$it.value}\"", &r, required => ['v'], unknown => 'info');
    }
}

# RFC 9842 Compression Dictionary Transport
my %USE-AS-DICT = match => 'str', id => 'str', type => 'token';
sub check-use-as-dictionary($d, &r) {
    r('error', 'dictionary-match', 'Use-As-Dictionary needs a match pattern, without it the dictionary is never used')
        unless $d.has('match');
    for $d.pairs -> $kv {
        if $kv.key eq 'match-dest' {
            unless $kv.value ~~ SF::InnerList && all($kv.value.items.map({ .value ~~ Str })) {
                r('error', 'dictionary-match-dest', 'match-dest must be an inner list of strings');
            }
            next;
        }
        with %USE-AS-DICT{$kv.key} -> $spec {
            expect-item($kv.value, $kv.key, &r, $spec);
        }
        else {
            r('info', 'dictionary-unknown', "member '{$kv.key}' is not defined by RFC 9842");
        }
    }
    my $type = $d.get('type');
    r('warn', 'dictionary-type', "type={$type.value.value} is not a registered dictionary type, clients only support raw")
        if $type ~~ SF::Item && $type.value ~~ SF::Token && $type.value.value ne 'raw';
}

sub check-available-dictionary($it, &r) {
    my $ok = expect-item($it, 'Available-Dictionary', &r, 'bytes') or return;
    r('error', 'dictionary-hash-length', "Available-Dictionary carries {$ok.value.elems} bytes, a SHA-256 hash is 32")
        unless $ok.value.elems == 32;
}

sub item-check(Str $spec, Str $label) {
    sub ($it, &r) { expect-item($it, $label, &r, $spec) }
}

sub check-bytes-list(@list, &r) {
    for @list.kv -> $n, $m { expect-item($m, "certificate {$n + 1}", &r, 'bytes') }
}

sub check-idempotency-key($it, &r) {
    my $ok = expect-item($it, 'Idempotency-Key', &r, 'str') or return;
    r('error', 'idempotency-empty', 'Idempotency-Key is an empty string, every request would collide')
        unless $ok.value.chars;
}

# name => type, reference, check, optional hint shown when parsing fails
my %FIELDS =
    'priority'                    => %( type => 'dictionary', ref => 'RFC 9218', check => &check-priority ),
    'cdn-cache-control'           => %( type => 'dictionary', ref => 'RFC 9213', check => &check-targeted-cache-control,
                                        hint => 'RFC 9213 fields are parsed strictly, a single bad directive drops the whole field' ),
    'cloudflare-cdn-cache-control'=> %( type => 'dictionary', ref => 'RFC 9213', check => &check-targeted-cache-control ),
    'signature-input'             => %( type => 'dictionary', ref => 'RFC 9421', check => &check-signature-input ),
    'signature'                   => %( type => 'dictionary', ref => 'RFC 9421', check => &check-signature ),
    'accept-signature'            => %( type => 'dictionary', ref => 'RFC 9421', check => &check-signature-input, accept => True ),
    'content-digest'              => %( type => 'dictionary', ref => 'RFC 9530', check => &check-digest,
                                        hint => 'values are base64 between colons, for example sha-256=:<base64>:' ),
    'repr-digest'                 => %( type => 'dictionary', ref => 'RFC 9530', check => &check-digest ),
    'want-content-digest'         => %( type => 'dictionary', ref => 'RFC 9530', check => &check-want-digest ),
    'want-repr-digest'            => %( type => 'dictionary', ref => 'RFC 9530', check => &check-want-digest ),
    'cache-status'                => %( type => 'list', ref => 'RFC 9211', check => &check-cache-status ),
    'proxy-status'                => %( type => 'list', ref => 'RFC 9209', check => &check-proxy-status ),
    'ratelimit-policy'            => %( type => 'list', ref => 'draft-ietf-httpapi-ratelimit-headers', check => &check-ratelimit-policy,
                                        hint => 'policy names are quoted strings, for example "default";q=100;w=60' ),
    'ratelimit'                   => %( type => 'list', ref => 'draft-ietf-httpapi-ratelimit-headers', check => &check-ratelimit ),
    'accept-ch'                   => %( type => 'list', ref => 'RFC 8942', check => &check-token-list ),
    'critical-ch'                 => %( type => 'list', ref => 'RFC 8942', check => &check-token-list ),
    'sec-ch-ua'                   => %( type => 'list', ref => 'UA Client Hints', check => &check-brand-list ),
    'sec-ch-ua-full-version-list' => %( type => 'list', ref => 'UA Client Hints', check => &check-brand-list ),
    'sec-ch-ua-mobile'            => %( type => 'item', ref => 'UA Client Hints', check => item-check('bool', 'Sec-CH-UA-Mobile') ),
    'sec-ch-ua-platform'          => %( type => 'item', ref => 'UA Client Hints', check => item-check('str', 'Sec-CH-UA-Platform') ),
    'deprecation'                 => %( type => 'item', ref => 'RFC 9745', check => item-check('date', 'Deprecation'),
                                        hint => 'RFC 9745 wants a structured Date such as @1767225600, not an HTTP date or true' ),
    'idempotency-key'             => %( type => 'item', ref => 'draft-ietf-httpapi-idempotency-key-header', check => &check-idempotency-key,
                                        hint => 'the key must be a quoted string, for example "8e03978e-40d5-43e8-bc93-6894a57f9324"' ),
    'use-as-dictionary'           => %( type => 'dictionary', ref => 'RFC 9842', check => &check-use-as-dictionary ),
    'available-dictionary'        => %( type => 'item', ref => 'RFC 9842', check => &check-available-dictionary ),
    'dictionary-id'               => %( type => 'item', ref => 'RFC 9842', check => item-check('str', 'Dictionary-ID') ),
    'client-cert'                 => %( type => 'item', ref => 'RFC 9440', check => item-check('bytes', 'Client-Cert') ),
    'client-cert-chain'           => %( type => 'list', ref => 'RFC 9440', check => &check-bytes-list ),
;

# Checks that need more than one field.
sub cross-check(%parsed, &r) {
    my $input = %parsed<signature-input>;
    my $sig = %parsed<signature>;
    if $input.defined && $sig.defined {
        for $sig.keys -> $label {
            r('signature', 'error', 'sig-label-mismatch', "Signature has label '$label' with no matching Signature-Input")
                unless $input.has($label);
        }
        for $input.keys -> $label {
            r('signature-input', 'error', 'sig-label-mismatch', "Signature-Input has label '$label' with no matching Signature")
                unless $sig.has($label);
            my $m = $input.get($label);
            my $s = $sig.get($label);
            next unless $m ~~ SF::InnerList && $s ~~ SF::Item && $s.value ~~ Blob;
            my $alg = $m.params.get('alg');
            next unless $alg ~~ Str && (%SIG-ALG-LEN{$alg}:exists);
            r('signature', 'error', 'sig-length', "signature '$label' is {$s.value.elems} bytes but $alg signatures are {%SIG-ALG-LEN{$alg}}")
                unless $s.value.elems == %SIG-ALG-LEN{$alg};
        }
    }
    elsif $sig.defined {
        r('signature', 'error', 'sig-label-mismatch', 'Signature is present without Signature-Input, it cannot be verified');
    }
    elsif $input.defined {
        r('signature-input', 'warn', 'sig-label-mismatch', 'Signature-Input is present without Signature');
    }

    my $policy = %parsed<ratelimit-policy>;
    my $limit = %parsed<ratelimit>;
    if $policy.defined && $limit.defined {
        my %quota;
        for $policy.list -> $m {
            next unless $m ~~ SF::Item && $m.value ~~ Str;
            %quota{$m.value} = $m.params.get('q');
        }
        for $limit.list -> $m {
            next unless $m ~~ SF::Item && $m.value ~~ Str;
            if %quota{$m.value}:!exists {
                r('ratelimit', 'warn', 'ratelimit-unknown-policy', "RateLimit refers to policy \"{$m.value}\" that RateLimit-Policy does not declare");
                next;
            }
            my $rem = $m.params.get('r');
            my $q = %quota{$m.value};
            r('ratelimit', 'error', 'ratelimit-over-quota', "policy \"{$m.value}\" reports r=$rem remaining, more than its quota q=$q")
                if is-int($rem) && is-int($q) && $rem > $q;
        }
    }

    my $accept-ch = %parsed<accept-ch>;
    my $critical = %parsed<critical-ch>;
    if $critical.defined {
        my $offered = set ($accept-ch // []).list.grep({ $_ ~~ SF::Item && .value ~~ SF::Token }).map({ .value.value.lc });
        for $critical.list -> $m {
            next unless $m ~~ SF::Item && $m.value ~~ SF::Token;
            r('critical-ch', 'warn', 'critical-ch-not-accepted', "Critical-CH lists {$m.value.value} but Accept-CH does not, browsers retry for nothing")
                unless $m.value.value.lc (elem) $offered;
        }
    }
}

# ---------------------------------------------------------------------------
# Header block reading and the audit itself
# ---------------------------------------------------------------------------

class HeaderLine {
    has Str $.name;
    has Str $.value is rw;
    has Int $.line;
    has Bool $.folded is rw = False;
}

sub read-header-block(Str $text, &r) {
    my @out;
    my $started = False;
    for $text.lines.kv -> $n, $raw {
        my $line = $raw.subst(/\r $/, '');
        my $no = $n + 1;
        if !$started {
            next if $line eq '';
            $started = True;
            next if $line ~~ /^ 'HTTP/' \d / || $line ~~ /^ <[A..Z]>+ \s+ \S+ \s+ 'HTTP/' \d /;
        }
        last if $line eq '';
        if $line ~~ /^ <[\ \t]> / {
            if @out {
                @out[*-1].value ~= ' ' ~ $line.trim;
                @out[*-1].folded = True;
            }
            else {
                r('(block)', 'error', 'header-syntax', "line $no is a continuation line with nothing before it");
            }
            next;
        }
        next if $line.starts-with(':');    # HTTP/2 and HTTP/3 pseudo headers
        my $colon = $line.index(':');
        unless $colon.defined && $colon > 0 {
            r('(block)', 'error', 'header-syntax', "line $no has no field name: $line");
            next;
        }
        my $name = $line.substr(0, $colon);
        if $name ~~ /\s $/ {
            r($name.trim.lc, 'error', 'header-syntax', "line $no has whitespace before the colon, RFC 9112 requires rejecting it");
            $name = $name.trim;
        }
        my $value = $line.substr($colon + 1).subst(/^ <[\ \t]>+ /, '').subst(/<[\ \t]>+ $/, '');
        @out.push: HeaderLine.new(name => $name.lc, :$value, line => $no);
    }
    @out
}

class FieldResult {
    has Str $.name;
    has Str $.type;
    has Str $.ref;
    has @.lines;
    has Str $.raw;
    has $.value;
    has $.canonical;
    has Bool $.ok = False;
}

sub audit(Str $text, Int :$now = time, Bool :$clock = True, :%extra) {
    my @diags;
    my sub report($field, $severity, $code, $message, $detail = '') {
        @diags.push: Diag.new(:$field, :$severity, :$code, :$message, :$detail);
    }
    my @headers = read-header-block($text, &report);
    my %fields = |%FIELDS, |%extra.kv.map(-> $k, $t { $k => %( type => $t, ref => 'user defined' ) });

    my @order;
    my %groups;
    for @headers -> $h {
        next unless %fields{$h.name}:exists;
        @order.push: $h.name unless %groups{$h.name}:exists;
        %groups{$h.name}.push: $h;
    }

    my @results;
    my %parsed;
    for @order -> $name {
        my %spec = %fields{$name};
        my @lines = %groups{$name}.list;
        my $raw = @lines.map(*.value).join(', ');
        my &r = -> $sev, $code, $msg, $detail = '' { report($name, $sev, $code, $msg, $detail) };
        r('error', 'obs-fold', 'field uses obsolete line folding, RFC 9112 recipients reject or rewrite it')
            if @lines.grep(*.folded);
        my $value;
        my @warnings;
        try {
            my ($v, $w) = sf-parse(%spec<type>, |@lines.map(*.value));
            $value = $v;
            @warnings = $w.list;
            CATCH {
                when X::SF::Parse {
                    my $detail = .caret;
                    $detail ~= "\nhint: %spec<hint>" if %spec<hint>;
                    r('error', 'parse-failed', "{.message}. A recipient following RFC 9651 ignores the entire field", $detail);
                }
            }
        }
        my $canonical;
        if $value.defined {
            for @warnings -> %w { r('warn', %w<code>, %w<message>) }
            $canonical = try sf-serialize(%spec<type>, $value);
            if !$canonical.defined {
                r('error', 'serialize-failed', "value parsed but cannot be serialized again: {$!.message}");
            }
            elsif $canonical eq '' {
                r('info', 'empty-field', 'the field is empty after parsing, a sender should omit it');
            }
            elsif $canonical ne $raw {
                r('info', 'noncanonical', 'value is valid but not in canonical form', "canonical: $canonical");
            }
            %parsed{$name} = $value;
            if %spec<check> -> &check {
                if %spec<check> === &check-signature-input {
                    check-signature-input($value, &r, :$now, :$clock, accept => so %spec<accept>);
                }
                else {
                    check($value, &r);
                }
            }
        }
        @results.push: FieldResult.new(:$name, type => %spec<type>, ref => %spec<ref>, lines => @lines.map(*.line),
                                       :$raw, :$value, :$canonical, ok => $value.defined);
    }
    cross-check(%parsed, &report);
    (@results, @diags)
}

# ---------------------------------------------------------------------------
# Built in conformance vectors: [type, raw, canonical or Nil when it must fail]
# ---------------------------------------------------------------------------

my @SELFTEST =
    # integers and decimals
    ['item', '42', '42'],
    ['item', '-42', '-42'],
    ['item', '-0', '0'],
    ['item', '00042', '42'],
    ['item', '999999999999999', '999999999999999'],
    ['item', '1000000000000000', Nil],
    ['item', '1.5', '1.5'],
    ['item', '1.50', '1.5'],
    ['item', '-1.0', '-1.0'],
    ['item', '123456789012.123', '123456789012.123'],
    ['item', '1234567890123.0', Nil],
    ['item', '1.', Nil],
    ['item', '1.1234', Nil],
    ['item', '- 1', Nil],
    ['item', '1.2.3', Nil],
    # strings
    ['item', '"hello world"', '"hello world"'],
    ['item', '"a \\"quoted\\" \\\\ backslash"', '"a \\"quoted\\" \\\\ backslash"'],
    ['item', '"bad \\n escape"', Nil],
    ['item', "\"tab\there\"", Nil],
    ['item', '"unterminated', Nil],
    ['item', "\"caf\x[e9]\"", Nil],
    # tokens
    ['item', 'a_b-c.d3:f%00/*', 'a_b-c.d3:f%00/*'],
    ['item', '*foo', '*foo'],
    ['item', 'Foo', 'Foo'],
    # byte sequences
    ['item', ':aGVsbG8=:', ':aGVsbG8=:'],
    ['item', ':aGVsbG8:', ':aGVsbG8=:'],
    ['item', '::', '::'],
    ['item', ':aGVsb G8=:', Nil],
    ['item', ':aGVsbG8=', Nil],
    ['item', ':aGVsbG!8=:', Nil],
    ['item', ':aGVsbG8===:', Nil],
    # booleans, dates and display strings
    ['item', '?1', '?1'],
    ['item', '?0', '?0'],
    ['item', '?2', Nil],
    ['item', '@1659578233', '@1659578233'],
    ['item', '@-1659578233', '@-1659578233'],
    ['item', '@1659578233.12', Nil],
    ['item', '%"f%c3%bc%c3%bc"', '%"f%c3%bc%c3%bc"'],
    ['item', '%"f%C3%BC"', Nil],
    ['item', '%"%c3%28"', Nil],
    ['item', '%"100%25 sure %22"', '%"100%25 sure %22"'],
    ['item', '%"plain"', '%"plain"'],
    # parameters
    ['item', 'text/html;q=1.0;level', 'text/html;q=1.0;level'],
    ['item', 'a; b=1', 'a;b=1'],
    ['item', 'a;b=1;b=2', 'a;b=2'],
    ['item', 'a;B=1', Nil],
    ['item', 'a ;b=1', Nil],
    # lists and inner lists
    ['list', 'a, b, c', 'a, b, c'],
    ['list', 'a,b,c', 'a, b, c'],
    ['list', "a,\tb", 'a, b'],
    ['list', '', ''],
    ['list', 'a, b,', Nil],
    ['list', ',a', Nil],
    ['list', '("a" "b");p, ()', '("a" "b");p, ()'],
    ['list', '(  1   2  );q=?0', '(1 2);q=?0'],
    ['list', '(1 2', Nil],
    ['list', '(1,2)', Nil],
    # dictionaries
    ['dictionary', 'a=1, b=2', 'a=1, b=2'],
    ['dictionary', 'a, b;x=?1, c=?1', 'a, b;x, c'],
    ['dictionary', 'a=1, b=2, a=3', 'a=3, b=2'],
    ['dictionary', 'a=(1 2), b=:AAE=:', 'a=(1 2), b=:AAE=:'],
    ['dictionary', 'Public, max-age=60', Nil],
    ['dictionary', 'a=1,', Nil],
    ['dictionary', 'a=1;', Nil],
    # whole field rules
    ['item', '  42  ', '42'],
    ['item', '42, 43', Nil],
    ['item', '', Nil],
;

sub run-selftest(--> Int) {
    my $fail = 0;
    for @SELFTEST -> [$type, $raw, $want] {
        my $got = try { my ($v) = sf-parse($type, $raw); sf-serialize($type, $v) };
        my $ok = $want.defined ?? ($got.defined && $got eq $want) !! !$got.defined;
        unless $ok {
            $fail++;
            say "FAIL $type {$raw.raku}: expected {$want // 'failure'}, got {$got // "failure ({$!.message})"}";
        }
    }
    # Serializer only rules that a parser never exercises.
    my @ser = (
        [ 'round half even down', 1.0005, '1.0' ],
        [ 'round half even up',   1.0015, '1.002' ],
        [ 'round negative',      -0.0005, '0.0' ],
        [ 'tiny decimal',         0.1,    '0.1' ],
        [ 'unicode display',      SF::DisplayString.from-str("\x[1F600] ok"), '%"%f0%9f%98%80 ok"' ],
        [ 'empty bytes',          Blob.new, '::' ],
        [ 'token with colon',     SF::Token.new(value => 'urn:x'), 'urn:x' ],
    );
    for @ser -> [$name, $v, $want] {
        my $got = try SF::Serializer.bare($v);
        unless $got.defined && $got eq $want {
            $fail++;
            say "FAIL serialize $name: expected $want, got {$got // 'failure'}";
        }
    }
    for (1e15.Int, 1234567890123.5, 1.5e0, 'caf' ~ "\x[e9]", SF::Token.new(value => '1abc')) -> $bad {
        if (try SF::Serializer.bare($bad)).defined {
            $fail++;
            say "FAIL serialize {$bad.raku} should have been refused";
        }
    }
    my $total = @SELFTEST + @ser + 5;
    say $fail ?? "$fail of $total vectors failed" !! "all $total vectors passed";
    $fail
}

# Runs files in the httpwg/structured-field-tests format.
sub run-vectors(@files, Bool :$verbose --> Int) {
    my ($pass, $fail, $skip) = 0, 0, 0;
    for @files -> $file {
        my $cases = from-json($file.IO.slurp);
        for $cases.list -> %t {
            my $name = "{$file.IO.basename}: %t<name>";
            my $type = %t<header_type>;
            my $outcome;
            if %t<raw>:exists {
                my $value = try { (sf-parse($type, |%t<raw>.list))[0] };
                if %t<must_fail> {
                    $outcome = $value.defined ?? 'parsed but must fail' !! Nil;
                }
                elsif !$value.defined {
                    if %t<can_fail> { $skip++; next }
                    $outcome = "failed to parse: {$!.message}";
                }
                else {
                    my $got = to-json(strip-b32-padding(sf-to-test($type, $value)));
                    my $want = to-json(strip-b32-padding(%t<expected>));
                    if $got ne $want {
                        $outcome = "value mismatch\n    got  $got\n    want $want";
                    }
                    else {
                        my $canon = %t<canonical>:exists ?? (%t<canonical>.list.join(', ')) !! %t<raw>.list.join(', ');
                        my $ser = try sf-serialize($type, $value);
                        $outcome = "canonical mismatch: got {$ser // 'failure'}, want $canon"
                            unless $ser.defined && $ser eq $canon;
                    }
                }
            }
            else {
                my $ser = try sf-serialize($type, sf-from-test($type, %t<expected>));
                if %t<must_fail> {
                    $outcome = "serialized to $ser but must fail" if $ser.defined;
                }
                else {
                    my $canon = (%t<canonical> // []).list.join(', ');
                    $outcome = "serialization mismatch: got {$ser // "failure ({$!.message})"}, want $canon"
                        unless $ser.defined && $ser eq $canon;
                }
            }
            if $outcome.defined { $fail++; say "FAIL $name: $outcome" }
            else { $pass++; say "ok   $name" if $verbose }
        }
    }
    say "$pass passed, $fail failed, $skip skipped (can_fail)";
    $fail
}

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

sub read-input(Str $file --> Str) {
    return $*IN.slurp if $file eq '-';
    unless $file.IO.f {
        note "error: cannot read '$file'";
        exit 2;
    }
    $file.IO.slurp
}

# A repeated --field arrives as an Array, a single one as a Str.
sub field-list($field) { $field.defined ?? $field.list !! () }

sub parse-extra(@field --> Hash) {
    my %extra;
    for @field -> $spec {
        my ($name, $type) = $spec.split('=', 2);
        unless $name && $type && $type eq any(<list dictionary item>) {
            note "error: --field expects name=list|dictionary|item, got '$spec'";
            exit 2;
        }
        %extra{$name.lc} = $type;
    }
    %extra
}

my %RANK = error => 0, warn => 1, info => 2;

# Let options follow positional arguments, as in most CLIs.
my %*SUB-MAIN-OPTS = :named-anywhere;

sub emit-text(@results, @diags) {
    for @results -> $res {
        my @mine = @diags.grep(*.field eq $res.name).sort({ %RANK{.severity} });
        my $state = @mine.grep(*.severity eq 'error') ?? 'FAIL' !! @mine.grep(*.severity eq 'warn') ?? 'WARN' !! 'ok';
        say sprintf('%-4s %s (%s, %s, line %s)', $state, $res.name, $res.type, $res.ref, $res.lines.join(','));
        for @mine -> $d {
            say "     {$d.severity} {$d.code}: {$d.message}";
            say $d.detail.lines.map({ "       $_" }).join("\n") if $d.detail;
        }
    }
    for @diags.grep({ .field eq '(block)' || !@results.first(-> $r { $r.name eq .field }) }) -> $d {
        say "     {$d.severity} {$d.code} [{$d.field}]: {$d.message}";
    }
    my %count = @diags.classify(*.severity).map({ .key => .value.elems });
    say sprintf('%d structured fields checked: %d errors, %d warnings, %d notes',
        +@results, %count<error> // 0, %count<warn> // 0, %count<info> // 0);
}

sub emit-json(@results, @diags) {
    my @fields = @results.map(-> $res {
        jobj('name' => $res.name, 'type' => $res.type, 'ref' => $res.ref, 'lines' => [$res.lines],
             'raw' => $res.raw, 'valid' => $res.ok, 'canonical' => $res.canonical,
             'parsed' => ($res.ok ?? sf-to-test($res.type, $res.value) !! Any))
    });
    my @d = @diags.map({ jobj('field' => .field, 'severity' => .severity, 'code' => .code,
                              'message' => .message, 'detail' => .detail) });
    my %count = @diags.classify(*.severity).map({ .key => .value.elems });
    say to-json(jobj('fields' => @fields, 'diagnostics' => @d,
        'summary' => jobj('fields' => +@results, 'errors' => %count<error> // 0,
                          'warnings' => %count<warn> // 0, 'notes' => %count<info> // 0)));
}

sub exit-code(@diags, Str $fail-on --> Int) {
    my @bad = $fail-on eq 'warn' ?? <error warn> !! <error>;
    @diags.grep({ .severity (elem) @bad }) ?? 1 !! 0
}

multi MAIN('check', Str $file = '-', Int :$now = time, Bool :$no-clock = False, Bool :$json = False,
           Str :$fail-on where * eq 'error' | 'warn' = 'error', :$field) {
    my ($results, $diags) = audit(read-input($file), :$now, clock => !$no-clock, extra => parse-extra(field-list($field)));
    $json ?? emit-json($results.list, $diags.list) !! emit-text($results.list, $diags.list);
    exit exit-code($diags.list, $fail-on);
}

multi MAIN('parse', *@lines, Str :$type where * eq 'list' | 'dictionary' | 'item' = 'item', Bool :$json = False) {
    die 'give at least one field value to parse' unless @lines;
    my ($value, $warnings);
    try {
        ($value, $warnings) = sf-parse($type, |@lines);
        CATCH {
            when X::SF::Parse {
                note "error: {.message}";
                note .caret;
                exit 1;
            }
        }
    }
    my $canonical = sf-serialize($type, $value);
    if $json {
        say to-json(jobj('type' => $type, 'canonical' => $canonical, 'parsed' => sf-to-test($type, $value),
                         'warnings' => [ $warnings.map({ jobj('code' => .<code>, 'message' => .<message>, 'offset' => .<pos>) }) ]));
    }
    else {
        say $canonical;
        note "warn {.<code>}: {.<message>} (offset {.<pos>})" for $warnings.list;
    }
    exit 0;
}

multi MAIN('canon', Str $file = '-', Bool :$drop-invalid = False, :$field) {
    my %fields = |%FIELDS, |parse-extra(field-list($field)).kv.map(-> $k, $t { $k => %( type => $t ) });
    my sub ignore(*@) { }
    my @headers = read-header-block(read-input($file), &ignore);
    my %done;
    for @headers -> $h {
        my %spec = %fields{$h.name} // %();
        unless %spec {
            say "{$h.name}: {$h.value}";
            next;
        }
        next if %done{$h.name}++;
        my @values = @headers.grep(*.name eq $h.name).map(*.value);
        my $canonical = try { sf-serialize(%spec<type>, (sf-parse(%spec<type>, |@values))[0]) };
        if $canonical.defined {
            say "{$h.name}: $canonical" if $canonical ne '';
        }
        elsif $drop-invalid {
            note "dropped {$h.name}: {$!.message}";
        }
        else {
            note "kept invalid {$h.name} unchanged: {$!.message}";
            say "{$h.name}: $_" for @values;
        }
    }
    exit 0;
}

multi MAIN('selftest') {
    exit run-selftest() ?? 1 !! 0;
}

multi MAIN('vectors', *@files, Bool :$verbose = False) {
    die 'give one or more structured-field-tests JSON files' unless @files;
    exit run-vectors(@files, :$verbose) ?? 1 !! 0;
}

multi MAIN('fields') {
    for %FIELDS.keys.sort -> $k {
        say sprintf('%-30s %-11s %s', $k, %FIELDS{$k}<type>, %FIELDS{$k}<ref>);
    }
}

sub USAGE() {
    print q:to/END/;
    Usage:
      HttpStructuredFieldAuditor.raku check [FILE|-] [--now=EPOCH] [--no-clock] [--json]
                                            [--fail-on=error|warn] [--field=name=type ...]
      HttpStructuredFieldAuditor.raku parse VALUE [VALUE ...] [--type=list|dictionary|item] [--json]
      HttpStructuredFieldAuditor.raku canon [FILE|-] [--drop-invalid] [--field=name=type ...]
      HttpStructuredFieldAuditor.raku vectors FILE.json [...] [--verbose]
      HttpStructuredFieldAuditor.raku selftest
      HttpStructuredFieldAuditor.raku fields

    check reads a raw HTTP header block (request or response, start line optional)
    and exits 1 when any structured field has an error.
    END
    exit 2;
}
