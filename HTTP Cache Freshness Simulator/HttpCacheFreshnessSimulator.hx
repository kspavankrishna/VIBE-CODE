package;

import haxe.Json;
import haxe.ds.ArraySort;

using StringTools;

typedef Finding = {
	severity:String,
	code:String,
	message:String
}

typedef Expectation = {
	key:String,
	want:String,
	line:Int
}

typedef ExpectResult = {
	key:String,
	want:String,
	got:String,
	pass:Bool,
	line:Int
}

typedef Probe = {
	resident:Float,
	age:Float,
	remaining:Float,
	state:String,
	onError:String,
	note:String
}

typedef ParsedDate = {
	time:Float,
	format:String
}

typedef BareItem = {
	kind:String,
	value:String
}

/** Small numeric and string helpers that behave the same on every Haxe target. */
class Text {
	public static inline var DELTA_CAP:Float = 2147483648.0;

	public static function isDigits(s:String):Bool {
		if (s.length == 0)
			return false;
		for (i in 0...s.length) {
			var c = s.fastCodeAt(i);
			if (c < 48 || c > 57)
				return false;
		}
		return true;
	}

	/** Parses a digit string into a Float, stopping as soon as it passes cap so huge inputs never become infinity. */
	public static function digitsToFloat(s:String, cap:Float):Float {
		var x = 0.0;
		for (i in 0...s.length) {
			x = x * 10 + (s.fastCodeAt(i) - 48);
			if (x > cap)
				return cap + 1;
		}
		return x;
	}

	/** Integer rendering without the "60.0" versus "60" differences between targets. */
	public static function intStr(f:Float):String {
		if (Math.isNaN(f))
			return "NaN";
		if (!Math.isFinite(f))
			return f > 0 ? "inf" : "-inf";
		var neg = f < 0;
		var x = Math.ffloor(Math.abs(f));
		if (x == 0)
			return "0";
		var buf = "";
		while (x >= 1) {
			var d = Std.int(x % 10);
			buf = String.fromCharCode(48 + d) + buf;
			x = Math.ffloor(x / 10);
		}
		return neg ? "-" + buf : buf;
	}

	public static function secs(f:Float):String {
		return intStr(f) + "s";
	}

	public static function human(f:Float):String {
		var s = intStr(f) + "s";
		if (f < 60)
			return s;
		var t = Math.ffloor(f);
		var d = Math.ffloor(t / 86400);
		t -= d * 86400;
		var h = Math.ffloor(t / 3600);
		t -= h * 3600;
		var m = Math.ffloor(t / 60);
		t -= m * 60;
		var parts:Array<String> = [];
		if (d > 0)
			parts.push(intStr(d) + "d");
		if (h > 0)
			parts.push(intStr(h) + "h");
		if (m > 0)
			parts.push(intStr(m) + "m");
		if (t > 0)
			parts.push(intStr(t) + "s");
		return s + " (" + parts.join(" ") + ")";
	}

	static final DURATION = ~/^\+?([0-9]+)([smhd]?)$/;

	/** "90", "90s", "5m", "1h", "2d" to seconds. Returns -1 when the token is not a duration. */
	public static function duration(tok:String):Float {
		if (!DURATION.match(tok.trim()))
			return -1;
		var n = digitsToFloat(DURATION.matched(1), 1e15);
		return switch (DURATION.matched(2)) {
			case "m": n * 60;
			case "h": n * 3600;
			case "d": n * 86400;
			case _: n;
		}
	}

	public static function toInt(s:String):Int {
		var v = 0;
		for (i in 0...s.length)
			v = v * 10 + (s.fastCodeAt(i) - 48);
		return v;
	}

	public static function isTchar(c:Int):Bool {
		if ((c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122))
			return true;
		return "!#$%&'*+-.^_`|~".indexOf(String.fromCharCode(c)) >= 0;
	}

	public static function distance(a:String, b:String):Int {
		var prev:Array<Int> = [for (j in 0...b.length + 1) j];
		for (i in 1...a.length + 1) {
			var cur:Array<Int> = [i];
			for (j in 1...b.length + 1) {
				var cost = a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1;
				var v = prev[j] + 1;
				if (cur[j - 1] + 1 < v)
					v = cur[j - 1] + 1;
				if (prev[j - 1] + cost < v)
					v = prev[j - 1] + cost;
				cur.push(v);
			}
			prev = cur;
		}
		return prev[b.length];
	}
}

/** HTTP-date parsing and formatting (RFC 9110 section 5.6.7) with exact civil calendar math. */
class HttpDate {
	static final MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
	static final DAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
	static final IMF = ~/^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), ([0-9]{2}) (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) ([0-9]{4}) ([0-9]{2}):([0-9]{2}):([0-9]{2}) GMT$/;
	static final RFC850 = ~/^(Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), ([0-9]{2})-(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)-([0-9]{2}) ([0-9]{2}):([0-9]{2}):([0-9]{2}) GMT$/;
	static final ASCTIME = ~/^(Mon|Tue|Wed|Thu|Fri|Sat|Sun) (Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) ([ 0-9][0-9]) ([0-9]{2}):([0-9]{2}):([0-9]{2}) ([0-9]{4})$/;

	public static function parse(s:String):Null<ParsedDate> {
		var y = 0, mo = 0, d = 0, h = 0, mi = 0, se = 0;
		var fmt = "";
		if (IMF.match(s)) {
			d = Text.toInt(IMF.matched(2));
			mo = MONTHS.indexOf(IMF.matched(3)) + 1;
			y = Text.toInt(IMF.matched(4));
			h = Text.toInt(IMF.matched(5));
			mi = Text.toInt(IMF.matched(6));
			se = Text.toInt(IMF.matched(7));
			fmt = "IMF-fixdate";
		} else if (RFC850.match(s)) {
			d = Text.toInt(RFC850.matched(2));
			mo = MONTHS.indexOf(RFC850.matched(3)) + 1;
			y = 2000 + Text.toInt(RFC850.matched(4));
			// RFC 9110: a two digit year more than 50 years in the future means the previous century.
			if (y > Date.now().getFullYear() + 50)
				y -= 100;
			h = Text.toInt(RFC850.matched(5));
			mi = Text.toInt(RFC850.matched(6));
			se = Text.toInt(RFC850.matched(7));
			fmt = "obsolete RFC 850";
		} else if (ASCTIME.match(s)) {
			mo = MONTHS.indexOf(ASCTIME.matched(2)) + 1;
			d = Text.toInt(ASCTIME.matched(3).trim());
			h = Text.toInt(ASCTIME.matched(4));
			mi = Text.toInt(ASCTIME.matched(5));
			se = Text.toInt(ASCTIME.matched(6));
			y = Text.toInt(ASCTIME.matched(7));
			fmt = "obsolete asctime";
		} else {
			return null;
		}
		if (mo < 1 || d < 1 || d > daysIn(y, mo) || h > 23 || mi > 59 || se > 60)
			return null;
		var t = daysFromCivil(y, mo, d) * 86400.0 + h * 3600 + mi * 60 + (se == 60 ? 59 : se);
		return {time: t, format: fmt};
	}

	public static function format(t:Float):String {
		var days = Math.floor(t / 86400);
		var rem = Std.int(t - days * 86400.0);
		var z = days + 719468;
		var era = Math.floor(z / 146097);
		var doe = z - era * 146097;
		var yoe = Std.int((doe - Std.int(doe / 1460) + Std.int(doe / 36524) - Std.int(doe / 146096)) / 365);
		var y = yoe + era * 400;
		var doy = doe - (365 * yoe + Std.int(yoe / 4) - Std.int(yoe / 100));
		var mp = Std.int((5 * doy + 2) / 153);
		var d = doy - Std.int((153 * mp + 2) / 5) + 1;
		var m = mp < 10 ? mp + 3 : mp - 9;
		if (m <= 2)
			y++;
		var wd = ((days % 7) + 11) % 7;
		return DAYS[wd] + ", " + two(d) + " " + MONTHS[m - 1] + " " + y + " " + two(Std.int(rem / 3600)) + ":" + two(Std.int((rem % 3600) / 60)) + ":"
			+ two(rem % 60) + " GMT";
	}

	static function two(n:Int):String {
		return n < 10 ? "0" + n : "" + n;
	}

	static function daysIn(y:Int, m:Int):Int {
		if (m == 2)
			return ((y % 4 == 0 && y % 100 != 0) || y % 400 == 0) ? 29 : 28;
		return (m == 4 || m == 6 || m == 9 || m == 11) ? 30 : 31;
	}

	/** Howard Hinnant's days_from_civil: days since 1970-01-01 for a proleptic Gregorian date. */
	static function daysFromCivil(y:Int, m:Int, d:Int):Int {
		var yy = m <= 2 ? y - 1 : y;
		var era = Math.floor(yy / 400);
		var yoe = yy - era * 400;
		var mp = m > 2 ? m - 3 : m + 9;
		var doy = Std.int((153 * mp + 2) / 5) + d - 1;
		var doe = yoe * 365 + Std.int(yoe / 4) - Std.int(yoe / 100) + doy;
		return era * 146097 + doe - 719468;
	}
}

/** Case insensitive header store that keeps every field line, because Set-Cookie and repeated Date lines matter. */
class Headers {
	final names:Array<String> = [];
	final values:Map<String, Array<String>> = new Map();

	public function new() {}

	public function add(name:String, value:String):Void {
		var k = name.toLowerCase();
		if (!values.exists(k)) {
			values.set(k, []);
			names.push(k);
		}
		values.get(k).push(value);
	}

	public function has(name:String):Bool {
		return values.exists(name.toLowerCase());
	}

	public function all(name:String):Array<String> {
		var v = values.get(name.toLowerCase());
		return v == null ? [] : v;
	}

	/** Field lines combined with ", " the way RFC 9110 section 5.3 allows for list based fields. */
	public function joined(name:String):Null<String> {
		var v = all(name);
		return v.length == 0 ? null : v.join(", ");
	}

	public function isEmpty():Bool {
		return names.length == 0;
	}
}

class Directive {
	public final name:String;
	public final value:Null<String>;
	public final quoted:Bool;

	/** cc-bare, cc-token, cc-string for Cache-Control syntax. sf-* for Structured Field members. */
	public final kind:String;

	public function new(name:String, value:Null<String>, quoted:Bool, kind:String) {
		this.name = name;
		this.value = value;
		this.quoted = quoted;
		this.kind = kind;
	}
}

class DirectiveSet {
	public final field:String;
	public final sf:Bool;
	public final items:Array<Directive> = [];

	public function new(field:String, sf:Bool) {
		this.field = field;
		this.sf = sf;
	}

	public function has(name:String):Bool {
		return first(name) != null;
	}

	/** RFC 9111 section 4.2.1 lets a cache use the first occurrence of a repeated directive. */
	public function first(name:String):Null<Directive> {
		for (d in items)
			if (d.name == name)
				return d;
		return null;
	}

	public function count(name:String):Int {
		var c = 0;
		for (d in items)
			if (d.name == name)
				c++;
		return c;
	}
}

/** Cache-Control parser for the RFC 9111 list syntax: token [ "=" ( token / quoted-string ) ], tolerant like real caches. */
class CacheControlParser {
	public static function parse(text:String, field:String, out:Array<Finding>):DirectiveSet {
		var set = new DirectiveSet(field, false);
		var i = 0;
		var n = text.length;
		while (i < n) {
			var c = text.charAt(i);
			if (c == " " || c == "\t" || c == ",") {
				i++;
				continue;
			}
			var start = i;
			while (i < n && Text.isTchar(text.fastCodeAt(i)))
				i++;
			var name = text.substring(start, i).toLowerCase();
			if (name.length == 0) {
				var j = i;
				while (j < n && text.charAt(j) != ",")
					j++;
				out.push({severity: "warn", code: "cc-syntax", message: field + ": unparseable text '" + text.substring(i, j).trim() + "' skipped"});
				i = j;
				continue;
			}
			var k = i;
			while (k < n && (text.charAt(k) == " " || text.charAt(k) == "\t"))
				k++;
			var value:Null<String> = null;
			var quoted = false;
			if (k < n && text.charAt(k) == "=") {
				if (k != i)
					out.push({severity: "warn", code: "cc-syntax", message: field + ": whitespace before '=' in " + name + " is not allowed by the grammar"});
				i = k + 1;
				var w = i;
				while (i < n && (text.charAt(i) == " " || text.charAt(i) == "\t"))
					i++;
				if (i != w)
					out.push({severity: "warn", code: "cc-syntax", message: field + ": whitespace after '=' in " + name + " is not allowed by the grammar"});
				if (i < n && text.charAt(i) == "\"") {
					quoted = true;
					i++;
					var buf = new StringBuf();
					var closed = false;
					while (i < n) {
						var ch = text.charAt(i);
						if (ch == "\\" && i + 1 < n) {
							buf.add(text.charAt(i + 1));
							i += 2;
							continue;
						}
						if (ch == "\"") {
							closed = true;
							i++;
							break;
						}
						buf.add(ch);
						i++;
					}
					if (!closed)
						out.push({severity: "warn", code: "cc-syntax", message: field + ": unterminated quoted string in " + name});
					value = buf.toString();
				} else {
					var vs = i;
					while (i < n && Text.isTchar(text.fastCodeAt(i)))
						i++;
					value = text.substring(vs, i);
				}
			} else {
				i = k;
			}
			while (i < n && (text.charAt(i) == " " || text.charAt(i) == "\t"))
				i++;
			if (i < n && text.charAt(i) != ",") {
				var j = i;
				while (j < n && text.charAt(j) != ",")
					j++;
				out.push({
					severity: "warn",
					code: "cc-syntax",
					message: field + ": text '" + text.substring(i, j).trim() + "' after " + name + " is not valid and was skipped"
				});
				i = j;
			}
			set.items.push(new Directive(name, value, quoted, quoted ? "cc-string" : (value == null ? "cc-bare" : "cc-token")));
		}
		return set;
	}
}

/** RFC 8941 Structured Field Dictionary parser, used for targeted fields such as CDN-Cache-Control (RFC 9213). */
class SfParser {
	final s:String;
	final n:Int;
	var i:Int = 0;
	final notes:Array<Finding>;
	final field:String;

	function new(s:String, field:String, notes:Array<Finding>) {
		this.s = s;
		this.n = s.length;
		this.field = field;
		this.notes = notes;
	}

	/** Returns null when the value is not a valid Dictionary. RFC 9213 then requires the cache to ignore the field. */
	public static function dictionary(text:String, field:String, notes:Array<Finding>, errorOut:Array<String>):Null<DirectiveSet> {
		var p = new SfParser(text, field, notes);
		try {
			return p.parseDictionary();
		} catch (e:String) {
			errorOut.push(e);
			return null;
		}
	}

	function parseDictionary():DirectiveSet {
		while (i < n && s.charAt(i) == " ")
			i++;
		var end = n;
		while (end > i && s.charAt(end - 1) == " ")
			end--;
		if (i >= end)
			throw "empty value";
		var keys:Array<String> = [];
		var vals = new Map<String, Directive>();
		while (i < end) {
			var key = parseKey();
			var d:Directive;
			if (i < n && s.charAt(i) == "=") {
				i++;
				d = parseMember(key);
			} else {
				parseParams();
				d = new Directive(key, null, false, "sf-bool");
			}
			if (vals.exists(key))
				notes.push({severity: "warn", code: "sf-duplicate", message: field + ": " + key + " appears twice. Structured Fields keep the LAST value, unlike Cache-Control"});
			else
				keys.push(key);
			vals.set(key, d);
			skipOws();
			if (i >= end)
				break;
			if (s.charAt(i) != ",")
				throw "expected ',' at offset " + i + " but found '" + s.charAt(i) + "'";
			i++;
			skipOws();
			if (i >= end)
				throw "trailing comma";
		}
		var set = new DirectiveSet(field, true);
		for (k in keys) {
			var d = vals.get(k);
			if (d.kind == "sf-false") {
				notes.push({severity: "info", code: "sf-false", message: field + ": " + k + "=?0 is boolean false, so the directive is absent"});
				continue;
			}
			set.items.push(d);
		}
		return set;
	}

	function skipOws():Void {
		while (i < n && (s.charAt(i) == " " || s.charAt(i) == "\t"))
			i++;
	}

	function parseKey():String {
		var c = i < n ? s.fastCodeAt(i) : -1;
		if (!((c >= 97 && c <= 122) || c == 42))
			throw "key must start with a lowercase letter or '*' at offset " + i + ((c >= 65 && c <= 90) ? " (Structured Field keys are lowercase)" : "");
		var st = i;
		i++;
		while (i < n) {
			var k = s.fastCodeAt(i);
			if ((k >= 97 && k <= 122) || (k >= 48 && k <= 57) || k == 95 || k == 45 || k == 46 || k == 42)
				i++;
			else
				break;
		}
		return s.substring(st, i);
	}

	function parseMember(key:String):Directive {
		if (i < n && s.charAt(i) == "(") {
			parseInnerList();
			parseParams();
			return new Directive(key, "(inner list)", false, "sf-list");
		}
		var bi = parseBareItem();
		parseParams();
		if (bi.kind == "sf-bool")
			return new Directive(key, null, false, bi.value == "1" ? "sf-bool" : "sf-false");
		return new Directive(key, bi.value, bi.kind == "sf-string", bi.kind);
	}

	function parseBareItem():BareItem {
		if (i >= n)
			throw "missing value at end of field";
		var c = s.fastCodeAt(i);
		if (c == 45 || (c >= 48 && c <= 57))
			return parseNumber();
		if (c == 34)
			return {kind: "sf-string", value: parseString()};
		if (c == 42 || (c >= 65 && c <= 90) || (c >= 97 && c <= 122))
			return {kind: "sf-token", value: parseToken()};
		if (c == 58)
			return {kind: "sf-bytes", value: parseBytes()};
		if (c == 63) {
			i++;
			if (i < n && (s.charAt(i) == "0" || s.charAt(i) == "1")) {
				var v = s.charAt(i);
				i++;
				return {kind: "sf-bool", value: v};
			}
			throw "boolean must be ?0 or ?1 at offset " + i;
		}
		if (c == 64) {
			i++;
			var num = parseNumber();
			if (num.kind != "sf-int")
				throw "date must be an integer at offset " + i;
			return {kind: "sf-date", value: num.value};
		}
		throw "unexpected character '" + s.charAt(i) + "' at offset " + i;
	}

	function parseNumber():BareItem {
		var neg = false;
		if (s.charAt(i) == "-") {
			neg = true;
			i++;
		}
		if (i >= n || s.fastCodeAt(i) < 48 || s.fastCodeAt(i) > 57)
			throw "expected a digit at offset " + i;
		var intDigits = 0;
		var fracDigits = 0;
		var dec = false;
		var buf = new StringBuf();
		while (i < n) {
			var ch = s.fastCodeAt(i);
			if (ch >= 48 && ch <= 57) {
				if (dec) {
					fracDigits++;
				} else {
					intDigits++;
				}
				buf.addChar(ch);
				i++;
			} else if (ch == 46 && !dec) {
				if (intDigits > 12)
					throw "decimal has more than 12 integer digits";
				dec = true;
				buf.addChar(ch);
				i++;
			} else {
				break;
			}
			if (!dec && intDigits > 15)
				throw "integer longer than 15 digits";
			if (dec && fracDigits > 3)
				throw "decimal has more than 3 fractional digits";
		}
		if (dec && fracDigits == 0)
			throw "decimal ends with '.'";
		return {kind: dec ? "sf-decimal" : "sf-int", value: (neg ? "-" : "") + buf.toString()};
	}

	function parseString():String {
		i++;
		var buf = new StringBuf();
		while (i < n) {
			var c = s.fastCodeAt(i);
			if (c == 92) {
				if (i + 1 >= n)
					throw "string ends with a backslash";
				var nx = s.fastCodeAt(i + 1);
				if (nx != 34 && nx != 92)
					throw "only \\\" and \\\\ escapes are allowed in strings";
				buf.addChar(nx);
				i += 2;
				continue;
			}
			if (c == 34) {
				i++;
				return buf.toString();
			}
			if (c < 0x20 || c > 0x7E)
				throw "non printable character in string at offset " + i;
			buf.addChar(c);
			i++;
		}
		throw "unterminated string";
	}

	function parseToken():String {
		var st = i;
		i++;
		while (i < n) {
			var c = s.fastCodeAt(i);
			if (Text.isTchar(c) || c == 58 || c == 47)
				i++;
			else
				break;
		}
		return s.substring(st, i);
	}

	function parseBytes():String {
		i++;
		var st = i;
		while (i < n && s.charAt(i) != ":") {
			var c = s.fastCodeAt(i);
			if (!((c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c == 43 || c == 47 || c == 61))
				throw "invalid byte sequence character at offset " + i;
			i++;
		}
		if (i >= n)
			throw "unterminated byte sequence";
		var v = s.substring(st, i);
		i++;
		return v;
	}

	function parseInnerList():Void {
		i++;
		while (i < n) {
			while (i < n && s.charAt(i) == " ")
				i++;
			if (i < n && s.charAt(i) == ")") {
				i++;
				return;
			}
			parseBareItem();
			parseParams();
			if (i < n && s.charAt(i) != " " && s.charAt(i) != ")")
				throw "inner list items must be separated by spaces at offset " + i;
		}
		throw "unterminated inner list";
	}

	function parseParams():Void {
		while (i < n && s.charAt(i) == ";") {
			i++;
			while (i < n && s.charAt(i) == " ")
				i++;
			parseKey();
			if (i < n && s.charAt(i) == "=") {
				i++;
				parseBareItem();
			}
		}
	}
}

class Exchange {
	public var name:String = "";
	public var line:Int = 0;
	public var source:String = "";
	public var cache:String = "shared";
	public var targets:Array<String> = [];
	public var profile:Null<String> = null;
	public var method:String = "GET";
	public var target:String = "/";
	public var sawRequestLine:Bool = false;
	public var status:Int = -1;
	public var request:Headers = new Headers();
	public var response:Headers = new Headers();
	public var next:Headers = new Headers();
	public var requestTime:Null<String> = null;
	public var responseTime:Null<String> = null;
	public var probes:Array<Float> = [];
	public var expects:Array<Expectation> = [];

	public function new() {}
}

/** Reads the plain text exchange format described in the README. Throws a String with file:line on bad input. */
class ExchangeReader {
	static final REQUEST_LINE = ~/^([A-Za-z]+)[ \t]+([^ \t]+)([ \t]+HTTP\/[0-9.]+)?$/;
	static final STATUS_LINE = ~/^(HTTP\/[0-9.]+[ \t]+)?([0-9]{3})([ \t].*)?$/;
	static final HEADER = ~/^([!#$%&'*+.^_`|~0-9A-Za-z-]+):[ \t]*(.*)$/;
	static final SETTING = ~/^([a-z-]+):[ \t]*(.*)$/;
	static final EXPECT_KEYS = ["storable", "lifetime", "source", "policy"];

	public static function read(text:String, source:String):Array<Exchange> {
		var out:Array<Exchange> = [];
		var cur:Null<Exchange> = null;
		var lines = text.split("\n");
		for (idx in 0...lines.length) {
			var lineNo = idx + 1;
			var line = lines[idx].trim();
			if (line == "" || line.startsWith("#"))
				continue;
			if (line.startsWith("===")) {
				if (cur != null) {
					finish(cur);
					out.push(cur);
					cur = null;
				}
				continue;
			}
			if (cur == null) {
				cur = new Exchange();
				cur.line = lineNo;
				cur.source = source;
			}
			var where = source + ":" + lineNo;
			if (line.startsWith(">>")) {
				header(line.substr(2).trim(), cur.next, where);
			} else if (line.startsWith(">")) {
				var body = line.substr(1).trim();
				if (!cur.sawRequestLine && REQUEST_LINE.match(body)) {
					cur.method = REQUEST_LINE.matched(1).toUpperCase();
					cur.target = REQUEST_LINE.matched(2);
				} else {
					header(body, cur.request, where);
				}
				cur.sawRequestLine = true;
			} else if (line.startsWith("<")) {
				var body = line.substr(1).trim();
				if (cur.status < 0) {
					if (!STATUS_LINE.match(body))
						throw where + ": the first '<' line must be a status line such as 'HTTP/1.1 200 OK' or '200'";
					cur.status = Text.toInt(STATUS_LINE.matched(2));
				} else {
					header(body, cur.response, where);
				}
			} else if (SETTING.match(line)) {
				var key = SETTING.matched(1);
				var val = SETTING.matched(2).trim();
				switch (key) {
					case "name":
						cur.name = val;
					case "cache":
						if (val != "shared" && val != "private")
							throw where + ": cache must be 'shared' or 'private'";
						cur.cache = val;
					case "targets":
						cur.targets = [for (t in val.split(",")) if (t.trim() != "") t.trim()];
					case "profile":
						if (val != "rfc" && val != "cdn")
							throw where + ": profile must be 'rfc' or 'cdn'";
						cur.profile = val;
					case "request-time":
						cur.requestTime = val;
					case "response-time":
						cur.responseTime = val;
					case "probe":
						for (tok in words(val)) {
							var d = Text.duration(tok);
							if (d < 0)
								throw where + ": probe '" + tok + "' is not a duration such as 30, 90s, 5m or 1h";
							cur.probes.push(d);
						}
					case "expect":
						cur.expects.push(expectation(val, lineNo, where));
					case _:
						throw where + ": unknown setting '" + key + "'";
				}
			} else {
				throw where + ": cannot read line '" + line + "'";
			}
		}
		if (cur != null) {
			finish(cur);
			out.push(cur);
		}
		return out;
	}

	static function finish(ex:Exchange):Void {
		if (ex.status < 0)
			throw ex.source + ":" + ex.line + ": exchange has no '<' status line";
		if (ex.name == "")
			ex.name = "exchange at line " + ex.line;
	}

	static function header(body:String, h:Headers, where:String):Void {
		if (!HEADER.match(body))
			throw where + ": '" + body + "' is not a header line of the form Name: value";
		h.add(HEADER.matched(1), HEADER.matched(2).trim());
	}

	static function words(v:String):Array<String> {
		return [for (w in v.replace(",", " ").split(" ")) if (w.trim() != "") w.trim()];
	}

	static function expectation(val:String, lineNo:Int, where:String):Expectation {
		var eq = val.indexOf("=");
		if (eq <= 0)
			throw where + ": expect needs key=value, for example storable=yes or 75=stale-while-revalidate";
		var key = val.substr(0, eq).trim();
		var want = val.substr(eq + 1).trim();
		var probeKey = key.endsWith("/error") ? key.substr(0, key.length - 6) : key;
		if (EXPECT_KEYS.indexOf(key) < 0 && Text.duration(probeKey) < 0)
			throw where + ": unknown expect key '" + key + "'";
		return {key: key, want: want, line: lineNo};
	}
}

class Options {
	public var profile:String = "rfc";
	public var heuristicFraction:Float = 0.1;
	public var heuristicCap:Float = 86400;
	public var skewTolerance:Float = 5;
	public var json:Bool = false;
	public var failOn:String = "error";

	public function new() {}
}

/** Everything a cache decides about one stored response: storage, lifetime, age, stale rules and the next request. */
class Model {
	static final RESPONSE_DIRECTIVES = [
		"max-age", "s-maxage", "no-cache", "no-store", "no-transform", "must-revalidate", "proxy-revalidate", "must-understand", "private", "public",
		"immutable", "stale-while-revalidate", "stale-if-error"
	];
	static final REQUEST_DIRECTIVES = [
		"max-age", "max-stale", "min-fresh", "no-cache", "no-store", "no-transform", "only-if-cached", "stale-if-error"
	];
	static final HEURISTIC_STATUS = [200, 203, 204, 206, 300, 301, 308, 404, 405, 410, 414, 501];
	static final UNDERSTOOD_STATUS = [
		200, 201, 202, 203, 204, 205, 206, 300, 301, 302, 303, 304, 305, 307, 308, 400, 401, 402, 403, 404, 405, 406, 407, 408, 409, 410, 411, 412,
		413, 414, 415, 416, 417, 421, 422, 426, 500, 501, 502, 503, 504, 505
	];
	static final HIGH_CARDINALITY_VARY = ["user-agent", "cookie", "authorization", "x-forwarded-for", "accept-datetime"];

	public final ex:Exchange;
	public final profile:String;
	public final shared:Bool;
	public final findings:Array<Finding> = [];
	final opt:Options;

	public var absoluteClock:Bool = false;
	public var responseTime:Float = 0;
	public var requestTime:Float = 0;
	public var dateValue:Null<Float> = null;
	public var dateBase:Float = 0;
	public var ageHeader:Float = 0;
	public var apparentAge:Float = 0;
	public var responseDelay:Float = 0;
	public var initialAge:Float = 0;

	public var cc:Null<DirectiveSet> = null;
	public var policy:DirectiveSet;
	public var policyField:String = "Cache-Control";
	public var targeted:Bool = false;

	public var storable:Bool = false;
	public var storeReason:String = "";
	public var lifetime:Float = 0;
	public var lifetimeSource:String = "none";
	public var lifetimeKey:String = "none";
	public var swr:Float = -1;
	public var sie:Float = -1;
	public var staleProhibitedBy:Array<String> = [];
	public var alwaysValidate:Bool = false;
	public var noCacheFields:Array<String> = [];
	public var privateFields:Array<String> = [];
	public var privateAll:Bool = false;
	public var validator:String = "none";
	public var vary:Array<String> = [];
	public var varyStar:Bool = false;

	public var reqNoCache:Bool = false;
	public var reqMaxAge:Float = -1;
	public var reqMinFresh:Float = -1;
	public var reqMaxStale:Float = -2;
	public var reqOnlyIfCached:Bool = false;
	public var reqStaleIfError:Float = -1;

	public function new(ex:Exchange, opt:Options) {
		this.ex = ex;
		this.opt = opt;
		this.profile = ex.profile != null ? ex.profile : opt.profile;
		this.shared = ex.cache != "private";
		this.policy = new DirectiveSet("Cache-Control", false);
		readClock();
		selectPolicy();
		decideStorage();
		computeLifetime();
		staleRules();
		nextRequest();
		lint();
	}

	function add(severity:String, code:String, message:String):Void {
		findings.push({severity: severity, code: code, message: message});
	}

	function readDelta(d:Directive, field:String):Float {
		if (d.kind.startsWith("sf-") && d.kind != "sf-int") {
			add("warn", "invalid-delta", field + ": " + d.name + " must be an Integer in a Structured Field, got " + d.kind.substr(3) + ". Treated as invalid");
			return -1;
		}
		if (d.value == null) {
			add("warn", "invalid-delta", field + ": " + d.name + " has no value. Treated as invalid");
			return -1;
		}
		var v = d.value.trim();
		if (!Text.isDigits(v)) {
			add("warn", "invalid-delta", field + ": " + d.name + "=" + d.value + " is not a non negative integer. Treated as invalid");
			return -1;
		}
		if (d.kind == "cc-string")
			add("info", "quoted-delta", field + ": " + d.name + " is quoted. Caches accept it but senders must not quote it");
		var x = Text.digitsToFloat(v, Text.DELTA_CAP);
		if (x > Text.DELTA_CAP) {
			add("info", "delta-overflow", field + ": " + d.name + " exceeds 2147483648 and is read as 2147483648 (RFC 9111 section 1.2.2)");
			x = Text.DELTA_CAP;
		}
		return x;
	}

	function resolveTime(raw:Null<String>, label:String):Null<Float> {
		if (raw == null)
			return null;
		var v = raw.trim();
		var rel = ~/^([+-])([0-9]+[smhd]?)$/;
		if (rel.match(v)) {
			if (dateValue == null)
				throw label + " '" + v + "' is relative to Date but the response has no valid Date";
			var amount = Text.duration(rel.matched(2));
			return rel.matched(1) == "+" ? dateValue + amount : dateValue - amount;
		}
		var p = HttpDate.parse(v);
		if (p == null)
			throw label + " '" + v + "' must be an HTTP-date or an offset from Date such as +2 or -30s";
		return p.time;
	}

	function readClock():Void {
		var dates = ex.response.all("date");
		if (dates.length == 0) {
			add("warn", "date-missing", "Response has no Date. Apparent age and Expires math fall back to the response time, which hides upstream age");
		} else {
			if (dates.length > 1)
				add("warn", "date-repeated", "Date appears " + dates.length + " times. The first is used");
			var p = HttpDate.parse(dates[0].trim());
			if (p == null) {
				add("warn", "date-invalid", "Date '" + dates[0].trim() + "' is not a valid HTTP-date and is ignored");
			} else {
				dateValue = p.time;
				if (p.format != "IMF-fixdate")
					add("info", "date-obsolete", "Date uses the " + p.format + " format. Senders must emit IMF-fixdate");
			}
		}
		var rt = resolveTime(ex.responseTime, "response-time");
		if (rt != null) {
			responseTime = rt;
			absoluteClock = true;
		} else if (dateValue != null) {
			responseTime = dateValue;
			absoluteClock = true;
		}
		var qt = resolveTime(ex.requestTime, "request-time");
		requestTime = qt != null ? qt : responseTime;
		if (requestTime > responseTime) {
			add("warn", "clock-order", "request-time is after response-time. Response delay clamped to 0");
			requestTime = responseTime;
		}
		dateBase = dateValue != null ? dateValue : responseTime;

		var ages = ex.response.all("age");
		if (ages.length > 0) {
			var firstAge = ages[0].split(",")[0].trim();
			if (ages.length > 1 || ages[0].indexOf(",") >= 0)
				add("warn", "age-repeated", "Age carries more than one value. The first is used");
			if (Text.isDigits(firstAge)) {
				ageHeader = Text.digitsToFloat(firstAge, Text.DELTA_CAP);
				if (ageHeader > Text.DELTA_CAP)
					ageHeader = Text.DELTA_CAP;
			} else {
				add("warn", "age-invalid", "Age '" + ages[0] + "' is not a non negative integer and is ignored");
			}
		}
		// RFC 9111 section 4.2.3
		apparentAge = Math.max(0, responseTime - dateBase);
		responseDelay = responseTime - requestTime;
		initialAge = Math.max(apparentAge, ageHeader + responseDelay);
		if (dateValue != null && dateValue - responseTime > opt.skewTolerance)
			add("warn", "date-in-future", "Date is " + Text.secs(dateValue - responseTime)
				+ " ahead of the response time. The origin clock is skewed. Apparent age is clamped to 0, so Expires based lifetimes stretch by the skew");
	}

	function selectPolicy():Void {
		var ccRaw = ex.response.joined("cache-control");
		if (ccRaw != null) {
			cc = CacheControlParser.parse(ccRaw, "Cache-Control", findings);
			policy = cc;
		}
		if (!shared) {
			if (ex.targets.length > 0)
				add("info", "targets-ignored", "targets apply to shared caches only. A private cache reads Cache-Control");
			return;
		}
		for (t in ex.targets) {
			var raw = ex.response.joined(t);
			if (raw == null)
				continue;
			if (raw.trim() == "") {
				add("warn", "targeted-empty", t + " is present but empty, so this cache skips it");
				continue;
			}
			var errs:Array<String> = [];
			var notes:Array<Finding> = [];
			var ds = SfParser.dictionary(raw, t, notes, errs);
			if (ds == null) {
				add("warn", "targeted-invalid", t + " is not a valid Structured Field Dictionary (" + errs[0]
					+ "). RFC 9213 says the cache ignores it and falls back to the next target or Cache-Control");
				continue;
			}
			for (x in notes)
				findings.push(x);
			policy = ds;
			policyField = t;
			targeted = true;
			break;
		}
		if (ex.targets.length > 0 && !targeted)
			add("info", "targeted-absent", "None of " + ex.targets.join(", ") + " is usable on this response. Cache-Control applies");
	}

	function decideStorage():Void {
		lintSet(policy, false);
		if (targeted && cc != null) {
			lintSet(cc, false);
			var ignored = [for (n in ["private", "no-store", "no-cache"]) if (cc.has(n) && !policy.has(n)) n];
			if (ignored.length > 0)
				add("warn", "targeted-overrides", policyField + " replaces Cache-Control for this cache, so Cache-Control " + ignored.join(", ")
					+ " does not apply here. Fine for 'browser must not keep it, CDN may'. Dangerous if the response is personalised");
		}

		var status = ex.status;
		var method = ex.method;
		var noStore = policy.has("no-store");
		var mustUnderstand = policy.has("must-understand");
		var understood = UNDERSTOOD_STATUS.indexOf(status) >= 0;
		var privateD = policy.first("private");
		privateFields = privateD == null ? [] : fieldList(privateD);
		privateAll = privateD != null && privateFields.length == 0;
		var reqRaw = ex.request.joined("cache-control");
		var reqCC = reqRaw == null ? new DirectiveSet("request Cache-Control", false) : CacheControlParser.parse(reqRaw, "request Cache-Control", findings);
		if (reqRaw != null)
			lintSet(reqCC, true);
		var auth = ex.request.has("authorization");
		var isPublic = policy.has("public");
		var sMax = shared && policy.has("s-maxage");
		var maxAge = policy.has("max-age");
		var expires = !targeted && ex.response.has("expires");
		var heuristic = HEURISTIC_STATUS.indexOf(status) >= 0;

		var reason:Null<String> = null;
		if (method != "GET" && method != "HEAD")
			reason = method == "POST" ? "POST responses are only reusable with explicit freshness and a matching Content-Location. General caches do not store them" : method
				+ " responses are not stored by HTTP caches";
		else if (status < 200 || status > 599)
			reason = "status " + status + " is not a final response";
		else if (status == 304)
			reason = "a 304 refreshes an already stored response. It is not stored on its own";
		else if (mustUnderstand && !understood)
			reason = "must-understand is present and status " + status + " is not one this cache understands";
		else if (noStore && !(mustUnderstand && understood))
			reason = "no-store in " + policyField;
		else if (reqCC.has("no-store"))
			reason = "no-store in the request";
		else if (shared && privateAll)
			reason = "private: only a browser or other private cache may store it";
		else if (shared && auth && !(isPublic || sMax || policy.has("must-revalidate")))
			reason = "the request carried Authorization and the response has none of public, s-maxage or must-revalidate";
		else if (!(isPublic || (!shared && privateD != null) || expires || maxAge || sMax || heuristic))
			reason = "no public, no explicit freshness and status " + status + " is not heuristically cacheable";

		storable = reason == null;
		if (!storable) {
			storeReason = reason;
			return;
		}
		var basis:Array<String> = [];
		if (isPublic)
			basis.push("public");
		if (sMax)
			basis.push("s-maxage");
		if (maxAge)
			basis.push("max-age");
		if (expires)
			basis.push("Expires");
		if (!shared && privateD != null)
			basis.push("private");
		if (basis.length == 0)
			basis.push("status " + status + " is heuristically cacheable");
		storeReason = "allowed by " + basis.join(", ");
		if (mustUnderstand && noStore)
			add("info", "must-understand", "must-understand with an understood status " + status + " overrides no-store, so the response is stored");
		if (status == 206)
			add("info", "partial-content", "206 is only stored by caches that support byte ranges and can combine parts (RFC 9111 section 3.3)");
		if (shared && privateFields.length > 0)
			add("info", "private-qualified", "private=\"" + privateFields.join(", ") + "\": a shared cache stores the response but must drop those fields");
	}

	function computeLifetime():Void {
		var sMax = shared ? policy.first("s-maxage") : null;
		var maxAge = policy.first("max-age");
		var hasExpires = !targeted && ex.response.has("expires");
		if (sMax != null) {
			var v = readDelta(sMax, policyField);
			if (v < 0) {
				lifetime = 0;
				lifetimeSource = "s-maxage (invalid, treated as stale per RFC 9111 section 4.2.1)";
				lifetimeKey = "invalid";
			} else {
				lifetime = v;
				lifetimeSource = "s-maxage";
				lifetimeKey = "s-maxage";
			}
			if (maxAge != null)
				add("info", "max-age-shadowed", "s-maxage overrides max-age in this shared cache. max-age still governs browsers");
		} else if (maxAge != null) {
			var v = readDelta(maxAge, policyField);
			if (v < 0) {
				lifetime = 0;
				lifetimeSource = "max-age (invalid, treated as stale per RFC 9111 section 4.2.1)";
				lifetimeKey = "invalid";
			} else {
				lifetime = v;
				lifetimeSource = "max-age";
				lifetimeKey = "max-age";
			}
		} else if (hasExpires) {
			var lines = ex.response.all("expires");
			if (lines.length > 1)
				add("warn", "expires-repeated", "Expires appears " + lines.length + " times. The first is used");
			var p = HttpDate.parse(lines[0].trim());
			if (p == null) {
				lifetime = 0;
				lifetimeSource = "Expires (invalid, read as a time in the past)";
				lifetimeKey = "invalid";
				add("warn", "expires-invalid", "Expires '" + lines[0].trim()
					+ "' is not a valid HTTP-date. Caches must read it as already expired, so every hit needs the origin");
			} else {
				lifetime = Math.max(0, p.time - dateBase);
				lifetimeSource = "Expires minus Date";
				lifetimeKey = "expires";
				if (p.format != "IMF-fixdate")
					add("info", "expires-obsolete", "Expires uses the " + p.format + " format");
				if (p.time <= dateBase)
					add("info", "expires-past", "Expires is not after Date, so the response is stale on arrival");
			}
		} else if (storable) {
			var lmRaw = ex.response.joined("last-modified");
			var lm = lmRaw == null ? null : HttpDate.parse(lmRaw.trim());
			if (lm != null && lm.time < dateBase) {
				var h = Math.ffloor((dateBase - lm.time) * opt.heuristicFraction);
				if (h > opt.heuristicCap)
					h = opt.heuristicCap;
				lifetime = h;
				lifetimeSource = "heuristic (" + Math.round(opt.heuristicFraction * 100) + "% of Date minus Last-Modified, capped at " + Text.secs(opt.heuristicCap) + ")";
				lifetimeKey = "heuristic";
				if (h > 0)
					add("warn", "heuristic-freshness", "No max-age, s-maxage or Expires. Caches may still keep this for " + Text.human(h)
						+ " based on Last-Modified. Set an explicit policy if the response changes");
			} else {
				lifetime = 0;
				lifetimeSource = "none (no explicit expiry and no usable Last-Modified)";
				lifetimeKey = "none";
			}
		}
		if (hasExpires && (sMax != null || maxAge != null))
			add("info", "expires-ignored", "Expires is ignored because " + (sMax != null ? "s-maxage" : "max-age") + " is present");
		if (targeted && ex.response.has("expires"))
			add("info", "expires-ignored", "Expires is ignored by this cache because " + policyField + " is in charge");
	}

	function staleRules():Void {
		var noCacheD = policy.first("no-cache");
		noCacheFields = noCacheD == null ? [] : fieldList(noCacheD);
		alwaysValidate = noCacheD != null && noCacheFields.length == 0;
		if (alwaysValidate)
			staleProhibitedBy.push("no-cache");
		if (policy.has("must-revalidate"))
			staleProhibitedBy.push("must-revalidate");
		if (shared && policy.has("proxy-revalidate"))
			staleProhibitedBy.push("proxy-revalidate");
		if (shared && policy.has("s-maxage") && profile == "rfc")
			staleProhibitedBy.push("s-maxage (implies proxy-revalidate)");
		var swrD = policy.first("stale-while-revalidate");
		if (swrD != null)
			swr = readDelta(swrD, policyField);
		var sieD = policy.first("stale-if-error");
		if (sieD != null)
			sie = readDelta(sieD, policyField);

		var etag = ex.response.joined("etag");
		if (etag != null && etag.trim() != "") {
			validator = etag.trim().startsWith("W/") ? "weak ETag (If-None-Match)" : "ETag (If-None-Match)";
		} else {
			var lmRaw = ex.response.joined("last-modified");
			if (lmRaw != null && HttpDate.parse(lmRaw.trim()) != null)
				validator = "Last-Modified (If-Modified-Since)";
		}

		for (line in ex.response.all("vary"))
			for (part in line.split(",")) {
				var v = part.trim().toLowerCase();
				if (v != "" && vary.indexOf(v) < 0)
					vary.push(v);
			}
		varyStar = vary.indexOf("*") >= 0;
	}

	function nextRequest():Void {
		var raw = ex.next.joined("cache-control");
		if (raw == null) {
			var pragma = ex.next.joined("pragma");
			if (pragma != null && pragma.toLowerCase().indexOf("no-cache") >= 0)
				reqNoCache = true;
			return;
		}
		var field = "next request Cache-Control";
		var set = CacheControlParser.parse(raw, field, findings);
		lintSet(set, true);
		reqNoCache = set.has("no-cache");
		reqOnlyIfCached = set.has("only-if-cached");
		var d = set.first("max-age");
		if (d != null) {
			reqMaxAge = readDelta(d, field);
			if (reqMaxAge < 0)
				reqMaxAge = 0;
		}
		d = set.first("min-fresh");
		if (d != null)
			reqMinFresh = readDelta(d, field);
		d = set.first("max-stale");
		if (d != null) {
			if (d.value == null) {
				reqMaxStale = -1;
			} else {
				var v = readDelta(d, field);
				reqMaxStale = v < 0 ? -2 : v;
			}
		}
		d = set.first("stale-if-error");
		if (d != null)
			reqStaleIfError = readDelta(d, field);
	}

	function lint():Void {
		var res = ex.response;
		if (shared && storable && res.has("set-cookie")) {
			var guarded = privateFields.indexOf("set-cookie") >= 0 || noCacheFields.indexOf("set-cookie") >= 0;
			if (!guarded)
				add("error", "set-cookie-shared", "Set-Cookie on a response this shared cache may store. A cache that keeps the header hands one user's cookie to the next. "
					+ "Send private=\"Set-Cookie\", drop the cookie or make the response private");
		}
		if (shared && storable && ex.request.has("authorization") && (policy.has("public") || policy.has("s-maxage"))) {
			if (vary.indexOf("authorization") < 0)
				add("warn", "authorization-shared", "The request carried Authorization and the response is marked "
					+ (policy.has("public") ? "public" : "s-maxage") + ". Every user with the same cache key gets this body. Make sure it is not personalised");
		}
		if (varyStar)
			add("warn", "vary-star", "Vary: * means a stored copy can never satisfy a later request. Use no-store if that is the intent");
		for (v in vary)
			if (HIGH_CARDINALITY_VARY.indexOf(v) >= 0)
				add("warn", "vary-cardinality", "Vary: " + v + " splits the cache into one entry per distinct value. The hit ratio will be close to zero");
		if (storable && staleProhibitedBy.indexOf("must-revalidate") >= 0 && validator == "none")
			add("warn", "revalidate-without-validator", "must-revalidate without ETag or Last-Modified: every stale hit becomes a full refetch and a 504 when the origin is down");
		if (storable && alwaysValidate && validator == "none")
			add("warn", "no-cache-without-validator", "no-cache without ETag or Last-Modified: every hit downloads the full body again");
		if ((swr > 0 || sie > 0) && staleProhibitedBy.length > 0) {
			var onlySmax = staleProhibitedBy.length == 1 && staleProhibitedBy[0].startsWith("s-maxage");
			add("warn", "stale-blocked", (swr > 0 ? "stale-while-revalidate" : "stale-if-error") + " has no effect: serving stale is prohibited by "
				+ staleProhibitedBy.join(", ")
				+ (onlySmax ? ". Many CDNs apply it anyway. Run with --profile cdn to model that" : ""));
		}
		if (policy.has("no-store") && storable == false) {
			var dead = [for (d in policy.items) if (d.name != "no-store" && d.name != "no-transform") d.name];
			if (dead.length > 0)
				add("info", "dead-directives", "no-store makes " + dead.join(", ") + " irrelevant for this cache");
		}
		if (policy.has("public") && policy.has("private"))
			add("warn", "public-and-private", "public and private together. The most restrictive wins, so shared caches treat it as private");
		if (alwaysValidate && (policy.has("max-age") || policy.has("s-maxage")))
			add("info", "no-cache-with-max-age", "no-cache wins over the freshness lifetime: the copy is kept but every reuse is validated first");
		if (noCacheFields.length > 0)
			add("info", "no-cache-qualified", "no-cache=\"" + noCacheFields.join(", ")
				+ "\": RFC 9111 lets caches reuse the response without those fields. Several caches treat it as plain no-cache");
		if (policy.has("immutable") && storable && lifetime < 86400)
			add("info", "immutable-short", "immutable only stops browser reload revalidation. With a lifetime of " + Text.secs(lifetime) + " it buys little");
		if (res.has("pragma") && !res.has("cache-control"))
			add("info", "pragma-response", "Pragma in a response has no defined meaning. Use Cache-Control");
		if (storable && !targeted && cc == null && !res.has("expires"))
			add("info", "no-policy", "No Cache-Control and no Expires. Behaviour is entirely up to each cache's heuristics");
		if (profile == "cdn" && shared && policy.has("s-maxage") && swr > 0)
			add("info", "cdn-profile", "cdn profile: stale-while-revalidate is applied alongside s-maxage, which is stricter than RFC 9111 requires of shared caches");
	}

	function lintSet(set:DirectiveSet, isRequest:Bool):Void {
		var known = isRequest ? REQUEST_DIRECTIVES : RESPONSE_DIRECTIVES;
		var other = isRequest ? RESPONSE_DIRECTIVES : REQUEST_DIRECTIVES;
		var seen:Array<String> = [];
		for (d in set.items) {
			if (seen.indexOf(d.name) >= 0)
				continue;
			seen.push(d.name);
			var count = set.count(d.name);
			if (count > 1) {
				var values = [for (x in set.items) if (x.name == d.name) (x.value == null ? "(no value)" : x.value)];
				var same = true;
				for (v in values)
					if (v != values[0])
						same = false;
				if (same)
					add("info", "duplicate-directive", set.field + ": " + d.name + " repeated " + count + " times with the same value");
				else
					add("warn", "duplicate-directive", set.field + ": " + d.name + " repeated with different values (" + values.join(", ")
						+ "). This tool uses the first. RFC 9111 also allows a cache to treat the response as stale");
			}
			if (known.indexOf(d.name) < 0) {
				if (other.indexOf(d.name) >= 0) {
					add("warn", isRequest ? "response-directive-in-request" : "request-directive-in-response", set.field + ": " + d.name + " only means something in a "
						+ (isRequest ? "response" : "request") + " and is ignored here");
				} else {
					var s = suggest(d.name, known);
					if (s != null)
						add("warn", "unknown-directive", set.field + ": '" + d.name + "' is not a directive and is ignored. Did you mean '" + s + "'?");
					else
						add("info", "unknown-directive", set.field + ": extension directive '" + d.name + "' is ignored by caches that do not know it");
				}
			}
		}
	}

	static function suggest(name:String, known:Array<String>):Null<String> {
		if (name.length < 4)
			return null;
		var norm = name.replace("_", "-");
		var best:Null<String> = null;
		var bestD = 3;
		for (k in known) {
			var dist = Text.distance(norm, k);
			if (norm.replace("-", "") == k.replace("-", ""))
				dist = 0;
			if (dist < bestD) {
				bestD = dist;
				best = k;
			}
		}
		return best;
	}

	static function fieldList(d:Directive):Array<String> {
		if (d.value == null || d.kind == "sf-int" || d.kind == "sf-decimal")
			return [];
		return [for (p in d.value.split(",")) if (p.trim() != "") p.trim().toLowerCase()];
	}

	/** Resident time in the cache at which the response stops being fresh. */
	public function freshFor():Float {
		return Math.max(0, lifetime - initialAge);
	}

	/** What a cache does with a later request that arrives `resident` seconds after the response was received. */
	public function probe(resident:Float):Probe {
		var age = initialAge + resident;
		var remaining = lifetime - age;
		var p:Probe = {
			resident: resident,
			age: age,
			remaining: remaining,
			state: "",
			onError: "-",
			note: ""
		};
		if (!storable) {
			p.state = "not-stored";
			p.note = storeReason;
			return p;
		}
		if (varyStar) {
			p.state = "never-reused";
			p.note = "Vary: * never matches a later request";
			return p;
		}
		var fresh = lifetime > age;
		var staleness = age - lifetime;
		var prohibited = staleProhibitedBy.length > 0;
		var reqTooOld = reqMaxAge >= 0 && age > reqMaxAge;
		var needOrigin = false;
		if (reqNoCache) {
			needOrigin = true;
			p.note = "the request sent no-cache";
		} else if (alwaysValidate) {
			needOrigin = true;
			p.note = "no-cache: every reuse is validated";
		} else if (fresh) {
			if (reqTooOld) {
				needOrigin = true;
				p.note = "older than the request max-age=" + Text.intStr(reqMaxAge);
			} else if (reqMinFresh >= 0 && remaining < reqMinFresh) {
				needOrigin = true;
				p.note = "less than min-fresh=" + Text.intStr(reqMinFresh) + " left";
			} else {
				p.state = "fresh";
				p.note = Text.secs(remaining) + " of freshness left";
			}
		} else if (!prohibited && (reqMaxStale == -1 || (reqMaxStale >= 0 && staleness <= reqMaxStale))) {
			p.state = "max-stale";
			p.note = "stale by " + Text.secs(staleness) + ", the request accepts it";
		} else if (!prohibited && !reqTooOld && swr > 0 && staleness < swr) {
			p.state = "stale-while-revalidate";
			p.note = "served stale, revalidated in the background (" + Text.secs(swr - staleness) + " of window left)";
		} else {
			needOrigin = true;
			p.note = prohibited ? "stale and serving stale is prohibited by " + staleProhibitedBy.join(", ") : "stale by " + Text.secs(staleness);
		}
		if (needOrigin) {
			if (reqOnlyIfCached) {
				p.state = "only-if-cached-504";
				p.note += ". only-if-cached turns that into a 504";
				return p;
			}
			p.state = validator != "none" ? "revalidate" : "refetch";
			var window = Math.max(sie, reqStaleIfError);
			p.onError = (!fresh && !prohibited && window > 0 && staleness < window) ? "serve-stale" : "error";
		}
		return p;
	}

	/** Boundary probes: arrival, the last fresh second, expiry and the edges of every stale window. */
	public function defaultProbes():Array<Float> {
		var f = freshFor();
		var raw:Array<Float> = [0, f - 1, f];
		if (swr > 0) {
			raw.push(f + swr - 1);
			raw.push(f + swr);
		}
		if (sie > 0) {
			raw.push(f + sie - 1);
			raw.push(f + sie);
		}
		if (reqMaxStale >= 0) {
			raw.push(f + reqMaxStale);
			raw.push(f + reqMaxStale + 1);
		}
		var out:Array<Float> = [];
		for (x in raw)
			if (x >= 0 && out.indexOf(x) < 0)
				out.push(x);
		ArraySort.sort(out, (a, b) -> a < b ? -1 : (a > b ? 1 : 0));
		return out;
	}

	public function check():Array<ExpectResult> {
		var out:Array<ExpectResult> = [];
		for (e in ex.expects) {
			var got = "";
			var pass = false;
			switch (e.key) {
				case "storable":
					got = storable ? "yes" : "no";
					pass = got == e.want.toLowerCase();
				case "lifetime":
					got = Text.intStr(lifetime);
					pass = Text.duration(e.want) == lifetime;
				case "source":
					got = lifetimeKey;
					pass = got == e.want.toLowerCase();
				case "policy":
					got = policyField.toLowerCase();
					pass = got == e.want.toLowerCase();
				case _:
					var isErr = e.key.endsWith("/error");
					var t = Text.duration(isErr ? e.key.substr(0, e.key.length - 6) : e.key);
					var p = probe(t);
					got = isErr ? p.onError : p.state;
					pass = got == e.want;
			}
			out.push({key: e.key, want: e.want, got: got, pass: pass, line: e.line});
		}
		return out;
	}
}

class HttpCacheFreshnessSimulator {
	static function rank(sev:String):Int {
		return switch (sev) {
			case "error": 3;
			case "warn": 2;
			case _: 1;
		}
	}

	static function num(f:Float):Dynamic {
		if (Math.isFinite(f) && Math.ffloor(f) == f && Math.abs(f) < 2147483647)
			return Std.int(f);
		return f;
	}

	static function usage():String {
		return [
			"HttpCacheFreshnessSimulator: replay RFC 9111 cache decisions for recorded HTTP exchanges",
			"",
			"usage: HttpCacheFreshnessSimulator [options] <exchanges.txt | -> ...",
			"",
			"  --json                     machine readable report on stdout",
			"  --profile rfc|cdn          rfc (default): s-maxage implies proxy-revalidate and blocks stale serving",
			"                             cdn: stale-while-revalidate and stale-if-error apply alongside s-maxage",
			"  --fail-on error|warn|never findings at or above this severity make the exit code 1 (default error)",
			"  --heuristic-fraction F     share of Date minus Last-Modified used for heuristic freshness (default 0.1)",
			"  --heuristic-cap D          upper bound for heuristic freshness, such as 86400 or 1d (default 1d)",
			"  --skew-tolerance D         Date may lead the response time by this much before it is flagged (default 5s)",
			"",
			"exit codes: 0 clean, 1 failed expectation or finding at --fail-on, 2 bad input or usage"
		].join("\n");
	}

	static function need(args:Array<String>, i:Int, flag:String):String {
		if (i >= args.length)
			throw "missing value for " + flag;
		return args[i];
	}

	static function row(b:StringBuf, label:String, value:String):Void {
		b.add("  " + label.rpad(" ", 13) + value + "\n");
	}

	static function renderText(m:Model, probes:Array<Probe>, results:Array<ExpectResult>, findings:Array<Finding>):String {
		var b = new StringBuf();
		b.add("== " + m.ex.name + "  [" + m.ex.method + " " + m.ex.target + " -> " + m.ex.status + ", " + (m.shared ? "shared" : "private") + " cache, profile "
			+ m.profile + "]\n");
		row(b, "policy", m.policyField + (m.targeted ? " (targeted, Cache-Control and Expires ignored by this cache)" : ""));
		row(b, "storable", (m.storable ? "yes, " : "no, ") + m.storeReason);
		if (m.storable) {
			row(b, "lifetime", Text.human(m.lifetime) + " from " + m.lifetimeSource);
			row(b, "initial age", Text.secs(m.initialAge) + " (apparent " + Text.secs(m.apparentAge) + ", Age header " + Text.secs(m.ageHeader) + ", response delay "
				+ Text.secs(m.responseDelay) + ")");
			var f = m.freshFor();
			row(b, "fresh for", Text.human(f) + " of residence" + (m.absoluteClock ? ", until " + HttpDate.format(m.responseTime + f) : ""));
			var stale:Array<String> = [];
			if (m.swr >= 0)
				stale.push("stale-while-revalidate " + Text.secs(m.swr));
			if (m.sie >= 0)
				stale.push("stale-if-error " + Text.secs(m.sie));
			if (m.staleProhibitedBy.length > 0)
				stale.push("prohibited by " + m.staleProhibitedBy.join(", "));
			row(b, "stale rules", stale.length == 0 ? "none declared" : stale.join("; "));
			row(b, "validator", m.validator);
			if (m.vary.length > 0)
				row(b, "vary", m.vary.join(", "));
		}
		b.add("\n  " + "resident".rpad(" ", 11) + "age".rpad(" ", 11) + "state".rpad(" ", 24) + "on origin error".rpad(" ", 17) + "why\n");
		for (p in probes)
			b.add("  " + Text.secs(p.resident).rpad(" ", 11) + Text.secs(p.age).rpad(" ", 11) + p.state.rpad(" ", 24) + p.onError.rpad(" ", 17) + p.note + "\n");
		if (findings.length > 0) {
			b.add("\n  findings\n");
			for (x in findings)
				b.add("    " + x.severity.rpad(" ", 6) + x.code.rpad(" ", 30) + x.message + "\n");
		}
		if (results.length > 0) {
			b.add("\n  expectations\n");
			for (r in results)
				b.add("    " + (r.pass ? "pass" : "FAIL") + "  " + r.key + "=" + r.want + (r.pass ? "" : "  (got " + r.got + ", line " + r.line + ")") + "\n");
		}
		return b.toString();
	}

	static function toJson(m:Model, probes:Array<Probe>, results:Array<ExpectResult>, findings:Array<Finding>):Dynamic {
		return {
			name: m.ex.name,
			source: m.ex.source + ":" + m.ex.line,
			method: m.ex.method,
			target: m.ex.target,
			status: m.ex.status,
			cache: m.shared ? "shared" : "private",
			profile: m.profile,
			policy: m.policyField,
			targeted: m.targeted,
			storable: m.storable,
			storeReason: m.storeReason,
			lifetime: num(m.lifetime),
			lifetimeSource: m.lifetimeKey,
			initialAge: num(m.initialAge),
			apparentAge: num(m.apparentAge),
			ageHeader: num(m.ageHeader),
			responseDelay: num(m.responseDelay),
			freshFor: num(m.freshFor()),
			freshUntil: m.absoluteClock && m.storable ? HttpDate.format(m.responseTime + m.freshFor()) : null,
			staleWhileRevalidate: m.swr >= 0 ? num(m.swr) : null,
			staleIfError: m.sie >= 0 ? num(m.sie) : null,
			staleProhibitedBy: m.staleProhibitedBy,
			validator: m.validator,
			vary: m.vary,
			probes: [
				for (p in probes)
					({
						resident: num(p.resident),
						age: num(p.age),
						remaining: num(p.remaining),
						state: p.state,
						onError: p.onError,
						note: p.note
					})
			],
			findings: findings,
			expectations: results
		};
	}

	static function buildModel(ex:Exchange, opt:Options):Model {
		try {
			return new Model(ex, opt);
		} catch (e:String) {
			throw ex.source + ":" + ex.line + " (" + ex.name + "): " + e;
		}
	}

	static function run(args:Array<String>):Int {
		var opt = new Options();
		var files:Array<String> = [];
		var i = 0;
		while (i < args.length) {
			var a = args[i];
			switch (a) {
				case "--json":
					opt.json = true;
				case "--profile":
					i++;
					opt.profile = need(args, i, a);
					if (opt.profile != "rfc" && opt.profile != "cdn")
						throw "--profile must be rfc or cdn";
				case "--fail-on":
					i++;
					opt.failOn = need(args, i, a);
					if (opt.failOn != "error" && opt.failOn != "warn" && opt.failOn != "never")
						throw "--fail-on must be error, warn or never";
				case "--heuristic-fraction":
					i++;
					var f = Std.parseFloat(need(args, i, a));
					if (Math.isNaN(f) || f < 0 || f > 1)
						throw "--heuristic-fraction must be a number between 0 and 1";
					opt.heuristicFraction = f;
				case "--heuristic-cap":
					i++;
					opt.heuristicCap = Text.duration(need(args, i, a));
					if (opt.heuristicCap < 0)
						throw "--heuristic-cap must be a duration such as 3600 or 1d";
				case "--skew-tolerance":
					i++;
					opt.skewTolerance = Text.duration(need(args, i, a));
					if (opt.skewTolerance < 0)
						throw "--skew-tolerance must be a duration such as 5 or 1m";
				case "-h" | "--help":
					Sys.println(usage());
					return 0;
				case _:
					if (a.startsWith("--"))
						throw "unknown option " + a;
					files.push(a);
			}
			i++;
		}
		if (files.length == 0)
			throw "no input files\n\n" + usage();

		var exchanges:Array<Exchange> = [];
		for (file in files) {
			var text = file == "-" ? Sys.stdin().readAll().toString() : sys.io.File.getContent(file);
			for (x in ExchangeReader.read(text, file == "-" ? "stdin" : file))
				exchanges.push(x);
		}
		if (exchanges.length == 0)
			throw "no exchanges found in the input";

		var threshold = opt.failOn == "never" ? 99 : rank(opt.failOn);
		var failed = false;
		var jsonOut:Array<Dynamic> = [];
		var text = new StringBuf();
		var totals = {exchanges: 0, errors: 0, warnings: 0, failedExpectations: 0};
		for (ex in exchanges) {
			var m = buildModel(ex, opt);
			var probes = [for (t in (ex.probes.length > 0 ? ex.probes : m.defaultProbes())) m.probe(t)];
			var results = m.check();
			var findings = m.findings.copy();
			ArraySort.sort(findings, (a, b) -> rank(b.severity) - rank(a.severity));
			totals.exchanges++;
			for (x in findings) {
				if (x.severity == "error")
					totals.errors++;
				if (x.severity == "warn")
					totals.warnings++;
				if (rank(x.severity) >= threshold)
					failed = true;
			}
			for (r in results)
				if (!r.pass) {
					totals.failedExpectations++;
					failed = true;
				}
			if (opt.json)
				jsonOut.push(toJson(m, probes, results, findings));
			else
				text.add(renderText(m, probes, results, findings) + "\n");
		}
		if (opt.json) {
			Sys.println(Json.stringify({version: 1, totals: totals, exchanges: jsonOut}, null, "  "));
		} else {
			text.add(totals.exchanges + " exchange(s), " + totals.errors + " error(s), " + totals.warnings + " warning(s), " + totals.failedExpectations
				+ " failed expectation(s)\n");
			Sys.print(text.toString());
		}
		return failed ? 1 : 0;
	}

	static function main():Void {
		var code = 2;
		try {
			code = run(Sys.args());
		} catch (e:String) {
			Sys.stderr().writeString("error: " + e + "\n");
			code = 2;
		} catch (e:haxe.Exception) {
			Sys.stderr().writeString("error: " + e.message + "\n");
			code = 2;
		}
		Sys.exit(code);
	}
}
