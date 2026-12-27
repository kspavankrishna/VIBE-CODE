import haxe.Json;
import haxe.ds.IntMap;
import haxe.ds.StringMap;
import haxe.iterators.StringIteratorUnicode;
import sys.FileSystem;
import sys.io.File;

using StringTools;

/** A line the broker itself would refuse. Mosquitto does not start (or keeps denying) on these. */
class AclSyntaxError extends haxe.Exception {
	public final file:String;
	public final line:Int;

	public function new(file:String, line:Int, message:String) {
		super('$file:$line: $message');
		this.file = file;
		this.line = line;
	}
}

class UsageError extends haxe.Exception {}

/** Raised instead of returning a partial answer. An unproven result is never reported as clean. */
class StateLimitError extends haxe.Exception {}

/** Access bits as Mosquitto stores them. DENY is the absence of both bits. */
class Access {
	public static inline final DENY = 0;
	public static inline final READ = 1;
	public static inline final WRITE = 2;
	public static inline final READWRITE = 3;

	public static function name(mask:Int):String {
		return switch mask {
			case READ: "read";
			case WRITE: "write";
			case READWRITE: "readwrite";
			default: "deny";
		}
	}
}

typedef Rule = {
	final line:Int;
	final access:Int;
	final topic:String;

	/** true for `pattern` lines, false for `topic` lines. */
	final isPattern:Bool;

	/** Owner of a `topic` line. null means the line sits above the first `user` line. */
	final user:Null<String>;

	/** Finding codes silenced by an `acl-auditor: allow` comment above the rule. */
	final suppressed:Array<String>;
}

/** Who is connecting. A null username is an anonymous client. */
typedef Identity = {
	final label:String;
	final username:Null<String>;
	final clientId:String;
}

typedef Finding = {
	final code:String;
	final severity:String;
	final line:Int;
	final message:String;
	final witness:Null<String>;
	final fix:Null<String>;
}

typedef Hit = {
	final key:String;
	final topic:String;
}

class TopicText {
	/** Same checks as mosquitto_sub_topic_check. Returns null when the filter is valid. */
	public static function filterProblem(filter:String):Null<String> {
		if (filter == "")
			return "the topic is empty";
		final levels = filter.split("/");
		if (levels.length > 201)
			return "the topic has more than 200 slashes";
		for (i in 0...levels.length) {
			final level = levels[i];
			if (level.contains("#") && (level != "#" || i != levels.length - 1))
				return "'#' must be alone in the last level";
			if (level.contains("+") && level != "+")
				return "'+' must be alone in its level";
		}
		return null;
	}

	public static function topicProblem(topic:String):Null<String> {
		if (topic == "")
			return "the topic is empty";
		if (topic.contains("+") || topic.contains("#"))
			return "a concrete topic cannot contain '+' or '#'";
		return null;
	}

	/** One left to right pass, never recursive, exactly like the broker's own expansion loop. */
	public static function substitute(topic:String, clientId:String, username:Null<String>):String {
		final out = new StringBuf();
		var i = 0;
		while (i < topic.length) {
			if (topic.charAt(i) == "%" && i + 1 < topic.length) {
				final next = topic.charAt(i + 1);
				if (next == "c") {
					out.add(clientId);
					i += 2;
					continue;
				}
				if (next == "u" && username != null) {
					out.add(username);
					i += 2;
					continue;
				}
			}
			out.add(topic.charAt(i));
			i++;
		}
		return out.toString();
	}

	public static function hasIdentity(topic:String):Bool {
		return topic.contains("%c") || topic.contains("%u");
	}

	public static function hasWildcard(s:Null<String>):Bool {
		return s != null && (s.contains("+") || s.contains("#"));
	}
}

/**
	Parser for the Mosquitto acl_file grammar. It copies the tokenizer rather than the manual, because
	the surprises live in the tokenizer: only spaces separate words, a comment must start in column
	one, and everything after the access word is topic, trailing remarks included.
**/
class AclFile {
	public final path:String;
	public final rules:Array<Rule> = [];
	public final users:Array<String> = [];
	public final lint:Array<Finding> = [];

	static final DIRECTIVE = ~/^#\s*acl-auditor:\s*allow\s+(.+)$/;

	public function new(path:String, text:String) {
		this.path = path;
		var user:Null<String> = null;
		var pending:Array<String> = [];
		final firstBlock = new StringMap<Int>();
		var number = 0;
		for (raw in text.split("\n")) {
			number++;
			final line = trimRight(raw);
			if (line == "")
				continue;
			if (line.charAt(0) == "#") {
				if (DIRECTIVE.match(line))
					for (code in ~/[\s,]+/g.split(DIRECTIVE.matched(1).trim())) {
						if (!FindingCatalog.CODES.contains(code))
							throw new AclSyntaxError(path, number, 'unknown finding code "$code" in acl-auditor comment');
						pending.push(code);
					}
				continue;
			}
			final head = takeWord(line);
			switch head.word {
				case "":
					continue;
				case "user":
					final name = trimBoth(head.rest);
					if (name == "")
						throw new AclSyntaxError(path, number, "missing username, the broker refuses this file");
					user = name;
					if (firstBlock.exists(name))
						lint.push({
							code: "split-user-block",
							severity: "note",
							line: number,
							message: 'user "$name" already has a block at line ${firstBlock.get(name)}. The broker merges them and applies every deny first, so reading either block alone gives the wrong picture.',
							witness: null,
							fix: "Keep one block per user."
						});
					else {
						firstBlock.set(name, number);
						users.push(name);
					}
					pending = [];
				case "topic" | "pattern":
					rules.push(parseRule(head.word == "pattern", head.rest, number, user, pending));
					pending = [];
				default:
					throw new AclSyntaxError(path, number, 'invalid line, the broker refuses this file: "${head.word}"' + hint(head.word));
			}
		}
	}

	function parseRule(isPattern:Bool, rest:String, line:Int, user:Null<String>, suppressed:Array<String>):Rule {
		final first = takeWord(rest);
		if (first.word == "")
			throw new AclSyntaxError(path, line, "empty topic, the broker refuses this file");
		var access = Access.READWRITE;
		var topic = trimBoth(first.rest);
		if (topic == "") {
			topic = first.word;
			if (["read", "write", "readwrite", "deny"].contains(topic))
				lint.push({
					code: "keyword-as-topic",
					severity: "error",
					line: line,
					message: 'The topic is missing, so the broker reads "$topic" as the topic name and grants readwrite on it.',
					witness: topic,
					fix: 'Write "${isPattern ? "pattern" : "topic"} $topic <topic>".'
				});
		} else {
			access = switch first.word {
				case "read": Access.READ;
				case "write": Access.WRITE;
				case "readwrite": Access.READWRITE;
				case "deny": Access.DENY;
				default:
					throw new AclSyntaxError(path, line,
						'invalid access type "${first.word}", the broker refuses this file. A topic with a space in it needs an explicit read, write, readwrite or deny.');
			}
		}
		final problem = TopicText.filterProblem(topic);
		if (problem != null)
			throw new AclSyntaxError(path, line,
				'invalid topic "$topic", the broker refuses this file: $problem.' + (topic.contains(" #") ? " Comments are only allowed at the start of a line." : ""));
		if (~/\s/.match(topic))
			lint.push({
				code: "space-in-topic",
				severity: "warning",
				line: line,
				message: 'The topic is "$topic" with the whitespace included. Trailing remarks are not stripped.',
				witness: null,
				fix: "Move the remark to its own line that starts with '#'."
			});
		return {
			line: line,
			access: access,
			topic: topic,
			isPattern: isPattern,
			user: isPattern ? null : user,
			suppressed: suppressed
		};
	}

	static function hint(word:String):String {
		if (word.charCodeAt(0) == 0xFEFF)
			return ". The file starts with a byte order mark, save it as plain UTF-8.";
		if (word.charAt(0) == "#")
			return ". A comment must start in column one.";
		if (word.contains("\t"))
			return ". Words must be separated by spaces, not tabs.";
		final lower = word.toLowerCase();
		if (lower != word && ["user", "topic", "pattern"].contains(lower))
			return ". Keywords are lower case.";
		return "";
	}

	/** strtok(line, " "): skip leading spaces, stop at the next one. */
	static function takeWord(s:String):{word:String, rest:String} {
		var start = 0;
		while (start < s.length && s.charAt(start) == " ")
			start++;
		var end = start;
		while (end < s.length && s.charAt(end) != " ")
			end++;
		return {word: s.substring(start, end), rest: s.substring(end + 1)};
	}

	static function isBlank(code:Null<Int>):Bool {
		return code == 32 || (code != null && code >= 9 && code <= 13);
	}

	static function trimRight(s:String):String {
		var end = s.length;
		while (end > 0 && isBlank(s.charCodeAt(end - 1)))
			end--;
		return s.substr(0, end);
	}

	static function trimBoth(s:String):String {
		final t = trimRight(s);
		var start = 0;
		while (start < t.length && isBlank(t.charCodeAt(start)))
			start++;
		return t.substr(start);
	}
}

private typedef DfaState = {
	final set:Array<Int>;
	final tags:Array<Int>;
	final next:IntMap<Int>;
	var explicit:Null<Array<Int>>;
}

/**
	Every topic filter of one client compiled into a single automaton over characters, built lazily by
	subset construction. A state remembers which filters match the text read so far (its tags), so a
	walk over the states visits every combination of rules that any topic in the world can trigger.
	That is what turns "I tried a few topics" into "no such topic exists".

	Symbols are code points. OTHER stands for every character no filter mentions by name.
**/
class TopicAutomaton {
	public static inline final OTHER = -1;
	static inline final PLUS = -2;
	static inline final HASH = -3;
	static inline final END = -4;
	static inline final SLASH = 47;
	static inline final DOLLAR = 36;

	public static var maxStates = 200000;

	/** Characters named by any filter in this run. OTHER must be printed as something else. */
	static final named = new IntMap<Bool>();

	final tokens:Array<Int> = [];
	final owner:Array<Int> = [];
	final states:Array<DfaState> = [];
	final index = new StringMap<Int>();

	/** `filters[i]` may be null to leave a gap, so tags stay equal to the caller's own indexes. */
	public function new(filters:Array<Null<String>>) {
		final starts = [];
		for (id in 0...filters.length) {
			final filter = filters[id];
			if (filter == null || filter == "")
				continue;
			starts.push(tokens.length);
			for (c in new StringIteratorUnicode(filter)) {
				final token = c == "+".code ? PLUS : c == "#".code ? HASH : c;
				if (token >= 0)
					named.set(token, true);
				tokens.push(token);
				owner.push(id);
			}
			tokens.push(END);
			owner.push(id);
		}
		// State 0 is "nothing read yet". It never accepts, because an empty topic is not a topic, and it
		// is where a leading '$' is kept away from wildcards.
		states.push({
			set: starts,
			tags: [],
			next: new IntMap(),
			explicit: null
		});
	}

	public inline function tags(state:Int):Array<Int>
		return states[state].tags;

	public inline function isDead(state:Int):Bool
		return states[state].set.length == 0;

	/** Characters that can behave differently from OTHER in this state. */
	public function explicitSymbols(state:Int):Array<Int> {
		final s = states[state];
		if (s.explicit == null) {
			final seen = new IntMap<Bool>();
			seen.set(SLASH, true);
			if (state == 0)
				seen.set(DOLLAR, true);
			for (p in s.set)
				if (tokens[p] >= 0)
					seen.set(tokens[p], true);
			final list = [for (k in seen.keys()) k];
			list.sort((a, b) -> a - b);
			s.explicit = list;
		}
		return s.explicit;
	}

	public function step(state:Int, symbol:Int):Int {
		final s = states[state];
		final cached = s.next.get(symbol);
		if (cached != null)
			return cached;
		if (symbol != OTHER && !explicitSymbols(state).contains(symbol)) {
			final same = step(state, OTHER);
			s.next.set(symbol, same);
			return same;
		}
		final target = [];
		for (p in s.set) {
			switch tokens[p] {
				case END:
				case HASH:
					if (!(state == 0 && symbol == DOLLAR))
						target.push(p);
				case PLUS:
					if (symbol == SLASH) {
						if (tokens[p + 1] == SLASH)
							target.push(p + 2);
					} else if (!(state == 0 && symbol == DOLLAR))
						target.push(p);
				case c:
					if (c == symbol)
						target.push(p + 1);
			}
		}
		final key = target.join(",");
		var id = index.get(key);
		if (id == null) {
			if (states.length >= maxStates)
				throw new StateLimitError('more than $maxStates automaton states, raise --max-states');
			id = states.length;
			final accepted = [];
			for (p in target)
				if (accepts(p) && accepted.indexOf(owner[p]) < 0)
					accepted.push(owner[p]);
			accepted.sort((a, b) -> a - b);
			states.push({
				set: target,
				tags: accepted,
				next: new IntMap(),
				explicit: null
			});
			index.set(key, id);
		}
		s.next.set(symbol, id);
		return id;
	}

	/** Does the filter match when the topic ends here? `a/#` also matches its parent `a`. */
	function accepts(p:Int):Bool {
		return switch tokens[p] {
			case END | HASH: true;
			case PLUS: tokens[p + 1] == END || parentOfHash(p + 1);
			default: parentOfHash(p);
		}
	}

	inline function parentOfHash(p:Int):Bool
		return tokens[p] == SLASH && tokens[p + 1] == HASH;

	public function run(topic:String):Array<Int> {
		var state = 0;
		for (c in new StringIteratorUnicode(topic))
			state = step(state, c);
		return tags(state);
	}

	/**
		Breadth first walk over the product of several automata. `classify` receives the matching
		filter ids of each automaton and returns a key, or null when the topic is not interesting. The
		result holds one shortest topic per distinct key. With `firstOnly` the walk stops at the first.

		`guard` names an automaton that must still be able to match. Branches where it is dead are cut.
	**/
	public static function survey(parts:Array<TopicAutomaton>, classify:Array<Array<Int>>->Null<String>, guard:Int = -1,
			firstOnly:Bool = false):Array<Hit> {
		final hits:Array<Hit> = [];
		final found = new StringMap<Bool>();
		final seen = new StringMap<Bool>();
		final queue:Array<Array<Int>> = [[for (_ in parts) 0]];
		final parent = [-1];
		final via = [0];
		seen.set(queue[0].join(","), true);
		var head = 0;
		while (head < queue.length) {
			final at = queue[head];
			if (head > 0) {
				final key = classify([for (i in 0...parts.length) parts[i].tags(at[i])]);
				if (key != null && !found.exists(key)) {
					found.set(key, true);
					final path = [];
					var n = head;
					while (n > 0) {
						path.push(via[n]);
						n = parent[n];
					}
					path.reverse();
					hits.push({key: key, topic: readable(parts, classify, path, key)});
					if (firstOnly)
						return hits;
				}
			}
			final alive = guard >= 0 ? !parts[guard].isDead(at[guard]) : Lambda.exists([for (i in 0...parts.length) i], i -> !parts[i].isDead(at[i]));
			if (alive) {
				// OTHER first and '/' last: among equally short topics prefer the one people can read.
				final symbols = [OTHER];
				for (i in 0...parts.length)
					for (c in parts[i].explicitSymbols(at[i]))
						if (c != SLASH && !symbols.contains(c))
							symbols.push(c);
				symbols.push(SLASH);
				for (c in symbols) {
					final to = [for (i in 0...parts.length) parts[i].step(at[i], c)];
					final key = to.join(",");
					if (!seen.exists(key)) {
						if (queue.length >= maxStates)
							throw new StateLimitError('more than $maxStates product states, raise --max-states');
						seen.set(key, true);
						queue.push(to);
						parent.push(head);
						via.push(c);
					}
				}
			}
			head++;
		}
		return hits;
	}

	/** The shortest topic often has empty levels such as `/status`. Fill them when the verdict holds. */
	static function readable(parts:Array<TopicAutomaton>, classify:Array<Array<Int>>->Null<String>, path:Array<Int>, key:String):String {
		var best = path;
		var i = 0;
		while (i <= best.length) {
			if ((i == 0 || best[i - 1] == SLASH) && (i == best.length || best[i] == SLASH)) {
				final longer = best.slice(0, i).concat([OTHER]).concat(best.slice(i));
				final end = [
					for (a in parts) {
						var s = 0;
						for (c in longer)
							s = a.step(s, c);
						a.tags(s);
					}
				];
				if (classify(end) == key)
					best = longer;
			}
			i++;
		}
		final out = new StringBuf();
		final other = otherChar();
		for (c in best)
			out.addChar(c == OTHER ? other : c);
		return out.toString();
	}

	static function otherChar():Int {
		for (c in new StringIteratorUnicode("xyzabcdefghijklmnopqrstuvwXYZABCDEFGHIJKLMNOPQRSTUVW0123456789_~"))
			if (!named.exists(c))
				return c;
		var c = 0x4E00;
		while (named.exists(c))
			c++;
		return c;
	}
}

/** The rules of one file as one client experiences them, in the order the broker evaluates them. */
class ClientView {
	public final identity:Identity;
	public final automaton:TopicAutomaton;

	final file:AclFile;

	/** Automaton tag i is order[i], an index into file.rules. Lower tags win. */
	final order:Array<Int> = [];

	public function new(file:AclFile, identity:Identity) {
		this.file = file;
		this.identity = identity;
		final filters:Array<Null<String>> = [];
		final own = [];
		final patterns = [];
		for (i in 0...file.rules.length) {
			final rule = file.rules[i];
			if (!rule.isPattern) {
				if (rule.user == identity.username)
					own.push(i);
			} else if (!(rule.topic.contains("%u") && identity.username == null))
				patterns.push(i);
		}
		add(own, false, filters);
		// A '+' or '#' in the client id or username makes the broker skip every pattern line.
		if (!TopicText.hasWildcard(identity.username) && !TopicText.hasWildcard(identity.clientId))
			add(patterns, true, filters);
		automaton = new TopicAutomaton(filters);
	}

	/** Denies are consulted first inside a list, but the user's own list is finished before patterns. */
	function add(ids:Array<Int>, expand:Bool, filters:Array<Null<String>>):Void {
		for (wantDeny in [true, false])
			for (i in ids) {
				final rule = file.rules[i];
				if ((rule.access == Access.DENY) != wantDeny)
					continue;
				order.push(i);
				filters.push(expand ? TopicText.substitute(rule.topic, identity.clientId, identity.username) : rule.topic);
			}
	}

	/** Index of the rule that settles the request, or -1 when the default deny applies. */
	public function decide(tags:Array<Int>, action:Int, ?removed:IntMap<Bool>):Int {
		for (t in tags) {
			final id = order[t];
			if (removed != null && removed.exists(id))
				continue;
			final access = file.rules[id].access;
			if (access == Access.DENY || (access & action) != 0)
				return id;
		}
		return -1;
	}

	public function granted(tags:Array<Int>, action:Int, ?removed:IntMap<Bool>):Bool {
		final id = decide(tags, action, removed);
		return id >= 0 && file.rules[id].access != Access.DENY;
	}

	public function ruleIds(tags:Array<Int>):Array<Int>
		return [for (t in tags) order[t]];

	public function decideTopic(topic:String, action:Int):Int
		return decide(automaton.run(topic), action);
}

typedef Expectation = {
	final client:Identity;
	final action:Int;
	final topic:String;
	final can:Bool;
}

/** Real clients and the access they must or must not have, kept next to the ACL in version control. */
class Contract {
	public final clients:Array<Identity> = [];
	public final expectations:Array<Expectation> = [];

	public function new(path:Null<String>, text:Null<String>) {
		if (path == null || text == null)
			return;
		final root:Dynamic = try Json.parse(text) catch (e:haxe.Exception) throw new UsageError('$path: not valid JSON: ${e.message}');
		only(path, root, "the top level", ["clients", "expect"]);
		for (entry in list(path, root, "clients")) {
			only(path, entry, "a client", ["name", "username", "clientId"]);
			final name = field(path, entry, "name", true);
			if (find(name) != null)
				throw new UsageError('$path: client "$name" is defined twice');
			clients.push({
				label: name,
				username: field(path, entry, "username", false),
				clientId: field(path, entry, "clientId", true)
			});
		}
		for (entry in list(path, root, "expect")) {
			only(path, entry, "an expectation", ["client", "can", "cannot", "topic"]);
			final name = field(path, entry, "client", true);
			final client = find(name);
			if (client == null)
				throw new UsageError('$path: expectation names unknown client "$name"');
			final can = field(path, entry, "can", false);
			final cannot = field(path, entry, "cannot", false);
			if ((can == null) == (cannot == null))
				throw new UsageError('$path: an expectation for "$name" needs exactly one of "can" or "cannot"');
			final topic = field(path, entry, "topic", true);
			final problem = TopicText.filterProblem(topic);
			if (problem != null)
				throw new UsageError('$path: topic "$topic": $problem');
			final verb = can != null ? can : cannot;
			final mask = parseAction(verb);
			for (action in [Access.READ, Access.WRITE])
				if (mask & action != 0)
					expectations.push({
						client: client,
						action: action,
						topic: topic,
						can: can != null
					});
		}
	}

	public static function parseAction(verb:String):Int {
		return switch verb {
			case "read": Access.READ;
			case "write": Access.WRITE;
			case "readwrite": Access.READWRITE;
			default: throw new UsageError('unknown action "$verb", use read, write or readwrite');
		}
	}

	function find(name:String):Null<Identity>
		return Lambda.find(clients, c -> c.label == name);

	/** A misspelled key such as "canot" must not turn an expectation into silence. */
	static function only(path:String, value:Dynamic, where:String, keys:Array<String>):Void {
		if (value == null || !Reflect.isObject(value) || Std.isOfType(value, String) || Std.isOfType(value, Array))
			throw new UsageError('$path: $where must be a JSON object');
		for (key in Reflect.fields(value))
			if (!keys.contains(key))
				throw new UsageError('$path: unknown key "$key" in $where');
	}

	static function list(path:String, root:Dynamic, key:String):Array<Dynamic> {
		final value:Dynamic = Reflect.field(root, key);
		if (value == null)
			return [];
		if (!Std.isOfType(value, Array))
			throw new UsageError('$path: "$key" must be an array');
		return value;
	}

	static function field(path:String, entry:Dynamic, key:String, required:Bool):Null<String> {
		final value:Dynamic = Reflect.field(entry, key);
		if (value == null) {
			if (required)
				throw new UsageError('$path: missing "$key" in ${Json.stringify(entry)}');
			return null;
		}
		if (!Std.isOfType(value, String) || value == "")
			throw new UsageError('$path: "$key" must be a non empty string in ${Json.stringify(entry)}');
		return value;
	}
}

class FindingCatalog {
	public static final CODES = [
		"keyword-as-topic",
		"space-in-topic",
		"split-user-block",
		"anonymous-only-rules",
		"literal-placeholder",
		"pattern-without-placeholder",
		"pattern-deny-bypassed",
		"shadowed-rule",
		"redundant-rule",
		"cross-identity-write",
		"cross-identity-read",
		"spoofable-client-id",
		"identity-injection",
		"reserved-tree-injection",
		"write-everything",
		"wildcard-username",
		"broken-expectation"
	];

	public static function rank(severity:String):Int
		return ["note", "warning", "error"].indexOf(severity);
}

class Auditor {
	public final findings:Array<Finding> = [];
	public var suppressed(default, null) = 0;

	final file:AclFile;
	final contract:Contract;
	final boundClientId:Bool;
	final deviceA:Identity;
	final deviceB:Identity;
	final anonymous:Identity;
	final reportedCross = new StringMap<Bool>();

	/** `boundClientId` mirrors `use_username_as_clientid true` in mosquitto.conf. */
	public function new(file:AclFile, contract:Contract, boundClientId:Bool) {
		this.file = file;
		this.contract = contract;
		this.boundClientId = boundClientId;
		final pair = ordinaryClients([file], boundClientId);
		deviceA = pair.a;
		deviceB = pair.b;
		anonymous = {label: "an anonymous client", username: null, clientId: deviceA.clientId};
	}

	/** Two authenticated clients with no `user` block, named so that no rule mentions them by accident. */
	public static function ordinaryClients(files:Array<AclFile>, bound:Bool):{a:Identity, b:Identity} {
		function taken(s:String):Bool {
			for (f in files)
				if (f.users.contains(s) || Lambda.exists(f.rules, r -> r.topic.contains(s)))
					return true;
			return false;
		}
		var suffix = "";
		var n = 1;
		while (taken('userA$suffix') || taken('userB$suffix') || taken('clientA$suffix') || taken('clientB$suffix'))
			suffix = Std.string(n++);
		function make(letter:String):Identity {
			final user = 'user$letter$suffix';
			return {label: 'an ordinary client', username: user, clientId: bound ? user : 'client$letter$suffix'};
		}
		return {a: make("A"), b: make("B")};
	}

	public static function namedUser(name:String, bound:Bool, fallbackId:String):Identity
		return {label: 'user "$name"', username: name, clientId: bound ? name : fallbackId};

	public function run():Void {
		for (f in file.lint) {
			final rule = Lambda.find(file.rules, r -> r.line == f.line);
			report(f.code, f.severity, rule, f.line, f.message, f.witness, f.fix);
		}
		checkPlacement();
		checkSpoofing();
		checkCrossIdentity(deviceA);
		if (!boundClientId)
			checkCrossIdentity(anonymous);
		checkInjection();
		checkWriteEverything();
		final views = [for (id in population()) new ClientView(file, id)];
		final bypassed = new StringMap<Bool>();
		for (view in views)
			checkBypassedDenies(view, bypassed);
		checkDeadRules(views);
		checkContract();
		findings.sort((x, y) -> x.line != y.line ? x.line - y.line : Reflect.compare(x.code, y.code));
	}

	function population():Array<Identity> {
		// With use_username_as_clientid the broker refuses clients that send no username.
		final all = boundClientId ? [deviceA] : [deviceA, anonymous];
		for (name in file.users)
			all.push(namedUser(name, boundClientId, deviceA.clientId));
		return all.concat(contract.clients);
	}

	function report(code:String, severity:String, rule:Null<Rule>, line:Int, message:String, ?witness:String, ?fix:String):Void {
		if (rule != null && rule.suppressed.contains(code)) {
			suppressed++;
			return;
		}
		findings.push({
			code: code,
			severity: severity,
			line: line,
			message: message,
			witness: witness,
			fix: fix
		});
	}

	function checkPlacement():Void {
		final loose = file.rules.filter(r -> !r.isPattern && r.user == null);
		if (loose.length > 0 && file.users.length > 0)
			report("anonymous-only-rules", "warning", loose[0], loose[0].line,
				'${loose.length} topic line(s) sit above the first user line. They apply to anonymous clients only. A client that logs in gets nothing from them.',
				null, "Use pattern lines for rules every client should have, or repeat them in each user block.");
		for (rule in file.rules) {
			if (!rule.isPattern && TopicText.hasIdentity(rule.topic))
				report("literal-placeholder", "error", rule, rule.line,
					'%c and %u are expanded in pattern lines only. This topic line refers to a topic literally named "${rule.topic}".', null,
					'Write "pattern ${Access.name(rule.access)} ${rule.topic}". Pattern lines apply to every client, wherever they sit in the file.');
			if (rule.isPattern && !TopicText.hasIdentity(rule.topic) && rule.access != Access.DENY)
				report("pattern-without-placeholder", "note", rule, rule.line,
					'This pattern has no %c or %u, so it grants ${Access.name(rule.access)} on "${rule.topic}" to every client'
					+ (file.users.length > 0 ? ", the user block above it does not limit it." : "."));
		}
		if (Lambda.exists(file.rules, r -> r.isPattern))
			for (name in file.users)
				if (TopicText.hasWildcard(name)) {
					final rule = Lambda.find(file.rules, r -> r.user == name);
					report("wildcard-username", "error", rule, rule != null ? rule.line : 1,
						'user "$name" contains + or #. The broker refuses every pattern line for such a client, only its own topic lines count.');
				}
	}

	function checkSpoofing():Void {
		if (boundClientId)
			return;
		final lines = file.rules.filter(r -> r.isPattern && r.access != Access.DENY && r.topic.contains("%c"));
		if (lines.length > 0)
			report("spoofable-client-id", "warning", lines[0], lines[0].line,
				'%c is whatever client id the client sends, and nothing in the ACL ties it to a login. Any client that can connect may claim another device\'s id and take over its topics (pattern lines ${joinLines(lines)}).',
				null, "Use %u, or set use_username_as_clientid true in mosquitto.conf and pass --client-id-is-username here.");
	}

	/** Filters of the allow patterns that carry an identity, expanded for one client. */
	function ownedFilters(id:Identity):Array<Null<String>> {
		return [
			for (r in file.rules)
				r.isPattern
				&& r.access != Access.DENY
				&& TopicText.hasIdentity(r.topic) ? TopicText.substitute(r.topic, id.clientId, id.username) : null
		];
	}

	function crossings(view:ClientView, owned:TopicAutomaton):Array<{action:Int, rule:Int, owner:Int, topic:String}> {
		final out = [];
		for (action in [Access.WRITE, Access.READ])
			for (hit in TopicAutomaton.survey([view.automaton, owned], tags -> {
				if (tags[1].length == 0 || !view.granted(tags[0], action))
					return null;
				return Std.string(view.decide(tags[0], action));
			}, 1))
				out.push({
					action: action,
					rule: Std.parseInt(hit.key),
					owner: owned.run(hit.topic)[0],
					topic: hit.topic
				});
		return out;
	}

	function checkCrossIdentity(attacker:Identity):Void {
		final owned = new TopicAutomaton(ownedFilters(deviceB));
		for (c in crossings(new ClientView(file, attacker), owned)) {
			final key = '${c.action}:${c.rule}';
			if (reportedCross.exists(key))
				continue;
			reportedCross.set(key, true);
			final rule = file.rules[c.rule];
			final write = c.action == Access.WRITE;
			report(write ? "cross-identity-write" : "cross-identity-read", write ? "error" : "warning", rule, rule.line,
				'${attacker.label} can ${write ? "publish to" : "read"} a topic that line ${file.rules[c.owner].line} (${file.rules[c.owner].topic}) sets aside for a different client'
				+ (attacker.username == null ? ", if the listener allows anonymous access." : "."),
				c.topic, write ? "Narrow this rule, or put the identity in it with %u." : "If this fan in is intended, silence it with an acl-auditor comment.");
		}
	}

	/**
		An identity is pasted into the pattern as raw text, so a '/' inside it adds levels. Each candidate
		is a concrete id run through the same decision code, so a report is always a working attack.
	**/
	function checkInjection():Void {
		final owned = new TopicAutomaton(ownedFilters(deviceB));
		final reserved = new TopicAutomaton(["$SYS/#", "$CONTROL/#"]);
		for (mark in ["%c", "%u"]) {
			if (mark == "%c" && boundClientId)
				continue;
			// When the client id is the username, %c and %u carry the same text.
			final marks = boundClientId ? ["%c", "%u"] : [mark];
			final rules = file.rules.filter(r -> r.isPattern && r.access != Access.DENY && Lambda.exists(marks, m -> r.topic.contains(m)));
			if (rules.length == 0)
				continue;
			final victim = mark == "%c" ? deviceB.clientId : deviceB.username;
			final field = mark == "%c" ? "client id" : "username";
			final severity = mark == "%c" ? "error" : "warning";
			final fix = mark == "%c" ? "Use %u, or refuse client ids that contain '/' or start with '$' in an auth plugin." : "Refuse usernames that contain '/' or start with '$' when you create accounts.";
			final done = new StringMap<Bool>();
			for (id in candidateIds(rules, marks, victim)) {
				final view = new ClientView(file, impostor(mark, id));
				for (c in crossings(view, owned)) {
					final key = '${c.action}:${c.rule}';
					if (reportedCross.exists(key) || done.exists('${c.rule}'))
						continue;
					done.set('${c.rule}', true);
					final rule = file.rules[c.rule];
					report("identity-injection", severity, rule, rule.line,
						'A client whose $field is "$id" can ${c.action == Access.WRITE ? "publish to" : "read"} topics of the client whose $field is "$victim". The slash in the id becomes a topic level.',
						c.topic, fix);
				}
			}
			for (id in ["$SYS", "$CONTROL"]) {
				final view = new ClientView(file, impostor(mark, id));
				final plain = new ClientView(file, deviceA);
				for (action in [Access.WRITE, Access.READ])
					for (hit in TopicAutomaton.survey([view.automaton, reserved, plain.automaton], tags -> {
						return tags[1].length > 0
							&& view.granted(tags[0], action)
							&& !plain.granted(tags[2], action) ? Std.string(view.decide(tags[0], action)) : null;
					}, 1)) {
						final rule = file.rules[Std.parseInt(hit.key)];
						final key = '$$${rule.line}:$id';
						if (done.exists(key))
							continue;
						done.set(key, true);
						report("reserved-tree-injection", severity, rule, rule.line,
							'A client whose $field is "$id" can ${action == Access.WRITE ? "publish into" : "read"} the broker\'s own $id tree through this pattern.',
							hit.topic, fix);
					}
			}
		}
	}

	function impostor(mark:String, id:String):Identity {
		return mark == "%c" ? {label: "impostor", username: deviceA.username, clientId: id} : {
			label: "impostor",
			username: id,
			clientId: boundClientId ? id : deviceA.clientId
		};
	}

	/** victim plus each literal level the patterns use, and each literal prefix plus victim. */
	static function candidateIds(rules:Array<Rule>, marks:Array<String>, victim:String):Array<String> {
		final out = ['$victim/x'];
		function push(id:String)
			if (!out.contains(id) && !TopicText.hasWildcard(id) && !TopicText.hasIdentity(id) && out.length < 64)
				out.push(id);
		for (rule in rules) {
			final levels = rule.topic.split("/");
			for (at in 0...levels.length) {
				if (!marks.contains(levels[at]))
					continue;
				for (i in at + 1...levels.length)
					push(victim + "/" + levels.slice(at + 1, i + 1).join("/"));
				for (i in 0...at)
					push(levels.slice(i, at).join("/") + "/" + victim);
			}
		}
		return out;
	}

	function checkWriteEverything():Void {
		final everything = new TopicAutomaton(["#"]);
		final seen = new IntMap<Bool>();
		for (id in (boundClientId ? [deviceA] : [deviceA, anonymous])) {
			final view = new ClientView(file, id);
			final gap = TopicAutomaton.survey([view.automaton, everything],
				tags -> tags[1].length > 0 && !view.granted(tags[0], Access.WRITE) ? "gap" : null, 1, true);
			if (gap.length > 0)
				continue;
			final rule = view.decideTopic("x", Access.WRITE);
			if (seen.exists(rule))
				continue;
			seen.set(rule, true);
			report("write-everything", "error", file.rules[rule], file.rules[rule].line,
				'${id.label} can publish to every topic outside the $$ trees'
				+ (id.username == null ? ", if the listener allows anonymous access." : "."));
		}
	}

	/** The user's own list is settled before patterns, so its allow beats a pattern deny. */
	function checkBypassedDenies(view:ClientView, done:StringMap<Bool>):Void {
		if (!Lambda.exists(file.rules, r -> r.isPattern && r.access == Access.DENY))
			return;
		final hits = TopicAutomaton.survey([view.automaton], tags -> {
			for (action in [Access.WRITE, Access.READ]) {
				final winner = view.decide(tags[0], action);
				if (winner < 0 || file.rules[winner].access == Access.DENY)
					continue;
				for (id in view.ruleIds(tags[0]))
					if (file.rules[id].access == Access.DENY)
						return '$id:$winner:$action';
			}
			return null;
		});
		for (hit in hits) {
			final part = hit.key.split(":").map(Std.parseInt);
			if (done.exists('${part[0]}:${part[1]}'))
				continue;
			done.set('${part[0]}:${part[1]}', true);
			final deny = file.rules[part[0]];
			final allow = file.rules[part[1]];
			report("pattern-deny-bypassed", "error", deny, deny.line,
				'This deny does not hold for ${view.identity.label}. The topic line ${allow.line} (${Access.name(allow.access)} ${allow.topic}) is checked first and grants ${Access.name(part[2])}.',
				hit.topic, 'Repeat the deny as a topic line next to line ${allow.line}.');
		}
	}

	/**
		A rule is dead when removing it changes no decision for any client. Rules are tried from the last
		line up and stay removed once proven dead, so all reported rules can be deleted together. A deny
		is judged while the allows it blocks are still present, so it is never called useless merely
		because those allows were reported too.
	**/
	function checkDeadRules(views:Array<ClientView>):Void {
		final cells:Array<{view:ClientView, tags:Array<Int>}> = [];
		final byRule:Array<Array<Int>> = [for (_ in file.rules) []];
		for (view in views) {
			final seen = new StringMap<Bool>();
			TopicAutomaton.survey([view.automaton], tags -> {
				final key = tags[0].join(",");
				if (key != "" && !seen.exists(key)) {
					seen.set(key, true);
					for (id in view.ruleIds(tags[0]))
						byRule[id].push(cells.length);
					cells.push({view: view, tags: tags[0]});
				}
				return null;
			});
		}
		final removed = new IntMap<Bool>();
		var r = file.rules.length;
		while (--r >= 0) {
			final rule = file.rules[r];
			if (byRule[r].length == 0)
				continue; // an unreachable identity, already reported as wildcard-username
			final trial = removed.copy();
			trial.set(r, true);
			var needed = false;
			var denied = 0;
			var requests = 0;
			final covering = [];
			for (c in byRule[r]) {
				final cell = cells[c];
				for (action in [Access.READ, Access.WRITE]) {
					if (rule.access != Access.DENY && rule.access & action == 0)
						continue;
					if (cell.view.granted(cell.tags, action, removed) != cell.view.granted(cell.tags, action, trial)) {
						needed = true;
						break;
					}
					requests++;
					final winner = cell.view.decide(cell.tags, action, trial);
					if (winner >= 0) {
						if (file.rules[winner].access == Access.DENY)
							denied++;
						if (!covering.contains(file.rules[winner]))
							covering.push(file.rules[winner]);
					}
				}
				if (needed)
					break;
			}
			if (needed)
				continue;
			removed.set(r, true);
			covering.sort((a, b) -> a.line - b.line);
			if (rule.access != Access.DENY && denied == requests)
				report("shadowed-rule", "warning", rule, rule.line,
					'This ${Access.name(rule.access)} never takes effect. Every topic it matches is denied first by line ${joinLines(covering)}.', null,
					"Denies win inside a block whatever the line order. Narrow the deny or delete this line.");
			else if (rule.access != Access.DENY)
				report("redundant-rule", "note", rule, rule.line,
					'Removing this line changes nothing. Line ${joinLines(covering)} already decides every topic it matches.');
			else
				report("redundant-rule", "note", rule, rule.line,
					"This deny has no effect. "
					+ (covering.length == 0 ? "No rule grants the topics it matches, and the default is already deny." : 'Line ${joinLines(covering)} settles the same topics.'));
		}
	}

	function checkContract():Void {
		for (e in contract.expectations) {
			final view = new ClientView(file, e.client);
			final asked = new TopicAutomaton([e.topic]);
			final hits = TopicAutomaton.survey([view.automaton, asked], tags -> {
				return tags[1].length > 0 && view.granted(tags[0], e.action) != e.can ? "broken" : null;
			}, 1, true);
			if (hits.length == 0)
				continue;
			final id = view.decideTopic(hits[0].topic, e.action);
			final rule = id >= 0 ? file.rules[id] : null;
			final because = rule == null ? "no rule matches, so the default deny applies" : 'line ${rule.line} (${rule.isPattern ? "pattern" : "topic"} ${Access.name(rule.access)} ${rule.topic}) decides it';
			// Never suppressible: an expectation is an explicit promise.
			report("broken-expectation", "error", null, rule == null ? 1 : rule.line,
				'Client "${e.client.label}" ${e.can ? "must be able to" : "must not"} ${Access.name(e.action)} "${e.topic}", but $because.', hits[0].topic);
		}
	}

	static function joinLines(rules:Array<Rule>):String {
		final shown = [for (r in rules.slice(0, 4)) Std.string(r.line)].join(", ");
		return rules.length > 4 ? '$shown and ${rules.length - 4} more' : shown;
	}
}

typedef Change = {
	final gained:Bool;
	final action:Int;
	final line:Int;
	final rule:String;
	final topic:String;
	final client:String;
	var clients:Int;
}

/** Exact semantic diff. Reordering or rewording lines without changing access reports nothing. */
class AclDiff {
	public final changes:Array<Change> = [];

	public function new(before:AclFile, after:AclFile, contract:Contract, bound:Bool) {
		final fresh = Auditor.ordinaryClients([before, after], bound).a;
		final everyone:Array<Identity> = [fresh];
		if (!bound)
			everyone.push({label: "an anonymous client", username: null, clientId: fresh.clientId});
		for (name in before.users.concat(after.users.filter(n -> !before.users.contains(n))))
			everyone.push(Auditor.namedUser(name, bound, fresh.clientId));
		final merged = new StringMap<Change>();
		for (id in everyone.concat(contract.clients)) {
			final old = new ClientView(before, id);
			final now = new ClientView(after, id);
			for (action in [Access.WRITE, Access.READ])
				for (hit in TopicAutomaton.survey([old.automaton, now.automaton], tags -> {
					final had = old.granted(tags[0], action);
					final has = now.granted(tags[1], action);
					return had == has ? null : has ? '+${now.decide(tags[1], action)}' : '-${old.decide(tags[0], action)}';
				})) {
					final gained = hit.key.charAt(0) == "+";
					final rule = (gained ? after : before).rules[Std.parseInt(hit.key.substr(1))];
					final key = '$action${hit.key}';
					final known = merged.get(key);
					if (known != null) {
						known.clients++;
						continue;
					}
					final change:Change = {
						gained: gained,
						action: action,
						line: rule.line,
						rule: '${rule.isPattern ? "pattern" : "topic"} ${Access.name(rule.access)} ${rule.topic}',
						topic: hit.topic,
						client: id.label,
						clients: 1
					};
					merged.set(key, change);
					changes.push(change);
				}
		}
		changes.sort((a, b) -> a.gained != b.gained ? (a.gained ? -1 : 1) : a.line - b.line);
	}
}

class Output {
	public static function text(path:String, findings:Array<Finding>, suppressed:Int):String {
		final out = [];
		final count = ["error" => 0, "warning" => 0, "note" => 0];
		for (f in findings) {
			count[f.severity] = count[f.severity] + 1;
			out.push('$path:${f.line}: ${f.severity} [${f.code}] ${f.message}');
			if (f.witness != null)
				out.push('    proof: ${f.witness}');
			if (f.fix != null)
				out.push('    fix:   ${f.fix}');
		}
		out.push('${count["error"]} error(s), ${count["warning"]} warning(s), ${count["note"]} note(s), $suppressed suppressed');
		return out.join("\n");
	}

	public static function json(path:String, findings:Array<Finding>, suppressed:Int):String
		return Json.stringify({file: path, suppressed: suppressed, findings: findings}, null, "  ");

	public static function sarif(path:String, findings:Array<Finding>):String {
		final used = [];
		for (f in findings)
			if (!used.contains(f.code))
				used.push(f.code);
		return Json.stringify({
			"$schema": "https://json.schemastore.org/sarif-2.1.0.json",
			version: "2.1.0",
			runs: [
				{
					tool: {driver: {name: "MqttTopicAclAuditor", rules: [for (code in used) {id: code}]}},
					results: [
						for (f in findings)
							{
								ruleId: f.code,
								level: f.severity,
								message: {text: f.message + (f.witness == null ? "" : ' Proof: ${f.witness}')},
								locations: [
									{
										physicalLocation: {
											artifactLocation: {uri: path.replace("\\", "/").replace(" ", "%20")},
											region: {startLine: f.line}
										}
									}
								]
							}
					]
				}
			]
		}, null, "  ");
	}

	public static function diff(changes:Array<Change>):String {
		if (changes.length == 0)
			return "No client gains or loses access to any topic.";
		return [
			for (c in changes)
				'${c.gained ? "GAINED" : "LOST  "} ${Access.name(c.action)} for ${c.client}${c.clients > 1 ? ' and ${c.clients - 1} more' : ""} through ${c.gained ? "new" : "old"} line ${c.line} (${c.rule})\n    proof: ${c.topic}'
		].join("\n");
	}
}

class MqttTopicAclAuditor {
	static final USAGE = "Usage:
  audit   ACL_FILE [--contract FILE] [--format text|json|sarif] [--fail-on error|warning|note|never]
  diff    OLD_ACL NEW_ACL [--contract FILE] [--format text|json] [--report-only]
  explain ACL_FILE --action read|write --topic TOPIC [--username NAME] [--client-id ID]

Options for every command:
  --client-id-is-username  mosquitto.conf has use_username_as_clientid true
  --max-states N           give up with exit code 2 past N automaton states (default 200000)

Exit codes: 0 clean, 1 findings at or above --fail-on, access gained, or request denied, 2 error";

	static function main():Void {
		var code = 2;
		try {
			code = run(Sys.args());
		} catch (e:AclSyntaxError) {
			Sys.stderr().writeString('error: ${e.message}\n');
		} catch (e:UsageError) {
			Sys.stderr().writeString('error: ${e.message}\n');
		} catch (e:StateLimitError) {
			Sys.stderr().writeString('error: analysis stopped, nothing was proven: ${e.message}\n');
		}
		Sys.exit(code);
	}

	public static function run(args:Array<String>):Int {
		if (args.length == 0 || args.contains("--help") || args.contains("-h")) {
			Sys.println(USAGE);
			return args.length == 0 ? 2 : 0;
		}
		final command = args[0];
		final allowed = switch command {
			case "audit": ["contract", "format", "fail-on"];
			case "diff": ["contract", "format"];
			case "explain": ["action", "topic", "username", "client-id"];
			default: throw new UsageError('unknown command "$command"\n$USAGE');
		}
		final flags = ["client-id-is-username"];
		if (command == "diff")
			flags.push("report-only");
		final options = new StringMap<String>();
		final files = [];
		var i = 1;
		while (i < args.length) {
			final arg = args[i++];
			if (!arg.startsWith("--")) {
				files.push(arg);
				continue;
			}
			final name = arg.substr(2);
			if (flags.contains(name))
				options.set(name, "true");
			else if (allowed.contains(name) || name == "max-states") {
				if (i >= args.length)
					throw new UsageError('$arg needs a value');
				options.set(name, args[i++]);
			} else
				throw new UsageError('$command does not take $arg');
		}
		final wanted = command == "diff" ? 2 : 1;
		if (files.length != wanted)
			throw new UsageError('$command needs $wanted ACL file(s), got ${files.length}');
		if (options.exists("max-states")) {
			final n = Std.parseInt(options.get("max-states"));
			if (n == null || n < 1)
				throw new UsageError("--max-states must be a positive number");
			TopicAutomaton.maxStates = n;
		}
		final bound = options.exists("client-id-is-username");
		final format = choice(options, "format", "text", command == "audit" ? ["text", "json", "sarif"] : ["text", "json"]);
		final contractPath = options.get("contract");
		final contract = new Contract(contractPath, contractPath == null ? null : read(contractPath));
		return switch command {
			case "audit": audit(files[0], contract, bound, format, choice(options, "fail-on", "error", ["error", "warning", "note", "never"]));
			case "diff": diff(files, contract, bound, format, options.exists("report-only"));
			default: explain(files[0], bound, options);
		}
	}

	static function audit(path:String, contract:Contract, bound:Bool, format:String, failOn:String):Int {
		final auditor = new Auditor(new AclFile(path, read(path)), contract, bound);
		auditor.run();
		Sys.println(switch format {
			case "json": Output.json(path, auditor.findings, auditor.suppressed);
			case "sarif": Output.sarif(path, auditor.findings);
			default: Output.text(path, auditor.findings, auditor.suppressed);
		});
		if (failOn == "never")
			return 0;
		return Lambda.exists(auditor.findings, f -> FindingCatalog.rank(f.severity) >= FindingCatalog.rank(failOn)) ? 1 : 0;
	}

	static function diff(files:Array<String>, contract:Contract, bound:Bool, format:String, reportOnly:Bool):Int {
		final result = new AclDiff(new AclFile(files[0], read(files[0])), new AclFile(files[1], read(files[1])), contract, bound);
		if (format == "json")
			Sys.println(Json.stringify([
				for (c in result.changes)
					{
						change: c.gained ? "gained" : "lost",
						action: Access.name(c.action),
						line: c.line,
						rule: c.rule,
						topic: c.topic,
						client: c.client,
						clients: c.clients
					}
			], null, "  "));
		else
			Sys.println(Output.diff(result.changes));
		return !reportOnly && Lambda.exists(result.changes, c -> c.gained) ? 1 : 0;
	}

	static function explain(path:String, bound:Bool, options:StringMap<String>):Int {
		final topic = options.get("topic");
		if (topic == null || !options.exists("action"))
			throw new UsageError("explain needs --action and --topic");
		final problem = TopicText.topicProblem(topic);
		if (problem != null)
			throw new UsageError('--topic "$topic": $problem');
		final action = Contract.parseAction(options.get("action"));
		if (action == Access.READWRITE)
			throw new UsageError("explain answers one question at a time, use read or write");
		final username = options.get("username");
		final clientId = options.exists("client-id") ? options.get("client-id") : bound && username != null ? username : "unnamed-client";
		final file = new AclFile(path, read(path));
		final view = new ClientView(file, {label: "client", username: username, clientId: clientId});
		final tags = view.automaton.run(topic);
		final winner = view.decide(tags, action);
		final ok = view.granted(tags, action);
		Sys.println('${ok ? "ALLOWED" : "DENIED"} ${Access.name(action)} $topic (${username == null ? "anonymous" : 'username $username'}, client id $clientId)');
		if (winner < 0)
			Sys.println("  no rule decides this request, the default is deny");
		for (id in view.ruleIds(tags)) {
			final rule = file.rules[id];
			Sys.println('  ${id == winner ? "=>" : "  "} $path:${rule.line}: ${rule.isPattern ? "pattern" : "topic"} ${Access.name(rule.access)} ${rule.topic}');
		}
		if (!ok && action == Access.READ)
			Sys.println("  note: Mosquitto still accepts the SUBSCRIBE, the messages just never arrive");
		return ok ? 0 : 1;
	}

	static function choice(options:StringMap<String>, name:String, fallback:String, values:Array<String>):String {
		final value = options.exists(name) ? options.get(name) : fallback;
		if (!values.contains(value))
			throw new UsageError('--$name must be one of ${values.join(", ")}');
		return value;
	}

	static function read(path:String):String {
		if (!FileSystem.exists(path) || FileSystem.isDirectory(path))
			throw new UsageError('cannot read "$path"');
		return try File.getContent(path) catch (e:haxe.Exception) throw new UsageError('cannot read "$path": ${e.message}');
	}
}
