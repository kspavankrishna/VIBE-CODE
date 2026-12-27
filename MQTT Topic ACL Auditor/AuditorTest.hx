import MqttTopicAclAuditor;

using StringTools;

/**
	Checks the engine against independent oracles: a line by line port of the broker's own matcher and
	decision loop, and brute force over every short topic of a small alphabet.
**/
class AuditorTest {
	static var checks = 0;
	static var failures = 0;
	static var seed = 20261226;

	static function check(ok:Bool, what:String):Void {
		checks++;
		if (!ok && failures++ < 20)
			Sys.println('FAIL $what');
	}

	static function random(n:Int):Int {
		// Park and Miller with Schrage's trick, the same sequence on every Haxe target.
		seed = 48271 * (seed % 44488) - 3399 * Std.int(seed / 44488);
		if (seed <= 0)
			seed += 2147483647;
		return seed % n;
	}

	static function pick<T>(items:Array<T>):T
		return items[random(items.length)];

	/** Port of mosquitto_topic_matches_sub, Mosquitto 2.0.18, for valid filters. */
	static function brokerMatch(sub:String, topic:String):Bool {
		inline function s(i:Int)
			return sub.charAt(i);
		if ((s(0) == "$") != (topic.charAt(0) == "$"))
			return false;
		var p = 0;
		var t = 0;
		while (s(p) != "") {
			if (s(p) != topic.charAt(t) || topic.charAt(t) == "") {
				if (s(p) == "+") {
					p++;
					while (topic.charAt(t) != "" && topic.charAt(t) != "/")
						t++;
					if (topic.charAt(t) == "" && s(p) == "")
						return true;
				} else if (s(p) == "#")
					return true;
				else
					return topic.charAt(t) == "" && p > 0 && s(p - 1) == "+" && s(p) == "/" && s(p + 1) == "#";
			} else {
				if (topic.charAt(t + 1) == "" && s(p + 1) == "/" && s(p + 2) == "#" && s(p + 3) == "")
					return true;
				p++;
				t++;
				if (s(p) == "" && topic.charAt(t) == "")
					return true;
				if (topic.charAt(t) == "" && s(p) == "+" && s(p + 1) == "")
					return true;
			}
		}
		return false;
	}

	static final answers = new haxe.ds.StringMap<Bool>();

	/** The random ACLs reuse a small vocabulary, so remember the oracle's answers. */
	static function matches(filter:String, topic:String):Bool {
		final key = filter + " " + topic;
		var answer = answers.get(key);
		if (answer == null) {
			answer = brokerMatch(filter, topic);
			answers.set(key, answer);
		}
		return answer;
	}

	/** Port of mosquitto_acl_check_default, including the way denies are pushed onto the list head. */
	static function brokerAllows(file:AclFile, id:Identity, topic:String, action:Int):Bool {
		final own:Array<Rule> = [];
		final patterns:Array<Rule> = [];
		for (r in file.rules) {
			if (!r.isPattern && r.user != id.username)
				continue;
			final list = r.isPattern ? patterns : own;
			if (r.access == Access.DENY)
				list.unshift(r);
			else
				list.push(r);
		}
		for (r in own)
			if (matches(r.topic, topic)) {
				if (r.access == Access.DENY)
					return false;
				if (r.access & action != 0)
					return true;
			}
		if (~/[+#]/.match(id.clientId) || (id.username != null && ~/[+#]/.match(id.username)))
			return false;
		for (r in patterns) {
			if (id.username == null && r.topic.contains("%u"))
				continue;
			var expanded = r.topic.replace("%c", id.clientId);
			if (id.username != null)
				expanded = expanded.replace("%u", id.username);
			if (matches(expanded, topic)) {
				if (r.access == Access.DENY)
					return false;
				if (r.access & action != 0)
					return true;
			}
		}
		return false;
	}

	static function allTopics(alphabet:Array<String>, max:Int):Array<String> {
		final out = [];
		var layer = [""];
		for (_ in 0...max) {
			layer = [for (p in layer) for (c in alphabet) p + c];
			for (t in layer)
				out.push(t);
		}
		return out;
	}

	static function randomFilter(levels:Array<String>):String {
		final n = 1 + random(4);
		final out = [for (_ in 0...n) random(4) == 0 ? "+" : pick(levels)];
		if (random(4) == 0)
			out[n - 1] = "#";
		final text = out.join("/");
		return text == "" ? "/" : text;
	}

	static function randomAcl(levels:Array<String>):String {
		final out = [];
		for (_ in 0...1 + random(9)) {
			if (random(4) == 0)
				out.push("user " + pick(["u", "v"]));
			final kind = random(2) == 0 ? "topic" : "pattern";
			out.push('$kind ${pick(["read", "write", "readwrite", "deny"])} ' + randomFilter(kind == "pattern" ? levels.concat(["%u", "%c", "a%u"]) : levels));
		}
		return out.join("\n");
	}

	static function identities():Array<Identity> {
		return [
			{label: "anon", username: null, clientId: "c"},
			{label: "u", username: "u", clientId: "c"},
			{label: "v", username: "v", clientId: "a/b"},
			{label: "w", username: "w", clientId: "b"},
			{label: "dollar", username: "$", clientId: "c"},
			{label: "wild", username: "u", clientId: "+"}
		];
	}

	static function testMatcher():Void {
		final topics = allTopics(["a", "b", "/", "$"], 6);
		for (_ in 0...300) {
			final filter = randomFilter(["a", "b", "", "$", "ab", "$a"]);
			final automaton = new TopicAutomaton([filter]);
			for (t in topics)
				if ((automaton.run(t).length > 0) != brokerMatch(filter, t)) {
					check(false, 'match "$filter" against "$t"');
					break;
				}
			check(true, "");
		}
	}

	/** Split into independent parts so they can run side by side. */
	static function testDecisionsAndDiff(part:Int):Void {
		seed = 20261226 + part;
		final topics = allTopics(["a", "b", "u", "c", "/", "$"], 4);
		final levels = ["a", "b", "", "$", "u", "c"];
		for (round in 0...50) {
			final before = new AclFile("before", randomAcl(levels));
			final after = new AclFile("after", randomAcl(levels));
			for (id in identities()) {
				final views = [new ClientView(before, id), new ClientView(after, id)];
				final tags = [for (v in views) [for (t in topics) v.automaton.run(t)]];
				for (action in [Access.READ, Access.WRITE]) {
					var differs = false;
					for (n in 0...topics.length) {
						final t = topics[n];
						final expected = [brokerAllows(before, id, t, action), brokerAllows(after, id, t, action)];
						for (k in 0...2)
							if (views[k].granted(tags[k][n], action) != expected[k])
								check(false, 'round $round decision for ${id.label} on "$t"');
						differs = differs || expected[0] != expected[1];
					}
					final hits = TopicAutomaton.survey([views[0].automaton, views[1].automaton],
						tags -> views[0].granted(tags[0], action) != views[1].granted(tags[1], action) ? "x" : null, true);
					check(!differs || hits.length == 1, 'round $round diff missed a change for ${id.label}');
					if (hits.length == 1)
						check(brokerAllows(before, id, hits[0].topic, action) != brokerAllows(after, id, hits[0].topic, action),
							'round $round proof "${hits[0].topic}" is wrong');
				}
			}
		}
	}

	/** Deleting every rule reported dead must leave a file with the same meaning. */
	static function testDeadRules():Void {
		var deleted = 0;
		for (round in 0...150) {
			final text = randomAcl(["a", "b", "u"]);
			final file = new AclFile("x", text);
			final auditor = new Auditor(file, new Contract(null, null), false);
			auditor.run();
			final dead = [for (f in auditor.findings) if (f.code == "shadowed-rule" || f.code == "redundant-rule") f.line];
			final lines = text.split("\n");
			for (l in dead)
				lines[l - 1] = "";
			deleted += dead.length;
			final diff = new AclDiff(file, new AclFile("y", lines.join("\n")), new Contract(null, null), false);
			check(diff.changes.length == 0, 'round $round: deleting lines $dead of\n$text\nchanged access');
			// And no surviving allow may be removable on its own.
			for (r in file.rules)
				if (r.access != Access.DENY && !dead.contains(r.line)) {
					final less = lines.copy();
					less[r.line - 1] = "";
					final d = new AclDiff(file, new AclFile("z", less.join("\n")), new Contract(null, null), false);
					check(d.changes.length > 0, 'round $round: line ${r.line} of\n$text\nis dead but was not reported');
				}
		}
		check(deleted > 100, 'dead rule test is too weak, $deleted lines deleted');
	}

	static function codes(acl:String, bound:Bool = false, ?contract:String):Array<String> {
		final a = new Auditor(new AclFile("t", acl), new Contract(contract == null ? null : "c", contract), bound);
		a.run();
		return [for (f in a.findings) '${f.code}@${f.line}'];
	}

	static function expectCodes(acl:String, expected:Array<String>, bound:Bool = false):Void {
		final got = codes(acl, bound);
		check(got.join(" ") == expected.join(" "), 'findings for "${acl.replace("\n", " | ")}": got $got, expected $expected');
	}

	static function testFindings():Void {
		expectCodes("pattern readwrite d/%u/up", []);
		expectCodes("pattern readwrite d/%c/up", ["spoofable-client-id@1"]);
		expectCodes("pattern readwrite d/%c/up", [], true);
		expectCodes("pattern readwrite d/%u/#", ["identity-injection@1"]);
		expectCodes("pattern readwrite d/%c/#", ["identity-injection@1"], true);
		expectCodes("pattern readwrite d/%c/up\npattern readwrite site/d/%c/up", ["spoofable-client-id@1"]);
		expectCodes("pattern readwrite %u/up\npattern readwrite site/%u/up", ["identity-injection@1", "reserved-tree-injection@1", "reserved-tree-injection@1"]);
		expectCodes("# acl-auditor: allow identity-injection\npattern readwrite d/%u/#", []);
		expectCodes("pattern read %u/x", ["reserved-tree-injection@1", "reserved-tree-injection@1"]);
		expectCodes("pattern write d/%u/up\npattern read d/+/up", ["cross-identity-read@2", "pattern-without-placeholder@2"]);
		expectCodes("pattern readwrite d/%u/up\ntopic write d/+/up", ["cross-identity-write@2"]);
		expectCodes("topic write #", ["write-everything@1"]);
		expectCodes("user a\ntopic write", ["keyword-as-topic@2"]);
		expectCodes("user a\ntopic read %u/x", ["literal-placeholder@2"]);
		expectCodes("user a\ntopic read x // y", ["space-in-topic@2"]);
		expectCodes("topic read x\nuser a\ntopic read y", ["anonymous-only-rules@1"]);
		expectCodes("user a\ntopic read x/#\ntopic deny x/#", ["shadowed-rule@2"]);
		expectCodes("user a\ntopic read x\nuser b\ntopic read x\nuser a\ntopic read y", ["split-user-block@5"]);
		expectCodes("user a\ntopic read x/#\npattern deny x/k", ["pattern-deny-bypassed@3", "redundant-rule@3"]);
		expectCodes("user a+\ntopic read x\npattern read y/%u", ["wildcard-username@2"]);
	}

	static function testContract():Void {
		final acl = "pattern write d/%u/#\nuser ops\ntopic read d/#";
		function broken(expect:String):Bool {
			final json = '{"clients":[{"name":"k","username":"k","clientId":"k"},{"name":"ops","username":"ops","clientId":"o"}],"expect":[$expect]}';
			return Lambda.exists(codes(acl, false, json), c -> c.startsWith("broken-expectation"));
		}
		check(!broken('{"client":"k","can":"write","topic":"d/k/#"}'), "can holds");
		check(broken('{"client":"k","can":"write","topic":"d/+/x"}'), "can must hold for every matching topic");
		check(!broken('{"client":"k","cannot":"read","topic":"#"}'), "cannot holds");
		check(broken('{"client":"k","cannot":"write","topic":"d/#"}'), "cannot must hold for every matching topic");
		check(!broken('{"client":"ops","can":"read","topic":"d/+/x"}'), "user rule");
		for (bad in ['{"client":"k","canot":"read","topic":"a"}', '{"client":"zz","can":"read","topic":"a"}', '{"client":"k","can":"read","topic":"a+"}'])
			check(try {
				broken(bad);
				false;
			} catch (e:UsageError) true, 'contract must reject $bad');
	}

	static function testParser():Void {
		for (bad in [
			"topic", "topic see a", "topic read a/b # note", " # indented", "topic\tread a", "Topic read a", "user", "topic read a+/b", "topic read #/a",
			"\uFEFFtopic read a", "pattern read %c#", "topic a b"
		])
			check(try {
				new AclFile("t", bad);
				false;
			} catch (e:AclSyntaxError) true, 'parser must reject "$bad"');
		final f = new AclFile("t", "  topic   read    a b \r\n\r\nuser  x y \r\ntopic z");
		check(f.rules[0].topic == "a b" && f.rules[0].access == Access.READ, "spaces inside topics");
		check(f.rules[1].user == "x y" && f.rules[1].topic == "z" && f.rules[1].access == Access.READWRITE, "spaces inside usernames");
		final v = new ClientView(new AclFile("t", "pattern read é/😀/%u"), {label: "", username: "Ж", clientId: "c"});
		check(v.granted(v.automaton.run("é/😀/Ж"), Access.READ), "non ASCII topics");
	}

	static function main():Void {
		final suites = [
			"parser" => testParser,
			"matcher" => testMatcher,
			"decisions1" => () -> testDecisionsAndDiff(1),
			"decisions2" => () -> testDecisionsAndDiff(2),
			"decisions3" => () -> testDecisionsAndDiff(3),
			"deadrules" => testDeadRules,
			"findings" => testFindings,
			"contract" => testContract
		];
		final wanted = Sys.args().length > 0 ? Sys.args() : ["parser", "matcher", "decisions1", "decisions2", "decisions3", "deadrules", "findings", "contract"];
		for (name in wanted) {
			if (!suites.exists(name)) {
				Sys.println('unknown suite $name');
				Sys.exit(2);
			}
			suites[name]();
		}
		Sys.println('$checks checks, $failures failure(s)');
		Sys.exit(failures == 0 ? 0 : 1);
	}
}
