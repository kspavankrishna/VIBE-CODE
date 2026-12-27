import MqttTopicAclAuditor;
import haxe.io.Bytes;
import haxe.io.BytesBuffer;
import sys.FileSystem;
import sys.io.File;
import sys.io.Process;
import sys.net.Host;
import sys.net.Socket;

using StringTools;

/** Just enough MQTT 5 to log in, publish at QoS 1 and see what is delivered. */
class MiniClient {
	final socket = new Socket();
	final received:Array<String> = [];

	public function new(port:Int, clientId:String, username:Null<String>) {
		socket.setTimeout(5);
		socket.connect(new Host("127.0.0.1"), port);
		final body = new BytesBuffer();
		text(body, "MQTT");
		body.addByte(5);
		body.addByte(username == null ? 0x02 : 0x82);
		body.addByte(0);
		body.addByte(60);
		body.addByte(0);
		text(body, clientId);
		if (username != null)
			text(body, username);
		send(0x10, body);
		final ack = await(0x20);
		if (ack.get(1) != 0)
			throw 'connect refused with reason ${ack.get(1)}';
	}

	/** true when the broker's ACL accepted the publish. */
	public function publish(topic:String, payload:String):Bool {
		final body = new BytesBuffer();
		text(body, topic);
		body.addByte(0);
		body.addByte(1);
		body.addByte(0);
		body.addString(payload);
		send(0x32, body);
		final ack = await(0x40);
		final reason = ack.length > 2 ? ack.get(2) : 0;
		if (reason != 0 && reason != 0x10 && reason != 0x87)
			throw 'unexpected PUBACK reason $reason';
		return reason != 0x87;
	}

	public function subscribe(topic:String):Void {
		final body = new BytesBuffer();
		body.addByte(0);
		body.addByte(1);
		body.addByte(0);
		text(body, topic);
		body.addByte(0);
		send(0x82, body);
		if (await(0x90).get(3) != 0)
			throw 'SUBSCRIBE to $topic refused, the model says Mosquitto never does that';
	}

	/** Everything delivered so far. The ping acts as a barrier behind earlier publishes. */
	public function drain():Array<String> {
		send(0xC0, new BytesBuffer());
		await(0xD0);
		return received.splice(0, received.length);
	}

	public function close():Void
		socket.close();

	static function text(out:BytesBuffer, s:String):Void {
		final b = Bytes.ofString(s);
		out.addByte(b.length >> 8);
		out.addByte(b.length & 255);
		out.addBytes(b, 0, b.length);
	}

	function send(header:Int, body:BytesBuffer):Void {
		final b = body.getBytes();
		final out = new BytesBuffer();
		out.addByte(header);
		var n = b.length;
		do {
			out.addByte((n & 127) | (n > 127 ? 128 : 0));
			n >>= 7;
		} while (n > 0);
		out.addBytes(b, 0, b.length);
		final frame = out.getBytes();
		socket.output.writeFullBytes(frame, 0, frame.length);
		socket.output.flush();
	}

	function await(type:Int):Bytes {
		while (true) {
			final header = socket.input.readByte();
			var length = 0;
			var shift = 0;
			while (true) {
				final b = socket.input.readByte();
				length |= (b & 127) << shift;
				shift += 7;
				if (b < 128)
					break;
			}
			final body = Bytes.alloc(length);
			if (length > 0)
				socket.input.readFullBytes(body, 0, length);
			if (header & 0xF0 == type)
				return body;
			if (header & 0xF0 == 0x30) {
				final n = (body.get(0) << 8) | body.get(1);
				received.push(body.getString(2, n));
			} else
				throw 'unexpected packet $header';
		}
	}
}

/**
	Starts a real mosquitto with random ACL files and asks it the same questions as the model.
	Usage: haxe --run BrokerConformanceTest [rounds] [seed] [port] [path to mosquitto]
**/
class BrokerConformanceTest {
	static var seed = 1;

	static function random(n:Int):Int {
		seed = 48271 * (seed % 44488) - 3399 * Std.int(seed / 44488);
		if (seed <= 0)
			seed += 2147483647;
		return seed % n;
	}

	static function pick<T>(items:Array<T>):T
		return items[random(items.length)];

	static function levels(n:Int, words:Array<String>, wild:Bool):String {
		final out = [for (_ in 0...n) wild && random(4) == 0 ? "+" : pick(words)];
		if (wild && random(4) == 0)
			out[n - 1] = "#";
		final s = out.join("/");
		return s == "" ? "/" : s;
	}

	static function randomAcl():String {
		// The probe user holds everything, so what it publishes tests the reader's rules only.
		final out = ["user probe", "topic readwrite #", "topic readwrite $x/#", "topic readwrite $/#", "topic readwrite $"];
		for (_ in 0...2 + random(10)) {
			if (random(3) == 0)
				out.push("user " + pick(["u", "v", "u/a", "w+"]));
			final pattern = random(2) == 0;
			final words = ["a", "b", "u", "c", "", "$x"];
			out.push((pattern ? "pattern " : "topic ") + pick(["read ", "write ", "readwrite ", "deny ", ""])
				+ levels(1 + random(4), pattern ? words.concat(["%u", "%c", "%c", "x%u", "%%c"]) : words.concat(["%u"]), true));
		}
		return out.join("\n") + "\n";
	}

	static function connect(port:Int, id:String, user:Null<String>):MiniClient {
		var last = "";
		for (_ in 0...100)
			try {
				return new MiniClient(port, id, user);
			} catch (e:haxe.Exception) {
				last = e.message;
				Sys.sleep(0.03);
			}
		throw 'broker did not come up: $last';
	}

	static function main():Void {
		final args = Sys.args();
		final rounds = args.length > 0 ? Std.parseInt(args[0]) : 25;
		seed = args.length > 1 ? Std.parseInt(args[1]) : 7;
		final port = args.length > 2 ? Std.parseInt(args[2]) : 18830;
		final binary = args.length > 3 ? args[3] : "mosquitto";
		final dir = 'conformance-$port';
		FileSystem.createDirectory(dir);
		var compared = 0;
		var allowed = 0;
		var wrong = 0;
		for (round in 0...rounds) {
			final acl = randomAcl();
			File.saveContent('$dir/acl', acl);
			File.saveContent('$dir/conf',
				'listener $port 127.0.0.1\nallow_anonymous true\nlog_type none\nacl_file $dir/acl\n' + (Sys.systemName() == "Windows" ? "" : "user root\n"));
			final file = new AclFile("acl", acl);
			final broker = new Process(binary, ["-c", '$dir/conf']);
			final probe = connect(port, "probe-id", "probe");
			for (who in [
				{u: null, c: "c"},
				{u: "u", c: "c"},
				{u: "v", c: "a/b"},
				{u: "u/a", c: "b"},
				{u: "nobody", c: "$x"},
				{u: "w+", c: "c"},
				{u: "u", c: "#"}
			]) {
				final view = new ClientView(file, {label: "", username: who.u, clientId: who.c});
				final client = connect(port, who.c, who.u);
				final words = ["a", "b", "u", "c", "", "$x", "%u", "xu", "%c"];
				for (_ in 0...14) {
					final topic = levels(1 + random(4), words, false);
					final canWrite = client.publish(topic, "w");
					client.subscribe(topic);
					probe.publish(topic, "r");
					final canRead = client.drain().length > 0;
					for (probeResult in [{a: Access.WRITE, ok: canWrite}, {a: Access.READ, ok: canRead}]) {
						compared++;
						if (probeResult.ok)
							allowed++;
						if (view.granted(view.automaton.run(topic), probeResult.a) != probeResult.ok) {
							wrong++;
							Sys.println('MISMATCH round $round user ${who.u} id ${who.c} ${Access.name(probeResult.a)} "$topic": broker says ${probeResult.ok}\n$acl');
						}
					}
				}
				client.close();
			}
			probe.close();
			broker.kill();
			try {
				broker.exitCode();
			} catch (e:haxe.Exception) {} // Neko reports a killed process as an exception
			broker.close();
		}
		for (f in ["acl", "conf"])
			FileSystem.deleteFile('$dir/$f');
		FileSystem.deleteDirectory(dir);
		Sys.println('$compared broker answers compared, $allowed allowed, $wrong mismatch(es)');
		Sys.exit(wrong == 0 && allowed > 0 ? 0 : 1);
	}
}
