import java.io.File
import java.lang.reflect.InvocationTargetException
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.util.jar.Attributes
import java.util.jar.JarOutputStream
import java.util.jar.Manifest
import java.util.zip.CRC32
import java.util.zip.ZipEntry
import javax.tools.ToolProvider
import kotlin.random.Random
import kotlin.system.exitProcess

private val javac = ToolProvider.getSystemJavaCompiler() ?: error("run the tests on a JDK, not a JRE")
private val work: Path = Files.createTempDirectory("linkage-test")
private var dirs = 0
private val runtime by lazy { TargetJdk(Path.of(System.getProperty("java.home")), emptySet()) }

private fun newDir(): Path = Files.createDirectories(work.resolve("d${dirs++}"))

/** Compiles sources named like `lib/Box`, returning null when javac rejects them. */
private fun tryCompile(sources: Map<String, String>, vararg classpath: Path, flags: List<String> = emptyList()): Path? {
    val src = newDir()
    val out = newDir()
    val files = sources.map { (name, body) ->
        src.resolve("$name.java").also {
            Files.createDirectories(it.parent)
            Files.writeString(it, "package ${name.substringBeforeLast('/').replace('/', '.')};\n$body")
        }.toString()
    }
    val args = listOf("-proc:none", "-nowarn", "-XDrawDiagnostics", "-d", "$out", "-cp", classpath.joinToString(File.pathSeparator)) + flags + files
    val sink = java.io.ByteArrayOutputStream()
    if (javac.run(null, sink, sink, *args.toTypedArray()) == 0) return out
    lastCompilerOutput = sink.toString()
    return null
}

private var lastCompilerOutput = ""

private fun compile(sources: Map<String, String>, vararg classpath: Path, flags: List<String> = emptyList()): Path =
    tryCompile(sources, *classpath, flags = flags) ?: error("fixture does not compile: $lastCompilerOutput")

private fun jar(name: String, dir: Path, extra: Map<String, ByteArray> = emptyMap(), prefix: String = "", attributes: Map<String, String> = emptyMap()): Path {
    val manifest = Manifest()
    manifest.mainAttributes[Attributes.Name.MANIFEST_VERSION] = "1.0"
    attributes.forEach { (k, v) -> manifest.mainAttributes.putValue(k, v) }
    val file = newDir().resolve(name)
    JarOutputStream(Files.newOutputStream(file), manifest).use { zip ->
        Files.walk(dir).use { it.toList() }.filter(Files::isRegularFile).forEach {
            zip.putNextEntry(ZipEntry(prefix + dir.relativize(it).joinToString("/")))
            zip.write(Files.readAllBytes(it))
        }
        for ((path, bytes) in extra) {
            val entry = ZipEntry(path)
            if (path.endsWith(".jar")) {
                entry.method = ZipEntry.STORED
                entry.size = bytes.size.toLong()
                entry.crc = CRC32().apply { update(bytes) }.value
            }
            zip.putNextEntry(entry)
            zip.write(bytes)
        }
    }
    return file
}

/** Runs `main.run()` on the real JVM and returns the linkage error it dies with, if any. */
private fun actualError(main: String, vararg classpath: Path): String? =
    URLClassLoader(classpath.map { it.toUri().toURL() }.toTypedArray(), ClassLoader.getPlatformClassLoader()).use { loader ->
        try {
            Class.forName(main, true, loader).getDeclaredMethod("run").apply { isAccessible = true }.invoke(null)
            null
        } catch (e: InvocationTargetException) {
            e.targetException.takeIf { it is LinkageError && it !is ExceptionInInitializerError }?.javaClass?.simpleName
        } catch (e: LinkageError) {
            e.javaClass.simpleName
        }
    }

private fun audit(vararg classpath: Path, configure: Options.() -> Unit = {}): Report {
    val options = Options()
    classpath.forEach { options.entries.add(it.toString()) }
    options.configure()
    return Auditor(options).run(runtime)
}

private fun Report.errors(tier: Tier = Tier.REACHABLE) = findings.filter { it.tier == tier }.map { it.problem.kind.error }.toSet()

private fun <T> expect(expected: T, actual: T, what: String) {
    if (expected != actual) throw AssertionError("$what\n  expected $expected\n  actual   $actual")
}

private fun check(condition: Boolean, what: () -> String) {
    if (!condition) throw AssertionError(what())
}

/** Audits and executes the same classpath and insists that both agree. */
private fun agree(main: String, expected: String?, app: Path, vararg libs: Path): Report {
    val report = audit(app, *libs) { roots.add(main) }
    expect(expected, actualError(main, app, *libs), "JVM behaviour of $main")
    expect(setOfNotNull(expected), report.errors() + report.errors(Tier.OPTIONAL), "audit of $main")
    return report
}

private val tests = LinkedHashMap<String, () -> Unit>()
private fun test(name: String, body: () -> Unit) { tests[name] = body }

// ---------------------------------------------------------------- differential fuzzing against HotSpot

private data class M(val name: String, val params: String, val ret: String, val static: Boolean, val access: String, val abstract: Boolean, val final: Boolean)
private data class F(val name: String, val type: String, val static: Boolean, val access: String, val final: Boolean)
private data class T(
    val name: String, val isInterface: Boolean, val public: Boolean, val abstract: Boolean, val final: Boolean,
    val parent: String?, val interfaces: List<String>, val methods: List<M>, val fields: List<F>,
)

private val ACCESS = listOf("public", "public", "public", "protected", "", "private")

private fun value(type: String) = when (type) { "void" -> ""; "int" -> "1"; "long" -> "1L"; else -> "null" }

private fun render(t: T): String = buildString {
    if (t.public) append("public ")
    if (!t.isInterface && t.abstract) append("abstract ")
    if (!t.isInterface && t.final) append("final ")
    append(if (t.isInterface) "interface " else "class ").append(t.name)
    if (t.parent != null && !t.isInterface) append(" extends ${t.parent}")
    if (t.interfaces.isNotEmpty()) append(if (t.isInterface) " extends " else " implements ").append(t.interfaces.joinToString())
    appendLine(" {")
    if (!t.isInterface) for (f in t.fields) {
        appendLine("  ${f.access} ${if (f.static) "static" else ""} ${if (f.final) "final" else ""} ${f.type} ${f.name} = ${f.type.let { if (it == "int") "Integer.parseInt(\"1\")" else value(it) }};")
    }
    for (m in t.methods) {
        val body = if (m.abstract) ";" else " { return ${value(m.ret)}; }"
        val flags = when {
            t.isInterface -> if (m.static) "static" else if (m.abstract) "" else "default"
            else -> "${m.access} ${if (m.static) "static" else ""} ${if (m.abstract) "abstract" else ""} ${if (m.final) "final" else ""}"
        }
        appendLine("  $flags ${m.ret} ${m.name}(${m.params})$body")
    }
    append("}")
}

private fun Random.method(name: String, isInterface: Boolean, abstractType: Boolean): M {
    val static = nextInt(4) == 0
    val abstract = !static && if (isInterface) nextBoolean() else abstractType && nextInt(3) == 0
    val access = if (isInterface) "public" else ACCESS.random(this)
    return M(
        name, listOf("", "int a").random(this), listOf("void", "int", "Object").random(this), static,
        if (abstract && access == "private") "public" else access, abstract, !isInterface && !abstract && nextInt(8) == 0,
    )
}

private fun Random.field(name: String) =
    F(name, listOf("int", "Object").random(this), nextBoolean(), ACCESS.random(this), nextInt(4) == 0)

private fun Random.library(): List<T> {
    fun methods(isInterface: Boolean, abstractType: Boolean) = (0..2).filter { nextBoolean() }.map { method("m$it", isInterface, abstractType) }
    val out = ArrayList<T>()
    out.add(T("I0", true, true, true, false, null, emptyList(), methods(true, true), emptyList()))
    out.add(T("I1", true, true, true, false, null, if (nextBoolean()) listOf("I0") else emptyList(), methods(true, true), emptyList()))
    for (i in 0..2) {
        val abstract = nextInt(3) == 0
        out.add(T(
            "C$i", false, nextInt(6) != 0, abstract, !abstract && nextInt(6) == 0,
            if (i > 0 && nextInt(3) != 0) "C${i - 1}" else null, listOf("I0", "I1").filter { nextInt(3) == 0 },
            methods(false, abstract), (0..1).filter { nextBoolean() }.map { field("f$it") },
        ))
    }
    return out
}

private fun Random.mutate(types: List<T>): List<T> {
    val i = nextInt(types.size)
    val t = types[i]
    fun <E> List<E>.edit(change: (E) -> E?): List<E> {
        if (isEmpty()) return this
        val at = nextInt(size)
        return flatMapIndexed { j, e -> if (j == at) listOfNotNull(change(e)) else listOf(e) }
    }
    val next: T? = when (nextInt(25)) {
        0 -> null
        1 -> t.copy(public = !t.public)
        2 -> t.copy(abstract = !t.abstract, final = false)
        3 -> t.copy(final = !t.final, abstract = false)
        4 -> t.copy(isInterface = !t.isInterface, parent = null, methods = t.methods.map { it.copy(access = "public", final = false) })
        5 -> t.copy(methods = t.methods + method("m${nextInt(3)}", t.isInterface, t.abstract))
        6, 7 -> t.copy(methods = t.methods.edit { null })
        8, 9 -> t.copy(methods = t.methods.edit { it.copy(static = !it.static, abstract = false) })
        10 -> t.copy(methods = t.methods.edit { it.copy(ret = if (it.ret == "int") "long" else "int") })
        11 -> t.copy(methods = t.methods.edit { it.copy(access = ACCESS.random(this)) })
        12 -> t.copy(methods = t.methods.edit { it.copy(abstract = !it.abstract, static = false, final = false) })
        13 -> t.copy(methods = t.methods.edit { it.copy(final = !it.final) })
        14 -> t.copy(fields = t.fields.edit { null })
        15 -> t.copy(fields = t.fields.edit { it.copy(static = !it.static) })
        16 -> t.copy(fields = t.fields.edit { it.copy(final = !it.final) })
        17 -> t.copy(fields = t.fields.edit { it.copy(access = ACCESS.random(this)) })
        18 -> t.copy(parent = null)
        23, 24 -> t.copy(methods = t.methods.edit { it.copy(access = "private", abstract = false) }, fields = t.fields.edit { it.copy(access = "private") })
        19, 20, 21 -> t.copy(methods = t.methods + M("m${nextInt(3)}", "", "void", false, "public", true, false), abstract = true, final = false)
        else -> t.copy(interfaces = listOf("I0", "I1").filter { it != t.name && nextBoolean() })
    }
    return types.flatMapIndexed { j, e -> if (j == i) listOfNotNull(next) else listOf(e) }
}

/** One tiny program per way of touching a type, so every prediction is checked in isolation. */
private fun callSites(types: List<T>): Map<String, String> {
    val out = LinkedHashMap<String, String>()
    fun site(body: String, extra: String = "") {
        for (pkg in listOf("app", "lib")) {
            val name = "S${out.size}"
            out["$pkg/$name"] = "import java.util.function.*; import lib.*;\npublic class $name { public static void run() { $body } $extra }"
        }
    }
    fun args(m: M) = if (m.params.isEmpty()) "" else "1"
    val byName = types.associateBy { it.name }
    fun family(t: T): List<T> = listOf(t) + (listOfNotNull(t.parent) + t.interfaces).flatMap { byName[it]?.let(::family).orEmpty() }
    for (t in types) {
        val n = "lib.${t.name}"
        val methods = family(t).flatMap { it.methods }.distinctBy { it.name + it.params }
        site("Object o = \"x\"; boolean b = o instanceof $n;")
        site("Object o = new $n[2];")
        site("Object o = $n.class;")
        site("Object o = new $n();")
        if (!t.final) {
            val heritage = if (t.isInterface) "implements" else "extends"
            val stubs = types.flatMap { it.methods }.filter { it.abstract }.distinctBy { it.name + it.params }
                .joinToString(" ") { "public ${it.ret} ${it.name}(${it.params}) { return ${value(it.ret)}; }" }
            for (body in listOf("", stubs)) {
                site("new Sub();", "static class Sub $heritage $n { $body }")
                for (m in methods.filter { !it.static }) {
                    site("$n x = new Sub(); x.${m.name}(${args(m)});", "static class Sub $heritage $n { $body }")
                    val via = if (t.isInterface) "$n.super" else "super"
                    site("new Sub().go();", "static class Sub $heritage $n { $body void go() { $via.${m.name}(${args(m)}); } }")
                }
                for (f in t.fields) site("new Sub().go();", "static class Sub $heritage $n { $body void go() { Object o = ${f.name}; } }")
            }
        }
        for (m in methods) {
            val target = if (m.static) n else "(($n) null)"
            site("$target.${m.name}(${args(m)});")
            site("try { $target.${m.name}(${args(m)}); } catch (IncompatibleClassChangeError e) { }")
            site("try { H.go(); } catch (NoSuchMethodError e) { }", "static class H { static void go() { $target.${m.name}(${args(m)}); } }")
            if (m.static) site((if (m.params.isEmpty()) "Runnable r" else "IntConsumer r") + " = $n::${m.name}; r." + (if (m.params.isEmpty()) "run();" else "accept(1);"))
            else site((if (m.params.isEmpty()) "Consumer<$n> r" else "ObjIntConsumer<$n> r") + " = $n::${m.name}; r." + (if (m.params.isEmpty()) "accept(null);" else "accept(null, 1);"))
        }
        for (f in t.fields) {
            val target = if (f.static) n else "(($n) null)"
            site("Object o = $target.${f.name};")
            site("$target.${f.name} = ${value(f.type)};")
        }
    }
    return out
}

private fun compileEach(sites: Map<String, String>, lib: Path): Pair<Path, List<String>> {
    // javac reports every bad file in one pass, so drop those and compile what is left.
    var left = sites
    repeat(8) {
        tryCompile(left, lib)?.let { return it to left.keys.toList() }
        val bad = Regex("""\b(S\d+)\.java:""").findAll(lastCompilerOutput).map { it.groupValues[1] }.toSet()
        left = left.filterKeys { it.substringAfter('/') !in bad }
        if (left.isEmpty() || bad.isEmpty()) return newDir() to emptyList()
    }
    return newDir() to emptyList()
}

/** Thrown when a type loses a supertype that callers rely on, which needs data flow analysis to predict. */
private val OUT_OF_SCOPE = setOf("BootstrapMethodError", "VerifyError")

private fun fuzz(seed: Int, libraries: Int) {
    val random = Random(seed)
    var done = 0
    var compared = 0
    val seen = HashMap<String, Int>()
    while (done < libraries) {
        val before = random.library()
        val compiledBefore = tryCompile(before.associate { "lib/${it.name}" to render(it) }) ?: continue
        var after = before
        repeat(random.nextInt(1, 4)) { after = random.mutate(after) }
        if (after == before || after.isEmpty()) continue
        val compiledAfter = tryCompile(after.associate { "lib/${it.name}" to render(it) }) ?: continue
        val (app, names) = compileEach(callSites(before), compiledBefore)
        done++
        for (name in names) {
            val main = name.replace('/', '.')
            val report = audit(app, compiledAfter) { roots.add(main) }
            val predicted = report.errors() + report.errors(Tier.OPTIONAL)
            val actual = actualError(main, app, compiledAfter)
            compared++
            seen.merge(actual ?: "none", 1, Int::plus)
            if (actual in OUT_OF_SCOPE) continue
            val agrees = if (actual == null) predicted.isEmpty() else actual in predicted
            check(agrees) {
                "seed $seed, $name: JVM says $actual, audit says $predicted\n" +
                    callSites(before)[name] + "\nBEFORE\n" + before.joinToString("\n", transform = ::render) +
                    "\nAFTER\n" + after.joinToString("\n", transform = ::render) + "\n" + renderText(report, true)
            }
        }
    }
    println("    $compared programs over $libraries library changes: ${seen.toSortedMap()}")
}

// ---------------------------------------------------------------- scenarios

private fun lib(body: String, name: String = "lib/Lib") = compile(mapOf(name to body))

private fun defineTests(seed: Int, libraries: Int) {
    test("agrees with HotSpot on random library changes") { fuzz(seed, libraries) }

    test("a missing catch type breaks the whole class at verification") {
        val full = compile(mapOf("lib/Boom" to "public class Boom extends RuntimeException {}"))
        val app = compile(mapOf(
            "app/Main" to "public class Main { public static void run() { Other.fine(); } }",
            "app/Other" to "class Other { static void fine() {} static void bad() { try { fine(); } catch (lib.Boom e) { System.exit(9); } } }",
        ), full)
        agree("app.Main", "NoClassDefFoundError", app)
    }

    test("a missing superclass is reported once at the class that needs it") {
        val base = lib("public class Lib { public void hi() {} }")
        val mid = compile(mapOf("mid/Mid" to "public class Mid extends lib.Lib { }"), base)
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { new mid.Mid().hi(); } }"), mid, base)
        val report = agree("app.Main", "NoClassDefFoundError", app, mid)
        expect(listOf("lib.Lib"), report.findings.map { it.problem.target }, "root causes")
    }

    test("try with resources and rethrowing handlers do not count as guards") {
        val old = lib("public class Lib { public static void go() {} }")
        val new = lib("public class Lib { }")
        val util = compile(mapOf("util/Util" to """public class Util {
            public static void res() throws Exception { try (java.io.StringReader r = new java.io.StringReader("")) { lib.Lib.go(); } }
            public static void wrap() { try { lib.Lib.go(); } catch (LinkageError e) { throw e; } }
            public static void probe() { try { lib.Lib.go(); } catch (Throwable e) { } } }"""), old)
        for ((call, expected) in listOf("res" to "NoSuchMethodError", "wrap" to "NoSuchMethodError", "probe" to null)) {
            val app = compile(mapOf("app/Main" to "public class Main { public static void run() throws Exception { util.Util.$call(); } }"), util)
            agree("app.Main", expected, app, util, new)
        }
    }

    test("catching Throwable in application code does not hide the failure") {
        val old = lib("public class Lib { public static void go() {} }")
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { try { lib.Lib.go(); } catch (Throwable t) { } } }"), old)
        expect(setOf("NoSuchMethodError"), audit(app, lib("public class Lib { }")).errors(), "tier in application code")
    }

    test("a guard only covers the errors it can catch") {
        val old = lib("public class Lib { public static void go() {} }")
        val util = compile(mapOf("util/Util" to "public class Util { public static void go() { lib.Lib.go(); } }"), old)
        for ((caught, expected) in listOf("NoClassDefFoundError" to "NoSuchMethodError", "LinkageError" to null, "IncompatibleClassChangeError" to null)) {
            val app = compile(mapOf("app/Main" to "public class Main { public static void run() { try { util.Util.go(); } catch ($caught e) { } } }"), util, old)
            agree("app.Main", expected, app, util, lib("public class Lib { }"))
        }
    }

    test("an unguarded route wins over a guarded one and the path shows it") {
        val old = lib("public class Lib { public static void go() {} }")
        val util = compile(mapOf("util/Util" to "public class Util { public static void a() { b(); } public static void b() { a2(); lib.Lib.go(); } static void a2() { if (false) a(); } }"), old)
        val app = compile(mapOf("app/Main" to "public class Main { static void safe() { try { util.Util.a(); } catch (LinkageError e) { } }\n public static void run() { safe(); util.Util.b(); } }"), util, old)
        val report = agree("app.Main", "NoSuchMethodError", app, util, lib("public class Lib { }"))
        val path = report.findings.single().hits.first().path
        expect(2, path.size, "path length of $path")
        check(path[0].startsWith("app.Main.run(") && path[1].startsWith("util.Util.b(")) { "path was $path" }
    }

    test("interface calls reach only receivers that are created") {
        val old = lib("public class Lib { public static void go() {} }")
        val util = compile(mapOf(
            "util/Job" to "public interface Job { void work(); }",
            "util/Good" to "public class Good implements Job { public void work() { } }",
            "util/Bad" to "public class Bad implements Job { public void work() { lib.Lib.go(); } }",
        ), old)
        val new = lib("public class Lib { }")
        for ((type, expected) in listOf("Good" to null, "Bad" to "NoSuchMethodError")) {
            val app = compile(mapOf("app/Main" to "public class Main { public static void run() { util.Job j = new util.$type(); j.work(); } }"), util)
            agree("app.Main", expected, app, util, new)
        }
    }

    test("code called back by the JDK is reachable") {
        val old = lib("public class Lib { public static void go() {} }")
        val util = compile(mapOf("util/Task" to "public class Task implements Runnable { public void run() { lib.Lib.go(); } }"), old)
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { java.util.List.of(1).forEach(x -> java.util.Optional.of(new util.Task()).ifPresent(Runnable::run)); } }"), util)
        agree("app.Main", "NoSuchMethodError", app, util, lib("public class Lib { }"))
    }

    test("ServiceLoader providers and Class.forName strings are followed") {
        val old = lib("public class Lib { public static void go() {} }")
        val util = compile(mapOf(
            "util/Plugin" to "public interface Plugin { void work(); }",
            "util/Impl" to "public class Impl implements Plugin { public Impl() {} public void work() { lib.Lib.go(); } }",
        ), old)
        val utilJar = jar("util.jar", util, mapOf("META-INF/services/util.Plugin" to "util.Impl # default\n".toByteArray()))
        val new = lib("public class Lib { }")
        val bodies = listOf(
            "for (util.Plugin p : java.util.ServiceLoader.load(util.Plugin.class, Main.class.getClassLoader())) p.work();",
            "((util.Plugin) Class.forName(\"util.Impl\").getConstructor().newInstance()).work();",
        )
        for (body in bodies) {
            val app = compile(mapOf("app/Main" to "public class Main { public static void run() throws Exception { $body } }"), util)
            agree("app.Main", "NoSuchMethodError", app, utilJar, new)
        }
    }

    test("a library that is not installed is optional unless your code asks for it") {
        val old = compile(mapOf("opt/deep/Lib" to "public class Lib { public static void go() {} }"))
        val util = compile(mapOf("util/Util" to "public class Util { public static void go() { opt.deep.Lib.go(); } }"), old)
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { util.Util.go(); } }"), util, old)
        val direct = compile(mapOf("app/Main" to "public class Main { public static void run() { opt.deep.Lib.go(); } }"), old)
        val sibling = compile(mapOf("opt/deep/Other" to "public class Other { }"))
        val parent = compile(mapOf("opt/Other" to "public class Other { }"))
        fun tier(vararg classpath: Path) = audit(*classpath) { roots.add("app.**") }.findings.single().tier
        expect(Tier.OPTIONAL, tier(app, util), "asked for by a library")
        expect(Tier.REACHABLE, tier(direct, util), "asked for by the application")
        expect(Tier.REACHABLE, tier(app, util, sibling), "another version of the library is installed")
        expect(Tier.OPTIONAL, tier(app, util, parent), "only the parent package is installed")
        val family = compile(mapOf("opt/deep/user/Util" to "public class Util { public static void go() { opt.deep.Lib.go(); } }"), old)
        val viaFamily = compile(mapOf("app/Main" to "public class Main { public static void run() { opt.deep.user.Util.go(); } }"), family, old)
        expect(Tier.REACHABLE, tier(viaFamily, family, parent), "the caller comes from the same vendor")
    }

    test("a new abstract method and clashing defaults are found at the call") {
        val old = compile(mapOf("lib/A" to "public interface A { default void go() { } }", "lib/B" to "public interface B { }"))
        val util = compile(mapOf("util/Impl" to "public class Impl implements lib.A, lib.B { }"), old)
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { lib.A a = new util.Impl(); a.go(); } }"), util, old)
        val abstract = compile(mapOf("lib/A" to "public interface A { void go(); }", "lib/B" to "public interface B { }"))
        val clash = compile(mapOf("lib/A" to "public interface A { default void go() { } }", "lib/B" to "public interface B { default void go() { } }"))
        val report = agree("app.Main", "AbstractMethodError", app, util, abstract)
        expect("util.Impl.go(): void", report.findings.single().problem.target, "the class to fix")
        agree("app.Main", "AbstractMethodError", app, util, clash)
        val direct = compile(mapOf("app/Main" to "public class Main { public static void run() { new util.Impl().go(); } }"), util, old)
        agree("app.Main", "IncompatibleClassChangeError", direct, util, clash)
        agree("app.Main", null, app, util, old)
    }

    test("the cause names the jar behind an inherited member") {
        val old = lib("public class Lib { public void go() {} }")
        val mid = compile(mapOf("mid/Mid" to "public class Mid extends lib.Lib { public void use() { go(); } }"), old)
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { new mid.Mid().use(); } }"), mid, old)
        val report = audit(app, jar("mid.jar", mid), jar("lib.jar", lib("public class Lib { }"))) { roots.add("app.**") }
        expect("lib.jar", report.findings.single().provider, "provider")
        check("Cause: lib.jar does not match mid.jar. 1 finding\n" in renderText(report, false)) { renderText(report, false) }
    }

    test("narrowed access is an error except inside the package, the nest or a subclass") {
        fun library(access: String) = lib("public class Lib { public Lib() {} $access static void go() {} $access static int size; }")
        val old = library("public")
        val callers = mapOf(
            "app/Main" to "public class Main { public static void run() { lib.Lib.go(); } }",
            "app/Field" to "public class Field { public static void run() { int i = lib.Lib.size; } }",
            "app/Child" to "public class Child extends lib.Lib { public static void run() { go(); } }",
            "lib/Peer" to "public class Peer { public static void run() { Lib.go(); } }",
            "app/Nest" to "public class Nest { static class In { private static void go() {} } public static void run() { In.go(); } }",
        )
        val app = compile(callers, old)
        val blocked = mapOf(
            "private" to setOf("app.Main", "app.Field", "app.Child", "lib.Peer"),
            "" to setOf("app.Main", "app.Field", "app.Child"),
            "protected" to setOf("app.Main", "app.Field"),
        )
        for ((access, names) in blocked) for (caller in callers.keys.map { it.replace('/', '.') }) {
            agree(caller, if (caller in names) "IllegalAccessError" else null, app, library(access))
        }
    }

    test("a sealed type that drops a subclass is reported") {
        val old = lib("public class Lib { }")
        val new = compile(mapOf("lib/Lib" to "public sealed class Lib permits Only { }", "lib/Only" to "final class Only extends Lib { }"))
        val app = compile(mapOf("app/Main" to "public class Main extends lib.Lib { public static void run() { } }"), old)
        agree("app.Main", "IncompatibleClassChangeError", app, new)
    }

    test("classes newer than the target runtime are reported") {
        val dir = lib("public class Lib { public static void go() {} }")
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { lib.Lib.go(); } }"), dir)
        val file = dir.resolve("lib/Lib.class")
        Files.write(file, Files.readAllBytes(file).also { it[7] = 120 })
        agree("app.Main", "UnsupportedClassVersionError", app, dir)
    }

    test("JDK packages that are not exported are reported") {
        val body = "public class Main { public static void run() { new sun.security.util.Debug(); } }"
        val app = compile(mapOf("app/Main" to body), flags = listOf("--add-exports", "java.base/sun.security.util=ALL-UNNAMED"))
        agree("app.Main", "IllegalAccessError", app)
        expect(emptySet(), audit(app) { addExports.add("sun/security/util") }.errors(), "with --add-exports")
    }

    test("incubator modules are missing until they are added") {
        val app = compile(
            mapOf("app/Main" to "public class Main { public static void run() { Object o = jdk.incubator.vector.VectorShape.preferredShape(); } }"),
            flags = listOf("--add-modules", "jdk.incubator.vector"),
        )
        val report = agree("app.Main", "NoClassDefFoundError", app)
        check(report.findings[0].evidence.any { "--add-modules jdk.incubator.vector" in it }) { "evidence ${report.findings[0].evidence}" }
    }

    test("var handles and method handles accept any descriptor") {
        val app = compile(mapOf("app/Main" to """public class Main { int x; static final java.lang.invoke.VarHandle H;
            static { try { H = java.lang.invoke.MethodHandles.lookup().findVarHandle(Main.class, "x", int.class); } catch (Exception e) { throw new Error(e); } }
            public static void run() { boolean b = H.compareAndSet(new Main(), 0, 1); int[] a = new int[1]; a.clone(); } }"""))
        agree("app.Main", null, app)
    }

    test("evidence names the hidden copy, the return type and the jakarta twin") {
        val good = lib("public class Lib { public static long size() { return 1; } public static void extra() {} }")
        val bad = lib("public class Lib { public static int size() { return 1; } }")
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { lib.Lib.size(); } static void two() { lib.Lib.extra(); } }"), good)
        val report = audit(app, jar("lib-1.jar", bad), jar("lib-2.jar", good))
        val evidence = report.findings.associate { it.problem.target to it.evidence }
        check(evidence.getValue("lib.Lib.size(): long").any { "only the return type changed, it is int" in it }) { "$evidence" }
        check(evidence.getValue("lib.Lib.extra(): void").any { it.startsWith("lib-2.jar has a copy that does contain it") }) { "$evidence" }
        expect(listOf("lib.Lib"), report.duplicates.single().different, "duplicates")

        val servlet = compile(mapOf("javax/inject/Thing" to "public interface Thing { }"))
        val jakarta = compile(mapOf("jakarta/inject/Thing" to "public interface Thing { }"))
        val user = compile(mapOf("app/Main" to "public class Main implements javax.inject.Thing { public static void run() { } }"), servlet)
        val swapped = agree("app.Main", "NoClassDefFoundError", user, jakarta).findings.single().evidence
        check(swapped.any { it.startsWith("jakarta.inject.Thing is present") }) { "$swapped" }
    }

    test("Spring Boot jars, wars and manifest class paths are expanded") {
        val old = lib("public class Lib { public static void go() {} }")
        val libJar = Files.readAllBytes(jar("lib-9.jar", lib("public class Lib { }")))
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { lib.Lib.go(); } }"), old)
        for ((classes, dir) in listOf("BOOT-INF/classes/" to "BOOT-INF/lib/", "WEB-INF/classes/" to "WEB-INF/lib/")) {
            val report = audit(jar("app.jar", app, mapOf(dir + "lib-9.jar" to libJar), prefix = classes))
            expect(setOf("NoSuchMethodError"), report.errors(), classes)
            expect(1, report.appClassCount, "application classes in $classes")
            check(report.findings[0].evidence[0].endsWith("loaded from lib-9.jar")) { "${report.findings[0].evidence}" }
        }
        val sibling = newDir()
        Files.write(sibling.resolve("lib 9.jar"), libJar)
        val thin = jar("thin.jar", app, attributes = mapOf("Class-Path" to "gone.jar lib%209.jar"))
        val main = Files.copy(thin, sibling.resolve("thin.jar"))
        agree("app.Main", "NoSuchMethodError", main)
    }

    test("multi release jars use the version that matches the target") {
        val old = lib("public class Lib { public static void go() {} }")
        val newer = Files.readAllBytes(lib("public class Lib { }").resolve("lib/Lib.class"))
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { lib.Lib.go(); } }"), old)
        fun packed(version: Int, enabled: String) =
            jar("mr.jar", old, mapOf("META-INF/versions/$version/lib/Lib.class" to newer), attributes = mapOf("Multi-Release" to enabled))
        agree("app.Main", "NoSuchMethodError", app, packed(11, "true"))
        agree("app.Main", null, app, packed(11, "false"))
        agree("app.Main", null, app, packed(500, "true"))
    }

    test("corrupt class files are noted and never crash the audit") {
        val whole = compile(mapOf("lib/Lib" to """public class Lib { interface A { int f(String s); }
            public static int go(int k) { A a = Integer::parseInt; switch (k) { case 1: return 1; case 900: return 2; case 901: return 4; default: }
            try { return a.f("1"); } catch (RuntimeException e) { return 3; } } }"""))
        val bytes = Files.readAllBytes(whole.resolve("lib/Lib.class"))
        for (cut in bytes.indices) {
            try {
                ClassFileParser(bytes.copyOf(cut)).parse(null, withCode = true)
                throw AssertionError("a file cut at $cut of ${bytes.size} was accepted")
            } catch (_: AuditException) { }
        }
        val random = Random(7)
        repeat(20_000) {
            val copy = bytes.clone()
            repeat(random.nextInt(1, 4)) { copy[random.nextInt(copy.size)] = random.nextInt().toByte() }
            try { ClassFileParser(copy).parse(null, withCode = true) } catch (_: AuditException) { }
        }
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { lib.Lib.go(1); } }"), whole)
        Files.write(whole.resolve("lib/Lib.class"), bytes.copyOf(bytes.size / 2))
        val report = audit(app, whole) { roots.add("app.**") }
        expect(1, report.notes.count { "skipped lib.Lib" in it }, "notes ${report.notes}")
    }

    test("exit codes, JSON, provided classes and baselines") {
        val old = lib("public class Lib { public static void go() {} public static void idle() {} }")
        val new = lib("public class Lib { }")
        val util = compile(mapOf("util/Util" to "public class Util { static void idle() { lib.Lib.idle(); } public static void go() { lib.Lib.go(); } }"), old)
        val app = compile(mapOf("app/Main" to "public class Main { public static void run() { } }"))
        val calling = compile(mapOf("app/Main" to "public class Main { public static void run() { util.Util.go(); } }"), util)
        fun cli(vararg args: String): Pair<Int, String> = StringBuilder().let { runCli(arrayOf(*args), it) to it.toString() }
        fun path(vararg p: Path) = p.joinToString(File.pathSeparator)
        val quiet = path(app, jar("util.jar", util), new)
        val broken = path(calling, jar("util.jar", util), new)

        expect(EXIT_CLEAN, cli("--root", "app.*", quiet).first, "unreached only")
        expect(EXIT_FINDINGS, cli("--root", "app.*", "--fail-on", "unreached", quiet).first, "--fail-on unreached")
        expect(EXIT_FINDINGS, cli("--root", "app.*", broken).first, "reachable")
        expect(EXIT_CLEAN, cli(path(app, app.resolve("no-resources"))).first, "a folder that was never created")
        expect(EXIT_CLEAN, cli("--root", "app.*", "--fail-on", "never", broken).first, "--fail-on never")
        expect(EXIT_CLEAN, cli("--root", "app.*", "--ignore", "lib.**", broken).first, "--ignore")
        expect(EXIT_CLEAN, cli("--root", "app.*", "--provided", "$old", path(calling, jar("util.jar", util))).first, "--provided")

        val baseline = work.resolve("baseline.txt")
        expect(EXIT_CLEAN, cli("--root", "app.*", "--write-baseline", "$baseline", quiet).first, "--write-baseline")
        val lines = Files.readAllLines(baseline).drop(1).filter { it.isNotEmpty() }
        expect(listOf("UNREACHED NoSuchMethodError lib.Lib.go(): void", "UNREACHED NoSuchMethodError lib.Lib.idle(): void"), lines, "baseline")
        expect(EXIT_CLEAN, cli("--root", "app.*", "--fail-on", "unreached", "--baseline", "$baseline", quiet).first, "baseline hides known findings")
        expect(EXIT_FINDINGS, cli("--root", "app.*", "--baseline", "$baseline", broken).first, "a finding that became reachable comes back")

        val json = cli("--root", "app.*", "--json", broken).second
        check("\"target\":\"lib.Lib.go(): void\",\"tier\":\"REACHABLE\"" in json) { json }
        for (bad in listOf(arrayOf("--nope", quiet), arrayOf("missing.jar"), arrayOf("--app"), arrayOf("--app", "zzz*", quiet), arrayOf("--jdk-home", "$work", quiet))) {
            try { cli(*bad); throw AssertionError("accepted ${bad.toList()}") } catch (_: AuditException) { }
        }
    }
}

fun main(args: Array<String>) {
    val seed = args.getOrNull(0)?.toInt() ?: 1
    val libraries = args.getOrNull(1)?.toInt() ?: 40
    defineTests(seed, libraries)
    var failed = 0
    for ((name, body) in tests) {
        try {
            body()
            println("ok    $name")
        } catch (e: Throwable) {
            failed++
            println("FAIL  $name")
            println(if (e is AssertionError) e.message else e.stackTraceToString())
        }
    }
    work.toFile().deleteRecursively()
    println("${tests.size - failed} passed, $failed failed")
    exitProcess(if (failed == 0) 0 else 1)
}
