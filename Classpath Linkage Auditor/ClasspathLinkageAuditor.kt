import java.io.ByteArrayInputStream
import java.io.Closeable
import java.io.DataInputStream
import java.io.File
import java.io.IOException
import java.io.UTFDataFormatException
import java.net.URI
import java.net.URLDecoder
import java.nio.file.FileSystem
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.util.ArrayDeque
import java.util.jar.Manifest
import java.util.zip.CRC32
import java.util.zip.ZipFile
import kotlin.system.exitProcess

const val EXIT_CLEAN = 0
const val EXIT_FINDINGS = 1
const val EXIT_BAD_INPUT = 2

private const val ACC_PUBLIC = 0x0001
private const val ACC_PRIVATE = 0x0002
private const val ACC_PROTECTED = 0x0004
private const val ACC_STATIC = 0x0008
private const val ACC_FINAL = 0x0010
private const val ACC_VARARGS = 0x0080
private const val ACC_NATIVE = 0x0100
private const val ACC_INTERFACE = 0x0200
private const val ACC_ABSTRACT = 0x0400

private const val CLASS_MAGIC = 0xCAFEBABE.toInt()
private const val MAJOR_VERSION_OFFSET = 44
private const val MODULE_DO_NOT_RESOLVE = 0x0001
private const val JAVA_OBJECT = "java/lang/Object"
private const val MAX_PATH_STEPS = 12
private const val MAX_SHOWN_CALLERS = 3
private const val MAX_SHOWN_ALTERNATIVES = 4
private const val MAX_SHOWN_FINDINGS = 10
private const val LIBRARY_PREFIX_SEGMENTS = 3

class AuditException(message: String) : Exception(message)

/** Every kind maps to the exact Error HotSpot throws. The ordinal is its bit in a reachability mask. */
enum class Kind(val error: String) {
    MISSING_CLASS("NoClassDefFoundError"),
    MISSING_METHOD("NoSuchMethodError"),
    MISSING_FIELD("NoSuchFieldError"),
    CHANGED_SHAPE("IncompatibleClassChangeError"),
    NOT_IMPLEMENTED("AbstractMethodError"),
    NO_ACCESS("IllegalAccessError"),
    NOT_INSTANTIABLE("InstantiationError"),
    CLASS_TOO_NEW("UnsupportedClassVersionError");

    val bit: Int get() = 1 shl ordinal
}

/** Ordered from harmless to fatal. OPTIONAL means only libraries ask and nothing of that package is installed. */
enum class Tier { UNREACHED, GUARDED, OPTIONAL, REACHABLE }

private const val ALL_KINDS = 0xFF
private const val CAUGHT_BROADLY = 0x100

private val CAUGHT_BY_HANDLER: Map<String, Int> = mapOf(
    "java/lang/Throwable" to CAUGHT_BROADLY,
    "java/lang/Error" to CAUGHT_BROADLY,
    "java/lang/LinkageError" to ALL_KINDS,
    "java/lang/NoClassDefFoundError" to Kind.MISSING_CLASS.bit,
    "java/lang/IncompatibleClassChangeError" to
        (Kind.MISSING_METHOD.bit or Kind.MISSING_FIELD.bit or Kind.CHANGED_SHAPE.bit or
            Kind.NOT_IMPLEMENTED.bit or Kind.NO_ACCESS.bit or Kind.NOT_INSTANTIABLE.bit),
    "java/lang/NoSuchMethodError" to Kind.MISSING_METHOD.bit,
    "java/lang/NoSuchFieldError" to Kind.MISSING_FIELD.bit,
    "java/lang/AbstractMethodError" to Kind.NOT_IMPLEMENTED.bit,
    "java/lang/IllegalAccessError" to Kind.NO_ACCESS.bit,
    "java/lang/InstantiationError" to Kind.NOT_INSTANTIABLE.bit,
    "java/lang/ClassFormatError" to Kind.CLASS_TOO_NEW.bit,
    "java/lang/UnsupportedClassVersionError" to Kind.CLASS_TOO_NEW.bit,
)

private val SERIALIZATION_HOOKS =
    setOf("readObject", "writeObject", "readResolve", "writeReplace", "readObjectNoData")

private val REMOVED_FROM_JDK = listOf(
    "javax/xml/bind/" to "java.xml.bind was removed in JDK 11, add jakarta.xml.bind-api 2.x and a JAXB runtime",
    "javax/xml/ws/" to "java.xml.ws was removed in JDK 11, add jakarta.xml.ws-api 2.x",
    "javax/jws/" to "java.xml.ws was removed in JDK 11, add jakarta.jws-api 2.x",
    "javax/activation/" to "java.activation was removed in JDK 11, add jakarta.activation 1.x",
    "javax/annotation/" to "java.xml.ws.annotation was removed in JDK 11, add jakarta.annotation-api 1.x",
    "javax/transaction/" to "java.transaction was removed in JDK 11, add jakarta.transaction-api 1.x",
    "org/omg/" to "java.corba was removed in JDK 11 and has no drop in replacement",
    "jdk/nashorn/" to "Nashorn was removed in JDK 15, add org.openjdk.nashorn:nashorn-core",
    "sun/misc/BASE64" to "removed in JDK 9, use java.util.Base64",
)

// ---------------------------------------------------------------- class file model

enum class Op {
    GET_FIELD, PUT_FIELD, GET_STATIC, PUT_STATIC,
    VIRTUAL, SPECIAL, STATIC, INTERFACE,
    NEW, CLASS_USE, CLASS_LITERAL, CLASS_NAME_STRING;

    val isStaticAccess: Boolean get() = this == GET_STATIC || this == PUT_STATIC || this == STATIC
}

enum class RefKind { CLASS, FIELD, METHOD, INTERFACE_METHOD }

data class Ref(val kind: RefKind, val owner: String, val name: String, val desc: String) {
    val signature: String = name + desc
}

/** One way a method, class or call was reached, with the errors that would escape uncaught along it. */
class Link(val bits: Int, val from: MethodInfo?, val line: Int)

/**
 * Accumulates reachability. A link only records bits that were new, and its source already held
 * those bits, so following links for one bit can never loop.
 */
class Track {
    var bits = -1
        private set
    val links = ArrayList<Link>(1)
    val reached: Boolean get() = bits >= 0

    fun add(incoming: Int, from: MethodInfo?, line: Int): Boolean {
        val fresh = if (bits < 0) incoming else incoming and bits.inv()
        if (bits >= 0 && fresh == 0) return false
        bits = if (bits < 0) incoming else bits or incoming
        links.add(Link(fresh, from, line))
        return true
    }

    fun tier(kind: Kind): Tier = when {
        !reached -> Tier.UNREACHED
        bits and kind.bit != 0 -> Tier.REACHABLE
        else -> Tier.GUARDED
    }

    fun linkFor(kind: Kind): Link? = links.firstOrNull { it.bits and kind.bit != 0 } ?: links.firstOrNull()
}

class FieldInfo(val owner: ClassInfo, val access: Int, val name: String, val desc: String)

class MethodInfo(val owner: ClassInfo, val access: Int, val name: String, val desc: String) {
    val signature: String = name + desc
    /** Triples of (op or guard shl 8, index into owner.refs, source line). */
    var sites: IntArray = NO_SITES
    val track = Track()
    val isStatic: Boolean get() = access and ACC_STATIC != 0
    val isPrivate: Boolean get() = access and ACC_PRIVATE != 0
    val isAbstract: Boolean get() = access and ACC_ABSTRACT != 0
    val isFinal: Boolean get() = access and ACC_FINAL != 0
    val isInstanceVisible: Boolean get() = !isStatic && !isPrivate

    private companion object { val NO_SITES = IntArray(0) }
}

class ClassInfo(val name: String, val access: Int, val major: Int, val source: Source?) {
    var superName: String? = null
    var interfaces: List<String> = emptyList()
    val methods = LinkedHashMap<String, MethodInfo>()
    val fields = HashMap<String, FieldInfo>()
    var refs: Array<Ref> = emptyArray()
    var nestHost: String = name
    var permitted: List<String>? = null
    var sourceFile: String? = null
    /** Handler types the bytecode verifier loads when this class is linked. */
    val catchTypes = LinkedHashMap<String, MethodInfo>()
    var hierarchy: Hierarchy? = null
    var callbacks: List<MethodInfo>? = null
    val verdicts = HashMap<Int, Verdict>()
    val loaded = Track()
    val linked = Track()
    val instantiated = Track()

    val isJdk: Boolean get() = source == null
    val isInterface: Boolean get() = access and ACC_INTERFACE != 0
    val isAbstract: Boolean get() = access and ACC_ABSTRACT != 0
    val isFinal: Boolean get() = access and ACC_FINAL != 0
    val packageName: String get() = name.substringBeforeLast('/', "")
}

class Hierarchy(val types: Set<ClassInfo>, val complete: Boolean)

class Problem(val kind: Kind, val ref: Ref, val reason: String) {
    val target: String = describe(ref)
    val id: String = "${kind.error} $target"
}

class Verdict(val problem: Problem?, val type: ClassInfo?, val method: MethodInfo?)

fun dotted(internalName: String): String = internalName.replace('/', '.')

private fun packageOf(internalName: String): String = internalName.substringBeforeLast('/', "")

private fun elementClass(name: String): String? {
    if (!name.startsWith("[")) return name
    val element = name.trimStart('[')
    return if (element.startsWith("L")) element.substring(1, element.length - 1) else null
}

fun describeType(desc: String): String {
    val dims = desc.length - desc.trimStart('[').length
    val base = when (val c = desc[dims]) {
        'B' -> "byte"; 'C' -> "char"; 'D' -> "double"; 'F' -> "float"; 'I' -> "int"
        'J' -> "long"; 'S' -> "short"; 'Z' -> "boolean"; 'V' -> "void"
        'L' -> dotted(desc.substring(dims + 1, desc.length - 1)).let {
            if (it.startsWith("java.lang.") && it.count { ch -> ch == '.' } == 2) it.substring(10) else it
        }
        else -> throw AuditException("bad type descriptor starting with '$c'")
    }
    return base + "[]".repeat(dims)
}

fun describeSignature(name: String, desc: String): String {
    val args = ArrayList<String>()
    var i = 1
    while (desc[i] != ')') {
        val start = i
        while (desc[i] == '[') i++
        i = if (desc[i] == 'L') desc.indexOf(';', i) + 1 else i + 1
        args.add(describeType(desc.substring(start, i)))
    }
    return "$name(${args.joinToString(", ")}): ${describeType(desc.substring(i + 1))}"
}

fun describe(ref: Ref): String = when (ref.kind) {
    RefKind.CLASS -> dotted(ref.owner)
    RefKind.FIELD -> "${dotted(ref.owner)}.${ref.name}: ${describeType(ref.desc)}"
    else -> "${dotted(ref.owner)}.${describeSignature(ref.name, ref.desc)}"
}

// ---------------------------------------------------------------- class file parser

class ClassFileParser(
    private val bytes: ByteArray,
    private val intern: (Ref) -> Ref = { it },
    private val isClassName: (String) -> Boolean = { false },
) {
    private var pos = 0
    private lateinit var offsets: IntArray
    private lateinit var utf: Array<String?>
    private val refIndex = HashMap<Ref, Int>()
    private val refs = ArrayList<Ref>()
    private var bootstraps: Array<IntArray> = emptyArray()

    private fun u1(at: Int) = bytes[at].toInt() and 0xFF
    private fun u2(at: Int) = (u1(at) shl 8) or u1(at + 1)
    private fun s2(at: Int) = u2(at).toShort().toInt()
    private fun s4(at: Int) = (u2(at) shl 16) or u2(at + 2)
    private fun next2(): Int = u2(pos).also { pos += 2 }
    private fun next4(): Int = s4(pos).also { pos += 4 }

    fun parse(source: Source?, withCode: Boolean): ClassInfo = try {
        parseChecked(source, withCode)
    } catch (e: IndexOutOfBoundsException) {
        throw AuditException("truncated or corrupt class file")
    } catch (e: UTFDataFormatException) {
        throw AuditException("truncated or corrupt class file")
    }

    private fun parseChecked(source: Source?, withCode: Boolean): ClassInfo {
        if (bytes.size < 10 || s4(0) != CLASS_MAGIC) throw AuditException("not a class file")
        val major = u2(6)
        pos = 8
        readConstantPool()
        val access = next2()
        val info = ClassInfo(className(next2()), access, major, source)
        info.superName = next2().let { if (it == 0) null else className(it) }
        info.interfaces = List(next2()) { className(next2()) }
        repeat(next2()) {
            val field = FieldInfo(info, next2(), text(next2()), text(next2()))
            info.fields[field.name + field.desc] = field
            skipAttributes()
        }
        val code = ArrayList<Pair<MethodInfo, Int>>()
        repeat(next2()) {
            val method = MethodInfo(info, next2(), text(next2()), text(next2()))
            info.methods[method.signature] = method
            eachAttribute { name, at, _ -> if (withCode && name == "Code") code.add(method to at) }
        }
        eachAttribute { name, at, _ ->
            when (name) {
                "SourceFile" -> info.sourceFile = text(u2(at))
                "NestHost" -> info.nestHost = className(u2(at))
                "PermittedSubclasses" -> info.permitted = List(u2(at)) { className(u2(at + 2 + it * 2)) }
                "BootstrapMethods" -> readBootstraps(at)
            }
        }
        for ((method, at) in code) scanCode(info, method, at)
        info.refs = refs.toTypedArray()
        return info
    }

    private fun readConstantPool() {
        val count = next2()
        offsets = IntArray(count)
        utf = arrayOfNulls(count)
        var i = 1
        while (i < count) {
            offsets[i] = pos
            val tag = u1(pos)
            pos += when (tag) {
                1 -> 3 + u2(pos + 1)
                3, 4, 9, 10, 11, 12, 17, 18 -> 5
                5, 6 -> 9
                7, 8, 16, 19, 20 -> 3
                15 -> 4
                else -> throw AuditException("unknown constant pool tag $tag")
            }
            i += if (tag == 5 || tag == 6) 2 else 1
        }
    }

    private fun text(index: Int): String {
        utf[index]?.let { return it }
        val at = offsets[index]
        if (u1(at) != 1) throw AuditException("constant $index is not text")
        val length = u2(at + 1)
        val ascii = (0 until length).all { bytes[at + 3 + it] > 0 }
        val value = if (ascii) String(bytes, at + 3, length, Charsets.ISO_8859_1)
        else DataInputStream(ByteArrayInputStream(bytes, at + 1, length + 2)).readUTF()
        utf[index] = value
        return value
    }

    private fun className(index: Int) = text(u2(offsets[index] + 1))

    private inline fun eachAttribute(visit: (name: String, at: Int, length: Int) -> Unit) {
        repeat(next2()) {
            val name = text(next2())
            val length = next4()
            if (length < 0 || length > bytes.size - pos) throw AuditException("truncated or corrupt class file")
            visit(name, pos, length)
            pos += length
        }
    }

    private fun skipAttributes() = eachAttribute { _, _, _ -> }

    private fun readBootstraps(at: Int) {
        var p = at + 2
        bootstraps = Array(u2(at)) {
            val args = u2(p + 2)
            IntArray(args + 1) { i -> if (i == 0) u2(p) else u2(p + 2 + i * 2) }.also { p += 4 + args * 2 }
        }
    }

    private fun memberRef(index: Int): Ref {
        val at = offsets[index]
        val kind = when (u1(at)) {
            9 -> RefKind.FIELD
            10 -> RefKind.METHOD
            11 -> RefKind.INTERFACE_METHOD
            else -> throw AuditException("constant $index is not a member reference")
        }
        val pair = offsets[u2(at + 3)]
        return Ref(kind, className(u2(at + 1)), text(u2(pair + 1)), text(u2(pair + 3)))
    }

    private fun classRef(name: String): Ref? = elementClass(name)?.let { Ref(RefKind.CLASS, it, "", "") }

    private inner class SiteSink {
        val seen = HashSet<Long>()
        var data = IntArray(48)
        var size = 0
        var guard = 0
        var line = 0

        fun add(op: Op, ref: Ref?) {
            if (ref == null) return
            val index = refIndex.getOrPut(ref) { refs.add(intern(ref)); refs.size - 1 }
            val head = op.ordinal or (guard shl 8)
            if (!seen.add((head.toLong() shl 32) or index.toLong())) return
            if (size + 3 > data.size) data = data.copyOf(data.size * 2)
            data[size++] = head
            data[size++] = index
            data[size++] = line
        }

        fun constant(index: Int, literal: Boolean, depth: Int = 0) {
            val at = offsets[index]
            when (u1(at)) {
                7 -> add(if (literal) Op.CLASS_LITERAL else Op.CLASS_USE, classRef(className(index)))
                8 -> {
                    val value = text(u2(at + 1))
                    if (literal && value.indexOf('.') > 0 && isClassName(value.replace('.', '/'))) {
                        add(Op.CLASS_NAME_STRING, classRef(value.replace('.', '/')))
                    }
                }
                15 -> handle(u1(at + 1), u2(at + 2))
                16 -> descriptorTypes(text(u2(at + 1)))
                17, 18 -> if (depth < 8) dynamic(at, depth + 1)
            }
        }

        /** Resolving an invokedynamic site or dynamic constant also resolves every type in its descriptor. */
        fun dynamic(at: Int, depth: Int) {
            descriptorTypes(text(u2(offsets[u2(at + 3)] + 3)))
            bootstrap(u2(at + 1), depth)
        }

        private fun descriptorTypes(desc: String) {
            var i = 0
            while (i < desc.length) {
                if (desc[i] == 'L') {
                    val end = desc.indexOf(';', i)
                    if (end < 0) throw AuditException("bad descriptor $desc")
                    add(Op.CLASS_USE, Ref(RefKind.CLASS, desc.substring(i + 1, end), "", ""))
                    i = end
                }
                i++
            }
        }

        private fun bootstrap(index: Int, depth: Int) =
            bootstraps[index].forEach { constant(it, literal = false, depth) }

        private fun handle(kind: Int, member: Int) {
            val ref = memberRef(member)
            descriptorTypes(ref.desc)
            when (kind) {
                1 -> add(Op.GET_FIELD, ref)
                2 -> add(Op.GET_STATIC, ref)
                3 -> add(Op.PUT_FIELD, ref)
                4 -> add(Op.PUT_STATIC, ref)
                5 -> add(Op.VIRTUAL, ref)
                6 -> add(Op.STATIC, ref)
                7 -> add(Op.SPECIAL, ref)
                8 -> { add(Op.NEW, classRef(ref.owner)); add(Op.SPECIAL, ref) }
                9 -> add(Op.INTERFACE, ref)
                else -> throw AuditException("unknown method handle kind $kind")
            }
        }
    }

    private class Handler(val start: Int, val end: Int, val caught: Int)

    private fun scanCode(info: ClassInfo, method: MethodInfo, at: Int) {
        val length = s4(at + 4)
        val code = at + 8
        if (length < 0 || length > bytes.size - code) throw AuditException("truncated or corrupt class file")
        pos = code + length
        val handlers = ArrayList<Handler>()
        repeat(next2()) {
            val start = next2()
            val end = next2()
            val target = next2()
            val type = next2()
            if (type != 0) {
                val name = className(type)
                info.catchTypes.putIfAbsent(name, method)
                val caught = CAUGHT_BY_HANDLER[name]
                if (caught != null && swallows(code, length, target)) handlers.add(Handler(start, end, caught))
            }
        }
        val lines = IntArray(length)
        eachAttribute { name, start, _ ->
            if (name == "LineNumberTable") {
                repeat(u2(start)) { lines[u2(start + 2 + it * 4)] = u2(start + 4 + it * 4) }
            }
        }
        val sink = SiteSink()
        var pc = 0
        while (pc < length) {
            if (lines[pc] != 0) sink.line = lines[pc]
            sink.guard = 0
            for (h in handlers) if (pc >= h.start && pc < h.end) sink.guard = sink.guard or h.caught
            val p = code + pc
            when (u1(p)) {
                18 -> sink.constant(u1(p + 1), literal = true)
                19, 20 -> sink.constant(u2(p + 1), literal = true)
                178 -> sink.add(Op.GET_STATIC, memberRef(u2(p + 1)))
                179 -> sink.add(Op.PUT_STATIC, memberRef(u2(p + 1)))
                180 -> sink.add(Op.GET_FIELD, memberRef(u2(p + 1)))
                181 -> sink.add(Op.PUT_FIELD, memberRef(u2(p + 1)))
                182 -> sink.add(Op.VIRTUAL, memberRef(u2(p + 1)))
                183 -> sink.add(Op.SPECIAL, memberRef(u2(p + 1)))
                184 -> sink.add(Op.STATIC, memberRef(u2(p + 1)))
                185 -> sink.add(Op.INTERFACE, memberRef(u2(p + 1)))
                186 -> sink.dynamic(offsets[u2(p + 1)], 0)
                187 -> sink.add(Op.NEW, classRef(className(u2(p + 1))))
                189, 192, 193, 197 -> sink.add(Op.CLASS_USE, classRef(className(u2(p + 1))))
            }
            pc += instructionLength(code, pc)
        }
        method.sites = sink.data.copyOf(sink.size)
    }

    private fun instructionLength(code: Int, pc: Int): Int {
        val p = code + pc
        val opcode = u1(p)
        return when (opcode) {
            170 -> { // tableswitch
                val base = 1 + (3 - pc % 4)
                base + 12 + 4 * (s4(p + base + 8) - s4(p + base + 4) + 1)
            }
            171 -> { // lookupswitch
                val base = 1 + (3 - pc % 4)
                base + 8 + 8 * s4(p + base + 4)
            }
            196 -> if (u1(p + 1) == 132) 6 else 4
            in 0..201 -> INSTRUCTION_LENGTHS[opcode] - '0'
            else -> throw AuditException("unknown opcode $opcode")
        }.also { if (it <= 0) throw AuditException("truncated or corrupt class file") }
    }

    /**
     * True when a handler can finish normally. Compiler generated handlers for try with resources,
     * finally and Kotlin's use {} catch Throwable only to rethrow it, so they protect nothing.
     */
    private fun swallows(code: Int, length: Int, start: Int): Boolean {
        val seen = BooleanArray(length)
        val work = ArrayDeque<Int>()
        work.add(start)
        var rethrows = false
        while (work.isNotEmpty()) {
            val pc = work.poll()
            if (pc < 0 || pc >= length || seen[pc]) continue
            seen[pc] = true
            val p = code + pc
            val after = pc + instructionLength(code, pc)
            when (u1(p)) {
                in 172..177 -> return true
                191 -> rethrows = true
                167 -> work.add(pc + s2(p + 1))
                200 -> work.add(pc + s4(p + 1))
                in 153..166, 168, 198, 199 -> { work.add(pc + s2(p + 1)); work.add(after) }
                170 -> {
                    val base = p + 1 + (3 - pc % 4)
                    work.add(pc + s4(base))
                    repeat(s4(base + 8) - s4(base + 4) + 1) { work.add(pc + s4(base + 12 + it * 4)) }
                }
                171 -> {
                    val base = p + 1 + (3 - pc % 4)
                    work.add(pc + s4(base))
                    repeat(s4(base + 4)) { work.add(pc + s4(base + 12 + it * 8)) }
                }
                169 -> Unit
                else -> work.add(after)
            }
        }
        return !rethrows
    }

    class ModuleHeader(val exports: Set<String>, val resolvedByDefault: Boolean)

    fun parseModule(): ModuleHeader {
        pos = 8
        readConstantPool()
        pos += 6
        repeat(next2()) { pos += 2 }
        repeat(2) { repeat(next2()) { pos += 6; skipAttributes() } }
        val exports = HashSet<String>()
        var flags = 0
        eachAttribute { name, at, _ ->
            if (name == "ModuleResolution") flags = u2(at)
            if (name == "Module") {
                var p = at + 6
                p += 2 + u2(p) * 6
                val count = u2(p)
                p += 2
                repeat(count) {
                    val qualifiedTo = u2(p + 4)
                    if (qualifiedTo == 0) exports.add(className(u2(p)))
                    p += 6 + qualifiedTo * 2
                }
            }
        }
        return ModuleHeader(exports, flags and MODULE_DO_NOT_RESOLVE == 0)
    }

    private companion object {
        // Indexed by opcode. Zero marks variable length instructions handled separately.
        val INSTRUCTION_LENGTHS: String = buildString {
            append("1".repeat(16)).append("23233").append("2".repeat(5)).append("1".repeat(28))
            append("2".repeat(5)).append("1".repeat(73)).append('3').append("1".repeat(20))
            append("3".repeat(16)).append('2').append("00").append("1".repeat(6)).append("3".repeat(7))
            append("55323").append("11").append("33").append("11").append('0').append('4')
            append("33").append("55")
        }.also { check(it.length == 202) }
    }
}

// ---------------------------------------------------------------- classpath and JDK

// Stream.toList() would tie this tool to JDK 16.
private fun listDirectory(dir: Path): List<Path> = Files.list(dir).use { it.iterator().asSequence().toList() }

class ClassEntry(val path: String, val size: Long, val crc: Long)

/** One effective classpath element, after nested jars and manifest Class-Path entries are expanded. */
class Source(
    val label: String,
    var isApp: Boolean,
    val isProvided: Boolean,
    val fromWildcard: Boolean,
    val classes: Map<String, ClassEntry>,
    val services: Map<String, List<String>>,
    private val reader: (String) -> ByteArray,
) {
    fun read(entry: ClassEntry): ByteArray = reader(entry.path)
}

class ClasspathLoader(private val feature: Int) : Closeable {
    val sources = ArrayList<Source>()
    val notes = ArrayList<String>()
    private val opened = ArrayList<ZipFile>()
    private val seen = HashSet<Path>()
    private var scratch: Path? = null

    fun add(entry: String, provided: Boolean) {
        if (entry == "*" || entry.endsWith("/*") || entry.endsWith(File.separator + "*")) {
            val dir = File(entry.dropLast(1).ifEmpty { "." })
            val jars = dir.listFiles { f -> f.isFile && f.extension.equals("jar", ignoreCase = true) }
                ?: throw AuditException("cannot list directory $dir")
            jars.sortedBy { it.name }.forEach { addFile(it.toPath(), provided, wildcard = true) }
            return
        }
        val path = Path.of(entry)
        if (!Files.exists(path)) {
            // Build tools list class and resource folders that were never created. A missing archive is a mistake.
            if (path.toString().substringAfterLast('.').lowercase() in ARCHIVES) throw AuditException("classpath entry does not exist: $entry")
            notes.add("skipped $entry, which does not exist")
            return
        }
        addFile(path, provided, wildcard = false)
    }

    private fun addFile(path: Path, provided: Boolean, wildcard: Boolean) {
        if (!seen.add(path.toRealPath())) return
        if (Files.isDirectory(path)) addDirectory(path, provided) else addArchive(path, provided, wildcard)
    }

    private fun addDirectory(root: Path, provided: Boolean) {
        for ((classes, lib) in LAYOUTS) {
            if (!Files.isDirectory(root.resolve(classes))) continue
            addClassesDirectory(root.resolve(classes), "${root.fileName}/$classes", provided, app = true)
            val dir = root.resolve(lib)
            val index = root.resolve("BOOT-INF/classpath.idx")
            val jars = if (Files.exists(index)) {
                Files.readAllLines(index).filter { it.startsWith("- ") }
                    .map { root.resolve(it.substring(2).trim().trim('"')) }
            } else if (Files.isDirectory(dir)) {
                listDirectory(dir).filter { it.toString().endsWith(".jar") }.sorted()
            } else emptyList()
            for (jar in jars) {
                if (Files.exists(jar)) addFile(jar, provided, wildcard = false)
                else notes.add("$index lists ${jar.fileName}, which is not there")
            }
            return
        }
        addClassesDirectory(root, root.toString(), provided, app = false)
    }

    private fun addClassesDirectory(root: Path, label: String, provided: Boolean, app: Boolean) {
        val classes = LinkedHashMap<String, ClassEntry>()
        val services = HashMap<String, List<String>>()
        Files.walk(root).use { stream ->
            stream.filter { Files.isRegularFile(it) }.sorted().forEach { file ->
                val name = root.relativize(file).joinToString("/")
                if (isClassPath(name)) {
                    val bytes = Files.readAllBytes(file)
                    val crc = CRC32().apply { update(bytes) }.value
                    classes[name.removeSuffix(".class")] = ClassEntry(name, bytes.size.toLong(), crc)
                } else if (name.startsWith(SERVICES)) {
                    services[name.removePrefix(SERVICES)] = providers(Files.readAllBytes(file))
                }
            }
        }
        sources.add(Source(label, app, provided, false, classes, services) { Files.readAllBytes(root.resolve(it)) })
    }

    private fun open(path: Path): ZipFile = try {
        ZipFile(path.toFile()).also { opened.add(it) }
    } catch (e: IOException) {
        throw AuditException("cannot read archive $path: ${e.message}")
    }

    private fun addArchive(path: Path, provided: Boolean, wildcard: Boolean) {
        val zip = open(path)
        val label = path.fileName.toString()
        val names = zip.entries().asSequence().filter { !it.isDirectory }.map { it.name }.toList()
        val layout = LAYOUTS.firstOrNull { (classes, lib) ->
            names.any { it.startsWith("$classes/") || (it.startsWith("$lib/") && it.endsWith(".jar")) }
        }
        if (layout == null) {
            addZip(zip, label, "", provided, wildcard, app = false, names)
            manifest(zip)?.mainAttributes?.getValue("Class-Path")?.let { followClassPath(path, it, provided) }
            return
        }
        val (classes, lib) = layout
        addZip(zip, "$label!/$classes", "$classes/", provided, false, app = true, names.filter { it.startsWith("$classes/") })
        for (name in names) {
            if (!name.startsWith("$lib/") || !name.endsWith(".jar")) continue
            val dir = scratch ?: Files.createTempDirectory("linkage-audit").also { scratch = it }
            val copy = dir.resolve("${opened.size}.jar")
            zip.getInputStream(zip.getEntry(name)).use { Files.copy(it, copy, StandardCopyOption.REPLACE_EXISTING) }
            val nested = open(copy)
            val nestedNames = nested.entries().asSequence().filter { !it.isDirectory }.map { it.name }.toList()
            addZip(nested, name.substringAfterLast('/'), "", provided, false, app = false, nestedNames)
        }
        val launcher = names.filter { !it.startsWith("BOOT-INF/") && !it.startsWith("WEB-INF/") && !it.startsWith(SERVICES) }
        if (launcher.any(::isClassPath)) addZip(zip, "$label (launcher)", "", provided, false, app = false, launcher)
    }

    private fun manifest(zip: ZipFile): Manifest? {
        val entry = zip.getEntry("META-INF/MANIFEST.MF") ?: return null
        return try {
            zip.getInputStream(entry).use { Manifest(it) }
        } catch (e: IOException) {
            notes.add("${File(zip.name).name} has an unreadable manifest: ${e.message}")
            null
        }
    }

    private fun followClassPath(jar: Path, value: String, provided: Boolean) {
        val base = jar.toAbsolutePath().parent
        for (item in value.split(' ').filter { it.isNotBlank() }) {
            val target = try {
                if (item.startsWith("file:")) Path.of(URI(item))
                else base.resolve(URLDecoder.decode(item.replace("+", "%2B"), Charsets.UTF_8))
            } catch (e: Exception) {
                notes.add("${jar.fileName} has a Class-Path item that is not a path: $item")
                continue
            }
            // The JVM ignores missing Class-Path items without a word, so this must not be fatal.
            if (Files.exists(target)) addFile(target.normalize(), provided, wildcard = false)
        }
    }

    private fun addZip(
        zip: ZipFile, label: String, prefix: String, provided: Boolean, wildcard: Boolean, app: Boolean, names: List<String>,
    ) {
        val multiRelease = prefix.isEmpty() &&
            manifest(zip)?.mainAttributes?.getValue("Multi-Release").equals("true", ignoreCase = true)
        val chosen = LinkedHashMap<String, Pair<Int, String>>()
        val services = HashMap<String, List<String>>()
        for (full in names) {
            var name = full.removePrefix(prefix)
            var version = 0
            if (name.startsWith(VERSIONS)) {
                if (!multiRelease) continue
                version = name.removePrefix(VERSIONS).substringBefore('/').toIntOrNull() ?: continue
                if (version < 9 || version > feature) continue
                name = name.removePrefix(VERSIONS).substringAfter('/')
            }
            if (isClassPath(name)) {
                val key = name.removeSuffix(".class")
                if (version >= (chosen[key]?.first ?: -1)) chosen[key] = version to full
            } else if (name.startsWith(SERVICES) && version == 0) {
                services[name.removePrefix(SERVICES)] = providers(readEntry(zip, full))
            }
        }
        val classes = chosen.mapValues { (_, pick) ->
            zip.getEntry(pick.second).let { ClassEntry(pick.second, it.size, it.crc) }
        }
        sources.add(Source(label, app, provided, wildcard, classes, services) { readEntry(zip, it) })
    }

    private fun readEntry(zip: ZipFile, name: String): ByteArray = try {
        zip.getInputStream(zip.getEntry(name)).use { it.readBytes() }
    } catch (e: IOException) {
        throw AuditException("cannot read $name: ${e.message}")
    }

    private fun providers(bytes: ByteArray): List<String> =
        String(bytes, Charsets.UTF_8).lines().map { it.substringBefore('#').trim() }.filter { it.isNotEmpty() }

    private fun isClassPath(name: String) = name.endsWith(".class") && !name.startsWith("META-INF/") &&
        !name.endsWith("module-info.class") && !name.endsWith("package-info.class")

    override fun close() {
        opened.forEach { runCatching { it.close() } }
        scratch?.toFile()?.deleteRecursively()
    }

    private companion object {
        val ARCHIVES = setOf("jar", "war", "zip")
        const val SERVICES = "META-INF/services/"
        const val VERSIONS = "META-INF/versions/"
        val LAYOUTS = listOf("BOOT-INF/classes" to "BOOT-INF/lib", "WEB-INF/classes" to "WEB-INF/lib")
    }
}

/** Class headers of the runtime that will run the classpath. A jlinked image works like a full JDK. */
class TargetJdk(home: Path, private val addModules: Set<String>) : Closeable {
    val version: String
    val feature: Int
    val description: String
    private val cache = HashMap<String, ClassInfo?>()
    private val modulesByPackage = HashMap<String, List<String>>()
    private val exported = HashSet<String>()
    private val unresolved = HashSet<String>()
    private val resolvedModules = HashSet<String>()
    private var image: FileSystem? = null
    private val legacy = ArrayList<ZipFile>()

    init {
        val release = home.resolve("release")
        version = if (Files.exists(release)) {
            Files.readAllLines(release).firstOrNull { it.startsWith("JAVA_VERSION=") }
                ?.substringAfter('=')?.trim('"') ?: throw AuditException("$release has no JAVA_VERSION")
        } else throw AuditException("$home is not a JDK or runtime image, it has no release file")
        feature = version.removePrefix("1.").takeWhile { it.isDigit() }.toIntOrNull()
            ?: throw AuditException("cannot understand JAVA_VERSION $version in $release")
        description = "JDK $version at $home"
        if (Files.exists(home.resolve("lib/modules"))) openImage(home) else openLegacy(home)
    }

    private fun openImage(home: Path) {
        val fs = try {
            FileSystems.newFileSystem(URI.create("jrt:/"), mapOf("java.home" to home.toString()))
        } catch (e: Exception) {
            throw AuditException("cannot open the runtime image in $home: ${e.message}")
        }
        image = fs
        listDirectory(fs.getPath("/modules")).forEach { module ->
            val header = ClassFileParser(Files.readAllBytes(module.resolve("module-info.class"))).parseModule()
            val name = module.fileName.toString()
            if (header.resolvedByDefault || name in addModules || "ALL-SYSTEM" in addModules) {
                resolvedModules.add(name)
                exported.addAll(header.exports)
            } else {
                unresolved.add(name)
            }
        }
        listDirectory(fs.getPath("/packages")).forEach { pkg ->
            val modules = listDirectory(pkg).map { it.fileName.toString() }
            modulesByPackage[pkg.fileName.toString().replace('.', '/')] = modules
        }
    }

    private fun openLegacy(home: Path) {
        val lib = listOf("jre/lib", "lib").map(home::resolve).firstOrNull { Files.exists(it.resolve("rt.jar")) }
            ?: throw AuditException("$home has neither lib/modules nor rt.jar")
        val jars = listOf("rt.jar", "jce.jar", "jsse.jar", "resources.jar").map(lib::resolve).toMutableList()
        val ext = lib.resolve("ext")
        if (Files.isDirectory(ext)) listDirectory(ext).filterTo(jars) { it.toString().endsWith(".jar") }
        jars.filter { Files.exists(it) }.forEach { legacy.add(ZipFile(it.toFile())) }
    }

    fun find(name: String): ClassInfo? = cache.getOrPut(name) {
        read(name)?.let { ClassFileParser(it).parse(null, withCode = false) }
    }

    private fun read(name: String): ByteArray? {
        val fs = image
        if (fs == null) {
            for (zip in legacy) {
                val entry = zip.getEntry("$name.class") ?: continue
                return zip.getInputStream(entry).use { it.readBytes() }
            }
            return null
        }
        for (module in modulesByPackage[packageOf(name)] ?: return null) {
            if (module !in resolvedModules) continue
            val path = fs.getPath("/modules", module, "$name.class")
            if (Files.exists(path)) return Files.readAllBytes(path)
        }
        return null
    }

    /** The image also lists packages that only have subpackages, such as javax.annotation, so look for classes. */
    fun hasPackage(packageName: String): Boolean = modulesByPackage[packageName].orEmpty().any { hasClasses(it, packageName) }

    private fun hasClasses(module: String, packageName: String): Boolean {
        val dir = image?.getPath("/modules", module, packageName) ?: return false
        return Files.isDirectory(dir) && listDirectory(dir).any { it.toString().endsWith(".class") }
    }

    fun isExported(packageName: String): Boolean = image == null || packageName in exported

    /** The module that would supply a package if it were added with --add-modules. */
    fun unresolvedModuleFor(packageName: String): String? =
        modulesByPackage[packageName]?.firstOrNull { it in unresolved && hasClasses(it, packageName) }

    override fun close() {
        // The jrt file system of the running JVM is shared and refuses to close.
        try { image?.close() } catch (_: UnsupportedOperationException) { }
        legacy.forEach { it.close() }
    }
}

// ---------------------------------------------------------------- linkage rules

/** Class lookup, JVMS 5.4.3 member resolution, 5.4.4 access control and 5.4.6 method selection. */
class Linker(val jdk: TargetJdk, val sources: List<Source>, private val addExports: Set<String>, private val notes: MutableList<String>) {
    private val winners = HashMap<String, Source>()
    private val packages = HashMap<String, LinkedHashSet<Source>>()
    private val cache = HashMap<String, ClassInfo?>()
    private val unreadable = HashSet<String>()
    private val interned = HashMap<Ref, Ref>()
    private val interfacePicks = HashMap<String, Set<ClassInfo>>()

    init {
        for (source in sources) for (name in source.classes.keys) {
            winners.putIfAbsent(name, source)
            packages.getOrPut(packageOf(name)) { LinkedHashSet() }.add(source)
        }
    }

    /**
     * False when nothing suggests that the library owning this class is installed in any version.
     * The package above only counts for callers from the same vendor: guava needs its own missing
     * subpackage, while kotlin.reflect being there says nothing about the separate kotlin-reflect jar.
     */
    fun isLibraryPresent(className: String, caller: String): Boolean {
        val own = packageOf(className)
        if (own in packages || jdk.hasPackage(own)) return true
        return packageOf(own) in packages && vendor(className) == vendor(caller)
    }

    private fun vendor(className: String) = className.split('/').take(2)

    /** Classpath entries with classes in the same package, or failing that in the package above it. */
    fun neighbours(className: String): Set<Source> {
        val own = packageOf(className)
        return packages[own] ?: packages[packageOf(own)].orEmpty()
    }

    fun winner(name: String): Source? = winners[name]

    fun find(name: String): ClassInfo? = jdk.find(name) ?: cache.getOrPut(name) {
        winners[name]?.let { load(it, name) }
    }

    fun isUnreadable(name: String): Boolean = name in unreadable

    fun load(source: Source, name: String): ClassInfo? = try {
        val parser = ClassFileParser(source.read(source.classes.getValue(name)), { interned.getOrPut(it) { it } }, winners::containsKey)
        parser.parse(source, withCode = !source.isProvided).also {
            if (it.name != name) throw AuditException("the file declares ${dotted(it.name)}")
        }
    } catch (e: AuditException) {
        if (unreadable.add(name)) notes.add("skipped ${dotted(name)} in ${source.label}: ${e.message}")
        null
    }

    fun hierarchy(type: ClassInfo): Hierarchy = type.hierarchy ?: run {
        val types = LinkedHashSet<ClassInfo>()
        var complete = true
        val work = ArrayDeque<ClassInfo>()
        work.add(type)
        while (work.isNotEmpty()) {
            val current = work.poll()
            if (!types.add(current)) continue
            for (name in listOfNotNull(current.superName) + current.interfaces) {
                val parent = find(name)
                if (parent == null) complete = false else work.add(parent)
            }
        }
        Hierarchy(types, complete).also { type.hierarchy = it }
    }

    fun superclasses(type: ClassInfo): Sequence<ClassInfo> {
        val seen = HashSet<ClassInfo>()
        return generateSequence(type) { it.superName?.let(::find) }.takeWhile(seen::add)
    }

    private fun isSubclass(type: ClassInfo, ancestor: ClassInfo) = superclasses(type).any { it === ancestor }

    private fun samePackage(a: ClassInfo, b: ClassInfo) = a.isJdk == b.isJdk && a.packageName == b.packageName

    fun classAccessProblem(caller: ClassInfo, type: ClassInfo): String? = when {
        type.isJdk && !type.isInternalFree() -> "its package is not exported by the JDK module that owns it"
        type.access and ACC_PUBLIC != 0 || samePackage(caller, type) -> null
        else -> "the class is not public and ${dotted(caller.name)} is in another package"
    }

    private fun ClassInfo.isInternalFree() = jdk.isExported(packageName) || packageName in addExports

    private fun memberAccessProblem(caller: ClassInfo, owner: ClassInfo, access: Int): String? = when {
        access and ACC_PUBLIC != 0 || caller === owner -> null
        access and ACC_PRIVATE != 0 ->
            if (caller.nestHost == owner.nestHost && samePackage(caller, owner)) null else "it is private"
        samePackage(caller, owner) -> null
        access and ACC_PROTECTED != 0 ->
            if (isSubclass(caller, owner)) null else "it is protected and ${dotted(caller.name)} is not a subclass"
        else -> "it is package private in ${dotted(owner.name)}"
    }

    fun findField(type: ClassInfo, key: String): FieldInfo? {
        type.fields[key]?.let { return it }
        for (name in type.interfaces) find(name)?.let { parent -> findField(parent, key)?.let { return it } }
        val parent = type.superName?.let(::find) ?: return null
        return if (parent === type) null else findField(parent, key)
    }

    fun findMethod(type: ClassInfo, ref: Ref): MethodInfo? {
        if (ref.name == "<init>") return type.methods[ref.signature]
        if (type.isInterface) {
            type.methods[ref.signature]?.let { return it }
            find(JAVA_OBJECT)?.methods?.get(ref.signature)
                ?.takeIf { it.access and ACC_PUBLIC != 0 && !it.isStatic }?.let { return it }
        } else {
            for (c in superclasses(type)) {
                c.methods[ref.signature]?.let { return it }
                if (c.isJdk && (c.name == "java/lang/invoke/MethodHandle" || c.name == "java/lang/invoke/VarHandle")) {
                    // Signature polymorphic: any descriptor is legal at the call site.
                    c.methods.values.firstOrNull {
                        it.name == ref.name && it.access and ACC_NATIVE != 0 && it.access and ACC_VARARGS != 0
                    }?.let { return it }
                }
            }
        }
        val inherited = maximallySpecific(type, ref.signature)
        return inherited.firstOrNull { !it.isAbstract } ?: inherited.firstOrNull()
    }

    private fun superInterfaces(type: ClassInfo): Set<ClassInfo> = interfacePicks.getOrPut(type.name) {
        hierarchy(type).types.filterTo(LinkedHashSet()) { it.isInterface && it !== type }
    }

    private fun maximallySpecific(type: ClassInfo, signature: String): List<MethodInfo> {
        val found = superInterfaces(type).mapNotNull { it.methods[signature]?.takeIf(MethodInfo::isInstanceVisible) }
        if (found.size < 2) return found
        return found.filter { m -> found.none { it !== m && m.owner in superInterfaces(it.owner) } }
    }

    class Selection(val method: MethodInfo?, val conflict: List<MethodInfo>)

    /** The method that runs when a virtual call lands on an instance of [type]. */
    fun select(type: ClassInfo, signature: String): Selection {
        for (c in superclasses(type)) {
            if (c.isInterface) break
            val m = c.methods[signature]
            if (m != null && m.isInstanceVisible) return Selection(m.takeUnless { it.isAbstract }, emptyList())
        }
        val defaults = maximallySpecific(type, signature).filter { !it.isAbstract }
        return if (defaults.size == 1) Selection(defaults[0], emptyList()) else Selection(null, defaults)
    }

    fun verdict(caller: ClassInfo, op: Op, refIndex: Int): Verdict =
        caller.verdicts.getOrPut(refIndex * Op.entries.size + op.ordinal) { check(caller, op, caller.refs[refIndex]) }

    private fun check(caller: ClassInfo, op: Op, ref: Ref): Verdict {
        val ownerName = elementClass(ref.owner) ?: return Verdict(null, null, null)
        val classRef = Ref(RefKind.CLASS, ownerName, "", "")
        val type = find(ownerName)
        if (type == null) {
            val silent = op == Op.CLASS_NAME_STRING || isUnreadable(ownerName)
            return Verdict(if (silent) null else Problem(Kind.MISSING_CLASS, classRef, "no such class on the classpath"), null, null)
        }
        if (op == Op.CLASS_NAME_STRING) return Verdict(null, type, null)
        fun fail(kind: Kind, target: Ref, reason: String) = Verdict(Problem(kind, target, reason), type, null)
        classAccessProblem(caller, type)?.let { return fail(Kind.NO_ACCESS, classRef, it) }
        if (ref.owner.startsWith("[")) return Verdict(null, null, null)
        return when (ref.kind) {
            RefKind.CLASS ->
                if (op == Op.NEW && type.isAbstract) {
                    fail(Kind.NOT_INSTANTIABLE, ref, if (type.isInterface) "it is an interface now" else "it is abstract now")
                } else Verdict(null, type, null)
            RefKind.FIELD -> checkField(caller, op, ref, type, ::fail)
            else -> checkMethod(caller, op, ref, type, ::fail)
        }
    }

    private fun checkField(caller: ClassInfo, op: Op, ref: Ref, type: ClassInfo, fail: (Kind, Ref, String) -> Verdict): Verdict {
        val field = findField(type, ref.signature)
            ?: return if (!hierarchy(type).complete) Verdict(null, type, null)
            else fail(Kind.MISSING_FIELD, ref, "the class has no such field")
        memberAccessProblem(caller, field.owner, field.access)?.let { return fail(Kind.NO_ACCESS, ref, it) }
        val isStatic = field.access and ACC_STATIC != 0
        if (isStatic != op.isStaticAccess) {
            return fail(Kind.CHANGED_SHAPE, ref, if (isStatic) "the field is static now" else "the field is not static any more")
        }
        if ((op == Op.PUT_FIELD || op == Op.PUT_STATIC) && field.access and ACC_FINAL != 0 && field.owner !== caller) {
            return fail(Kind.NO_ACCESS, ref, "the field is final now and cannot be written from another class")
        }
        return Verdict(null, field.owner, null)
    }

    private fun checkMethod(caller: ClassInfo, op: Op, ref: Ref, type: ClassInfo, fail: (Kind, Ref, String) -> Verdict): Verdict {
        if (type.isInterface != (ref.kind == RefKind.INTERFACE_METHOD)) {
            return fail(
                Kind.CHANGED_SHAPE, Ref(RefKind.CLASS, type.name, "", ""),
                if (type.isInterface) "it is an interface now and the caller was compiled against a class"
                else "it is a class now and the caller was compiled against an interface",
            )
        }
        val method = findMethod(type, ref)
            ?: return if (!hierarchy(type).complete) Verdict(null, type, null)
            else fail(Kind.MISSING_METHOD, ref, "the class has no method with this exact signature")
        memberAccessProblem(caller, method.owner, method.access)?.let { return fail(Kind.NO_ACCESS, ref, it) }
        if (method.isStatic != op.isStaticAccess) {
            return fail(Kind.CHANGED_SHAPE, ref, if (method.isStatic) "the method is static now" else "the method is not static any more")
        }
        if (op != Op.SPECIAL || method.name == "<init>") return Verdict(null, type, method)
        if (method.owner === caller || type.isInterface) {
            return if (method.isAbstract) fail(Kind.NOT_IMPLEMENTED, ref, "the method is abstract now") else Verdict(null, type, method)
        }
        val parent = caller.superName?.let(::find) ?: return Verdict(null, type, method)
        val target = select(parent, ref.signature)
        if (target.method == null && hierarchy(parent).complete) {
            return fail(Kind.NOT_IMPLEMENTED, ref, "the super method is abstract now")
        }
        return Verdict(null, type, target.method ?: method)
    }

    /** Problems that make the JVM refuse to load the class at all. */
    fun loadProblems(type: ClassInfo): List<Problem> {
        val problems = ArrayList<Problem>()
        fun classRef(name: String) = Ref(RefKind.CLASS, name, "", "")
        if (type.major > jdk.feature + MAJOR_VERSION_OFFSET) {
            val needed = type.major - MAJOR_VERSION_OFFSET
            problems.add(Problem(Kind.CLASS_TOO_NEW, classRef(type.name), "compiled for Java $needed and the target is Java ${jdk.feature}"))
            return problems
        }
        val parents = listOfNotNull(type.superName).map { it to false } + type.interfaces.map { it to true }
        for ((name, wantInterface) in parents) {
            val parent = find(name)
            if (parent == null) {
                if (!isUnreadable(name)) problems.add(Problem(Kind.MISSING_CLASS, classRef(name), "it is a supertype and is not on the classpath"))
                continue
            }
            val access = classAccessProblem(type, parent)
            val permitted = parent.permitted
            when {
                parent.isInterface != wantInterface -> problems.add(
                    Problem(Kind.CHANGED_SHAPE, classRef(name), if (wantInterface) "it is implemented as an interface but is a class now" else "it is extended as a class but is an interface now"))
                !wantInterface && parent.isFinal -> problems.add(Problem(Kind.CHANGED_SHAPE, classRef(name), "it is final now and cannot be extended"))
                access != null -> problems.add(Problem(Kind.NO_ACCESS, classRef(name), access))
                permitted != null && type.name !in permitted -> problems.add(Problem(Kind.CHANGED_SHAPE, classRef(name), "it is sealed now and does not permit ${dotted(type.name)}"))
            }
        }
        if (type.isInterface) return problems
        for (m in type.methods.values) {
            if (m.isStatic || m.isPrivate || m.name == "<init>") continue
            val blocked = superclasses(type).drop(1).mapNotNull { it.methods[m.signature] }.firstOrNull {
                it.isFinal && it.isInstanceVisible && (it.access and (ACC_PUBLIC or ACC_PROTECTED) != 0 || samePackage(type, it.owner))
            } ?: continue
            problems.add(Problem(Kind.CHANGED_SHAPE, Ref(RefKind.METHOD, blocked.owner.name, m.name, m.desc), "the method is final now and cannot be overridden"))
        }
        return problems
    }
}

// ---------------------------------------------------------------- reachability

/** A virtual call to one signature on one static type, joined with every receiver type that may show up. */
private class VirtualCall(val type: ClassInfo, val signature: String) { val track = Track() }

class MissingImplementation(
    val receiver: ClassInfo, val declared: MethodInfo, val conflict: List<MethodInfo>, val viaInterface: Boolean, val calls: Track,
)

/**
 * Rapid type analysis over the classpath, starting from application code. The JDK is opaque: any
 * override of a JDK method on a class that gets instantiated is assumed to be called by the JDK.
 */
class Reachability(private val linker: Linker) {
    private val queue = ArrayDeque<MethodInfo>()
    private val queued = HashSet<MethodInfo>()
    private val calls = HashMap<ClassInfo, HashMap<String, VirtualCall>>()
    private val receivers = HashMap<ClassInfo, ArrayList<ClassInfo>>()
    private val services = HashMap<String, ArrayList<String>>()
    private val declaredBy = HashMap<VirtualCall, MethodInfo>()
    val missing = LinkedHashMap<String, MissingImplementation>()
    var methods = 0
        private set

    init {
        for (s in linker.sources) for ((name, impls) in s.services) services.getOrPut(name.replace('.', '/')) { ArrayList() }.addAll(impls)
    }

    fun run(roots: List<ClassInfo>) {
        for (root in roots) {
            link(root, ALL_KINDS, null, 0)
            if (!root.isAbstract) instantiate(root, ALL_KINDS, null, 0)
            root.methods.values.forEach { reach(it, ALL_KINDS, null, 0) }
        }
        for ((service, impls) in services) {
            // Annotation processors only run inside the compiler.
            if (service == "javax/annotation/processing/Processor" || linker.jdk.find(service) == null) continue
            for (impl in impls) linker.find(impl.replace('.', '/'))?.let { reflect(it, ALL_KINDS, null, 0) }
        }
        while (queue.isNotEmpty()) {
            val method = queue.poll()
            queued.remove(method)
            follow(method)
        }
    }

    private fun reach(method: MethodInfo, bits: Int, from: MethodInfo?, line: Int) {
        if (method.owner.isJdk) return
        val first = !method.track.reached
        if (!method.track.add(bits, from, line)) return
        if (first) methods++
        if (queued.add(method)) queue.add(method)
    }

    private fun load(type: ClassInfo, bits: Int, from: MethodInfo?, line: Int) {
        if (type.isJdk || !type.loaded.add(bits, from, line)) return
        for (name in listOfNotNull(type.superName) + type.interfaces) linker.find(name)?.let { load(it, bits, from, line) }
    }

    private fun link(type: ClassInfo, bits: Int, from: MethodInfo?, line: Int) {
        if (type.isJdk) return
        load(type, bits, from, line)
        if (!type.linked.add(bits, from, line)) return
        type.methods["<clinit>()V"]?.let { reach(it, bits, from, line) }
        type.superName?.let(linker::find)?.let { link(it, bits, from, line) }
        for (name in type.interfaces) linker.find(name)?.let { i ->
            if (i.methods.values.any { it.isInstanceVisible && !it.isAbstract }) link(i, bits, from, line)
        }
    }

    private fun reflect(type: ClassInfo, bits: Int, from: MethodInfo?, line: Int) {
        if (type.isJdk) return
        load(type, bits, from, line)
        if (type.isAbstract) return
        link(type, bits, from, line)
        instantiate(type, bits, from, line)
        type.methods.values.forEach { if (it.name == "<init>") reach(it, bits, from, line) }
    }

    private fun instantiate(type: ClassInfo, bits: Int, from: MethodInfo?, line: Int) {
        if (type.isJdk) return
        val first = !type.instantiated.reached
        if (!type.instantiated.add(bits, from, line)) return
        for (m in callbacks(type)) reach(m, bits, from, line)
        if (!first) return
        for (parent in linker.hierarchy(type).types) {
            receivers.getOrPut(parent) { ArrayList() }.add(type)
            calls[parent]?.values?.forEach { call -> call.track.links.forEach { dispatch(type, call, it) } }
        }
    }

    private fun callbacks(type: ClassInfo): List<MethodInfo> = type.callbacks ?: run {
        val found = LinkedHashSet<MethodInfo>()
        for (parent in linker.hierarchy(type).types) {
            if (!parent.isJdk) continue
            for (m in parent.methods.values) {
                if (!m.isInstanceVisible || m.isFinal || m.name == "<init>") continue
                linker.select(type, m.signature).method?.let { if (!it.owner.isJdk) found.add(it) }
            }
            if (parent.name == "java/io/Serializable") {
                type.methods.values.filterTo(found) { it.name in SERIALIZATION_HOOKS && !it.isStatic }
            }
        }
        found.toList().also { type.callbacks = it }
    }

    private fun dispatch(receiver: ClassInfo, call: VirtualCall, link: Link) {
        val selection = linker.select(receiver, call.signature)
        if (selection.method != null) {
            reach(selection.method, link.bits, link.from, link.line)
        } else if (linker.hierarchy(receiver).complete) {
            missing.getOrPut("${receiver.name} ${call.signature} ${call.type.isInterface}") {
                MissingImplementation(receiver, declaredBy.getValue(call), selection.conflict, call.type.isInterface, Track())
            }.calls.add(link.bits, link.from, link.line)
        }
    }

    private fun follow(method: MethodInfo) {
        val caller = method.owner
        val sites = method.sites
        for (i in sites.indices step 3) {
            val op = Op.entries[sites[i] and 0xFF]
            val bits = method.track.bits and (sites[i] shr 8).inv() and ALL_KINDS
            val line = sites[i + 2]
            val verdict = linker.verdict(caller, op, sites[i + 1])
            if (verdict.problem != null) {
                // A failing class still counts as loaded so its own problems keep their path.
                verdict.type?.let { load(it, bits, method, line) }
                continue
            }
            val type = verdict.type ?: continue
            when (op) {
                Op.NEW -> { link(type, bits, method, line); instantiate(type, bits, method, line) }
                Op.GET_STATIC, Op.PUT_STATIC -> link(type, bits, method, line)
                Op.CLASS_LITERAL, Op.CLASS_NAME_STRING -> {
                    reflect(type, bits, method, line)
                    services[type.name]?.forEach { impl -> linker.find(impl.replace('.', '/'))?.let { reflect(it, bits, method, line) } }
                }
                Op.STATIC, Op.SPECIAL -> verdict.method?.let { link(it.owner, bits, method, line); reach(it, bits, method, line) }
                Op.VIRTUAL, Op.INTERFACE -> {
                    load(type, bits, method, line)
                    verdict.method?.let { callVirtual(type, it, bits, method, line) }
                }
                else -> load(type, bits, method, line)
            }
        }
    }

    private fun callVirtual(type: ClassInfo, target: MethodInfo, bits: Int, from: MethodInfo, line: Int) {
        if (!target.isAbstract) reach(target, bits, from, line)
        if (type.isJdk || target.isPrivate) return
        val call = calls.getOrPut(type) { HashMap() }.getOrPut(target.signature) {
            VirtualCall(type, target.signature).also { declaredBy[it] = target }
        }
        if (!call.track.add(bits, from, line)) return
        val link = call.track.links.last()
        receivers[type]?.toList()?.forEach { dispatch(it, call, link) }
    }
}

// ---------------------------------------------------------------- report

class Hit(val location: String, val source: String, val tier: Tier, val path: List<String>)

class Finding(val problem: Problem) {
    val hits = ArrayList<Hit>()
    val evidence = ArrayList<String>()
    /** The classpath entry that fails to provide the target, when there is one to blame. */
    var provider: String? = null
    var baselined = false
    val tier: Tier get() = hits.maxOf { it.tier }
}

class DuplicateGroup(val used: Source, val shadowed: Source) {
    var identical = 0
    val different = ArrayList<String>()
}

class Report(
    val target: String,
    val sourceCount: Int,
    val classCount: Int,
    val appClassCount: Int,
    val reachedMethods: Int,
    val findings: List<Finding>,
    val duplicates: List<DuplicateGroup>,
    val notes: List<String>,
) {
    fun active(tier: Tier): List<Finding> = findings.filter { it.tier == tier && !it.baselined }
}

class Options {
    val entries = ArrayList<String>()
    val provided = ArrayList<String>()
    var jdkHome: Path = Path.of(System.getProperty("java.home"))
    val app = ArrayList<String>()
    val roots = ArrayList<String>()
    val ignore = ArrayList<String>()
    val addExports = HashSet<String>()
    val addModules = HashSet<String>()
    var baseline: Map<String, Tier> = emptyMap()
}

/** `*` stays inside one package segment and `**` crosses segments. */
fun globToRegex(glob: String): Regex = Regex(buildString {
    var i = 0
    while (i < glob.length) {
        when {
            glob.startsWith("**", i) -> { append(".*"); i++ }
            glob[i] == '*' -> append("[^.]*")
            else -> append(Regex.escape(glob[i].toString()))
        }
        i++
    }
})

class Auditor(private val options: Options) {
    private lateinit var linker: Linker
    private lateinit var jdk: TargetJdk

    fun run(): Report = TargetJdk(options.jdkHome, options.addModules).use(::run)

    /** Audits against a runtime that is already open, which saves reading it again for every run. */
    fun run(target: TargetJdk): Report {
        jdk = target
        return ClasspathLoader(target.feature).use { loader ->
            options.entries.forEach { loader.add(it, provided = false) }
            options.provided.forEach { loader.add(it, provided = true) }
            audit(loader)
        }
    }

    private fun audit(loader: ClasspathLoader): Report {
        linker = Linker(jdk, loader.sources, options.addExports, loader.notes)
        chooseApplication(loader.sources)
        val classes = ArrayList<ClassInfo>()
        var hiddenByJdk = 0
        for (source in loader.sources) for (name in source.classes.keys) {
            if (source.isProvided || linker.winner(name) !== source) continue
            if (jdk.find(name) != null) { hiddenByJdk++; continue }
            linker.find(name)?.let(classes::add)
        }
        if (hiddenByJdk > 0) loader.notes.add("${count(hiddenByJdk, "class", "classes")} skipped, the JDK has the same class and always wins")
        if (classes.isEmpty()) throw AuditException("no classes found on the classpath")

        val rootPatterns = options.roots.map(::globToRegex)
        val roots = classes.filter { c ->
            if (rootPatterns.isEmpty()) c.source!!.isApp else rootPatterns.any { it.matches(dotted(c.name)) }
        }
        if (roots.isEmpty()) throw AuditException("no application classes found, name them with --app or --root")
        val rootSet = roots.toHashSet()
        val reachability = Reachability(linker)
        reachability.run(roots)

        val findings = LinkedHashMap<String, Finding>()
        fun add(problem: Problem, hit: Hit) {
            if (ignored(problem)) return
            findings.getOrPut(problem.id) { Finding(problem) }.hits.add(hit)
        }
        fun tierOf(tier: Tier, problem: Problem, caller: ClassInfo, fromApplication: Boolean): Tier {
            if (tier != Tier.REACHABLE || fromApplication || problem.kind != Kind.MISSING_CLASS) return tier
            return if (linker.isLibraryPresent(problem.ref.owner, caller.name)) tier else Tier.OPTIONAL
        }
        for (type in classes) {
            val own = type in rootSet
            val addTo = { p: Problem, h: Hit -> add(p, Hit(h.location, h.source, tierOf(h.tier, p, type, own), h.path)) }
            collectClassProblems(type, addTo)
            for (method in type.methods.values) collectMethodProblems(method, own, addTo)
        }
        for (m in reachability.missing.values) collectMissing(m, ::add)

        for (f in findings.values) {
            f.hits.sortByDescending { it.tier }
            f.evidence.addAll(evidence(f.problem))
            f.provider = provider(f)
            options.baseline[f.problem.id]?.let { f.baselined = f.tier <= it }
        }
        for (id in options.baseline.keys - findings.keys) loader.notes.add("baseline entry no longer occurs: $id")
        val ordered = findings.values.sortedWith(
            compareByDescending<Finding> { it.tier }.thenByDescending { it.hits.count { h -> h.tier == it.tier } }.thenBy { it.problem.id })
        return Report(
            jdk.description, loader.sources.size, classes.size, roots.size, reachability.methods,
            ordered, duplicates(loader.sources), loader.notes,
        )
    }

    private fun chooseApplication(sources: List<Source>) {
        if (options.app.isNotEmpty()) {
            sources.forEach { it.isApp = false }
            for (glob in options.app) {
                val pattern = Regex(glob.split('*').joinToString(".*") { Regex.escape(it) })
                val matched = sources.filter { pattern.matches(it.label) || pattern.matches(File(it.label).name) }
                if (matched.isEmpty()) throw AuditException("--app $glob matches no classpath entry")
                matched.forEach { it.isApp = true }
            }
            return
        }
        if (sources.any { it.isApp }) return
        val directories = sources.filter { !it.isProvided && it.classes.isNotEmpty() && File(it.label).isDirectory }
        if (directories.isNotEmpty()) directories.forEach { it.isApp = true }
        else sources.firstOrNull { !it.isProvided }?.isApp = true
    }

    private fun ignored(problem: Problem): Boolean {
        val name = dotted(problem.ref.owner)
        return options.ignore.any { globToRegex(it).matches(name) }
    }

    private fun collectClassProblems(type: ClassInfo, add: (Problem, Hit) -> Unit) {
        for (problem in linker.loadProblems(type)) add(problem, classHit(type, type.loaded, problem.kind, dotted(type.name)))
        for ((name, method) in type.catchTypes) {
            if (linker.find(name) != null || linker.isUnreadable(name)) continue
            val problem = Problem(Kind.MISSING_CLASS, Ref(RefKind.CLASS, name, "", ""), "no such class on the classpath")
            val where = "${locate(method, 0)} catches it, so the whole class fails verification"
            add(problem, classHit(type, type.linked, problem.kind, where))
        }
    }

    private fun classHit(type: ClassInfo, track: Track, kind: Kind, location: String): Hit {
        val link = track.linkFor(kind)
        return Hit(location, type.source!!.label, track.tier(kind), if (link?.from == null) emptyList() else path(link.from, link.line, kind))
    }

    private fun collectMethodProblems(method: MethodInfo, isRoot: Boolean, add: (Problem, Hit) -> Unit) {
        val sites = method.sites
        for (i in sites.indices step 3) {
            val problem = linker.verdict(method.owner, Op.entries[sites[i] and 0xFF], sites[i + 1]).problem ?: continue
            val guard = sites[i] shr 8
            // A library catching Throwable around a call is usually probing for a feature. The same
            // catch in application code is usually a request handler, and the feature is still broken.
            val caught = guard and problem.kind.bit != 0 || (guard and CAUGHT_BROADLY != 0 && !isRoot)
            var tier = method.track.tier(problem.kind)
            if (tier == Tier.REACHABLE && caught) tier = Tier.GUARDED
            val path = if (tier == Tier.UNREACHED) emptyList() else path(method, sites[i + 2], problem.kind)
            add(problem, Hit(locate(method, sites[i + 2]), method.owner.source!!.label, tier, path))
        }
    }

    private fun collectMissing(m: MissingImplementation, add: (Problem, Hit) -> Unit) {
        // HotSpot reports clashing defaults differently for invokeinterface and invokevirtual.
        val kind = if (m.conflict.isEmpty() || m.viaInterface) Kind.NOT_IMPLEMENTED else Kind.CHANGED_SHAPE
        val ref = Ref(RefKind.METHOD, m.receiver.name, m.declared.name, m.declared.desc)
        val owner = "${dotted(m.declared.owner.name)} (${m.declared.owner.source?.label ?: "JDK"})"
        val reason = if (m.conflict.isEmpty()) "the class does not implement this method, which is declared in $owner"
        else "conflicting defaults in ${m.conflict.joinToString(" and ") { dotted(it.owner.name) }}"
        val link = m.calls.linkFor(kind) ?: return
        val from = link.from ?: return
        add(Problem(kind, ref, reason), Hit(locate(from, link.line), from.owner.source!!.label, m.calls.tier(kind), path(from, link.line, kind)))
    }

    private fun locate(method: MethodInfo, line: Int): String {
        val file = method.owner.sourceFile ?: "unknown source"
        return "${dotted(method.owner.name)}.${method.name}($file${if (line > 0) ":$line" else ""})"
    }

    private fun path(end: MethodInfo, endLine: Int, kind: Kind): List<String> {
        val steps = ArrayList<String>()
        var method: MethodInfo? = end
        var line = endLine
        while (method != null) {
            steps.add(locate(method, line))
            val link = method.track.linkFor(kind) ?: break
            line = link.line
            method = link.from
        }
        return steps.asReversed()
    }

    private fun provider(finding: Finding): String? {
        if (finding.problem.kind == Kind.CLASS_TOO_NEW) return "the target JDK"
        val name = finding.problem.ref.owner
        val type = linker.find(name) ?: return linker.neighbours(name).firstOrNull()?.label
        val source = type.source ?: return "the target JDK"
        if (finding.hits.any { it.source != source.label }) return source.label
        // A jar that seems to break itself inherits from a class that comes from the wrong jar.
        return linker.hierarchy(type).types.firstOrNull { it.source != null && it.source !== source }?.source?.label ?: source.label
    }

    private fun evidence(problem: Problem): List<String> {
        val ref = problem.ref
        val out = ArrayList<String>()
        val type = linker.find(ref.owner)
        if (type == null) {
            missingClassEvidence(ref.owner, out)
            return out
        }
        val origin = type.source?.label ?: "the JDK"
        out.add("${dotted(ref.owner)} is loaded from $origin")
        if (type.isJdk && problem.kind == Kind.NO_ACCESS) {
            out.add("run with --add-exports <module>/${dotted(type.packageName)}=ALL-UNNAMED, or stop using it")
        }
        val member = ref.name.isNotEmpty()
        if (member && (problem.kind == Kind.MISSING_METHOD || problem.kind == Kind.MISSING_FIELD)) alternatives(type, ref, out)
        val used = type.source ?: return out
        for (other in linker.sources) {
            val entry = other.classes[ref.owner] ?: continue
            if (other === used) continue
            val same = used.classes.getValue(ref.owner).let { it.crc == entry.crc && it.size == entry.size }
            if (same) { out.add("${other.label} has an identical copy"); continue }
            val copy = linker.load(other, ref.owner) ?: continue
            val has = when {
                ref.kind == RefKind.FIELD -> ref.signature in copy.fields
                member -> ref.signature in copy.methods
                else -> false
            }
            out.add(if (has) "${other.label} has a copy that does contain it, but comes later on the classpath and is never used"
            else "${other.label} has a different copy that is never used")
        }
        return out
    }

    private fun missingClassEvidence(name: String, out: MutableList<String>) {
        val packageName = packageOf(name)
        val neighbours = linker.neighbours(name)
        if (neighbours.isNotEmpty()) {
            out.add("classes next to it come from ${neighbours.joinToString(", ") { it.label }}, so that is probably the wrong version")
        }
        jdk.unresolvedModuleFor(packageName)?.let { out.add("the JDK has it in module $it, run with --add-modules $it") }
        ModuleLayer.boot().modules().firstOrNull { dotted(packageName) in it.packages && !jdk.hasPackage(packageName) }
            ?.let { out.add("it belongs to JDK module ${it.name}, which the target runtime does not include") }
        REMOVED_FROM_JDK.firstOrNull { name.startsWith(it.first) }?.let { out.add(it.second) }
        val swapped = when {
            name.startsWith("javax/") -> "jakarta/" + name.removePrefix("javax/")
            name.startsWith("jakarta/") -> "javax/" + name.removePrefix("jakarta/")
            else -> return
        }
        linker.find(swapped)?.let { out.add("${dotted(swapped)} is present in ${it.source?.label ?: "the JDK"}: the two sides disagree about javax and jakarta") }
    }

    private fun alternatives(type: ClassInfo, ref: Ref, out: MutableList<String>) {
        if (ref.kind == RefKind.FIELD) {
            val field = linker.superclasses(type).flatMap { it.fields.values }.firstOrNull { it.name == ref.name } ?: return
            out.add("the field has type ${describeType(field.desc)} there")
            return
        }
        val holders = if (ref.name == "<init>") sequenceOf(type) else linker.superclasses(type)
        val named = holders.flatMap { it.methods.values }.filter { it.name == ref.name }.toList()
        val sameArgs = named.firstOrNull { it.desc.substringBefore(')') == ref.desc.substringBefore(')') }
        if (sameArgs != null) {
            out.add("only the return type changed, it is ${describeType(sameArgs.desc.substringAfter(')'))} there. The source still compiles, so recompile the caller")
            return
        }
        named.take(MAX_SHOWN_ALTERNATIVES).forEach { out.add("it has ${describeSignature(it.name, it.desc)}") }
        if (ref.name.endsWith("\$default") || ref.desc.contains("Lkotlin/jvm/internal/DefaultConstructorMarker;")) {
            out.add("this is a Kotlin default argument call, which breaks whenever a parameter is added even if it has a default")
        }
    }

    private fun duplicates(sources: List<Source>): List<DuplicateGroup> {
        val groups = LinkedHashMap<Pair<Source, Source>, DuplicateGroup>()
        for (source in sources) for ((name, entry) in source.classes) {
            val used = linker.winner(name)!!
            if (used === source) continue
            val group = groups.getOrPut(used to source) { DuplicateGroup(used, source) }
            val first = used.classes.getValue(name)
            if (first.crc == entry.crc && first.size == entry.size) group.identical++ else group.different.add(dotted(name))
        }
        return groups.values.sortedByDescending { it.different.size }
    }
}

private fun count(n: Int, one: String, many: String = one + "s"): String = "$n ${if (n == 1) one else many}"

fun renderText(report: Report, showAll: Boolean): String = buildString {
    appendLine("Target      ${report.target}")
    appendLine("Classpath   ${count(report.sourceCount, "entry", "entries")}, ${count(report.classCount, "class", "classes")}")
    appendLine("Reached     ${count(report.reachedMethods, "method")} from ${count(report.appClassCount, "application class", "application classes")}")
    val hidden = report.findings.count { it.baselined }
    val sections = listOf(
        Tier.REACHABLE to "application code can hit these",
        Tier.OPTIONAL to "only libraries ask for these and the library is not installed at all",
        Tier.GUARDED to "reachable, but the code catches the error",
        Tier.UNREACHED to "broken references with no known path from application code",
    )
    for ((tier, meaning) in sections) {
        val found = report.active(tier)
        appendLine()
        appendLine("$tier  ${found.size}  $meaning")
        if (tier == Tier.UNREACHED && !showAll) {
            if (found.isNotEmpty()) appendLine("  run with --all to list them")
            continue
        }
        if (tier == Tier.REACHABLE) appendCauses(found)
        if (tier == Tier.OPTIONAL && !showAll) {
            appendLibraries(found)
            continue
        }
        val shown = if (showAll) found else found.take(MAX_SHOWN_FINDINGS)
        shown.forEachIndexed { i, f -> appendFinding(i + 1, f) }
        if (shown.size < found.size) appendLine("\n   ${found.size - shown.size} more, run with --all to list them")
    }
    if (hidden > 0) appendLine("\nBaseline    ${count(hidden, "known finding")} hidden")
    val conflicting = report.duplicates.filter { it.different.isNotEmpty() }
    if (conflicting.isNotEmpty()) {
        appendLine("\nDUPLICATES  the same class with different bytes in two places")
        for (d in conflicting) {
            appendLine("  ${d.used.label} hides ${count(d.different.size, "class", "classes")} of ${d.shadowed.label}, such as ${d.different.first()}")
            if (d.used.fromWildcard && d.shadowed.fromWildcard) appendLine("    both come from a wildcard entry, so the JVM does not promise which one wins")
        }
    }
    if (report.notes.isNotEmpty()) {
        appendLine("\nNOTES")
        report.notes.forEach { appendLine("  $it") }
    }
}

/** One wrong jar usually produces dozens of findings, so name the jar before listing them. */
private fun StringBuilder.appendCauses(found: List<Finding>) {
    for ((provider, group) in found.groupBy { it.provider }.entries.sortedByDescending { it.value.size }) {
        val callers = group.flatMap { f -> f.hits.filter { it.tier == Tier.REACHABLE && it.source != provider }.map { it.source } }
            .groupingBy { it }.eachCount().entries.sortedByDescending { it.value }.map { it.key }
        val names = callers.take(MAX_SHOWN_CALLERS).joinToString(", ") + if (callers.size > MAX_SHOWN_CALLERS) " and others" else ""
        val what = when {
            provider == null -> "a library is missing that is used by $names"
            callers.isEmpty() -> "$provider does not work on its own"
            else -> "$provider does not match $names"
        }
        appendLine("  Cause: $what. ${count(group.size, "finding")}")
    }
}

private fun StringBuilder.appendLibraries(found: List<Finding>) {
    val groups = found.groupBy { dotted(packageOf(it.problem.ref.owner)).split('.').take(LIBRARY_PREFIX_SEGMENTS).joinToString(".") }
    for ((library, group) in groups.toSortedMap()) {
        val hit = group.first().hits.first()
        appendLine("  $library  ${count(group.size, "class", "classes")}, asked for by ${hit.location} in ${hit.source}")
    }
}

private fun StringBuilder.appendFinding(number: Int, f: Finding) {
    appendLine()
    appendLine("$number. ${f.problem.kind.error}  ${f.problem.target}")
    appendLine("   Why     ${f.problem.reason}")
    f.evidence.forEach { appendLine("   Found   $it") }
    val callers = f.hits.distinctBy { it.location }
    callers.take(MAX_SHOWN_CALLERS).forEach { appendLine("   At      ${it.location} in ${it.source}") }
    if (callers.size > MAX_SHOWN_CALLERS) appendLine("           and ${callers.size - MAX_SHOWN_CALLERS} more")
    val path = f.hits.first().path
    if (path.size < 2) return
    val shown = if (path.size <= MAX_PATH_STEPS) path else {
        val half = MAX_PATH_STEPS / 2
        path.take(half) + "... ${path.size - 2 * half} more calls ..." + path.takeLast(half)
    }
    shown.forEachIndexed { i, step -> appendLine(if (i == 0) "   Path    $step" else "           -> $step") }
}

private fun quote(text: String): String = buildString {
    append('"')
    for (c in text) when {
        c == '"' || c == '\\' -> append('\\').append(c)
        c < ' ' || c == '\u2028' || c == '\u2029' || c.isSurrogate() -> append("\\u%04x".format(c.code))
        else -> append(c)
    }
    append('"')
}

private fun list(items: Iterable<String>): String = items.joinToString(",", "[", "]")

fun renderJson(report: Report): String = buildString {
    append("{\"target\":${quote(report.target)},\"entries\":${report.sourceCount},\"classes\":${report.classCount}")
    append(",\"applicationClasses\":${report.appClassCount},\"reachedMethods\":${report.reachedMethods}")
    append(",\"findings\":").append(list(report.findings.map { f ->
        "{\"error\":${quote(f.problem.kind.error)},\"target\":${quote(f.problem.target)},\"tier\":${quote(f.tier.name)}" +
            ",\"baselined\":${f.baselined},\"provider\":${f.provider?.let(::quote)},\"reason\":${quote(f.problem.reason)},\"evidence\":${list(f.evidence.map(::quote))}" +
            ",\"callers\":" + list(f.hits.map {
                "{\"location\":${quote(it.location)},\"source\":${quote(it.source)},\"tier\":${quote(it.tier.name)}}"
            }) + ",\"path\":${list(f.hits.first().path.map(::quote))}}"
    }))
    append(",\"duplicates\":").append(list(report.duplicates.map {
        "{\"used\":${quote(it.used.label)},\"hidden\":${quote(it.shadowed.label)},\"identical\":${it.identical}" +
            ",\"different\":${list(it.different.map(::quote))}}"
    }))
    append(",\"notes\":${list(report.notes.map(::quote))}}")
}

/** One finding per line as `TIER Error target`. A finding that climbs to a worse tier is reported again. */
fun parseBaseline(text: String): Map<String, Tier> {
    val out = LinkedHashMap<String, Tier>()
    text.lines().forEachIndexed { i, raw ->
        val line = raw.trim()
        if (line.isEmpty() || line.startsWith("#")) return@forEachIndexed
        val tier = Tier.entries.firstOrNull { it.name == line.substringBefore(' ') }
        if (tier == null || ' ' !in line) throw AuditException("baseline line ${i + 1} is not in the form TIER Error target")
        out[line.substringAfter(' ')] = tier
    }
    return out
}

fun renderBaseline(report: Report): String =
    report.findings.map { "${it.tier} ${it.problem.id}" }.sorted().joinToString("\n", "# Accepted linkage findings\n", "\n")

private const val USAGE = """Usage: ClasspathLinkageAuditor [options] <classpath>...

  <classpath>           jar, war, Spring Boot jar, class directory, dir/* or a full classpath string
  @file                 read classpath entries from a file, one or more per line
  --jdk-home DIR        runtime to check against, a JDK or a jlink image (default: the running one)
  --app GLOB            classpath entries that hold your own code, matched on file name
  --root GLOB           classes that are your own code, for shaded jars, such as com.acme.**
  --provided PATH       classes the container supplies, resolved against but not audited
  --ignore GLOB         skip findings whose target class matches, such as org.osgi.**
  --add-exports M/P     treat a JDK package as exported, same meaning as the java flag
  --add-modules M       resolve an extra JDK module, same meaning as the java flag
  --baseline FILE       hide findings listed in this file unless they got worse
  --write-baseline FILE write current findings to a baseline file and exit 0
  --fail-on TIER        reachable, optional, guarded, unreached or never (default: reachable)
  --all                 list every finding in the text report
  --json                print the report as JSON

Exit codes: 0 clean, 1 findings at or above --fail-on, 2 bad input"""

fun splitClasspath(value: String): List<String> = value.split(File.pathSeparatorChar).filter { it.isNotBlank() }

fun runCli(args: Array<String>, out: Appendable): Int {
    val options = Options()
    var json = false
    var all = false
    var failOn: Tier? = Tier.REACHABLE
    var writeBaseline: Path? = null
    val queue = ArrayDeque(args.toList())
    if (queue.isEmpty()) throw AuditException(USAGE)
    while (queue.isNotEmpty()) {
        val arg = queue.poll()
        fun value(): String = queue.poll() ?: throw AuditException("$arg needs a value")
        when {
            arg == "--help" || arg == "-h" -> { out.appendLine(USAGE); return EXIT_CLEAN }
            arg == "--json" -> json = true
            arg == "--all" -> all = true
            arg == "--jdk-home" -> options.jdkHome = Path.of(value()).toAbsolutePath()
            arg == "--app" -> options.app.add(value())
            arg == "--root" -> options.roots.add(value())
            arg == "--provided" -> options.provided.addAll(splitClasspath(value()))
            arg == "--ignore" -> options.ignore.add(value())
            arg == "--add-exports" -> options.addExports.add(value().substringBefore('=').substringAfter('/').replace('.', '/'))
            arg == "--add-modules" -> options.addModules.addAll(value().split(','))
            arg == "--baseline" -> options.baseline = parseBaseline(Files.readString(Path.of(value())))
            arg == "--write-baseline" -> writeBaseline = Path.of(value())
            arg == "--fail-on" -> value().let { v ->
                failOn = if (v == "never") null
                else Tier.entries.firstOrNull { it.name.equals(v, ignoreCase = true) } ?: throw AuditException("unknown --fail-on $v")
            }
            arg.startsWith("--") -> throw AuditException("unknown option $arg")
            arg.startsWith("@") -> Files.readAllLines(Path.of(arg.substring(1))).forEach { options.entries.addAll(splitClasspath(it.trim())) }
            else -> options.entries.addAll(splitClasspath(arg))
        }
    }
    if (options.entries.isEmpty()) throw AuditException("no classpath given")
    val report = Auditor(options).run()
    writeBaseline?.let {
        Files.writeString(it, renderBaseline(report))
        out.appendLine("Wrote ${report.findings.size} findings to $it")
        return EXIT_CLEAN
    }
    out.append(if (json) renderJson(report) + "\n" else renderText(report, all))
    val limit = failOn ?: return EXIT_CLEAN
    return if (report.findings.any { !it.baselined && it.tier >= limit }) EXIT_FINDINGS else EXIT_CLEAN
}

fun main(args: Array<String>) {
    val code = try {
        runCli(args, System.out)
    } catch (e: AuditException) {
        System.err.println(e.message)
        EXIT_BAD_INPUT
    } catch (e: IOException) {
        System.err.println("cannot read or write ${e.message}")
        EXIT_BAD_INPUT
    }
    System.out.flush()
    exitProcess(code)
}
