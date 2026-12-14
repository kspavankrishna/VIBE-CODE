import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileDynamic
import groovy.transform.CompileStatic

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Paths
import java.util.regex.Matcher
import java.util.regex.Pattern

@CompileStatic
class AuditExit extends RuntimeException {
    final int code

    AuditExit(int code, String message) {
        super(message)
        this.code = code
    }
}

@CompileStatic
enum Severity {
    CRITICAL, HIGH, MEDIUM, LOW, INFO

    static Severity parse(String text) {
        for (Severity s : values()) {
            if (s.name().equalsIgnoreCase(text)) {
                return s
            }
        }
        return null
    }
}

@CompileStatic
class Units {
    static final long KIB = 1024L
    static final long MIB = 1024L * 1024L
    static final long GIB = 1024L * 1024L * 1024L

    static final Pattern JVM_SIZE = Pattern.compile('^(\\d+)([kKmMgGtT]?)$')
    static final Pattern QUANTITY = Pattern.compile(
        '^([+-]?(?:\\d+(?:\\.\\d*)?|\\.\\d+))(Ki|Mi|Gi|Ti|Pi|Ei|[eE][+-]?\\d+|m|k|M|G|T|P|E)?$')

    static Long parseJvmSize(String text) {
        if (text == null) {
            return null
        }
        Matcher m = JVM_SIZE.matcher(text.trim())
        if (!m.matches()) {
            return null
        }
        BigInteger value = new BigInteger(m.group(1))
        String suffix = m.group(2).toLowerCase()
        int shift = suffix == 'k' ? 10 : suffix == 'm' ? 20 : suffix == 'g' ? 30 : suffix == 't' ? 40 : 0
        value = value.shiftLeft(shift)
        if (value.bitLength() > 62) {
            return null
        }
        return value.longValue()
    }

    static BigDecimal parseQuantity(String text) {
        if (text == null) {
            return null
        }
        Matcher m = QUANTITY.matcher(text.trim())
        if (!m.matches()) {
            return null
        }
        BigDecimal number = new BigDecimal(m.group(1))
        String suffix = m.group(2)
        if (suffix == null) {
            return number
        }
        switch (suffix) {
            case 'Ki': return number * BigDecimal.valueOf(1L << 10)
            case 'Mi': return number * BigDecimal.valueOf(1L << 20)
            case 'Gi': return number * BigDecimal.valueOf(1L << 30)
            case 'Ti': return number * BigDecimal.valueOf(1L << 40)
            case 'Pi': return number * BigDecimal.valueOf(1L << 50)
            case 'Ei': return number * BigDecimal.valueOf(1L << 60)
            case 'm': return number.movePointLeft(3)
            case 'k': return number.movePointRight(3)
            case 'M': return number.movePointRight(6)
            case 'G': return number.movePointRight(9)
            case 'T': return number.movePointRight(12)
            case 'P': return number.movePointRight(15)
            case 'E': return number.movePointRight(18)
            default:
                int exponent = Integer.parseInt(suffix.substring(1))
                if (Math.abs(exponent) > 30) {
                    return null
                }
                return number.scaleByPowerOfTen(exponent)
        }
    }

    static Long parseBytes(String text) {
        BigDecimal q = parseQuantity(text)
        if (q == null || q.signum() < 0 || q > BigDecimal.valueOf(Long.MAX_VALUE >> 1)) {
            return null
        }
        return q.setScale(0, BigDecimal.ROUND_CEILING).longValue()
    }

    static String fmt(Long bytes) {
        if (bytes == null) {
            return 'unbounded'
        }
        long b = bytes.longValue()
        if (b >= GIB) {
            return String.format(Locale.ROOT, '%.2f GiB', b / (double) GIB)
        }
        if (b >= MIB) {
            return String.format(Locale.ROOT, '%.1f MiB', b / (double) MIB)
        }
        if (b >= KIB) {
            return String.format(Locale.ROOT, '%.0f KiB', b / (double) KIB)
        }
        return b + ' B'
    }

    static String pct(double fraction) {
        return String.format(Locale.ROOT, '%.0f%%', fraction * 100.0d)
    }

    static long alignUp(long value, long alignment) {
        long rem = value % alignment
        return rem == 0L ? value : value + (alignment - rem)
    }
}

@CompileStatic
class JdkVersion {
    static final Map<Integer, Integer> CONTAINER_SUPPORT_BACKPORTS = [8: 191]
    static final int CONTAINER_SUPPORT_MAINLINE = 10
    static final Map<Integer, Integer> CGROUP_V2_BACKPORTS = [8: 372, 11: 16]
    static final int CGROUP_V2_MAINLINE = 15
    static final Map<Integer, Integer> SHARES_IGNORED_BACKPORTS = [8: 352, 11: 17, 17: 5]
    static final int SHARES_IGNORED_MAINLINE = 19

    final int feature
    final Integer update
    final String raw

    JdkVersion(int feature, Integer update, String raw) {
        this.feature = feature
        this.update = update
        this.raw = raw
    }

    static JdkVersion parse(String text) {
        if (text == null) {
            return null
        }
        String s = text.trim().toLowerCase()
        s = s.replaceFirst('^(openjdk|jdk|jre|java)[-_ ]?', '')
        Matcher legacy = Pattern.compile('^1\\.(\\d+)(?:\\.\\d+)?(?:_(\\d+))?.*$').matcher(s)
        if (legacy.matches()) {
            return new JdkVersion(Integer.parseInt(legacy.group(1)),
                legacy.group(2) == null ? null : Integer.valueOf(legacy.group(2)), text)
        }
        Matcher eight = Pattern.compile('^(\\d+)u(\\d+).*$').matcher(s)
        if (eight.matches()) {
            return new JdkVersion(Integer.parseInt(eight.group(1)), Integer.valueOf(eight.group(2)), text)
        }
        Matcher modern = Pattern.compile('^(\\d+)(?:\\.(\\d+)(?:\\.(\\d+))?)?.*$').matcher(s)
        if (modern.matches()) {
            int f = Integer.parseInt(modern.group(1))
            if (f < 6 || f > 99) {
                return null
            }
            Integer u = null
            if (modern.group(3) != null) {
                u = Integer.valueOf(modern.group(3))
            } else if (modern.group(2) != null) {
                u = 0
            }
            return new JdkVersion(f, u, text)
        }
        return null
    }

    Boolean has(Map<Integer, Integer> backports, int mainline) {
        if (feature >= mainline) {
            return Boolean.TRUE
        }
        Integer needed = backports.get(feature)
        if (needed == null) {
            return Boolean.FALSE
        }
        if (update == null) {
            return null
        }
        return update.intValue() >= needed.intValue()
    }

    @Override
    String toString() {
        if (update == null) {
            return 'JDK ' + feature
        }
        return feature == 8 ? 'JDK 8u' + update : 'JDK ' + feature + '.0.' + update
    }
}

@CompileStatic
class FlagSetting {
    String name
    String value
    String source
    String raw
}

@CompileStatic
class JvmFlags {
    static final Set<String> SIZE_FLAGS = ['MaxHeapSize', 'InitialHeapSize', 'MinHeapSize', 'NewSize', 'MaxNewSize',
                                           'MaxMetaspaceSize', 'MetaspaceSize', 'CompressedClassSpaceSize',
                                           'ReservedCodeCacheSize', 'MaxDirectMemorySize', 'MaxRAM',
                                           'G1HeapRegionSize', 'SoftMaxHeapSize', 'MaxPermSize', 'PermSize'] as Set
    static final Set<String> DOUBLE_FLAGS = ['MaxRAMPercentage', 'MinRAMPercentage', 'InitialRAMPercentage'] as Set
    static final Set<String> INT_FLAGS = ['ParallelGCThreads', 'ConcGCThreads', 'CICompilerCount',
                                          'ActiveProcessorCount', 'MaxRAMFraction', 'MinRAMFraction',
                                          'InitialRAMFraction', 'G1ConcRefinementThreads',
                                          'TieredStopAtLevel'] as Set

    final Map<String, FlagSetting> settings = new LinkedHashMap<String, FlagSetting>()
    final Map<String, String> systemProperties = new LinkedHashMap<String, String>()
    final List<FlagSetting> shadowed = new ArrayList<FlagSetting>()
    final List<FlagSetting> invalid = new ArrayList<FlagSetting>()
    final List<String> argFiles = new ArrayList<String>()
    final List<String> sources = new ArrayList<String>()

    static List<String> tokenize(String text) {
        List<String> out = new ArrayList<String>()
        if (text == null) {
            return out
        }
        StringBuilder current = new StringBuilder()
        boolean inToken = false
        char quote = (char) 0
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i)
            if (quote != (char) 0) {
                if (c == quote) {
                    quote = (char) 0
                } else {
                    current.append(c)
                }
                continue
            }
            if (c == ((char) '"') || c == ((char) '\'')) {
                quote = c
                inToken = true
                continue
            }
            if (Character.isWhitespace(c)) {
                if (inToken) {
                    out.add(current.toString())
                    current.setLength(0)
                    inToken = false
                }
                continue
            }
            current.append(c)
            inToken = true
        }
        if (inToken) {
            out.add(current.toString())
        }
        return out
    }

    void ingest(String source, List<String> tokens) {
        if (tokens == null || tokens.isEmpty()) {
            return
        }
        if (!sources.contains(source)) {
            sources.add(source)
        }
        for (String token : tokens) {
            ingestToken(source, token)
        }
    }

    private void put(String source, String raw, String name, String value) {
        FlagSetting next = new FlagSetting(name: name, value: value, source: source, raw: raw)
        FlagSetting previous = settings.get(name)
        if (previous != null && previous.value != value) {
            shadowed.add(previous)
        }
        settings.remove(name)
        settings.put(name, next)
    }

    private void reject(String source, String raw, String name) {
        invalid.add(new FlagSetting(name: name, value: null, source: source, raw: raw))
    }

    private void ingestToken(String source, String token) {
        if (token.startsWith('@')) {
            argFiles.add(token)
            return
        }
        if (token.startsWith('-D')) {
            String body = token.substring(2)
            int eq = body.indexOf('=')
            if (eq > 0) {
                systemProperties.put(body.substring(0, eq), body.substring(eq + 1))
            } else if (body.length() > 0) {
                systemProperties.put(body, '')
            }
            return
        }
        if (token.startsWith('-Xmx') || token.startsWith('-Xms') || token.startsWith('-Xmn') ||
            token.startsWith('-Xss')) {
            String kind = token.substring(0, 4)
            Long bytes = Units.parseJvmSize(token.substring(4))
            String name = kind == '-Xmx' ? 'MaxHeapSize' : kind == '-Xms' ? 'InitialHeapSize' :
                kind == '-Xmn' ? 'NewSize' : 'ThreadStackSize'
            if (bytes == null) {
                reject(source, token, name)
            } else {
                put(source, token, name, bytes.toString())
            }
            return
        }
        if (!token.startsWith('-XX:')) {
            return
        }
        String body = token.substring(4)
        if (body.startsWith('+') || body.startsWith('-')) {
            String name = body.substring(1)
            if (name.length() == 0 || name.contains('=')) {
                reject(source, token, name)
                return
            }
            put(source, token, name, body.startsWith('+') ? 'true' : 'false')
            return
        }
        int eq = body.indexOf('=')
        if (eq <= 0) {
            reject(source, token, body)
            return
        }
        String name = body.substring(0, eq)
        String value = body.substring(eq + 1)
        if (name == 'ThreadStackSize') {
            if (!(value ==~ /\d{1,9}/)) {
                reject(source, token, name)
                return
            }
            put(source, token, name, Long.toString(Long.parseLong(value) * Units.KIB))
            return
        }
        if (SIZE_FLAGS.contains(name)) {
            Long bytes = Units.parseJvmSize(value)
            if (bytes == null) {
                reject(source, token, name)
                return
            }
            put(source, token, name, bytes.toString())
            return
        }
        if (DOUBLE_FLAGS.contains(name)) {
            if (!(value ==~ /\d+(\.\d+)?/)) {
                reject(source, token, name)
                return
            }
            double d = Double.parseDouble(value)
            if (d < 0.0d || d > 100.0d) {
                reject(source, token, name)
                return
            }
            put(source, token, name, value)
            return
        }
        if (INT_FLAGS.contains(name)) {
            if (!(value ==~ /\d{1,9}/)) {
                reject(source, token, name)
                return
            }
            put(source, token, name, value)
            return
        }
        put(source, token, name, value)
    }

    boolean isSet(String name) {
        return settings.containsKey(name)
    }

    FlagSetting setting(String name) {
        return settings.get(name)
    }

    Boolean bool(String name) {
        FlagSetting s = settings.get(name)
        if (s == null) {
            return null
        }
        return s.value == 'true' ? Boolean.TRUE : s.value == 'false' ? Boolean.FALSE : null
    }

    boolean on(String name) {
        return Boolean.TRUE == bool(name)
    }

    boolean off(String name) {
        return Boolean.FALSE == bool(name)
    }

    Long num(String name) {
        FlagSetting s = settings.get(name)
        if (s == null || !(s.value ==~ /\d+/)) {
            return null
        }
        return Long.valueOf(s.value)
    }

    Double dbl(String name) {
        FlagSetting s = settings.get(name)
        if (s == null || !(s.value ==~ /\d+(\.\d+)?/)) {
            return null
        }
        return Double.valueOf(s.value)
    }

    String where(String name) {
        FlagSetting s = settings.get(name)
        return s == null ? 'default' : s.raw + ' from ' + s.source
    }
}

@CompileStatic
class CommandScan {
    boolean visible
    boolean javaFound
    boolean entrypointAssumed
    final Set<String> referencedEnv = new LinkedHashSet<String>()
    final List<List<String>> segments = new ArrayList<List<String>>()

    static final Pattern ENV_REF = Pattern.compile('\\$\\{?([A-Za-z_][A-Za-z0-9_]*)')
    static final Set<String> TAKES_VALUE = ['-cp', '-classpath', '--class-path', '-p', '--module-path',
                                            '--add-modules', '--upgrade-module-path', '--add-opens',
                                            '--add-exports', '--add-reads', '--patch-module',
                                            '--enable-native-access'] as Set
    static final Set<String> STOPPERS = ['-jar', '-m', '--module', '--version', '-version'] as Set

    static CommandScan scan(List<String> parts, Map<String, String> env) {
        CommandScan scan = new CommandScan()
        if (parts == null || parts.isEmpty()) {
            return scan
        }
        scan.visible = true
        List<String> flat = new ArrayList<String>()
        for (String part : parts) {
            if (part == null) {
                continue
            }
            Matcher refs = ENV_REF.matcher(part)
            while (refs.find()) {
                scan.referencedEnv.add(refs.group(1))
            }
            if (part =~ /\s/) {
                flat.addAll(JvmFlags.tokenize(part))
            } else {
                flat.add(part)
            }
        }
        int start = -1
        for (int i = 0; i < flat.size(); i++) {
            String t = flat.get(i)
            if (t == 'java' || t.endsWith('/java')) {
                start = i
                break
            }
        }
        if (start < 0) {
            if (flat.isEmpty() || !flat.get(0).startsWith('-')) {
                return scan
            }
            scan.entrypointAssumed = true
        }
        scan.javaFound = true
        List<String> literal = new ArrayList<String>()
        for (int i = start + 1; i < flat.size(); i++) {
            String t = flat.get(i)
            if (STOPPERS.contains(t)) {
                break
            }
            if (TAKES_VALUE.contains(t)) {
                i++
                continue
            }
            Matcher whole = Pattern.compile('^\\$\\{?([A-Za-z_][A-Za-z0-9_]*)\\}?$').matcher(t)
            if (whole.matches()) {
                String name = whole.group(1)
                if (!literal.isEmpty()) {
                    scan.segments.add(['command line'] + literal)
                    literal = new ArrayList<String>()
                }
                String value = env.get(name)
                if (value != null) {
                    scan.segments.add(['env ' + name + ' expanded by the command'] + JvmFlags.tokenize(value))
                }
                continue
            }
            if (t.startsWith('-') || t.startsWith('@')) {
                literal.add(t)
                continue
            }
            break
        }
        if (!literal.isEmpty()) {
            scan.segments.add(['command line'] + literal)
        }
        return scan
    }
}

@CompileStatic
class Workload {
    String name
    Long memLimit
    Long memRequest
    String memLimitRaw
    BigDecimal cpuLimit
    BigDecimal cpuRequest
    Map<String, String> env = new LinkedHashMap<String, String>()
    Set<String> opaqueEnv = new LinkedHashSet<String>()
    List<String> command = new ArrayList<String>()
    long tmpfsBounded = 0L
    int tmpfsUnbounded = 0
    JdkVersion jdkOverride
}

@CompileStatic
class NmtSummary {
    Long totalReserved
    Long totalCommitted
    Integer threads
    final Map<String, long[]> categories = new LinkedHashMap<String, long[]>()

    static final Pattern CATEGORY = Pattern.compile(
        '^-\\s*(.+?)\\s*\\(reserved=(\\d+)([KMG]?B)?, committed=(\\d+)([KMG]?B)?.*$')
    static final Pattern TOTAL = Pattern.compile(
        '^Total:\\s*reserved=(\\d+)([KMG]?B)?, committed=(\\d+)([KMG]?B)?.*$')
    static final Pattern THREADS = Pattern.compile('^\\(threads? #(\\d+)\\)$')

    static long scale(String digits, String unit) {
        long n = Long.parseLong(digits)
        if (unit == 'KB') {
            return n * Units.KIB
        }
        if (unit == 'MB') {
            return n * Units.MIB
        }
        if (unit == 'GB') {
            return n * Units.GIB
        }
        return n
    }

    static NmtSummary parse(String text) {
        NmtSummary nmt = new NmtSummary()
        for (String rawLine : text.split('\\r?\\n')) {
            String line = rawLine.trim()
            Matcher total = TOTAL.matcher(line)
            if (total.matches()) {
                nmt.totalReserved = scale(total.group(1), total.group(2))
                nmt.totalCommitted = scale(total.group(3), total.group(4))
                continue
            }
            Matcher cat = CATEGORY.matcher(line)
            if (cat.matches()) {
                long[] pair = new long[2]
                pair[0] = scale(cat.group(2), cat.group(3))
                pair[1] = scale(cat.group(4), cat.group(5))
                nmt.categories.put(cat.group(1), pair)
                continue
            }
            Matcher th = THREADS.matcher(line)
            if (th.matches() && nmt.threads == null) {
                nmt.threads = Integer.valueOf(th.group(1))
            }
        }
        if (nmt.totalCommitted == null || nmt.categories.isEmpty()) {
            throw new AuditExit(Cli.EXIT_INPUT, 'NMT file has no "Total:" line or no categories. Expected the ' +
                'output of: jcmd <pid> VM.native_memory summary (the JVM must run with ' +
                '-XX:NativeMemoryTracking=summary)')
        }
        return nmt
    }

    Long committed(String... names) {
        Long sum = null
        for (String n : names) {
            long[] pair = categories.get(n)
            if (pair != null) {
                sum = (sum == null ? 0L : sum.longValue()) + pair[1]
            }
        }
        return sum
    }

    Long reserved(String name) {
        long[] pair = categories.get(name)
        return pair == null ? null : Long.valueOf(pair[0])
    }

    long committedExcept(Set<String> excluded) {
        long sum = 0L
        for (Map.Entry<String, long[]> e : categories.entrySet()) {
            if (!excluded.contains(e.key)) {
                sum += e.value[1]
            }
        }
        return sum
    }
}

@CompileStatic
class Options {
    JdkVersion jdk
    boolean jdkAssumed = true
    String cgroup = 'v2'
    boolean cgroupAssumed = true
    Long nodeMemory
    Integer nodeCpus
    String arch = 'x86_64'
    String libc = 'glibc'
    Integer appThreads
    Long metaspaceUsed
    Long directUsed
    Long codeCacheUsed
    Long baseline
    double headroom = 0.10d
    Long rss
    NmtSummary nmt
    boolean allContainers = false
}

@CompileStatic
class Finding {
    String id
    Severity severity
    String title
    String detail
    String fix

    Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>()
        m.put('id', id)
        m.put('severity', severity.name())
        m.put('title', title)
        m.put('detail', detail)
        m.put('fix', fix)
        return m
    }
}

@CompileStatic
class BudgetLine {
    String component
    long expected
    Long ceiling
    String basis

    Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>()
        m.put('component', component)
        m.put('expectedBytes', expected)
        m.put('ceilingBytes', ceiling)
        m.put('basis', basis)
        return m
    }
}

@CompileStatic
class JvmPlan {
    boolean containerAware
    String awarenessNote
    Long physMem
    String physSource
    int cpus
    String cpuSource
    boolean serverClass
    String gc
    String gcSource
    Long maxHeap
    String heapSource
    boolean compressedOops = true
    long threadStack
    int parallelGcThreads
    int concGcThreads
    int refinementThreads
    int compilerThreads
    int jvmThreads
    Long metaspaceMax
    long codeCacheMax
    Long directMax
    String directSource
    double gcFraction
}

@CompileStatic
class Report {
    String workload
    JdkVersion jdk
    JvmPlan plan
    Long memLimit
    Long memRequest
    final List<BudgetLine> budget = new ArrayList<BudgetLine>()
    final List<Finding> findings = new ArrayList<Finding>()
    final List<String> assumptions = new ArrayList<String>()
    final List<String> recommendations = new ArrayList<String>()
    final List<String> flagSources = new ArrayList<String>()
    Long expectedTotal
    Long ceilingTotal
    boolean ceilingUnbounded

    void add(String id, Severity severity, String title, String detail, String fix) {
        findings.add(new Finding(id: id, severity: severity, title: title, detail: detail, fix: fix))
    }

    void assume(String text) {
        if (!assumptions.contains(text)) {
            assumptions.add(text)
        }
    }

    Severity worst() {
        Severity worst = null
        for (Finding f : findings) {
            if (worst == null || f.severity.ordinal() < worst.ordinal()) {
                worst = f.severity
            }
        }
        return worst
    }

    Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>()
        m.put('workload', workload)
        m.put('jdk', jdk.toString())
        Map<String, Object> p = new LinkedHashMap<String, Object>()
        p.put('containerAware', plan.containerAware)
        p.put('memorySeenBytes', plan.physMem)
        p.put('memorySource', plan.physSource)
        p.put('cpus', plan.cpus)
        p.put('cpuSource', plan.cpuSource)
        p.put('gc', plan.gc)
        p.put('gcSource', plan.gcSource)
        p.put('maxHeapBytes', plan.maxHeap)
        p.put('maxHeapSource', plan.heapSource)
        p.put('compressedOops', plan.compressedOops)
        p.put('threadStackBytes', plan.threadStack)
        p.put('parallelGcThreads', plan.parallelGcThreads)
        p.put('concGcThreads', plan.concGcThreads)
        p.put('compilerThreads', plan.compilerThreads)
        p.put('maxMetaspaceBytes', plan.metaspaceMax)
        p.put('reservedCodeCacheBytes', plan.codeCacheMax)
        p.put('maxDirectMemoryBytes', plan.directMax)
        m.put('jvm', p)
        m.put('memoryLimitBytes', memLimit)
        m.put('memoryRequestBytes', memRequest)
        m.put('expectedTotalBytes', expectedTotal)
        m.put('ceilingTotalBytes', ceilingTotal)
        m.put('ceilingUnbounded', ceilingUnbounded)
        List<Map<String, Object>> lines = new ArrayList<Map<String, Object>>()
        for (BudgetLine line : budget) {
            lines.add(line.toMap())
        }
        m.put('budget', lines)
        List<Map<String, Object>> fs = new ArrayList<Map<String, Object>>()
        for (Finding f : findings) {
            fs.add(f.toMap())
        }
        m.put('findings', fs)
        m.put('recommendations', recommendations)
        m.put('assumptions', assumptions)
        m.put('flagSources', flagSources)
        return m
    }
}

@CompileStatic
class Ergonomics {
    static final long DEFAULT_MAX_HEAP = ((96L * Units.MIB * 13L).intdiv(10L)).intdiv(8L) * 8L
    static final long DEFAULT_MAX_RAM = 128L * Units.GIB
    static final long HEAP_BASE_MIN_ADDRESS = 2L * Units.GIB
    static final long COMPRESSED_OOPS_LIMIT = 32L * Units.GIB - 32L * Units.MIB
    static final long SERVER_CLASS_MEMORY = 2L * Units.GIB - 256L * Units.MIB
    static final long HEAP_ALIGNMENT = 2L * Units.MIB
    static final double DEFAULT_MAX_RAM_PERCENTAGE = 25.0d
    static final double DEFAULT_MIN_RAM_PERCENTAGE = 50.0d
    static final long CODE_CACHE_TIERED = 240L * Units.MIB
    static final long CODE_CACHE_NON_TIERED = 48L * Units.MIB
    static final int NODE_CPUS_ASSUMED = 16
    static final int JVM_SERVICE_THREADS = 12

    static double percentage(JvmFlags flags, String pctFlag, String fractionFlag, double fallback) {
        Double p = flags.dbl(pctFlag)
        if (p != null) {
            return p.doubleValue()
        }
        Long fraction = flags.num(fractionFlag)
        if (fraction != null && fraction.longValue() > 0L) {
            return 100.0d / fraction.longValue()
        }
        return fallback
    }

    static boolean overridesCoopLimit(JvmFlags flags) {
        for (String name : ['MaxRAMPercentage', 'MaxRAMFraction', 'MinRAMPercentage', 'MinRAMFraction',
                            'InitialRAMPercentage', 'InitialRAMFraction', 'MaxRAM']) {
            if (flags.isSet(name)) {
                return true
            }
        }
        return false
    }

    static void sizeHeap(JvmFlags flags, Long osMemory, JvmPlan plan) {
        Long explicit = flags.num('MaxHeapSize')
        if (explicit != null) {
            plan.maxHeap = explicit
            plan.heapSource = flags.where('MaxHeapSize')
            if (flags.off('UseCompressedOops') || explicit.longValue() > COMPRESSED_OOPS_LIMIT) {
                plan.compressedOops = false
            }
            return
        }
        Long maxRam = flags.num('MaxRAM')
        boolean override = overridesCoopLimit(flags)
        Long phys
        if (maxRam != null) {
            phys = maxRam
        } else if (osMemory == null) {
            phys = null
        } else if (override) {
            phys = osMemory
        } else {
            phys = Math.min(osMemory.longValue(), DEFAULT_MAX_RAM)
        }
        if (phys == null) {
            plan.maxHeap = null
            plan.heapSource = 'unknown: the JVM sizes the heap from node memory and node memory was not given'
            return
        }
        double maxPct = percentage(flags, 'MaxRAMPercentage', 'MaxRAMFraction', DEFAULT_MAX_RAM_PERCENTAGE)
        double minPct = percentage(flags, 'MinRAMPercentage', 'MinRAMFraction', DEFAULT_MIN_RAM_PERCENTAGE)
        long reasonableMax = (long) (phys.longValue() * maxPct / 100.0d)
        long reasonableMin = (long) (phys.longValue() * minPct / 100.0d)
        String how
        if (reasonableMin < DEFAULT_MAX_HEAP) {
            reasonableMax = reasonableMin
            how = String.format(Locale.ROOT, 'MinRAMPercentage %.1f%% of %s, the small memory rule',
                minPct, Units.fmt(phys))
        } else if (reasonableMax < DEFAULT_MAX_HEAP) {
            reasonableMax = DEFAULT_MAX_HEAP
            how = String.format(Locale.ROOT, 'built in floor of %s, because %.1f%% of %s is smaller',
                Units.fmt(DEFAULT_MAX_HEAP), maxPct, Units.fmt(phys))
        } else {
            how = String.format(Locale.ROOT, '%.1f%% of %s, %s', maxPct, Units.fmt(phys),
                flags.isSet('MaxRAMPercentage') ? flags.where('MaxRAMPercentage') :
                    flags.isSet('MaxRAMFraction') ? flags.where('MaxRAMFraction') : 'default MaxRAMPercentage')
        }
        if (flags.off('UseCompressedOops')) {
            plan.compressedOops = false
        } else {
            long maxCoopHeap = COMPRESSED_OOPS_LIMIT
            if (HEAP_BASE_MIN_ADDRESS + DEFAULT_MAX_HEAP < maxCoopHeap) {
                maxCoopHeap -= HEAP_BASE_MIN_ADDRESS
            }
            if (reasonableMax > maxCoopHeap) {
                if (override && !flags.on('UseCompressedOops')) {
                    plan.compressedOops = false
                } else {
                    reasonableMax = maxCoopHeap
                    how = how + ', clipped to the compressed oops range'
                }
            }
        }
        plan.maxHeap = Units.alignUp(reasonableMax, HEAP_ALIGNMENT)
        plan.heapSource = how
    }

    static int log2(int value) {
        return value <= 1 ? 0 : 31 - Integer.numberOfLeadingZeros(value)
    }

    static int defaultParallelGcThreads(int cpus) {
        return cpus <= 8 ? cpus : 8 + ((cpus - 8) * 5).intdiv(8)
    }

    static int defaultCompilerThreads(int cpus, boolean tiered) {
        int logCpu = log2(cpus)
        if (!tiered) {
            return Math.max(logCpu, 1)
        }
        int logLog = log2(Math.max(logCpu, 1))
        return Math.max((logCpu * logLog * 3).intdiv(2), 2)
    }

    static String explicitGc(JvmFlags flags, JdkVersion jdk) {
        String chosen = null
        for (Map.Entry<String, FlagSetting> e : flags.settings.entrySet()) {
            if (e.value.value != 'true') {
                continue
            }
            switch (e.key) {
                case 'UseSerialGC': chosen = 'Serial'; break
                case 'UseParallelGC': chosen = 'Parallel'; break
                case 'UseParallelOldGC': chosen = 'Parallel'; break
                case 'UseG1GC': chosen = 'G1'; break
                case 'UseZGC': chosen = 'ZGC'; break
                case 'UseShenandoahGC': chosen = 'Shenandoah'; break
                case 'UseEpsilonGC': chosen = 'Epsilon'; break
                case 'UseConcMarkSweepGC':
                    if (jdk.feature < 14) {
                        chosen = 'CMS'
                    }
                    break
                default: break
            }
        }
        return chosen
    }

    static double gcFraction(String gc, JdkVersion jdk, JvmFlags flags) {
        switch (gc) {
            case 'G1':
                return (jdk.feature >= 20 ? 1.0d / 64.0d : 2.0d / 64.0d) + 2.0d / 512.0d +
                    (jdk.feature >= 18 ? 0.01d : 0.03d)
            case 'Parallel':
                return 1.0d / 32.0d + 1.0d / 512.0d
            case 'Serial':
                return 2.0d / 512.0d
            case 'CMS':
                return 1.0d / 64.0d + 2.0d / 512.0d
            case 'ZGC':
                boolean generational = jdk.feature >= 23 ? !flags.off('ZGenerational') : flags.on('ZGenerational')
                return generational ? 0.05d : 0.03d
            case 'Shenandoah':
                return 1.0d / 64.0d + 0.01d
            default:
                return 0.0d
        }
    }

    static JvmPlan plan(Workload w, JvmFlags flags, JdkVersion jdk, Options opts, Report report) {
        JvmPlan plan = new JvmPlan()

        Boolean support = jdk.has(JdkVersion.CONTAINER_SUPPORT_BACKPORTS, JdkVersion.CONTAINER_SUPPORT_MAINLINE)
        Boolean v2 = jdk.has(JdkVersion.CGROUP_V2_BACKPORTS, JdkVersion.CGROUP_V2_MAINLINE)
        plan.containerAware = true
        if (flags.off('UseContainerSupport')) {
            plan.containerAware = false
            plan.awarenessNote = '-XX:-UseContainerSupport turns cgroup detection off'
        } else if (support == Boolean.FALSE) {
            plan.containerAware = false
            plan.awarenessNote = jdk.toString() + ' predates container support (needs 8u191 or JDK 10)'
        } else if (opts.cgroup == 'v2' && v2 == Boolean.FALSE) {
            plan.containerAware = false
            plan.awarenessNote = jdk.toString() + ' cannot read cgroup v2 (needs 8u372, 11.0.16 or JDK 15)'
        } else if (support == null || (opts.cgroup == 'v2' && v2 == null)) {
            report.add('JCM022', Severity.LOW, 'Container support depends on the JDK update release',
                jdk.toString() + ' was given without an update number. Container support arrived in 8u191 and ' +
                    'cgroup v2 support in 8u372 and 11.0.16. On an older build the JVM reads node memory and ' +
                    'every number below is wrong.',
                'Pass the full version, for example --jdk 11.0.22 or --jdk 8u402.')
            report.assume('JDK update release is recent enough to read the ' + opts.cgroup + ' cgroup limits')
        }

        Long osMemory
        if (plan.containerAware && w.memLimit != null) {
            osMemory = opts.nodeMemory == null ? w.memLimit :
                Long.valueOf(Math.min(w.memLimit.longValue(), opts.nodeMemory.longValue()))
            plan.physSource = 'container limit, cgroup ' + opts.cgroup
        } else {
            osMemory = opts.nodeMemory
            plan.physSource = osMemory == null ? 'node memory, not given' : 'node memory'
        }
        Long maxRam = flags.num('MaxRAM')
        if (maxRam != null && !flags.isSet('MaxHeapSize')) {
            plan.physMem = maxRam
            plan.physSource = flags.where('MaxRAM')
        } else {
            plan.physMem = osMemory
        }

        Integer nodeCpus = opts.nodeCpus
        Long apc = flags.num('ActiveProcessorCount')
        Boolean sharesIgnored = jdk.has(JdkVersion.SHARES_IGNORED_BACKPORTS, JdkVersion.SHARES_IGNORED_MAINLINE)
        if (apc != null && apc.longValue() > 0L) {
            plan.cpus = (int) apc.longValue()
            plan.cpuSource = flags.where('ActiveProcessorCount')
        } else if (plan.containerAware && w.cpuLimit != null) {
            int fromLimit = Math.max(1, w.cpuLimit.setScale(0, BigDecimal.ROUND_CEILING).intValue())
            plan.cpus = nodeCpus == null ? fromLimit : Math.min(fromLimit, nodeCpus.intValue())
            plan.cpuSource = 'cpu limit ' + w.cpuLimit.stripTrailingZeros().toPlainString()
        } else {
            int hostCpus
            if (nodeCpus == null) {
                hostCpus = NODE_CPUS_ASSUMED
                report.assume('node has ' + NODE_CPUS_ASSUMED + ' cpus (pass --node-cpus to set the real count)')
            } else {
                hostCpus = nodeCpus.intValue()
            }
            plan.cpus = hostCpus
            plan.cpuSource = 'node cpus'
            if (plan.containerAware && w.cpuRequest != null && sharesIgnored != Boolean.TRUE) {
                long shares = Math.max(2L, (w.cpuRequest * BigDecimal.valueOf(1024L)).longValue())
                if (shares != 1024L) {
                    int fromShares = (int) Math.max(1L, (shares + 1023L).intdiv(1024L))
                    plan.cpus = Math.min(fromShares, hostCpus)
                    plan.cpuSource = 'cpu shares from the cpu request ' +
                        w.cpuRequest.stripTrailingZeros().toPlainString()
                    if (sharesIgnored == null) {
                        report.assume('this ' + jdk.toString() + ' build still derives cpu count from cpu shares ' +
                            '(fixed in 8u352, 11.0.17 and 17.0.5)')
                    }
                }
            }
        }

        sizeHeap(flags, osMemory, plan)

        Long serverMemory = plan.physMem == null ? osMemory : plan.physMem
        if (flags.on('NeverActAsServerClassMachine')) {
            plan.serverClass = false
        } else if (flags.on('AlwaysActAsServerClassMachine')) {
            plan.serverClass = true
        } else {
            plan.serverClass = plan.cpus >= 2 && (serverMemory == null || serverMemory.longValue() >= SERVER_CLASS_MEMORY)
        }
        String explicit = explicitGc(flags, jdk)
        if (explicit != null) {
            plan.gc = explicit
            plan.gcSource = 'explicit flag'
        } else if (plan.serverClass) {
            plan.gc = jdk.feature >= 9 ? 'G1' : 'Parallel'
            plan.gcSource = 'ergonomics, server class machine'
        } else {
            plan.gc = 'Serial'
            plan.gcSource = 'ergonomics, not a server class machine'
        }
        plan.gcFraction = gcFraction(plan.gc, jdk, flags)

        Long pgt = flags.num('ParallelGCThreads')
        int parallel = pgt != null ? (int) pgt.longValue() : defaultParallelGcThreads(plan.cpus)
        Long cgt = flags.num('ConcGCThreads')
        switch (plan.gc) {
            case 'Serial':
            case 'Epsilon':
                plan.parallelGcThreads = 0
                plan.concGcThreads = 0
                plan.refinementThreads = 0
                break
            case 'Parallel':
                plan.parallelGcThreads = parallel
                break
            case 'G1':
                plan.parallelGcThreads = parallel
                plan.concGcThreads = cgt != null ? (int) cgt.longValue() : Math.max(1, (parallel + 2).intdiv(4))
                Long refine = flags.num('G1ConcRefinementThreads')
                plan.refinementThreads = refine != null ? (int) refine.longValue() : parallel
                break
            case 'CMS':
                plan.parallelGcThreads = parallel
                plan.concGcThreads = cgt != null ? (int) cgt.longValue() : Math.max(1, (parallel + 3).intdiv(4))
                break
            case 'ZGC':
                plan.parallelGcThreads = pgt != null ? parallel : Math.max(1, (int) Math.ceil(plan.cpus * 0.6d))
                plan.concGcThreads = cgt != null ? (int) cgt.longValue() : Math.max(1, plan.cpus.intdiv(4))
                break
            default:
                plan.parallelGcThreads = pgt != null ? parallel : Math.max(1, plan.cpus.intdiv(2))
                plan.concGcThreads = cgt != null ? (int) cgt.longValue() : Math.max(1, plan.cpus.intdiv(4))
                break
        }
        boolean tiered = !flags.off('TieredCompilation')
        Long cic = flags.num('CICompilerCount')
        plan.compilerThreads = cic != null ? (int) cic.longValue() : defaultCompilerThreads(plan.cpus, tiered)
        plan.jvmThreads = plan.parallelGcThreads + plan.concGcThreads + plan.refinementThreads +
            plan.compilerThreads + JVM_SERVICE_THREADS

        Long stack = flags.num('ThreadStackSize')
        if (stack != null && stack.longValue() > 0L) {
            plan.threadStack = stack.longValue()
        } else {
            plan.threadStack = opts.arch == 'aarch64' ? 2L * Units.MIB : Units.MIB
        }

        Long metaspace = flags.num('MaxMetaspaceSize')
        plan.metaspaceMax = metaspace
        Long codeCache = flags.num('ReservedCodeCacheSize')
        plan.codeCacheMax = codeCache != null ? codeCache.longValue() :
            (tiered ? CODE_CACHE_TIERED : CODE_CACHE_NON_TIERED)

        Long direct = flags.num('MaxDirectMemorySize')
        if (direct != null && direct.longValue() > 0L) {
            plan.directMax = direct
            plan.directSource = flags.where('MaxDirectMemorySize')
        } else {
            plan.directMax = plan.maxHeap
            plan.directSource = 'defaults to the max heap size'
        }
        return plan
    }
}

@CompileStatic
class Auditor {
    static final double STACK_RESIDENT_FRACTION = 0.125d
    static final long METASPACE_TYPICAL = 128L * Units.MIB
    static final long CODE_CACHE_TYPICAL = 64L * Units.MIB
    static final long BASELINE_FIXED = 40L * Units.MIB
    static final long BASELINE_PER_COMPILER_THREAD = 4L * Units.MIB
    static final int APP_THREADS_ASSUMED = 100
    static final double HEAP_SHARE_HIGH = 0.80d
    static final double HEAP_SHARE_WASTED = 0.30d
    static final double RECOMMENDED_HEAP_SHARE_MAX = 0.75d
    static final long MIN_USEFUL_HEAP = 32L * Units.MIB
    static final long SUSPICIOUS_LIMIT = 16L * Units.MIB
    static final long GLIBC_ARENA_SIZE = 64L * Units.MIB
    static final long UNTRACKED_MIN_GAP = 128L * Units.MIB
    static final double UNTRACKED_GAP_FRACTION = 0.10d
    static final double POOL_NEARLY_FULL = 0.90d
    static final Set<String> SCRIPT_ENV = ['JAVA_OPTS', 'JAVA_OPTIONS', 'JVM_OPTS', 'JAVA_ARGS'] as Set
    static final Set<String> NMT_MAPPED = ['Java Heap', 'Class', 'Metaspace', 'Thread', 'Code', 'GC',
                                           'Other', 'Internal'] as Set

    static JvmFlags collectFlags(Workload w, JdkVersion jdk, Report report) {
        JvmFlags flags = new JvmFlags()
        CommandScan scan = CommandScan.scan(w.command, w.env)

        flags.ingest('env JAVA_TOOL_OPTIONS', JvmFlags.tokenize(w.env.get('JAVA_TOOL_OPTIONS')))
        if (w.env.get('JDK_JAVA_OPTIONS') != null) {
            if (jdk.feature >= 9) {
                flags.ingest('env JDK_JAVA_OPTIONS', JvmFlags.tokenize(w.env.get('JDK_JAVA_OPTIONS')))
            } else {
                report.add('JCM014', Severity.MEDIUM, 'JDK_JAVA_OPTIONS is ignored before JDK 9',
                    'The java launcher only reads JDK_JAVA_OPTIONS from JDK 9 on. On ' + jdk.toString() +
                        ' these flags never reach the JVM: ' + w.env.get('JDK_JAVA_OPTIONS'),
                    'Move the flags to JAVA_TOOL_OPTIONS, which every JDK release reads.')
            }
        }
        for (String name : SCRIPT_ENV) {
            String value = w.env.get(name)
            if (value == null || scan.referencedEnv.contains(name)) {
                continue
            }
            if (scan.javaFound) {
                report.add('JCM014', Severity.MEDIUM, name + ' is set but nothing expands it',
                    'The JVM does not read ' + name + '. Only a launch script can pass it on, and this ' +
                        'container command starts java directly without referencing it. These flags are dead: ' +
                        value,
                    'Rename the variable to JAVA_TOOL_OPTIONS or reference $' + name + ' in the command.')
            } else {
                flags.ingest('env ' + name + ' (assumed expanded by the image entrypoint)', JvmFlags.tokenize(value))
                report.assume(name + ' is expanded by the image entrypoint. The JVM itself never reads it')
            }
        }
        if (scan.entrypointAssumed) {
            report.assume('the image entrypoint is java, because the container args start with a JVM option')
        }
        for (List<String> segment : scan.segments) {
            flags.ingest(segment.get(0), segment.subList(1, segment.size()))
        }
        flags.ingest('env _JAVA_OPTIONS', JvmFlags.tokenize(w.env.get('_JAVA_OPTIONS')))

        for (String opaque : w.opaqueEnv) {
            if (opaque == 'JAVA_TOOL_OPTIONS' || opaque == 'JDK_JAVA_OPTIONS' || opaque == '_JAVA_OPTIONS' ||
                SCRIPT_ENV.contains(opaque)) {
                report.add('JCM023', Severity.INFO, opaque + ' comes from a reference and was not audited',
                    'The value is loaded with valueFrom, so the flags are not visible in the manifest.',
                    'Resolve the ConfigMap or Secret and pass the flags with --flags to audit them.')
            }
        }
        if (!flags.argFiles.isEmpty()) {
            report.add('JCM023', Severity.INFO, 'Argument files were not read',
                'Flags inside ' + flags.argFiles.join(', ') + ' are not visible to this audit.',
                'Inline the memory related flags or pass them with --flags.')
        }
        report.flagSources.addAll(flags.sources)
        return flags
    }

    static Report audit(Workload w, Options opts) {
        Report report = new Report()
        report.workload = w.name
        JdkVersion jdk = w.jdkOverride != null ? w.jdkOverride : opts.jdk
        report.jdk = jdk
        report.memLimit = w.memLimit
        report.memRequest = w.memRequest
        if (w.jdkOverride == null && opts.jdkAssumed) {
            report.assume('JDK ' + jdk.feature + ' (pass --jdk with the real version)')
        }
        if (opts.cgroupAssumed) {
            report.assume('node runs cgroup ' + opts.cgroup + ' (pass --cgroup to change)')
        }

        JvmFlags flags = collectFlags(w, jdk, report)
        JvmPlan plan = Ergonomics.plan(w, flags, jdk, opts, report)
        report.plan = plan

        boolean fatal = startupChecks(flags, jdk, plan, report)
        if (w.memLimit != null && w.memLimit.longValue() < SUSPICIOUS_LIMIT) {
            fatal = true
        }
        configChecks(w, flags, jdk, plan, opts, report)
        if (plan.maxHeap != null && !fatal) {
            buildBudget(w, flags, plan, opts, report)
            budgetChecks(w, flags, plan, opts, report)
        }
        if (opts.nmt != null) {
            nmtChecks(w, plan, opts, report)
        }
        report.findings.sort { Finding a, Finding b ->
            a.severity.ordinal() != b.severity.ordinal() ? a.severity.ordinal() <=> b.severity.ordinal() : a.id <=> b.id
        }
        return report
    }

    static boolean startupChecks(JvmFlags flags, JdkVersion jdk, JvmPlan plan, Report report) {
        boolean fatal = false
        boolean lenient = flags.on('IgnoreUnrecognizedVMOptions')
        for (FlagSetting bad : flags.invalid) {
            fatal = true
            report.add('JCM001', Severity.CRITICAL, 'The JVM will refuse to start: bad value in ' + bad.raw,
                'HotSpot rejects this option from ' + bad.source + ' at startup and exits before running any ' +
                    'code. Sizes take a whole number with an optional k, m, g or t suffix. Percentages are ' +
                    '0 to 100.',
                'Fix the value. Common slips are 2gb, 512mb, 1.5g and a missing number.')
        }
        if (flags.isSet('UseCGroupMemoryLimitForHeap') && jdk.feature >= 11 && !lenient) {
            fatal = true
            report.add('JCM001', Severity.CRITICAL, 'The JVM will refuse to start: UseCGroupMemoryLimitForHeap ' +
                'was removed',
                'This experimental JDK 8 and 9 flag no longer exists on ' + jdk.toString() + '. HotSpot prints ' +
                    '"Unrecognized VM option" and exits. Set by ' + flags.where('UseCGroupMemoryLimitForHeap') + '.',
                'Delete the flag. Container support is on by default. Size the heap with -XX:MaxRAMPercentage.')
        }
        Long xms = flags.num('InitialHeapSize')
        Long xmx = flags.num('MaxHeapSize')
        if (xms != null && xmx != null && xms.longValue() > xmx.longValue()) {
            fatal = true
            report.add('JCM001', Severity.CRITICAL, 'The JVM will refuse to start: initial heap is larger than ' +
                'max heap',
                'Initial heap ' + Units.fmt(xms) + ' (' + flags.where('InitialHeapSize') + ') exceeds max heap ' +
                    Units.fmt(xmx) + ' (' + flags.where('MaxHeapSize') + '). This often happens when two ' +
                    'sources each set one half.',
                'Set both values in one place.')
        }
        if (xmx != null && xmx.longValue() < 2L * Units.MIB) {
            fatal = true
            report.add('JCM001', Severity.CRITICAL, 'The JVM will refuse to start: max heap is too small',
                flags.where('MaxHeapSize') + ' gives ' + Units.fmt(xmx) + '. A missing unit suffix makes the ' +
                    'value bytes.',
                'Add the unit, for example -Xmx512m.')
        }
        return fatal
    }

    static void configChecks(Workload w, JvmFlags flags, JdkVersion jdk, JvmPlan plan, Options opts, Report report) {
        if (w.memLimitRaw != null && w.memLimit != null && w.memLimit.longValue() < SUSPICIOUS_LIMIT) {
            report.add('JCM021', Severity.CRITICAL, 'Memory limit ' + w.memLimitRaw + ' is ' + Units.fmt(w.memLimit),
                'Kubernetes reads a lowercase m suffix as milli units, so 512m means about half a byte, and ' +
                    'a bare number means bytes. No JVM fits in this limit.',
                'Use binary suffixes: 512Mi, 2Gi.')
        }

        if (!plan.containerAware && w.memLimit != null) {
            String sized = plan.maxHeap == null ? 'from node memory' : 'to ' + Units.fmt(plan.maxHeap)
            report.add('JCM002', flags.isSet('MaxHeapSize') ? Severity.MEDIUM : Severity.CRITICAL,
                'The JVM does not see the container memory limit',
                plan.awarenessNote + '. Ergonomics read the node instead of the cgroup, so the default heap is ' +
                    'sized ' + sized + ' while the limit is ' + Units.fmt(w.memLimit) + '. CPU counts come ' +
                    'from the node as well.',
                'Upgrade the JDK or set -Xmx, -XX:ActiveProcessorCount and the GC explicitly.')
        }

        if (w.memLimit == null) {
            String heap = plan.maxHeap == null ? 'a quarter of whatever node it lands on' : Units.fmt(plan.maxHeap)
            report.add('JCM006', flags.isSet('MaxHeapSize') ? Severity.MEDIUM : Severity.HIGH,
                'No memory limit on the container',
                'Without a limit the JVM sizes itself from node memory, so the max heap is ' + heap + ' and ' +
                    'changes with the node type. The container is the first candidate for the kernel OOM ' +
                    'killer when the node runs short.',
                'Set resources.limits.memory, then size the heap as a share of it.')
        }

        if (flags.isSet('MaxHeapSize')) {
            for (String dead : ['MaxRAMPercentage', 'MaxRAMFraction', 'MinRAMPercentage', 'MaxRAM']) {
                if (flags.isSet(dead)) {
                    report.add('JCM013', Severity.MEDIUM, dead + ' has no effect because the max heap is explicit',
                        flags.where('MaxHeapSize') + ' wins over ' + flags.where(dead) + '. The heap stays at ' +
                            Units.fmt(plan.maxHeap) + ' whatever the container limit becomes.',
                        'Keep one of the two. Percentages follow the limit, -Xmx does not.')
                }
            }
        } else if (flags.isSet('MaxRAM') && w.memLimit != null && plan.containerAware &&
            flags.num('MaxRAM').longValue() > w.memLimit.longValue()) {
            report.add('JCM015', Severity.HIGH, 'MaxRAM overrides the container limit',
                flags.where('MaxRAM') + ' tells the JVM it has ' + Units.fmt(flags.num('MaxRAM')) + ' while the ' +
                    'limit is ' + Units.fmt(w.memLimit) + '. The heap is a percentage of MaxRAM, not of the limit.',
                'Remove MaxRAM and let the JVM read the cgroup.')
        }

        for (FlagSetting old : flags.shadowed) {
            FlagSetting winner = flags.setting(old.name)
            if (winner == null || winner.source == old.source) {
                continue
            }
            report.add('JCM013', Severity.LOW, old.name + ' is set twice with different values',
                old.raw + ' from ' + old.source + ' is overridden by ' + winner.raw + ' from ' + winner.source +
                    '. HotSpot reads JAVA_TOOL_OPTIONS first, then JDK_JAVA_OPTIONS, then the command line, ' +
                    'then _JAVA_OPTIONS, and the last value wins.',
                'Remove the losing setting so the manifest says what actually runs.')
        }

        if (plan.gc == 'Serial' && Ergonomics.explicitGc(flags, jdk) == null) {
            List<String> why = new ArrayList<String>()
            if (plan.cpus < 2) {
                why.add('it sees ' + plan.cpus + ' cpu (' + plan.cpuSource + ')')
            }
            if (plan.physMem != null && plan.physMem.longValue() < Ergonomics.SERVER_CLASS_MEMORY) {
                why.add('it sees ' + Units.fmt(plan.physMem) + ' of memory, under the 1792 MiB server class line')
            }
            report.add('JCM009', Severity.MEDIUM, 'Ergonomics silently pick the Serial collector',
                'The JVM does not treat this container as a server class machine because ' + why.join(' and ') +
                    '. Serial GC stops every application thread and collects on one thread, which shows up ' +
                    'as long pauses under load.',
                'Choose the collector on purpose: -XX:+UseG1GC or -XX:+UseParallelGC, or -XX:+UseSerialGC ' +
                    'if a single threaded collector is what you want.')
        }

        if (flags.on('UseConcMarkSweepGC') && jdk.feature >= 14) {
            report.add('JCM020', Severity.MEDIUM, 'UseConcMarkSweepGC is ignored on ' + jdk.toString(),
                'CMS was removed in JDK 14. The flag only prints a warning and the JVM falls back to ' + plan.gc +
                    ' (' + plan.gcSource + ').',
                'Remove the flag and pick G1, ZGC or Shenandoah.')
        }
        for (String perm : ['MaxPermSize', 'PermSize']) {
            if (flags.isSet(perm) && jdk.feature >= 8) {
                report.add('JCM020', Severity.LOW, perm + ' does nothing since JDK 8',
                    'PermGen was replaced by metaspace. ' + flags.where(perm) + ' is ignored by older releases ' +
                        'and rejected by newer ones. Either way it does not cap class metadata.',
                    'Remove it. Use -XX:MaxMetaspaceSize if you want a cap.')
            }
        }
        for (String fraction : ['MaxRAMFraction', 'MinRAMFraction', 'InitialRAMFraction']) {
            if (flags.isSet(fraction) && jdk.feature >= 10) {
                report.add('JCM020', Severity.LOW, fraction + ' is deprecated',
                    flags.where(fraction) + ' only allows whole divisors, so the heap can be 100%, 50%, 33% or ' +
                        '25% of memory and nothing in between.',
                    'Use the Percentage form, for example -XX:MaxRAMPercentage=70.')
            }
        }

        if (plan.containerAware && w.cpuLimit == null && !flags.isSet('ActiveProcessorCount')) {
            report.add('JCM011', Severity.MEDIUM, 'No cpu limit: thread pools are sized from ' + plan.cpuSource,
                'The JVM sees ' + plan.cpus + ' cpus and starts up to ' + plan.parallelGcThreads + ' parallel GC ' +
                    'threads, ' + plan.concGcThreads + ' concurrent GC threads and ' + plan.compilerThreads +
                    ' JIT compiler threads. ForkJoinPool, Netty and most frameworks size their pools from the ' +
                    'same number. The count changes with the node type and with the JDK release.',
                'Set -XX:ActiveProcessorCount to the cpu count the service is meant to use.')
        }

        if (opts.libc == 'glibc' && w.env.get('MALLOC_ARENA_MAX') == null && plan.cpus >= 4) {
            long arenas = 8L * plan.cpus
            report.add('JCM012', Severity.LOW, 'glibc may create up to ' + arenas + ' malloc arenas',
                'glibc allows 8 arenas per visible cpu and each can hold up to ' + Units.fmt(GLIBC_ARENA_SIZE) +
                    '. Native allocations from JIT, GC, zip and JNI code spread across them and the freed ' +
                    'space is rarely returned. This is the usual source of RSS that no JVM flag accounts for.',
                'Set MALLOC_ARENA_MAX=2 in the container env, or run on musl or jemalloc. Pass --libc musl if ' +
                    'the image is Alpine.')
        }

        if (!flags.on('ExitOnOutOfMemoryError') && !flags.on('CrashOnOutOfMemoryError') &&
            !flags.isSet('OnOutOfMemoryError')) {
            report.add('JCM019', Severity.LOW, 'A Java heap OutOfMemoryError will not restart the container',
                'When the heap fills up the JVM throws OutOfMemoryError in whichever thread asked last. The ' +
                    'process usually survives with dead worker threads while probes keep passing.',
                'Add -XX:+ExitOnOutOfMemoryError so the orchestrator restarts it. Add ' +
                    '-XX:+HeapDumpOnOutOfMemoryError with a path on a real volume if you want the evidence.')
        }

        if (!plan.compressedOops && plan.maxHeap != null && plan.maxHeap.longValue() < 48L * Units.GIB) {
            report.add('JCM016', Severity.LOW, 'Heap of ' + Units.fmt(plan.maxHeap) + ' loses compressed oops',
                'Past roughly 32 GiB every object reference grows from 4 to 8 bytes. A heap between 32 and ' +
                    'about 48 GiB typically holds no more live data than a 31 GiB heap.',
                'Cap the heap at 31g or go well above 48g.')
        }
    }

    static void buildBudget(Workload w, JvmFlags flags, JvmPlan plan, Options opts, Report report) {
        NmtSummary nmt = opts.nmt
        long heap = plan.maxHeap.longValue()
        report.budget.add(new BudgetLine(component: 'Java heap', expected: heap, ceiling: plan.maxHeap,
            basis: 'max heap: ' + plan.heapSource))

        long gcModel = (long) (heap * plan.gcFraction)
        Long gcMeasured = nmt == null ? null : nmt.committed('GC')
        long gcExpected = gcMeasured == null ? gcModel : Math.max(gcMeasured.longValue(), gcModel)
        report.budget.add(new BudgetLine(component: 'GC structures', expected: gcExpected, ceiling: gcExpected,
            basis: (gcMeasured == null ? 'estimate for ' + plan.gc : 'larger of NMT GC committed and the ' +
                plan.gc + ' estimate') + String.format(Locale.ROOT, ', %.1f%% of heap', plan.gcFraction * 100.0d)))

        Long metaMeasured = nmt == null ? null : nmt.committed('Metaspace', 'Class')
        long metaExpected
        String metaBasis
        if (metaMeasured != null) {
            metaExpected = metaMeasured.longValue()
            metaBasis = 'NMT Metaspace and Class committed'
        } else if (opts.metaspaceUsed != null) {
            metaExpected = opts.metaspaceUsed.longValue()
            metaBasis = 'given with --metaspace'
        } else {
            metaExpected = plan.metaspaceMax == null ? METASPACE_TYPICAL :
                Math.min(METASPACE_TYPICAL, plan.metaspaceMax.longValue())
            metaBasis = 'assumed typical service'
            report.assume('metaspace settles near ' + Units.fmt(metaExpected) + ' (pass --metaspace or --nmt)')
        }
        report.budget.add(new BudgetLine(component: 'Metaspace', expected: metaExpected, ceiling: plan.metaspaceMax,
            basis: metaBasis + ', cap ' + (plan.metaspaceMax == null ? 'not set' : flags.where('MaxMetaspaceSize'))))

        Long codeMeasured = nmt == null ? null : nmt.committed('Code')
        long codeExpected
        String codeBasis
        if (codeMeasured != null) {
            codeExpected = codeMeasured.longValue()
            codeBasis = 'NMT Code committed'
        } else if (opts.codeCacheUsed != null) {
            codeExpected = opts.codeCacheUsed.longValue()
            codeBasis = 'given with --code-cache'
        } else {
            codeExpected = Math.min(CODE_CACHE_TYPICAL, plan.codeCacheMax)
            codeBasis = 'assumed typical service'
        }
        report.budget.add(new BudgetLine(component: 'Code cache', expected: codeExpected,
            ceiling: Long.valueOf(Math.max(plan.codeCacheMax, codeExpected)),
            basis: codeBasis + ', cap ' + flags.where('ReservedCodeCacheSize')))

        int threads
        String threadBasis
        if (nmt != null && nmt.threads != null) {
            threads = nmt.threads.intValue()
            threadBasis = threads + ' threads from NMT'
        } else {
            int app
            if (opts.appThreads != null) {
                app = opts.appThreads.intValue()
            } else {
                app = APP_THREADS_ASSUMED
                report.assume(APP_THREADS_ASSUMED + ' application threads (pass --threads or --nmt)')
            }
            threads = app + plan.jvmThreads
            threadBasis = app + ' application and ' + plan.jvmThreads + ' JVM threads'
        }
        long stackCeiling = threads * plan.threadStack
        Long stackMeasured = nmt == null ? null : nmt.committed('Thread')
        long stackExpected = stackMeasured != null ? stackMeasured.longValue() :
            (long) (stackCeiling * STACK_RESIDENT_FRACTION)
        report.budget.add(new BudgetLine(component: 'Thread stacks', expected: stackExpected,
            ceiling: Long.valueOf(Math.max(stackCeiling, stackExpected)),
            basis: threadBasis + ' x ' + Units.fmt(plan.threadStack) + ' stack, ' +
                (stackMeasured != null ? 'NMT committed' : 'about an eighth resident')))

        Long directMeasured = nmt == null ? null : nmt.committed('Other')
        long directExpected
        String directBasis
        if (opts.directUsed != null) {
            directExpected = opts.directUsed.longValue()
            directBasis = 'given with --direct'
        } else if (directMeasured != null) {
            directExpected = directMeasured.longValue()
            directBasis = 'NMT Other committed'
        } else {
            directExpected = 0L
            directBasis = 'not measured, counted as zero'
            report.assume('direct buffer use is zero (pass --direct or --nmt, Netty and NIO heavy services ' +
                'use a lot)')
        }
        report.budget.add(new BudgetLine(component: 'Direct buffers', expected: directExpected,
            ceiling: Long.valueOf(Math.max(plan.directMax.longValue(), directExpected)),
            basis: directBasis + ', cap ' + plan.directSource))

        long baseExpected
        String baseBasis
        if (nmt != null) {
            baseExpected = nmt.committedExcept(NMT_MAPPED)
            Long internal = nmt.committed('Internal')
            if (internal != null) {
                baseExpected += internal.longValue()
            }
            baseBasis = 'NMT: symbols, compiler, arenas, class sharing and the rest'
        } else if (opts.baseline != null) {
            baseExpected = opts.baseline.longValue()
            baseBasis = 'given with --baseline'
        } else {
            baseExpected = BASELINE_FIXED + plan.compilerThreads * BASELINE_PER_COMPILER_THREAD
            baseBasis = 'estimate: symbols, strings, class sharing and ' + plan.compilerThreads +
                ' JIT compiler arenas'
        }
        report.budget.add(new BudgetLine(component: 'JVM baseline', expected: baseExpected,
            ceiling: Long.valueOf(baseExpected), basis: baseBasis))

        if (w.tmpfsBounded > 0L || w.tmpfsUnbounded > 0) {
            report.budget.add(new BudgetLine(component: 'tmpfs volumes', expected: 0L,
                ceiling: w.tmpfsUnbounded > 0 ? null : Long.valueOf(w.tmpfsBounded),
                basis: 'memory backed emptyDir, usage not known'))
        }

        long expected = 0L
        long ceiling = 0L
        boolean unbounded = false
        for (BudgetLine line : report.budget) {
            expected += line.expected
            if (line.ceiling == null) {
                unbounded = true
                ceiling += line.expected
            } else {
                ceiling += line.ceiling.longValue()
            }
        }
        report.expectedTotal = expected
        report.ceilingTotal = ceiling
        report.ceilingUnbounded = unbounded
    }

    static BudgetLine line(Report report, String component) {
        for (BudgetLine l : report.budget) {
            if (l.component == component) {
                return l
            }
        }
        return null
    }

    static void budgetChecks(Workload w, JvmFlags flags, JvmPlan plan, Options opts, Report report) {
        long heap = plan.maxHeap.longValue()
        long expected = report.expectedTotal.longValue()
        long nonHeap = expected - heap
        Long limit = w.memLimit

        if (limit != null) {
            long lim = limit.longValue()
            long target = (long) (lim * (1.0d - opts.headroom))
            if (heap >= lim) {
                report.add('JCM003', Severity.CRITICAL, 'Max heap ' + Units.fmt(heap) + ' does not fit in the ' +
                    Units.fmt(lim) + ' limit',
                    'The heap alone (' + plan.heapSource + ') reaches the limit before metaspace, code cache, ' +
                        'thread stacks and GC structures are counted. The kernel kills the container with ' +
                        'exit code 137 as soon as the heap fills. No OutOfMemoryError is thrown and no heap ' +
                        'dump is written.',
                    'See the recommendation below.')
            } else if (expected > lim) {
                report.add('JCM003', Severity.CRITICAL, 'Expected memory ' + Units.fmt(expected) + ' exceeds the ' +
                    Units.fmt(lim) + ' limit',
                    'Heap ' + Units.fmt(heap) + ' plus ' + Units.fmt(nonHeap) + ' of non heap memory is ' +
                        Units.pct(expected / (double) lim) + ' of the limit. The container gets OOMKilled ' +
                        '(exit code 137) once the heap has grown to its max, which a loaded service reaches ' +
                        'within hours.',
                    'See the recommendation below.')
            } else if (expected > target) {
                report.add('JCM003', Severity.HIGH, 'Expected memory ' + Units.fmt(expected) + ' leaves under ' +
                    Units.pct(opts.headroom) + ' headroom',
                    'Heap ' + Units.fmt(heap) + ' plus ' + Units.fmt(nonHeap) + ' of non heap memory is ' +
                        Units.pct(expected / (double) lim) + ' of the ' + Units.fmt(lim) + ' limit. A burst of ' +
                        'threads, a JIT compile spike or page cache pressure is enough to cross it.',
                    'See the recommendation below.')
            }
            if (heap < lim && heap / (double) lim >= HEAP_SHARE_HIGH) {
                report.add('JCM005', Severity.HIGH, 'Heap takes ' + Units.pct(heap / (double) lim) + ' of the limit',
                    'Only ' + Units.fmt(lim - heap) + ' is left for everything that is not heap. This audit ' +
                        'expects ' + Units.fmt(nonHeap) + ' there. Heap shares above 75 to 80% only work for ' +
                        'very large containers.',
                    'Lower the heap share or raise the limit.')
            }
            if (!report.ceilingUnbounded && report.ceilingTotal.longValue() > lim && expected <= lim) {
                report.add('JCM004', Severity.MEDIUM, 'Configured ceilings add up to ' +
                    Units.fmt(report.ceilingTotal) + ', the limit is ' + Units.fmt(lim),
                    'Every pool is bounded, but together they are allowed to use ' +
                        Units.pct(report.ceilingTotal.longValue() / (double) lim) + ' of the limit. Nothing in ' +
                        'the JVM stops it from getting there.',
                    'Shrink the largest ceilings in the budget table. Direct memory and code cache are the ' +
                        'usual candidates.')
            }
            if (!flags.isSet('MaxHeapSize') && !flags.isSet('MaxRAMPercentage') && !flags.isSet('MaxRAMFraction') &&
                plan.containerAware && lim >= Units.GIB && heap / (double) lim <= HEAP_SHARE_WASTED) {
                report.add('JCM010', Severity.LOW, 'Default heap uses ' + Units.pct(heap / (double) lim) +
                    ' of the limit',
                    'No heap flag is set, so the JVM takes ' + plan.heapSource + '. The expected total is ' +
                        Units.fmt(expected) + ' and the other ' + Units.fmt(lim - expected) + ' is paid for ' +
                        'and never used.',
                    'See the recommendation below.')
            }
            BudgetLine direct = line(report, 'Direct buffers')
            if (!flags.isSet('MaxDirectMemorySize') && direct != null && heap + heap > lim) {
                report.add('JCM008', Severity.MEDIUM, 'Direct memory may grow to ' + Units.fmt(plan.directMax),
                    'MaxDirectMemorySize is not set, so NIO direct buffers are capped at the max heap size. ' +
                        'Heap plus direct memory alone can reach ' + Units.fmt(heap + heap) + ' against a ' +
                        Units.fmt(lim) + ' limit. Netty, gRPC, Kafka clients and file channels all allocate ' +
                        'direct buffers.',
                    'Set -XX:MaxDirectMemorySize to what the service needs so a leak fails as a Java error.')
            }
            if (w.tmpfsUnbounded > 0) {
                report.add('JCM018', Severity.HIGH, 'Memory backed emptyDir without a sizeLimit',
                    'Files written to a medium: Memory volume are charged to the container memory cgroup. ' +
                        'With no sizeLimit the volume can fill the whole ' + Units.fmt(lim) + ' limit and get ' +
                        'the JVM killed.',
                    'Set emptyDir.sizeLimit and leave that much room under the limit.')
            } else if (w.tmpfsBounded > 0L) {
                report.add('JCM018', expected + w.tmpfsBounded > lim ? Severity.HIGH : Severity.MEDIUM,
                    'Memory backed emptyDir can take ' + Units.fmt(w.tmpfsBounded) + ' of the limit',
                    'Files written to a medium: Memory volume are charged to the container memory cgroup. ' +
                        'Expected JVM memory plus a full volume is ' + Units.fmt(expected + w.tmpfsBounded) +
                        ' against a ' + Units.fmt(lim) + ' limit.',
                    'Count the sizeLimit as part of the memory budget.')
            }
            recommend(w, flags, plan, opts, report)
        }

        if (plan.metaspaceMax == null) {
            report.add('JCM007', Severity.LOW, 'Metaspace has no cap',
                'MaxMetaspaceSize is not set. A classloader leak, heavy proxy generation or repeated script ' +
                    'compilation grows metaspace until the container limit kills the process without a Java ' +
                    'error to point at the cause.',
                'Set -XX:MaxMetaspaceSize to about twice the steady state so a leak fails as ' +
                    'OutOfMemoryError: Metaspace.')
        }

        if (w.memRequest != null && (limit == null || w.memRequest.longValue() < limit.longValue()) &&
            w.memRequest.longValue() < expected) {
            report.add('JCM017', Severity.MEDIUM, 'Memory request ' + Units.fmt(w.memRequest) + ' is below the ' +
                'expected ' + Units.fmt(expected),
                'The scheduler packs nodes by request. This JVM is expected to hold ' + Units.fmt(expected) +
                    ', so the node is overcommitted by ' + Units.fmt(expected - w.memRequest.longValue()) +
                    ' per replica. Under node pressure, pods using more than their request are evicted first.',
                'Set the request to the expected usage, or equal to the limit for a JVM with a fixed heap.')
        }
    }

    static void recommend(Workload w, JvmFlags flags, JvmPlan plan, Options opts, Report report) {
        long lim = w.memLimit.longValue()
        long heap = plan.maxHeap.longValue()
        long expected = report.expectedTotal.longValue()
        BudgetLine gcLine = line(report, 'GC structures')
        long fixed = expected - heap - gcLine.expected
        long target = (long) (lim * (1.0d - opts.headroom))
        long fitHeap = (long) ((target - fixed) / (1.0d + plan.gcFraction))
        boolean capped = false
        long shareCap = (long) (lim * RECOMMENDED_HEAP_SHARE_MAX)
        if (fitHeap > shareCap) {
            fitHeap = shareCap
            capped = true
        }
        fitHeap = fitHeap - (fitHeap % Ergonomics.HEAP_ALIGNMENT)
        long needLimit = (long) Math.ceil(expected / (1.0d - opts.headroom))

        if (fitHeap < MIN_USEFUL_HEAP) {
            report.recommendations.add('No heap size fits: non heap memory alone is ' + Units.fmt(fixed) +
                ' against a ' + Units.fmt(lim) + ' limit. Raise the limit to at least ' +
                Units.fmt(Units.alignUp(needLimit, Units.MIB)) + ' for the current heap, or cut threads, ' +
                'metaspace and code cache first.')
            return
        }
        boolean viaPercentage = plan.containerAware && plan.physMem != null && !flags.isSet('MaxRAM') &&
            fitHeap >= Ergonomics.DEFAULT_MAX_HEAP &&
            (long) (plan.physMem.longValue() * Ergonomics.DEFAULT_MIN_RAM_PERCENTAGE / 100.0d) >=
            Ergonomics.DEFAULT_MAX_HEAP
        String setting
        if (viaPercentage) {
            double pct = Math.floor(fitHeap * 1000.0d / plan.physMem.longValue()) / 10.0d
            setting = String.format(Locale.ROOT, '-XX:MaxRAMPercentage=%.1f', pct)
        } else {
            setting = '-Xmx' + fitHeap.intdiv(Units.MIB) + 'm'
        }
        String verb = fitHeap >= heap ? 'can grow to' : 'must shrink to'
        report.recommendations.add('Largest heap that keeps ' + Units.pct(opts.headroom) + ' headroom under the ' +
            Units.fmt(lim) + ' limit: ' + Units.fmt(fitHeap) + ' (' + setting + '). The heap ' + verb +
            ' that from ' + Units.fmt(heap) + '.' + (capped ? ' The suggestion stops at ' +
            Units.pct(RECOMMENDED_HEAP_SHARE_MAX) + ' of the limit because the non heap numbers are estimates.' : ''))
        if (fitHeap < heap) {
            report.recommendations.add('To keep the current ' + Units.fmt(heap) + ' heap instead, raise the ' +
                'memory limit to at least ' + Units.fmt(Units.alignUp(needLimit, Units.MIB)) + '.')
        }
        if (!viaPercentage && plan.containerAware && fitHeap < Ergonomics.DEFAULT_MAX_HEAP) {
            report.recommendations.add('Use -Xmx here, not a percentage. Below a computed heap of ' +
                Units.fmt(Ergonomics.DEFAULT_MAX_HEAP) + ' HotSpot swaps MaxRAMPercentage for its small memory ' +
                'rules and the percentage you set is not the one applied.')
        }
    }

    static void nmtChecks(Workload w, JvmPlan plan, Options opts, Report report) {
        NmtSummary nmt = opts.nmt
        Long meta = nmt.committed('Metaspace', 'Class')
        if (meta != null && plan.metaspaceMax != null &&
            meta.longValue() >= plan.metaspaceMax.longValue() * POOL_NEARLY_FULL) {
            report.add('JCM030', Severity.HIGH, 'Metaspace is ' +
                Units.pct(meta.longValue() / (double) plan.metaspaceMax.longValue()) + ' full',
                'NMT shows ' + Units.fmt(meta) + ' committed against a ' + Units.fmt(plan.metaspaceMax) +
                    ' cap. The next deploy with a few more classes ends in OutOfMemoryError: Metaspace.',
                'Raise MaxMetaspaceSize or look for a classloader leak if the number keeps climbing.')
        }
        Long code = nmt.committed('Code')
        if (code != null && code.longValue() >= plan.codeCacheMax * POOL_NEARLY_FULL) {
            report.add('JCM031', Severity.MEDIUM, 'Code cache is ' +
                Units.pct(code.longValue() / (double) plan.codeCacheMax) + ' full',
                'NMT shows ' + Units.fmt(code) + ' committed against ' + Units.fmt(plan.codeCacheMax) +
                    ' reserved. When the code cache fills, the JIT stops compiling and throughput drops ' +
                    'without any error.',
                'Raise -XX:ReservedCodeCacheSize and count the increase in the memory budget.')
        }
        Long heapReserved = nmt.reserved('Java Heap')
        if (heapReserved != null && plan.maxHeap != null &&
            Math.abs(heapReserved.longValue() - plan.maxHeap.longValue()) > Math.max(64L * Units.MIB,
            (long) (plan.maxHeap.longValue() * 0.05d))) {
            report.add('JCM033', Severity.MEDIUM, 'NMT heap reservation does not match the audited flags',
                'The running JVM reserved ' + Units.fmt(heapReserved) + ' of heap, the flags given here work ' +
                    'out to ' + Units.fmt(plan.maxHeap) + '. The NMT file comes from a JVM with different ' +
                    'flags, a different limit or a different JDK.',
                'Audit the flags the process really runs with: jcmd <pid> VM.command_line.')
        }
        if (opts.rss != null) {
            long gap = opts.rss.longValue() - nmt.totalCommitted.longValue()
            long threshold = Math.max(UNTRACKED_MIN_GAP, (long) (opts.rss.longValue() * UNTRACKED_GAP_FRACTION))
            if (gap > threshold) {
                report.add('JCM032', Severity.HIGH, Units.fmt(gap) + ' of resident memory is invisible to the JVM',
                    'RSS is ' + Units.fmt(opts.rss) + ' but NMT only accounts for ' + Units.fmt(nmt.totalCommitted) +
                        ' committed. The rest is malloc arena fragmentation, JNI or native library allocations, ' +
                        'or memory mapped files. No JVM flag caps it.',
                    'Try MALLOC_ARENA_MAX=2 or jemalloc first. If the gap keeps growing, profile native ' +
                        'allocations with jemalloc profiling or async-profiler in native memory mode.')
            }
            if (w.memLimit != null && opts.rss.longValue() > w.memLimit.longValue() * (1.0d - opts.headroom)) {
                report.add('JCM034', Severity.HIGH, 'Measured RSS is ' +
                    Units.pct(opts.rss.longValue() / (double) w.memLimit.longValue()) + ' of the limit',
                    'The process already holds ' + Units.fmt(opts.rss) + ' of a ' + Units.fmt(w.memLimit) +
                        ' limit.',
                    'Raise the limit or shrink the heap before the next traffic peak does it for you.')
            }
        }
    }
}

@CompileStatic
class KubernetesReader {
    static final Set<String> JVM_ENV = ['JAVA_TOOL_OPTIONS', 'JDK_JAVA_OPTIONS', '_JAVA_OPTIONS', 'JAVA_OPTS',
                                        'JAVA_OPTIONS', 'JVM_OPTS', 'JAVA_ARGS', 'JAVA_HOME', 'JAVA_VERSION'] as Set
    int skipped = 0
    final List<String> problems = new ArrayList<String>()

    @CompileDynamic
    List<Workload> read(Object root, boolean allContainers) {
        List<Workload> out = []
        List docs = []
        if (root instanceof List) {
            docs.addAll(root)
        } else if (root instanceof Map && root.items instanceof List) {
            docs.addAll(root.items)
        } else if (root instanceof Map) {
            docs.add(root)
        } else {
            throw new AuditExit(Cli.EXIT_INPUT, 'Kubernetes input must be a JSON object or list, as printed by ' +
                'kubectl get <kinds> -o json')
        }
        for (Object doc : docs) {
            if (!(doc instanceof Map)) {
                continue
            }
            Map podSpec = podSpecOf(doc)
            if (podSpec == null) {
                continue
            }
            String ns = doc.metadata?.namespace ?: 'default'
            String owner = "${ns}/${doc.kind}/${doc.metadata?.name ?: '?'}"
            Map<String, Object> memoryVolumes = [:]
            for (Object v : (podSpec.volumes ?: [])) {
                if (v instanceof Map && v.emptyDir instanceof Map && v.emptyDir.medium == 'Memory') {
                    memoryVolumes[v.name as String] = v.emptyDir.sizeLimit
                }
            }
            for (Object c : (podSpec.containers ?: [])) {
                if (!(c instanceof Map)) {
                    continue
                }
                Workload w = container(owner, c, memoryVolumes)
                if (allContainers || looksLikeJvm(w)) {
                    out.add(w)
                } else {
                    skipped++
                }
            }
        }
        return out
    }

    @CompileDynamic
    static Map podSpecOf(Map doc) {
        switch (doc.kind) {
            case 'Pod': return doc.spec instanceof Map ? doc.spec : null
            case 'CronJob': return doc.spec?.jobTemplate?.spec?.template?.spec
            case 'Deployment':
            case 'StatefulSet':
            case 'DaemonSet':
            case 'ReplicaSet':
            case 'ReplicationController':
            case 'Job':
            case 'Rollout':
                return doc.spec?.template?.spec
            default: return null
        }
    }

    @CompileDynamic
    Workload container(String owner, Map c, Map<String, Object> memoryVolumes) {
        Workload w = new Workload()
        w.name = owner + '/' + (c.name ?: '?')
        Map limits = c.resources?.limits instanceof Map ? c.resources.limits : [:]
        Map requests = c.resources?.requests instanceof Map ? c.resources.requests : [:]
        if (limits.memory != null) {
            w.memLimitRaw = limits.memory.toString()
            w.memLimit = Units.parseBytes(w.memLimitRaw)
            if (w.memLimit == null) {
                problems.add(w.name + ': cannot parse memory limit "' + w.memLimitRaw + '"')
            }
        }
        if (requests.memory != null) {
            w.memRequest = Units.parseBytes(requests.memory.toString())
        } else if (w.memLimit != null) {
            w.memRequest = w.memLimit
        }
        if (limits.cpu != null) {
            w.cpuLimit = Units.parseQuantity(limits.cpu.toString())
        }
        if (requests.cpu != null) {
            w.cpuRequest = Units.parseQuantity(requests.cpu.toString())
        } else if (w.cpuLimit != null) {
            w.cpuRequest = w.cpuLimit
        }
        for (Object e : (c.env ?: [])) {
            if (!(e instanceof Map) || e.name == null) {
                continue
            }
            if (e.value != null) {
                w.env[e.name.toString()] = e.value.toString()
            } else if (e.valueFrom != null) {
                w.opaqueEnv.add(e.name.toString())
            }
        }
        for (Object part : (c.command ?: [])) {
            w.command.add(part.toString())
        }
        for (Object part : (c.args ?: [])) {
            w.command.add(part.toString())
        }
        for (Object m : (c.volumeMounts ?: [])) {
            if (!(m instanceof Map) || !memoryVolumes.containsKey(m.name as String)) {
                continue
            }
            Object sizeLimit = memoryVolumes[m.name as String]
            Long bytes = sizeLimit == null ? null : Units.parseBytes(sizeLimit.toString())
            if (bytes == null) {
                w.tmpfsUnbounded++
            } else {
                w.tmpfsBounded += bytes
            }
        }
        if (w.env['JAVA_VERSION'] != null) {
            w.jdkOverride = JdkVersion.parse(w.env['JAVA_VERSION'])
        }
        return w
    }

    static boolean looksLikeJvm(Workload w) {
        for (String key : w.env.keySet()) {
            if (JVM_ENV.contains(key)) {
                return true
            }
        }
        for (String key : w.opaqueEnv) {
            if (JVM_ENV.contains(key)) {
                return true
            }
        }
        for (String part : w.command) {
            if (part == 'java' || part.endsWith('/java') || part =~ /(^|[\s\/])java\s/ || part =~ /\.jar(\s|$)/ ||
                part.startsWith('-Xmx') || part.startsWith('-XX:')) {
                return true
            }
        }
        return false
    }
}

@CompileStatic
class Renderer {
    static String text(List<Report> reports, int skipped, List<String> problems, Severity failOn) {
        StringBuilder sb = new StringBuilder()
        int failing = 0
        for (Report r : reports) {
            JvmPlan p = r.plan
            sb.append('== ').append(r.workload).append(' ==\n')
            sb.append('JVM view     ').append(r.jdk.toString()).append(', memory ')
                .append(p.physMem == null ? 'unknown' : Units.fmt(p.physMem)).append(' (').append(p.physSource)
                .append('), cpus ').append(p.cpus).append(' (').append(p.cpuSource).append(')\n')
            sb.append('Ergonomics   ').append(p.gc).append(' GC (').append(p.gcSource).append('), max heap ')
                .append(p.maxHeap == null ? 'unknown' : Units.fmt(p.maxHeap)).append(', stack ')
                .append(Units.fmt(p.threadStack)).append(', GC threads ')
                .append(p.parallelGcThreads + p.concGcThreads + p.refinementThreads).append(', JIT threads ')
                .append(p.compilerThreads).append(p.compressedOops ? '' : ', compressed oops off').append('\n')
            if (!r.flagSources.isEmpty()) {
                sb.append('Flags from   ').append(r.flagSources.join('; ')).append('\n')
            }
            if (!r.budget.isEmpty()) {
                sb.append('\n').append(String.format(Locale.ROOT, '  %-16s %12s %12s  %s%n', 'Budget', 'expected',
                    'ceiling', 'basis'))
                for (BudgetLine line : r.budget) {
                    sb.append(String.format(Locale.ROOT, '  %-16s %12s %12s  %s%n', line.component,
                        Units.fmt(line.expected), Units.fmt(line.ceiling), line.basis))
                }
                sb.append(String.format(Locale.ROOT, '  %-16s %12s %12s%n', 'Total', Units.fmt(r.expectedTotal),
                    r.ceilingUnbounded ? 'unbounded' : Units.fmt(r.ceilingTotal)))
                if (r.memLimit != null) {
                    sb.append(String.format(Locale.ROOT, '  %-16s %12s %12s  expected is %s of the limit%n', 'Limit',
                        Units.fmt(r.memLimit), '',
                        Units.pct(r.expectedTotal.longValue() / (double) r.memLimit.longValue())))
                }
            }
            sb.append('\n')
            if (r.findings.isEmpty()) {
                sb.append('  No findings.\n')
            }
            for (Finding f : r.findings) {
                sb.append('  [').append(f.severity.name()).append('] ').append(f.id).append(' ').append(f.title)
                    .append('\n')
                sb.append(wrap(f.detail, '      ')).append(wrap('Fix: ' + f.fix, '      '))
            }
            if (!r.recommendations.isEmpty()) {
                sb.append('\n  Recommendation\n')
                for (String rec : r.recommendations) {
                    sb.append(wrap(rec, '    - ', '      '))
                }
            }
            if (!r.assumptions.isEmpty()) {
                sb.append('\n  Assumptions\n')
                for (String a : r.assumptions) {
                    sb.append(wrap(a, '    - ', '      '))
                }
            }
            sb.append('\n')
            Severity worst = r.worst()
            if (failOn != null && worst != null && worst.ordinal() <= failOn.ordinal()) {
                failing++
            }
        }
        for (String problem : problems) {
            sb.append('warning: ').append(problem).append('\n')
        }
        sb.append('Audited ').append(reports.size()).append(' JVM container').append(reports.size() == 1 ? '' : 's')
        if (skipped > 0) {
            sb.append(', skipped ').append(skipped).append(' that do not look like a JVM (use --all-containers)')
        }
        sb.append('. ').append(failing).append(' at or above the fail threshold')
            .append(failOn == null ? ' (gate off)' : ' (' + failOn.name() + ')').append('.\n')
        return sb.toString()
    }

    static String wrap(String text, String indent) {
        return wrap(text, indent, indent)
    }

    static String wrap(String text, String first, String rest) {
        StringBuilder out = new StringBuilder()
        StringBuilder line = new StringBuilder(first)
        boolean empty = true
        for (String word : text.split(' ')) {
            if (!empty && line.length() + 1 + word.length() > 100) {
                out.append(line).append('\n')
                line = new StringBuilder(rest)
                empty = true
            }
            if (!empty) {
                line.append(' ')
            }
            line.append(word)
            empty = false
        }
        out.append(line).append('\n')
        return out.toString()
    }

    static String json(List<Report> reports, int skipped, List<String> problems, Severity failOn, int exitCode) {
        Map<String, Object> root = new LinkedHashMap<String, Object>()
        root.put('tool', 'JvmContainerMemoryAuditor')
        root.put('version', Cli.VERSION)
        root.put('failOn', failOn == null ? 'never' : failOn.name())
        root.put('exitCode', exitCode)
        root.put('skippedContainers', skipped)
        root.put('inputProblems', problems)
        List<Map<String, Object>> list = new ArrayList<Map<String, Object>>()
        for (Report r : reports) {
            list.add(r.toMap())
        }
        root.put('workloads', list)
        return JsonOutput.prettyPrint(JsonOutput.toJson(root)) + '\n'
    }
}

@CompileStatic
class SelfTest {
    int failed = 0
    int passed = 0
    final PrintStream out

    SelfTest(PrintStream out) {
        this.out = out
    }

    void check(String name, Object expected, Object actual) {
        if (expected == actual) {
            passed++
        } else {
            failed++
            out.println('FAIL ' + name + ': expected ' + expected + ' but got ' + actual)
        }
    }

    static Options options(String jdk) {
        Options o = new Options()
        o.jdk = JdkVersion.parse(jdk)
        o.jdkAssumed = false
        o.cgroupAssumed = false
        o.nodeCpus = 64
        o.nodeMemory = 512L * Units.GIB
        return o
    }

    static Workload workload(String limit, String cpu, String toolOptions) {
        Workload w = new Workload()
        w.name = 'self-test'
        if (limit != null) {
            w.memLimitRaw = limit
            w.memLimit = Units.parseBytes(limit)
            w.memRequest = w.memLimit
        }
        if (cpu != null) {
            w.cpuLimit = Units.parseQuantity(cpu)
            w.cpuRequest = w.cpuLimit
        }
        if (toolOptions != null) {
            w.env.put('JAVA_TOOL_OPTIONS', toolOptions)
        }
        return w
    }

    static boolean has(Report r, String id, Severity severity) {
        for (Finding f : r.findings) {
            if (f.id == id && (severity == null || f.severity == severity)) {
                return true
            }
        }
        return false
    }

    int run() {
        check('quantity Gi', 1073741824L, Units.parseBytes('1Gi'))
        check('quantity decimal M', 129000000L, Units.parseBytes('129M'))
        check('quantity exponent', 129000000L, Units.parseBytes('129e6'))
        check('quantity milli rounds up', 1L, Units.parseBytes('512m'))
        check('quantity fraction', 1610612736L, Units.parseBytes('1.5Gi'))
        check('quantity garbage', null, Units.parseBytes('1GiB'))
        check('cpu milli', new BigDecimal('0.5'), Units.parseQuantity('500m').stripTrailingZeros())
        check('jvm size', 536870912L, Units.parseJvmSize('512m'))
        check('jvm size bad', null, Units.parseJvmSize('2gb'))
        check('jvm size fractional', null, Units.parseJvmSize('1.5g'))

        check('version 8u', 372, JdkVersion.parse('8u372-b07').update)
        check('version legacy', 191, JdkVersion.parse('1.8.0_191').update)
        check('version modern', 16, JdkVersion.parse('jdk-11.0.16.1+1').update)
        check('version bare', null, JdkVersion.parse('17').update)
        check('cgroup v2 on 11.0.15', Boolean.FALSE,
            JdkVersion.parse('11.0.15').has(JdkVersion.CGROUP_V2_BACKPORTS, JdkVersion.CGROUP_V2_MAINLINE))
        check('cgroup v2 on 13', Boolean.FALSE,
            JdkVersion.parse('13.0.2').has(JdkVersion.CGROUP_V2_BACKPORTS, JdkVersion.CGROUP_V2_MAINLINE))

        check('tokenize quotes', ['-Dx=a b', '-Xmx1g'], JvmFlags.tokenize(' "-Dx=a b"  -Xmx1g '))
        check('default heap constant', 130862280L, Ergonomics.DEFAULT_MAX_HEAP)
        check('gc threads 16 cpus', 13, Ergonomics.defaultParallelGcThreads(16))
        check('jit threads 8 cpus', 4, Ergonomics.defaultCompilerThreads(8, true))
        check('jit threads 2 cpus', 2, Ergonomics.defaultCompilerThreads(2, true))

        Report r = Auditor.audit(workload('256Mi', '2', null), options('21.0.2'))
        check('256Mi heap floor', 132120576L, r.plan.maxHeap)
        check('256Mi serial', 'Serial', r.plan.gc)
        check('256Mi serial finding', true, has(r, 'JCM009', Severity.MEDIUM))

        r = Auditor.audit(workload('200Mi', '2', null), options('21.0.2'))
        check('200Mi small memory rule', 104857600L, r.plan.maxHeap)

        r = Auditor.audit(workload('4Gi', '2', null), options('21.0.2'))
        check('4Gi quarter', 1073741824L, r.plan.maxHeap)
        check('4Gi g1', 'G1', r.plan.gc)
        check('4Gi wasted', true, has(r, 'JCM010', Severity.LOW))
        check('4Gi direct defaults to heap', 1073741824L, r.plan.directMax)

        r = Auditor.audit(workload('4Gi', '1', null), options('21.0.2'))
        check('one cpu serial', 'Serial', r.plan.gc)

        r = Auditor.audit(workload('4Gi', '2', null), options('8u402'))
        check('jdk 8 parallel', 'Parallel', r.plan.gc)

        r = Auditor.audit(workload(null, null, null), options('21.0.2'))
        check('node default heap clipped for compressed oops', 32178700288L, r.plan.maxHeap)
        check('no limit finding', true, has(r, 'JCM006', Severity.HIGH))
        check('node cpus', 64, r.plan.cpus)

        r = Auditor.audit(workload('2Gi', '2', '-XX:MaxRAMPercentage=75'), options('21.0.2'))
        check('75 percent', 1610612736L, r.plan.maxHeap)

        r = Auditor.audit(workload('2Gi', '2', '-XX:MaxRAMPercentage=95.0'), options('21.0.2'))
        check('95 percent is critical', true, has(r, 'JCM003', Severity.CRITICAL))
        check('95 percent recommends', true, !r.recommendations.isEmpty())

        r = Auditor.audit(workload('64Gi', '8', '-XX:MaxRAMPercentage=80'), options('21.0.2'))
        check('80 percent of 64Gi drops compressed oops', false, r.plan.compressedOops)
        check('80 percent of 64Gi heap', Units.alignUp((long) (64L * Units.GIB * 0.8d), 2L * Units.MIB),
            r.plan.maxHeap)

        r = Auditor.audit(workload('2Gi', '2', '-XX:MaxRAMPercentage=75 -Xmx3g'), options('21.0.2'))
        check('xmx wins', 3221225472L, r.plan.maxHeap)
        check('dead percentage', true, has(r, 'JCM013', Severity.MEDIUM))
        check('xmx over limit', true, has(r, 'JCM003', Severity.CRITICAL))

        r = Auditor.audit(workload('2Gi', '2', '-Xmx2gb'), options('21.0.2'))
        check('bad size is fatal', true, has(r, 'JCM001', Severity.CRITICAL))

        r = Auditor.audit(workload('2Gi', '2', '-XX:+UseCGroupMemoryLimitForHeap'), options('17.0.9'))
        check('removed flag is fatal', true, has(r, 'JCM001', Severity.CRITICAL))

        Options v2 = options('11.0.15')
        v2.cgroup = 'v2'
        r = Auditor.audit(workload('2Gi', '2', null), v2)
        check('11.0.15 on cgroup v2 is blind', false, r.plan.containerAware)
        check('blind finding', true, has(r, 'JCM002', Severity.CRITICAL))
        check('blind heap comes from node', 32178700288L, r.plan.maxHeap)

        Options old = options('11.0.10')
        old.cgroup = 'v1'
        Workload shares = workload('4Gi', null, null)
        shares.cpuRequest = new BigDecimal('0.5')
        r = Auditor.audit(shares, old)
        check('cpu shares give one cpu', 1, r.plan.cpus)
        check('cpu shares serial', 'Serial', r.plan.gc)
        Workload sharesNew = workload('4Gi', null, null)
        sharesNew.cpuRequest = new BigDecimal('0.5')
        r = Auditor.audit(sharesNew, options('21.0.2'))
        check('shares ignored on 21', 64, r.plan.cpus)
        check('no cpu limit finding', true, has(r, 'JCM011', Severity.MEDIUM))

        Workload scripted = workload('2Gi', '2', null)
        scripted.env.put('JAVA_OPTS', '-Xmx1g')
        scripted.command.addAll(['java', '-XX:+UseG1GC', '-jar', 'app.jar', '-Xmx9g'])
        r = Auditor.audit(scripted, options('21.0.2'))
        check('dead JAVA_OPTS', true, has(r, 'JCM014', Severity.MEDIUM))
        check('dead JAVA_OPTS not applied', 536870912L, r.plan.maxHeap)

        Workload shell = workload('2Gi', '2', '-Xmx256m')
        shell.env.put('JAVA_OPTS', '-Xmx1g -Xss512k')
        shell.command.addAll(['sh', '-c', 'exec java $JAVA_OPTS -jar /app.jar'])
        r = Auditor.audit(shell, options('21.0.2'))
        check('shell expansion applies JAVA_OPTS', 1073741824L, r.plan.maxHeap)
        check('shell expansion stack', 524288L, r.plan.threadStack)
        check('override reported', true, has(r, 'JCM013', Severity.LOW))

        String sample = '''Native Memory Tracking:

Total: reserved=3023425KB, committed=1422865KB

-                 Java Heap (reserved=1048576KB, committed=1048576KB)
                            (mmap: reserved=1048576KB, committed=1048576KB)

-                     Class (reserved=1048993KB, committed=18337KB)
-                    Thread (reserved=259073KB, committed=28557KB)
                            (thread #251)
                            (stack: reserved=258048KB, committed=27532KB)
-                      Code (reserved=253450KB, committed=71226KB)
-                        GC (reserved=95614KB, committed=95614KB)
-                  Compiler (reserved=1104KB, committed=1104KB)
-                  Internal (reserved=2540KB, committed=2540KB)
-                     Other (reserved=40960KB, committed=40960KB)
-                    Symbol (reserved=21730KB, committed=21730KB)
-                 Metaspace (reserved=131912KB, committed=130748KB)
'''
        NmtSummary nmt = NmtSummary.parse(sample)
        check('nmt total', 1422865L * 1024L, nmt.totalCommitted)
        check('nmt threads', 251, nmt.threads)
        check('nmt metaspace and class', (18337L + 130748L) * 1024L, nmt.committed('Metaspace', 'Class'))
        Options measured = options('21.0.2')
        measured.nmt = nmt
        measured.rss = 1900L * Units.MIB
        r = Auditor.audit(workload('2Gi', '2', '-Xmx1g -XX:MaxMetaspaceSize=160m'), measured)
        check('nmt metaspace nearly full', true, has(r, 'JCM030', Severity.HIGH))
        check('nmt untracked gap', true, has(r, 'JCM032', Severity.HIGH))
        check('nmt threads in budget', true, Auditor.line(r, 'Thread stacks').basis.startsWith('251 threads'))

        KubernetesReader reader = new KubernetesReader()
        Object manifest = new JsonSlurper().parseText('''{"kind":"List","items":[{"kind":"Deployment",
            "metadata":{"name":"api","namespace":"shop"},"spec":{"template":{"spec":{
            "volumes":[{"name":"scratch","emptyDir":{"medium":"Memory"}}],
            "containers":[{"name":"app","resources":{"limits":{"memory":"1Gi","cpu":"500m"}},
            "env":[{"name":"JAVA_TOOL_OPTIONS","value":"-XX:MaxRAMPercentage=80"}],
            "volumeMounts":[{"name":"scratch","mountPath":"/tmp"}]},
            {"name":"proxy","resources":{"limits":{"memory":"64Mi"}}}]}}}}]}''')
        List<Workload> found = reader.read(manifest, false)
        check('k8s finds the jvm container', 1, found.size())
        check('k8s skips the sidecar', 1, reader.skipped)
        check('k8s name', 'shop/Deployment/api/app', found.get(0).name)
        r = Auditor.audit(found.get(0), options('21.0.2'))
        check('k8s half cpu is one cpu', 1, r.plan.cpus)
        check('k8s tmpfs finding', true, has(r, 'JCM018', Severity.HIGH))
        check('k8s heap share finding', true, has(r, 'JCM005', Severity.HIGH))

        out.println('self-test: ' + passed + ' passed, ' + failed + ' failed')
        return failed == 0 ? Cli.EXIT_OK : Cli.EXIT_FINDINGS
    }
}

@CompileStatic
class Cli {
    static final String VERSION = '1.0.0'
    static final int EXIT_OK = 0
    static final int EXIT_FINDINGS = 1
    static final int EXIT_USAGE = 2
    static final int EXIT_INPUT = 3

    static final String USAGE = '''JvmContainerMemoryAuditor ''' + VERSION + '''

Predicts how a HotSpot JVM sizes itself inside a container and whether it fits the memory limit.

Audit one container:
  groovy JvmContainerMemoryAuditor.groovy --limit 2Gi --cpu-limit 2 --jdk 21.0.2 \\
      --flags "-XX:MaxRAMPercentage=75 -Xss512k" --threads 250

Audit every JVM container in a cluster export:
  kubectl get deploy,sts,ds,cronjob -A -o json | groovy JvmContainerMemoryAuditor.groovy --k8s -

Workload (single container mode):
  --limit <qty>          memory limit, Kubernetes quantity (2Gi, 512Mi)
  --request <qty>        memory request, defaults to the limit
  --cpu-limit <qty>      cpu limit (2, 500m)
  --cpu-request <qty>    cpu request, defaults to the cpu limit
  --flags "<flags>"      JVM flags on the java command line
  --env NAME=VALUE       container env var, repeatable (JAVA_TOOL_OPTIONS, JDK_JAVA_OPTIONS,
                         _JAVA_OPTIONS, JAVA_OPTS, MALLOC_ARENA_MAX)
  --tmpfs <qty>          memory backed emptyDir sizeLimit mounted in the container
  --name <text>          label for the report

Workloads (Kubernetes mode):
  --k8s <file|->         JSON from kubectl get ... -o json (List, Pod, Deployment, StatefulSet,
                         DaemonSet, ReplicaSet, Job, CronJob, Rollout)
  --all-containers       audit containers that do not look like a JVM as well

Environment:
  --jdk <version>        21.0.2, 17, 11.0.16, 8u372 (default 21)
  --cgroup v1|v2         cgroup version on the nodes (default v2)
  --node-memory <qty>    node memory, used when the JVM cannot see or has no limit
  --node-cpus <n>        node cpu count, used when there is no cpu limit
  --arch x86_64|aarch64  default thread stack is 1 MiB or 2 MiB
  --libc glibc|musl      musl turns the malloc arena finding off

Measured or expected usage (replaces the built in assumptions):
  --threads <n>          application thread count
  --metaspace <qty>      steady state metaspace
  --direct <qty>         direct buffer usage
  --code-cache <qty>     code cache usage
  --baseline <qty>       other JVM native memory
  --nmt <file|->         output of jcmd <pid> VM.native_memory summary
  --rss <qty>            resident set size of the process, compared against NMT

Output:
  --headroom <percent>   free share of the limit to keep (default 10)
  --format text|json     default text
  --out <file>           write the report to a file
  --fail-on <severity>   critical, high, medium, low, info or never (default high)
  --self-test            run the built in checks and exit
  --version, --help

Exit codes: 0 clean, 1 findings at or above --fail-on, 2 usage error, 3 unreadable input.
'''

    final PrintStream out
    final PrintStream err

    Cli(PrintStream out, PrintStream err) {
        this.out = out
        this.err = err
    }

    static Long bytesArg(String flag, String value) {
        Long bytes = Units.parseBytes(value)
        if (bytes == null) {
            throw new AuditExit(EXIT_USAGE, flag + ' needs a Kubernetes quantity such as 512Mi or 2Gi, got "' +
                value + '"')
        }
        if (bytes.longValue() < Units.KIB && flag != '--limit' && flag != '--request') {
            throw new AuditExit(EXIT_USAGE, flag + ' ' + value + ' is under 1 KiB. A lowercase m suffix means ' +
                'milli in Kubernetes quantities. Use Mi.')
        }
        return bytes
    }

    static int intArg(String flag, String value, int min, int max) {
        if (!(value ==~ /\d{1,7}/)) {
            throw new AuditExit(EXIT_USAGE, flag + ' needs a whole number, got "' + value + '"')
        }
        int n = Integer.parseInt(value)
        if (n < min || n > max) {
            throw new AuditExit(EXIT_USAGE, flag + ' must be between ' + min + ' and ' + max)
        }
        return n
    }

    static String readInput(String path) {
        try {
            if (path == '-') {
                return new String(System.in.readAllBytes(), StandardCharsets.UTF_8)
            }
            return new String(Files.readAllBytes(Paths.get(path)), StandardCharsets.UTF_8)
        } catch (java.nio.file.NoSuchFileException e) {
            throw new AuditExit(EXIT_INPUT, 'cannot read ' + path + ': no such file')
        } catch (IOException e) {
            throw new AuditExit(EXIT_INPUT, 'cannot read ' + path + ': ' + e.class.simpleName + ' ' + e.message)
        }
    }

    int run(String[] args) {
        try {
            return execute(args)
        } catch (AuditExit e) {
            err.println('error: ' + e.message)
            if (e.code == EXIT_USAGE) {
                err.println('Run with --help for usage.')
            }
            return e.code
        }
    }

    int execute(String[] args) {
        Options opts = new Options()
        Workload single = new Workload()
        single.name = 'container'
        boolean singleUsed = false
        String k8sPath = null
        String nmtPath = null
        String format = 'text'
        String outPath = null
        String flagText = null
        Severity failOn = Severity.HIGH
        String jdkText = null

        int i = 0
        while (i < args.length) {
            String a = args[i]
            String value = null
            int eq = a.indexOf('=')
            if (a.startsWith('--') && eq > 0 && a != '--env') {
                value = a.substring(eq + 1)
                a = a.substring(0, eq)
            }
            if (a in ['--help', '-h']) {
                out.print(USAGE)
                return EXIT_OK
            }
            if (a == '--version') {
                out.println(VERSION)
                return EXIT_OK
            }
            if (a == '--self-test') {
                return new SelfTest(out).run()
            }
            if (a == '--all-containers') {
                opts.allContainers = true
                i++
                continue
            }
            if (value == null) {
                if (i + 1 >= args.length) {
                    throw new AuditExit(EXIT_USAGE, (a.startsWith('--') ? a + ' needs a value' :
                        'unexpected argument "' + a + '"'))
                }
                value = args[i + 1]
                i++
            }
            i++
            switch (a) {
                case '--limit':
                    single.memLimitRaw = value
                    single.memLimit = bytesArg(a, value)
                    singleUsed = true
                    break
                case '--request':
                    single.memRequest = bytesArg(a, value)
                    singleUsed = true
                    break
                case '--cpu-limit':
                case '--cpu-request':
                    BigDecimal cpu = Units.parseQuantity(value)
                    if (cpu == null || cpu.signum() <= 0) {
                        throw new AuditExit(EXIT_USAGE, a + ' needs a cpu quantity such as 2 or 500m')
                    }
                    if (a == '--cpu-limit') {
                        single.cpuLimit = cpu
                    } else {
                        single.cpuRequest = cpu
                    }
                    singleUsed = true
                    break
                case '--flags':
                    flagText = flagText == null ? value : flagText + ' ' + value
                    singleUsed = true
                    break
                case '--env':
                    int split = value.indexOf('=')
                    if (split <= 0) {
                        throw new AuditExit(EXIT_USAGE, '--env needs NAME=VALUE')
                    }
                    single.env.put(value.substring(0, split), value.substring(split + 1))
                    singleUsed = true
                    break
                case '--tmpfs':
                    single.tmpfsBounded += bytesArg(a, value).longValue()
                    singleUsed = true
                    break
                case '--name':
                    single.name = value
                    break
                case '--k8s':
                    k8sPath = value
                    break
                case '--jdk':
                    jdkText = value
                    break
                case '--cgroup':
                    if (!(value in ['v1', 'v2'])) {
                        throw new AuditExit(EXIT_USAGE, '--cgroup must be v1 or v2')
                    }
                    opts.cgroup = value
                    opts.cgroupAssumed = false
                    break
                case '--node-memory':
                    opts.nodeMemory = bytesArg(a, value)
                    break
                case '--node-cpus':
                    opts.nodeCpus = intArg(a, value, 1, 4096)
                    break
                case '--arch':
                    if (!(value in ['x86_64', 'aarch64'])) {
                        throw new AuditExit(EXIT_USAGE, '--arch must be x86_64 or aarch64')
                    }
                    opts.arch = value
                    break
                case '--libc':
                    if (!(value in ['glibc', 'musl'])) {
                        throw new AuditExit(EXIT_USAGE, '--libc must be glibc or musl')
                    }
                    opts.libc = value
                    break
                case '--threads':
                    opts.appThreads = intArg(a, value, 0, 1000000)
                    break
                case '--metaspace':
                    opts.metaspaceUsed = bytesArg(a, value)
                    break
                case '--direct':
                    opts.directUsed = bytesArg(a, value)
                    break
                case '--code-cache':
                    opts.codeCacheUsed = bytesArg(a, value)
                    break
                case '--baseline':
                    opts.baseline = bytesArg(a, value)
                    break
                case '--nmt':
                    nmtPath = value
                    break
                case '--rss':
                    opts.rss = bytesArg(a, value)
                    break
                case '--headroom':
                    if (!(value ==~ /\d{1,2}(\.\d+)?/)) {
                        throw new AuditExit(EXIT_USAGE, '--headroom needs a percentage from 0 to 50')
                    }
                    double h = Double.parseDouble(value)
                    if (h > 50.0d) {
                        throw new AuditExit(EXIT_USAGE, '--headroom needs a percentage from 0 to 50')
                    }
                    opts.headroom = h / 100.0d
                    break
                case '--format':
                    if (!(value in ['text', 'json'])) {
                        throw new AuditExit(EXIT_USAGE, '--format must be text or json')
                    }
                    format = value
                    break
                case '--out':
                    outPath = value
                    break
                case '--fail-on':
                    if (value.equalsIgnoreCase('never')) {
                        failOn = null
                    } else {
                        failOn = Severity.parse(value)
                        if (failOn == null) {
                            throw new AuditExit(EXIT_USAGE, '--fail-on must be critical, high, medium, low, ' +
                                'info or never')
                        }
                    }
                    break
                default:
                    throw new AuditExit(EXIT_USAGE, 'unknown option ' + a)
            }
        }

        if (jdkText != null) {
            opts.jdk = JdkVersion.parse(jdkText)
            if (opts.jdk == null) {
                throw new AuditExit(EXIT_USAGE, 'cannot parse --jdk "' + jdkText + '". Examples: 21.0.2, 17, 8u372')
            }
            opts.jdkAssumed = false
        } else {
            opts.jdk = new JdkVersion(21, null, '21')
        }
        if (k8sPath != null && singleUsed) {
            throw new AuditExit(EXIT_USAGE, '--k8s cannot be combined with --limit, --request, --cpu-limit, ' +
                '--cpu-request, --flags, --env or --tmpfs')
        }
        if (k8sPath == null && !singleUsed) {
            throw new AuditExit(EXIT_USAGE, 'nothing to audit: give --k8s or at least --limit')
        }
        if (k8sPath == '-' && nmtPath == '-') {
            throw new AuditExit(EXIT_USAGE, 'only one of --k8s and --nmt can read standard input')
        }
        if (nmtPath != null) {
            if (k8sPath != null) {
                throw new AuditExit(EXIT_USAGE, '--nmt describes one process and only works in single ' +
                    'container mode')
            }
            opts.nmt = NmtSummary.parse(readInput(nmtPath))
        }
        if (opts.rss != null && opts.nmt == null) {
            throw new AuditExit(EXIT_USAGE, '--rss is compared against NMT, add --nmt')
        }

        List<Workload> workloads = new ArrayList<Workload>()
        KubernetesReader reader = new KubernetesReader()
        if (k8sPath != null) {
            String text = readInput(k8sPath)
            Object root
            try {
                root = new JsonSlurper().parseText(text)
            } catch (Exception e) {
                throw new AuditExit(EXIT_INPUT, 'cannot parse ' + k8sPath + ' as JSON (' +
                    e.message?.readLines()?.first() + '). YAML is not read: use kubectl get -o json or ' +
                    'kubectl create --dry-run=client -o json -f file.yaml')
            }
            workloads.addAll(reader.read(root, opts.allContainers))
            if (workloads.isEmpty()) {
                throw new AuditExit(EXIT_INPUT, 'no JVM containers found in ' + k8sPath + ' (' + reader.skipped +
                    ' other containers skipped). A gate that audits nothing must not pass. Use ' +
                    '--all-containers if the images hide their java command.')
            }
        } else {
            if (single.memRequest == null) {
                single.memRequest = single.memLimit
            }
            if (single.cpuRequest == null) {
                single.cpuRequest = single.cpuLimit
            }
            single.command.add('java')
            single.command.addAll(JvmFlags.tokenize(flagText))
            workloads.add(single)
        }

        List<Report> reports = new ArrayList<Report>()
        int exit = EXIT_OK
        for (Workload w : workloads) {
            Report r = Auditor.audit(w, opts)
            reports.add(r)
            Severity worst = r.worst()
            if (failOn != null && worst != null && worst.ordinal() <= failOn.ordinal()) {
                exit = EXIT_FINDINGS
            }
        }
        String rendered = format == 'json' ? Renderer.json(reports, reader.skipped, reader.problems, failOn, exit) :
            Renderer.text(reports, reader.skipped, reader.problems, failOn)
        if (outPath != null) {
            try {
                Files.write(Paths.get(outPath), rendered.getBytes(StandardCharsets.UTF_8))
            } catch (IOException e) {
                throw new AuditExit(EXIT_INPUT, 'cannot write ' + outPath + ': ' + e.message)
            }
        } else {
            out.print(rendered)
            out.flush()
        }
        return exit
    }
}

System.exit(new Cli(System.out, System.err).run(args as String[]))
