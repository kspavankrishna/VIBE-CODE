import java.io.{BufferedInputStream, BufferedReader, IOException, InputStream, InputStreamReader, SequenceInputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.Locale
import java.util.zip.GZIPInputStream
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

final class BadInput(message: String) extends Exception(message)

// ---------------------------------------------------------------- JSON

/** Parsed JSON as plain values: Map, Vector, String, Long, Double, Boolean or null. */
final class JsonLine(text: String, skipKeys: Set[String]) {
  private var at = 0

  def parse(): Any = {
    val value = read(0)
    blanks()
    if (at != text.length) fail("trailing characters")
    value
  }

  private def fail(why: String): Nothing = throw new BadInput(s"$why at column ${at + 1}")

  private def blanks(): Unit =
    while (at < text.length && { val c = text.charAt(at); c == ' ' || c == '\t' || c == '\n' || c == '\r' }) at += 1

  private def expect(c: Char): Unit = {
    blanks()
    if (at >= text.length || text.charAt(at) != c) fail(s"expected '$c'")
    at += 1
  }

  private def peek(): Char = {
    blanks()
    if (at >= text.length) fail("unexpected end of line")
    text.charAt(at)
  }

  private def read(depth: Int): Any = {
    if (depth > JsonLine.MaxDepth) fail("nesting too deep")
    peek() match {
      case '{' => readObject(depth)
      case '[' => readArray(depth)
      case '"' => readString()
      case 't' => word("true", true)
      case 'f' => word("false", false)
      case 'n' => word("null", null)
      case _   => readNumber()
    }
  }

  private def word(expected: String, value: Any): Any = {
    if (!text.startsWith(expected, at)) fail("unknown literal")
    at += expected.length
    value
  }

  private def readObject(depth: Int): Map[String, Any] = {
    at += 1
    val out = Map.newBuilder[String, Any]
    if (peek() == '}') { at += 1; return Map.empty }
    var more = true
    while (more) {
      if (peek() != '"') fail("expected a key")
      val key = readString()
      expect(':')
      if (skipKeys.contains(key)) skipValue() else out += key -> read(depth + 1)
      if (peek() == ',') at += 1 else { expect('}'); more = false }
    }
    out.result()
  }

  private def readArray(depth: Int): Vector[Any] = {
    at += 1
    if (peek() == ']') { at += 1; return Vector.empty }
    val out = Vector.newBuilder[Any]
    var more = true
    while (more) {
      out += read(depth + 1)
      if (peek() == ',') at += 1 else { expect(']'); more = false }
    }
    out.result()
  }

  private def readString(): String = {
    at += 1
    val start = at
    while (at < text.length && text.charAt(at) != '"' && text.charAt(at) != '\\') at += 1
    if (at >= text.length) fail("unterminated string")
    if (text.charAt(at) == '"') { at += 1; return text.substring(start, at - 1) }
    val out = new java.lang.StringBuilder(text.substring(start, at))
    while (at < text.length && text.charAt(at) != '"') {
      val c = text.charAt(at)
      if (c != '\\') { out.append(c); at += 1 }
      else {
        if (at + 1 >= text.length) fail("unterminated string")
        text.charAt(at + 1) match {
          case 'n' => out.append('\n')
          case 't' => out.append('\t')
          case 'r' => out.append('\r')
          case 'b' => out.append('\b')
          case 'f' => out.append('\f')
          case 'u' =>
            if (at + 6 > text.length) fail("short unicode escape")
            val code =
              try Integer.parseInt(text.substring(at + 2, at + 6), 16)
              catch { case _: NumberFormatException => fail("bad unicode escape") }
            out.append(code.toChar)
            at += 4
          case plain @ ('"' | '\\' | '/') => out.append(plain)
          case _                          => fail("bad escape")
        }
        at += 2
      }
    }
    if (at >= text.length) fail("unterminated string")
    at += 1
    out.toString
  }

  private def readNumber(): Any = {
    val start = at
    while (at < text.length && "+-.eE0123456789".indexOf(text.charAt(at).toInt) >= 0) at += 1
    if (at == start) fail("unexpected character")
    val raw = text.substring(start, at)
    try raw.toLong
    catch {
      case _: NumberFormatException =>
        try raw.toDouble
        catch { case _: NumberFormatException => fail("bad number") }
    }
  }

  /** Steps over a value without building it. Plans and accumulables are most of the bytes in a log. */
  private def skipValue(): Unit = {
    var depth = 0
    var done = false
    while (!done) {
      peek() match {
        case '{' | '[' => depth += 1; at += 1
        case '}' | ']' => depth -= 1; at += 1
        case '"'       => skipString()
        case ',' | ':' if depth > 0 => at += 1
        case _ =>
          val start = at
          while (at < text.length && ",:]} \t\r\n".indexOf(text.charAt(at).toInt) < 0) at += 1
          if (at == start) fail("expected a value")
      }
      done = depth <= 0
    }
    if (depth < 0) fail("unbalanced brackets")
  }

  private def skipString(): Unit = {
    at += 1
    while (at < text.length && text.charAt(at) != '"') at += (if (text.charAt(at) == '\\') 2 else 1)
    if (at >= text.length) fail("unterminated string")
    at += 1
  }
}

object JsonLine {
  val MaxDepth = 200
}

/** Typed access to one parsed object. Missing and null fields read as the default. */
final class Fields(val raw: Map[String, Any]) {
  def long(key: String, default: Long = 0L): Long = raw.getOrElse(key, null) match {
    case n: Long   => n
    case d: Double => d.toLong
    case _         => default
  }
  def int(key: String, default: Int = 0): Int = long(key, default.toLong).toInt
  def double(key: String, default: Double): Double = raw.getOrElse(key, null) match {
    case n: Long   => n.toDouble
    case d: Double => d
    case _         => default
  }
  def text(key: String, default: String = ""): String = raw.getOrElse(key, null) match {
    case s: String => s
    case _         => default
  }
  def flag(key: String): Boolean = raw.getOrElse(key, false) == true
  def has(key: String): Boolean = raw.getOrElse(key, null) != null
  def obj(key: String): Fields = new Fields(raw.getOrElse(key, null) match {
    case m: Map[_, _] => m.asInstanceOf[Map[String, Any]]
    case _            => Map.empty
  })
  def list(key: String): Vector[Any] = raw.getOrElse(key, null) match {
    case v: Vector[_] => v
    case _            => Vector.empty
  }
}

// ---------------------------------------------------------------- Application model

final case class TaskRun(
    stageId: Int,
    stageAttempt: Int,
    partition: Int,
    executor: String,
    host: String,
    launch: Long,
    finish: Long,
    succeeded: Boolean,
    speculative: Boolean,
    runMs: Long,
    cpuMs: Long,
    gcMs: Long,
    fetchWaitMs: Long,
    setupMs: Long,
    bytesIn: Long,
    recordsIn: Long,
    recordsOut: Long,
    spilledBytes: Long
) {
  def duration: Long = math.max(0L, finish - launch)
  def overheadMs: Long = math.max(0L, duration - runMs)

  /** Run time that was not CPU, not GC and not shuffle fetch: disk, network, a database or a Python worker. */
  def blockedMs: Long = math.max(0L, runMs - cpuMs - gcMs - fetchWaitMs)
}

final class Stage(val id: Int) {
  var name = ""
  var declaredTasks = 0
  var parents: Vector[Int] = Vector.empty
  var submitted = -1L
  var firstCompleted = -1L
  var completed = -1L
  var attempts = 0
  val tasks = new ArrayBuffer[TaskRun]()
  def ran: Boolean = submitted >= 0 && tasks.nonEmpty
}

final class Job(val id: Int, val submitted: Long, val stageIds: Vector[Int], val label: String) {
  var completed = -1L
}

final case class SlotChange(time: Long, executor: String, slots: Int)

final class App(
    val name: String,
    val appId: String,
    val sparkVersion: String,
    val start: Long,
    val end: Long,
    val jobs: Vector[Job],
    val stages: Map[Int, Stage],
    val slotChanges: Vector[SlotChange],
    val dynamicAllocation: Boolean,
    val fairScheduler: Boolean,
    val warnings: Vector[String]
) {
  val wall: Long = end - start

  /** Step function of usable task slots: strictly increasing times, value holds until the next entry. */
  val capacity: Vector[(Long, Int)] = {
    val live = mutable.Map.empty[String, Int]
    val steps = new ArrayBuffer[(Long, Int)]()
    for (c <- slotChanges) {
      if (c.slots == 0) live.remove(c.executor) else live(c.executor) = c.slots
      val t = math.min(end, math.max(start, c.time))
      val total = live.valuesIterator.sum
      if (steps.nonEmpty && steps.last._1 == t) steps(steps.length - 1) = (t, total) else steps += ((t, total))
    }
    steps.toVector
  }

  val peakSlots: Int = if (capacity.isEmpty) 0 else capacity.map(_._2).max

  def slotMillis: Long = {
    var sum = 0L
    for (i <- capacity.indices) {
      val until = if (i + 1 < capacity.length) capacity(i + 1)._1 else end
      sum += (until - capacity(i)._1) * capacity(i)._2
    }
    sum
  }

  /** The job that ran a stage: the lowest numbered job that lists it and was active when it was submitted. */
  val ownerOf: Map[Int, Job] = {
    val out = mutable.Map.empty[Int, Job]
    for (j <- jobs; id <- j.stageIds; s <- stages.get(id) if s.ran && !out.contains(id))
      if (s.submitted >= j.submitted && s.submitted <= j.completed) out(id) = j
    out.toMap
  }

  def labelOf(stage: Stage): String = {
    val job = ownerOf.get(stage.id).map(_.label).getOrElse("")
    if (job.isEmpty || job == stage.name) stage.name else s"$job > ${stage.name}"
  }
}

// ---------------------------------------------------------------- Event log reading

object EventLog {
  private val SkippedKeys = Set(
    "Accumulables", "RDD Info", "Details", "details", "Task Executor Metrics", "Updated Blocks",
    "physicalPlanDescription", "sparkPlanInfo", "System Properties", "Hadoop Properties", "Metrics Properties",
    "Classpath Entries", "JVM Information", "Stack Trace", "Full Stack Trace", "Description", "Accumulator Updates",
    "Push Based Shuffle", "Log Urls", "modifiedConfigs"
  )
  private val Wanted = Set(
    "SparkListenerLogStart", "SparkListenerApplicationStart", "SparkListenerApplicationEnd",
    "SparkListenerEnvironmentUpdate", "SparkListenerResourceProfileAdded", "SparkListenerExecutorAdded",
    "SparkListenerExecutorRemoved", "SparkListenerJobStart", "SparkListenerJobEnd", "SparkListenerStageSubmitted",
    "SparkListenerStageCompleted", "SparkListenerTaskEnd", "SparkListenerSQLExecutionStart"
  )
  private val EventPrefix = "{\"Event\":\""

  final case class Part(path: Path, index: Long, compacted: Boolean)

  /** Resolves a file or a rolling `eventlog_v2_*` directory into the ordered files that make up the log. */
  def parts(path: Path): (Vector[Part], Vector[String]) = {
    if (!Files.exists(path)) throw new BadInput(s"no such file or directory: $path")
    if (!Files.isDirectory(path)) return (Vector(Part(path, 0L, compacted = false)), Vector.empty)
    val stream = Files.list(path)
    val names =
      try { val b = Vector.newBuilder[Path]; stream.forEach(p => b += p); b.result() }
      finally stream.close()
    val rolled = names.flatMap { p =>
      val name = p.getFileName.toString
      if (!name.startsWith("events_")) None
      else {
        val digits = name.stripPrefix("events_").takeWhile(_.isDigit)
        if (digits.isEmpty) None else Some(Part(p, digits.toLong, name.endsWith(".compact")))
      }
    }
    if (rolled.isEmpty)
      throw new BadInput(s"$path holds no events_N files. Point at one application log, not at the whole log directory")
    val lastCompact = rolled.filter(_.compacted).map(_.index)
    val kept = if (lastCompact.isEmpty) rolled else {
      val from = lastCompact.max
      rolled.filter(p => if (p.index == from) p.compacted else p.index > from)
    }
    val ordered = kept.sortBy(_.index)
    val warnings = new ArrayBuffer[String]()
    if (lastCompact.nonEmpty)
      warnings += "the log was compacted, so finished jobs were dropped and their time shows up as driver time"
    val gaps = ordered.sliding(2).collect { case Vector(a, b) if b.index != a.index + 1 => a.index + 1 }.toVector
    if (gaps.nonEmpty) warnings += s"rolled files are missing after events_${gaps.head - 1}"
    if (lastCompact.isEmpty && ordered.head.index != 1) warnings += s"the first rolled file is events_${ordered.head.index}, not events_1"
    (ordered, warnings.toVector)
  }

  private def codecOf(path: Path): String = {
    val name = path.getFileName.toString.stripSuffix(".compact").stripSuffix(".inprogress")
    val dot = name.lastIndexOf('.')
    if (dot < 0) "" else name.substring(dot + 1).toLowerCase(Locale.ROOT)
  }

  private def open(path: Path): InputStream = {
    val file = new BufferedInputStream(Files.newInputStream(path), 1 << 16)
    codecOf(path) match {
      case "gz" | "gzip"   => new GZIPInputStream(file, 1 << 16)
      case "zstd" | "zst"  => zstd(path, file)
      case c @ ("lz4" | "lzf" | "snappy") =>
        file.close()
        throw new BadInput(s"$path uses $c, which only Spark can unpack. Rewrite it with spark.eventLog.compression.codec=zstd")
      case _ => file
    }
  }

  /** Uses zstd-jni when it is on the classpath, as it is next to any Spark install, else the zstd command. */
  private def zstd(path: Path, file: InputStream): InputStream =
    try {
      val cls = Class.forName("com.github.luben.zstd.ZstdInputStream")
      val in = cls.getConstructor(classOf[InputStream]).newInstance(file).asInstanceOf[InputStream]
      cls.getMethod("setContinuous", java.lang.Boolean.TYPE).invoke(in, java.lang.Boolean.TRUE)
      in
    } catch {
      case _: ClassNotFoundException =>
        file.close()
        val command = new ProcessBuilder("zstd", "-dc", "--", path.toAbsolutePath.toString)
          .redirectError(ProcessBuilder.Redirect.DISCARD)
        val process =
          try command.start()
          catch {
            case _: IOException =>
              throw new BadInput(s"$path is zstd. Install the zstd command or put Spark's zstd-jni jar on the classpath")
          }
        process.getOutputStream.close()
        new SequenceInputStream(process.getInputStream, new ExitCheck(process))
    }

  /** Empty stream that turns a failed decompressor into an IOException at end of input. */
  private final class ExitCheck(process: Process) extends InputStream {
    override def read(): Int = {
      if (process.waitFor() != 0) throw new IOException("zstd reported a truncated or corrupt file")
      -1
    }
    override def read(b: Array[Byte], off: Int, len: Int): Int = read()
  }

  def load(path: Path): App = {
    val (files, notes) = parts(path)
    val builder = new AppBuilder(path.toString)
    notes.foreach(builder.warn)
    for ((part, i) <- files.zipWithIndex) readPart(part.path, builder, last = i == files.length - 1)
    builder.result()
  }

  private def readPart(path: Path, builder: AppBuilder, last: Boolean): Unit = {
    val in = open(path)
    val reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8), 1 << 16)
    var number = 0L
    var pendingError: Option[String] = None
    try {
      var line = reader.readLine()
      while (line != null) {
        number += 1
        // A bad line is only forgivable as the very last one, where a crash cut the write short.
        pendingError.foreach(e => throw new BadInput(e))
        if (line.nonEmpty) {
          try feed(line, builder)
          catch { case e: BadInput => pendingError = Some(s"$path line $number: ${e.getMessage}") }
        }
        line = reader.readLine()
      }
      pendingError.foreach { e =>
        if (!last || number <= 1) throw new BadInput(e)
        builder.warn("the last line is cut short, so the log ends before the application did")
      }
    } catch {
      case e: IOException =>
        if (!last || number == 0) throw new BadInput(s"$path: ${e.getMessage}")
        builder.warn(s"the compressed log ends early after $number lines")
    } finally reader.close()
  }

  private def feed(line: String, builder: AppBuilder): Unit = {
    if (line.startsWith(EventPrefix)) {
      val close = line.indexOf('"', EventPrefix.length)
      if (close > 0 && !Wanted.contains(shortName(line.substring(EventPrefix.length, close)))) return
    }
    new JsonLine(line, SkippedKeys).parse() match {
      case m: Map[_, _] =>
        val fields = new Fields(m.asInstanceOf[Map[String, Any]])
        if (!fields.has("Event")) throw new BadInput("not a Spark event, the Event field is missing")
        builder.accept(shortName(fields.text("Event")), fields)
      case _ => throw new BadInput("not a Spark event, expected a JSON object")
    }
  }

  private def shortName(event: String): String = event.substring(event.lastIndexOf('.') + 1)
}

final class AppBuilder(source: String) {
  private val warnings = mutable.LinkedHashSet.empty[String]
  private val stages = mutable.Map.empty[Int, Stage]
  private val jobs = mutable.LinkedHashMap.empty[Int, Job]
  private val jobEnds = mutable.Map.empty[Int, Long]
  private val sqlDescriptions = mutable.Map.empty[String, String]
  private val executors = new ArrayBuffer[(Long, String, Int, Int)]()
  private val cpusPerProfile = mutable.Map.empty[Int, Double]
  private val pool = mutable.Map.empty[String, String]
  private var properties = Map.empty[String, String]
  private var name = ""
  private var appId = ""
  private var version = "unknown"
  private var start = -1L
  private var end = -1L
  private var latest = -1L
  private var earliest = Long.MaxValue

  def warn(message: String): Unit = warnings += message

  private def intern(s: String): String = pool.getOrElseUpdate(s, s)

  private def seen(time: Long): Long = {
    if (time > 0) { latest = math.max(latest, time); earliest = math.min(earliest, time) }
    time
  }

  private def stage(id: Int): Stage = stages.getOrElseUpdate(id, new Stage(id))

  def accept(event: String, e: Fields): Unit = event match {
    case "SparkListenerLogStart" => version = e.text("Spark Version", version)
    case "SparkListenerApplicationStart" =>
      if (start >= 0 && e.text("App ID") != appId) throw new BadInput("the log holds more than one application")
      name = e.text("App Name")
      appId = e.text("App ID")
      start = seen(e.long("Timestamp"))
    case "SparkListenerApplicationEnd" => end = seen(e.long("Timestamp"))
    case "SparkListenerEnvironmentUpdate" =>
      properties = e.obj("Spark Properties").raw.collect { case (k, v: String) => k -> v }
    case "SparkListenerResourceProfileAdded" =>
      cpusPerProfile(e.int("Resource Profile Id")) = e.obj("Task Resource Requests").obj("cpus").double("Amount", 1.0)
    case "SparkListenerExecutorAdded" =>
      val info = e.obj("Executor Info")
      executors += ((seen(e.long("Timestamp")), intern(e.text("Executor ID")), info.int("Total Cores"), info.int("Resource Profile Id")))
    case "SparkListenerExecutorRemoved" =>
      executors += ((seen(e.long("Timestamp")), intern(e.text("Executor ID")), 0, 0))
    case "SparkListenerSQLExecutionStart" =>
      sqlDescriptions(e.long("executionId").toString) = e.text("description")
    case "SparkListenerJobStart"       => jobStart(e)
    case "SparkListenerJobEnd"         => jobEnds(e.int("Job ID")) = seen(e.long("Completion Time"))
    case "SparkListenerStageSubmitted" => stageInfo(e.obj("Stage Info"), done = false)
    case "SparkListenerStageCompleted" => stageInfo(e.obj("Stage Info"), done = true)
    case "SparkListenerTaskEnd"        => taskEnd(e)
    case _                             => ()
  }

  private def jobStart(e: Fields): Unit = {
    val p = e.obj("Properties")
    val sql = sqlDescriptions.getOrElse(p.text("spark.sql.execution.id"), "")
    val label = Seq(p.text("spark.job.description"), sql, p.text("callSite.short")).find(_.nonEmpty).getOrElse("")
    val ids = e.list("Stage IDs").collect { case n: Long => n.toInt }
    val id = e.int("Job ID")
    jobs(id) = new Job(id, seen(e.long("Submission Time")), ids, Text.oneLine(label))
  }

  private def stageInfo(info: Fields, done: Boolean): Unit = {
    val s = stage(info.int("Stage ID"))
    s.name = Text.oneLine(info.text("Stage Name", s.name))
    s.declaredTasks = math.max(s.declaredTasks, info.int("Number of Tasks"))
    s.parents = info.list("Parent IDs").collect { case n: Long => n.toInt }
    s.attempts = math.max(s.attempts, info.int("Stage Attempt ID") + 1)
    val submitted = seen(info.long("Submission Time", -1L))
    if (submitted > 0 && (s.submitted < 0 || submitted < s.submitted)) s.submitted = submitted
    val completed = if (done) seen(info.long("Completion Time", -1L)) else -1L
    if (completed > 0) {
      if (s.firstCompleted < 0) s.firstCompleted = completed
      s.completed = math.max(s.completed, completed)
    }
  }

  private def taskEnd(e: Fields): Unit = {
    val info = e.obj("Task Info")
    val m = e.obj("Task Metrics")
    val read = m.obj("Shuffle Read Metrics")
    val write = m.obj("Shuffle Write Metrics")
    val in = m.obj("Input Metrics")
    val partition = info.int("Partition ID", -1)
    val launch = info.long("Launch Time")
    val finish = info.long("Finish Time")
    if (launch <= 0 || finish < launch) { warn("some tasks have no usable launch and finish time and were left out"); return }
    seen(launch); seen(finish)
    stage(e.int("Stage ID")).tasks += TaskRun(
      stageId = e.int("Stage ID"),
      stageAttempt = e.int("Stage Attempt ID"),
      partition = if (partition >= 0) partition else info.int("Index"),
      executor = intern(info.text("Executor ID")),
      host = intern(info.text("Host")),
      launch = launch,
      finish = finish,
      succeeded = e.obj("Task End Reason").text("Reason") == "Success",
      speculative = info.flag("Speculative"),
      runMs = m.long("Executor Run Time"),
      cpuMs = m.long("Executor CPU Time") / 1000000L,
      gcMs = m.long("JVM GC Time"),
      fetchWaitMs = read.long("Fetch Wait Time"),
      setupMs = m.long("Executor Deserialize Time") + m.long("Result Serialization Time"),
      bytesIn = in.long("Bytes Read") + read.long("Remote Bytes Read") + read.long("Local Bytes Read"),
      recordsIn = in.long("Records Read") + read.long("Total Records Read"),
      recordsOut = write.long("Shuffle Records Written") + m.obj("Output Metrics").long("Records Written"),
      spilledBytes = m.long("Disk Bytes Spilled")
    )
  }

  def result(): App = {
    if (latest < 0) throw new BadInput(s"$source has no Spark events")
    if (start < 0) { start = earliest; warn("no application start event, using the first event instead") }
    if (end < 0) { end = latest; warn("no application end event, so the run crashed, was killed or is still going") }
    end = math.max(end, start)
    for (s <- stages.valuesIterator if s.tasks.nonEmpty) {
      val lastFinish = s.tasks.iterator.map(_.finish).max
      if (s.submitted < 0) s.submitted = s.tasks.iterator.map(_.launch).min
      if (s.completed < 0) s.completed = lastFinish
      if (s.firstCompleted < 0) s.firstCompleted = s.completed
      s.declaredTasks = math.max(s.declaredTasks, s.tasks.iterator.map(_.partition).max + 1)
    }
    for (j <- jobs.valuesIterator)
      j.completed = math.min(end, math.max(j.submitted, jobEnds.getOrElse(j.id, end)))
    val defaultCpus = properties.get("spark.task.cpus").flatMap(_.trim.toIntOption).getOrElse(1).toDouble
    val changes = executors.sortBy(_._1).iterator.map { case (t, id, cores, profile) =>
      val cpus = cpusPerProfile.getOrElse(profile, defaultCpus)
      SlotChange(t, id, if (cores == 0) 0 else math.max(1, (cores / math.max(cpus, 1e-9)).toInt))
    }.toVector
    if (cpusPerProfile.size > 1)
      warn("the application uses several resource profiles, but slots are treated as interchangeable")
    new App(
      if (name.isEmpty) "(unnamed)" else Text.oneLine(name), appId, version, start, end,
      jobs.valuesIterator.toVector.sortBy(_.id), stages.toMap, changes,
      properties.get("spark.dynamicAllocation.enabled").contains("true"),
      properties.get("spark.scheduler.mode").exists(_.equalsIgnoreCase("FAIR")),
      warnings.toVector
    )
  }
}

// ---------------------------------------------------------------- Wall clock partition

sealed abstract class Bucket(val key: String, val meaning: String)
object Bucket {
  case object Startup      extends Bucket("startup", "before the first executor and the first job")
  case object Driver       extends Bucket("driver", "no job running, only driver code")
  case object NoExecutors  extends Bucket("no-executors", "a job is waiting and there are no executors")
  case object Scheduling   extends Bucket("scheduling", "slots idle although tasks were pending")
  case object JobOverhead  extends Bucket("job-overhead", "a job is open with nothing left to launch")
  case object Saturated    extends Bucket("saturated", "at least 90% of slots busy, more cores help here")
  case object NarrowStage  extends Bucket("narrow-stage", "fewer partitions than slots")
  case object Tail         extends Bucket("tail", "slots idle, waiting for the last tasks")
  val all: Vector[Bucket] = Vector(Startup, Driver, NoExecutors, Scheduling, JobOverhead, Saturated, NarrowStage, Tail)
}

/** Assigns every millisecond of the application to exactly one bucket and at most one stage. */
final class WallClock(
    val byBucket: Map[Bucket, Long],
    val byStage: Map[(Bucket, Int), Long],
    val driverGaps: Vector[(Long, Long)]
) {
  def of(bucket: Bucket): Long = byBucket.getOrElse(bucket, 0L)
}

object WallClock {
  val SaturatedShare = 0.9

  private final case class Edge(time: Long, kind: Int, id: Int, delta: Int)
  private val JobEdge = 0
  private val SlotEdge = 1
  private val RunEdge = 2
  private val PendingEdge = 3

  def of(app: App): WallClock = {
    val edges = new ArrayBuffer[Edge]()
    def add(t: Long, kind: Int, id: Int, delta: Int): Unit =
      edges += Edge(math.min(app.end, math.max(app.start, t)), kind, id, delta)
    for (j <- app.jobs) { add(j.submitted, JobEdge, j.id, 1); add(j.completed, JobEdge, j.id, -1) }
    var last = 0
    for ((t, slots) <- app.capacity) { add(t, SlotEdge, 0, slots - last); last = slots }
    for (s <- app.stages.valuesIterator if s.ran) {
      for (t <- s.tasks) { add(t.launch, RunEdge, s.id, 1); add(t.finish, RunEdge, s.id, -1) }
      val firstLaunch = s.tasks.iterator.map(t => (t.partition, t.launch)).toVector.groupMapReduce(_._1)(_._2)(math.min(_, _))
      for (launch <- firstLaunch.valuesIterator if launch > s.submitted) {
        add(s.submitted, PendingEdge, s.id, 1)
        add(launch, PendingEdge, s.id, -1)
      }
    }
    val sorted = edges.sortBy(_.time)

    val firstJob = if (app.jobs.isEmpty) app.end else app.jobs.iterator.map(_.submitted).min
    val byBucket = mutable.Map.empty[Bucket, Long].withDefaultValue(0L)
    val byStage = mutable.Map.empty[(Bucket, Int), Long].withDefaultValue(0L)
    val gaps = new ArrayBuffer[(Long, Long)]()
    val running = mutable.TreeMap.empty[Int, Int]
    val pending = mutable.TreeMap.empty[Int, Int]
    var jobs, slots, busy, waiting = 0
    var executorsSeen = false

    def bump(m: mutable.TreeMap[Int, Int], id: Int, delta: Int): Unit = {
      val next = m.getOrElse(id, 0) + delta
      if (next == 0) m.remove(id) else m(id) = next
    }

    def classify(at: Long): (Bucket, Int) =
      if (busy > 0) {
        val stage = running.firstKey
        if (busy >= slots || (waiting > 0 && busy >= slots * SaturatedShare)) (Bucket.Saturated, stage)
        else if (waiting > 0) (Bucket.Scheduling, pending.firstKey)
        else if (running.keysIterator.map(id => app.stages(id).declaredTasks).sum < slots) (Bucket.NarrowStage, stage)
        else (Bucket.Tail, stage)
      } else if (jobs > 0) {
        if (slots == 0 && waiting > 0) (Bucket.NoExecutors, pending.firstKey)
        else if (waiting > 0) (Bucket.Scheduling, pending.firstKey)
        else (Bucket.JobOverhead, -1)
      } else if (!executorsSeen && at < firstJob) (Bucket.Startup, -1)
      else (Bucket.Driver, -1)

    def charge(from: Long, to: Long): Unit = if (to > from) {
      val (bucket, stage) = classify(from)
      byBucket(bucket) += to - from
      if (stage >= 0) byStage((bucket, stage)) += to - from
      if (bucket == Bucket.Driver) {
        if (gaps.nonEmpty && gaps.last._2 == from) gaps(gaps.length - 1) = (gaps.last._1, to) else gaps += ((from, to))
      }
    }

    var now = app.start
    for (e <- sorted) {
      charge(now, e.time)
      now = e.time
      e.kind match {
        case JobEdge     => jobs += e.delta
        case SlotEdge    => slots += e.delta; if (slots > 0) executorsSeen = true
        case RunEdge     => busy += e.delta; bump(running, e.id, e.delta)
        case _           => waiting += e.delta; bump(pending, e.id, e.delta)
      }
    }
    charge(now, app.end)
    new WallClock(byBucket.toMap, byStage.toMap, gaps.toVector)
  }
}

// ---------------------------------------------------------------- Replay simulator

/** One schedulable piece of work. `task` is the attempt that produced the result. */
final case class Work(duration: Long, task: TaskRun)

final case class SimStage(id: Int, owner: Int, parents: Vector[Int], lag: Long, tail: Long, units: Vector[Work])
final case class SimJob(id: Int, after: Int, offset: Long, tail: Long, stages: Vector[Int])
final case class SimResult(wall: Long, slotMillis: Long)

/**
 * The application as a dependency graph. Jobs wait for the job that finished before them plus the driver time
 * seen in between, stages wait for their parents, tasks wait for a slot. Every edge points back in real time,
 * so the graph cannot hold a cycle.
 */
final case class SimModel(jobs: Vector[SimJob], stages: Vector[SimStage], tail: Long, capacity: Vector[(Long, Int)]) {

  def mapStages(f: SimStage => SimStage): SimModel = copy(stages = stages.map(f))

  def scaled(factor: Double): SimModel =
    copy(capacity = capacity.map { case (t, n) => (t, if (n == 0) 0 else math.max(1, math.round(n * factor).toInt)) })

  def unbounded: SimModel = {
    val enough = math.max(1, stages.iterator.map(_.units.length).sum)
    copy(capacity = capacity.map { case (t, n) => (t, if (n == 0) 0 else enough) })
  }

  def run(): SimResult = {
    val stageAt = stages.iterator.map(_.id).zipWithIndex.toMap
    val waitingOn = stages.map(_.parents.count(stageAt.contains)).toArray
    val children = Array.fill(stages.length)(new ArrayBuffer[Int]())
    for ((s, i) <- stages.zipWithIndex; p <- s.parents; at <- stageAt.get(p)) children(at) += i
    val left = stages.map(_.units.length).toArray
    val next = new Array[Int](stages.length)
    val jobAt = jobs.iterator.map(_.id).zipWithIndex.toMap
    val jobLeft = jobs.map(_.stages.count(stageAt.contains)).toArray
    val listeners = Array.fill(stages.length)(new ArrayBuffer[Int]())
    for ((j, i) <- jobs.zipWithIndex; s <- j.stages; at <- stageAt.get(s)) listeners(at) += i
    val followers = Array.fill(jobs.length)(new ArrayBuffer[Int]())
    for ((j, i) <- jobs.zipWithIndex; at <- jobAt.get(j.after)) followers(at) += i
    val owned = Array.fill(jobs.length)(new ArrayBuffer[Int]())
    for ((s, i) <- stages.zipWithIndex; at <- jobAt.get(s.owner)) owned(at) += i
    val released = new Array[Boolean](jobs.length)

    // Heap entries: (time, kind, index). Kinds sort so that frees and capacity land before launches.
    val TaskDone = 0; val StageDone = 1; val JobDone = 2; val JobStart = 3; val StageReady = 4
    val events = new java.util.PriorityQueue[(Long, Int, Int)](1024, (a: (Long, Int, Int), b: (Long, Int, Int)) => {
      val t = java.lang.Long.compare(a._1, b._1)
      if (t != 0) t else { val k = Integer.compare(a._2, b._2); if (k != 0) k else Integer.compare(a._3, b._3) }
    })
    val ready = mutable.TreeSet.empty[(Int, Int, Int)]
    val steps = capacity
    var step = 0
    var slots, busy = 0
    var now = 0L
    var lastJobEnd = 0L

    for ((j, i) <- jobs.zipWithIndex if !jobAt.contains(j.after)) events.add((j.offset, JobStart, i))

    def lastPositive: Int = steps.reverseIterator.map(_._2).find(_ > 0).getOrElse(1)
    def stageReadyLater(i: Int): Unit = events.add((now + stages(i).lag, StageReady, i))

    while (!events.isEmpty || ready.nonEmpty) {
      while (step < steps.length && steps(step)._1 <= now) { slots = steps(step)._2; step += 1 }
      while (!events.isEmpty && events.peek()._1 <= now) {
        val (_, kind, i) = events.poll()
        kind match {
          case TaskDone =>
            busy -= 1
            left(i) -= 1
            if (left(i) == 0) events.add((now + stages(i).tail, StageDone, i))
          case StageDone =>
            for (c <- children(i)) {
              waitingOn(c) -= 1
              if (waitingOn(c) == 0 && jobAt.get(stages(c).owner).forall(j => released(j))) stageReadyLater(c)
            }
            for (j <- listeners(i)) {
              jobLeft(j) -= 1
              if (jobLeft(j) == 0 && released(j)) events.add((now + jobs(j).tail, JobDone, j))
            }
          case JobDone =>
            lastJobEnd = math.max(lastJobEnd, now)
            for (f <- followers(i)) events.add((now + jobs(f).offset, JobStart, f))
          case JobStart =>
            released(i) = true
            for (s <- owned(i) if waitingOn(s) == 0) stageReadyLater(s)
            if (jobLeft(i) == 0) events.add((now + jobs(i).tail, JobDone, i))
          case _ =>
            if (stages(i).units.isEmpty) events.add((now + stages(i).tail, StageDone, i))
            else ready += ((stages(i).owner, stages(i).id, i))
        }
      }
      while (busy < slots && ready.nonEmpty) {
        val head = ready.head
        val i = head._3
        events.add((now + stages(i).units(next(i)).duration, TaskDone, i))
        next(i) += 1
        busy += 1
        if (next(i) == stages(i).units.length) ready -= head
      }
      val nextEvent = if (events.isEmpty) Long.MaxValue else events.peek()._1
      val nextStep = if (step < steps.length && ready.nonEmpty) steps(step)._1 else Long.MaxValue
      val upcoming = math.min(nextEvent, nextStep)
      if (upcoming != Long.MaxValue) now = math.max(now, upcoming)
      else if (ready.nonEmpty) slots = lastPositive // the real cluster had shrunk to nothing by now
    }

    val wall = lastJobEnd + tail
    var held = 0L
    for (i <- steps.indices if steps(i)._1 < wall) {
      val until = if (i + 1 < steps.length) math.min(steps(i + 1)._1, wall) else wall
      held += (until - steps(i)._1) * steps(i)._2
    }
    SimResult(wall, held)
  }
}

object SimModel {

  /** Wall time a partition needed: overlapping attempts count once, retries add up, idle gaps between them do not. */
  def occupied(attempts: Seq[TaskRun]): Long = {
    var total = 0L
    var until = Long.MinValue
    for (t <- attempts.sortBy(_.launch)) {
      total += math.max(0L, t.finish - math.max(t.launch, until))
      until = math.max(until, t.finish)
    }
    total
  }

  def unitsOf(stage: Stage): Vector[Work] =
    stage.tasks.toVector.groupBy(_.partition).valuesIterator.map { attempts =>
      val result = attempts.filter(_.succeeded).sortBy(_.finish).headOption.getOrElse(attempts.maxBy(_.finish))
      (attempts.iterator.map(_.launch).min, Work(occupied(attempts), result))
    }.toVector.sortBy { case (launch, u) => (launch, u.task.partition) }.map(_._2)

  def of(app: App): SimModel = {
    val ranStages = app.stages.valuesIterator.filter(s => s.ran && app.ownerOf.contains(s.id)).toVector.sortBy(_.id)
    val byId = ranStages.iterator.map(s => s.id -> s).toMap
    val launches = ranStages.iterator.flatMap(_.tasks.iterator.map(_.launch)).toArray.sorted
    val finishes = ranStages.iterator.flatMap(_.tasks.iterator.map(_.finish)).toArray.sorted
    def busyAt(t: Long): Int = countUpTo(launches, t) - countUpTo(finishes, t)
    def slotsAt(t: Long): Int = app.capacity.takeWhile(_._1 <= t).lastOption.map(_._2).getOrElse(0)

    val stages = ranStages.map { s =>
      val job = app.ownerOf(s.id)
      val parents = s.parents.filter(p => byId.get(p).exists(_.firstCompleted <= s.submitted))
      val readyAt = (job.submitted +: parents.map(p => byId(p).completed).filter(_ <= s.submitted)).max
      val firstLaunch = s.tasks.iterator.map(_.launch).min
      val lastFinish = s.tasks.iterator.map(_.finish).max
      // Launch latency belongs to the stage only when a slot was free. Otherwise it was queueing, which run() models.
      val launchLag = if (busyAt(s.submitted) < slotsAt(s.submitted)) math.max(0L, firstLaunch - s.submitted) else 0L
      SimStage(s.id, job.id, parents, math.max(0L, s.submitted - readyAt) + launchLag, math.max(0L, s.completed - lastFinish), unitsOf(s))
    }

    val byEnd = app.jobs.sortBy(j => (j.completed, j.id))
    val ends = byEnd.iterator.map(_.completed).toArray
    val jobs = app.jobs.map { j =>
      var at = countUpTo(ends, j.submitted) - 1
      while (at >= 0 && byEnd(at).id >= j.id) at -= 1
      val before = if (at >= 0) Some(byEnd(at)) else None
      val awaited = j.stageIds.filter(id => byId.get(id).exists(s => s.submitted >= j.submitted && s.completed <= j.completed))
      val lastStage = awaited.map(id => byId(id).completed).foldLeft(j.submitted)(math.max(_, _))
      SimJob(j.id, before.map(_.id).getOrElse(-1), j.submitted - before.map(_.completed).getOrElse(app.start), j.completed - lastStage, awaited)
    }
    val lastJobEnd = if (app.jobs.isEmpty) app.start else app.jobs.iterator.map(_.completed).max
    // Executors leaving after the last job is shutdown, not lost capacity.
    val capacity = app.capacity.filter { case (t, _) => t < lastJobEnd }.map { case (t, n) => (t - app.start, n) }
    SimModel(jobs, stages, app.end - lastJobEnd, capacity)
  }

  /** Number of values not above t in a sorted array. */
  private def countUpTo(sorted: Array[Long], t: Long): Int = {
    var lo = 0
    var hi = sorted.length
    while (lo < hi) { val mid = (lo + hi) >>> 1; if (sorted(mid) <= t) lo = mid + 1 else hi = mid }
    lo
  }
}

// ---------------------------------------------------------------- Findings

/** `stageIds` is empty for findings about a host or the driver. */
final case class Finding(kind: String, stageIds: Vector[Int], title: String, evidence: Vector[String], action: String, fix: SimModel => SimModel)
final case class Ranked(finding: Finding, savedMs: Long)

object Diagnosis {
  val StragglerRatio = 2.0
  val MinPartitions = 4
  val MinExcessMs = 500L
  val SlowHostRatio = 1.5
  val MinHostTasks = 10
  val GcBudget = 0.10
  val MinGcMs = 1000L
  val TinyTaskMs = 100L
  val TinyTaskCount = 100
  val TinyOverheadShare = 0.3
  val MinDriverGapMs = 1000L

  def median(values: Seq[Long]): Long = {
    if (values.isEmpty) return 0L
    val sorted = values.sorted
    val mid = sorted.length / 2
    if (sorted.length % 2 == 1) sorted(mid) else sorted(mid - 1) + (sorted(mid) - sorted(mid - 1)) / 2
  }

  final class Typical(units: Seq[Work]) {
    private val tasks = units.map(_.task)
    val duration: Long = median(units.map(_.duration))
    val run: Long = median(tasks.map(_.runMs))
    val cpu: Long = median(tasks.map(_.cpuMs))
    val gc: Long = median(tasks.map(_.gcMs))
    val fetch: Long = median(tasks.map(_.fetchWaitMs))
    val blocked: Long = median(tasks.map(_.blockedMs))
    val overhead: Long = median(tasks.map(_.overheadMs))
    val bytes: Long = median(tasks.map(_.bytesIn))
    val recordsIn: Long = median(tasks.map(_.recordsIn))
    val recordsOut: Long = median(tasks.map(_.recordsOut))

    /** How many times more data a task handled than the median one, by whichever measure is largest. */
    def sizeRatio(t: TaskRun): Double =
      Seq((t.bytesIn, bytes), (t.recordsIn, recordsIn), (t.recordsOut, recordsOut))
        .map { case (mine, usual) => (mine + 1).toDouble / (usual + 1) }.max
  }

  /** Hosts whose tasks run slower than the stage median on similar input, pooled over all stages. */
  def slowHosts(model: SimModel): Map[String, Double] = {
    val ratios = mutable.Map.empty[String, ArrayBuffer[Double]]
    for (s <- model.stages if s.units.length >= MinPartitions && s.units.iterator.map(_.task.host).toSet.size > 1) {
      val typical = new Typical(s.units)
      if (typical.run >= TinyTaskMs)
        for (u <- s.units) {
          val size = typical.sizeRatio(u.task)
          if (size > 0.5 && size < StragglerRatio)
            ratios.getOrElseUpdate(u.task.host, new ArrayBuffer[Double]()) += u.task.runMs.toDouble / typical.run
        }
    }
    val medians = ratios.iterator.collect { case (h, r) if r.length >= MinHostTasks => h -> r.sorted.apply(r.length / 2) }.toMap
    medians.flatMap { case (h, r) =>
      val others = medians.removed(h).values.toVector.sorted
      if (others.isEmpty) None
      else {
        val ratio = r / math.max(1e-9, others(others.length / 2))
        if (ratio >= SlowHostRatio) Some(h -> ratio) else None
      }
    }
  }

  private val Advice = Map(
    "data-skew" -> "Salt or split the hot key. For joins check that spark.sql.adaptive.skewJoin.enabled applies to this plan",
    "gc-straggler" -> "The task spent its extra time in GC. Give each core more memory or shrink what one partition holds",
    "fetch-straggler" -> "The task waited for shuffle blocks. Look at the hosts that served them and at the shuffle service",
    "compute-skew" -> "Same data size, far more CPU. Some records are expensive, look at the UDF, regex or nested arrays",
    "blocked-straggler" -> "The task was waiting, not computing. Look at the external call, the disk or the Python worker it uses",
    "slow-start" -> "The time went before the task body ran. Look at closure size, broadcast fetch and dependency download"
  )

  private def causeOf(t: TaskRun, excess: Long, typical: Typical): String = {
    val explained = math.min(excess.toDouble, typical.run * (typical.sizeRatio(t) - 1))
    if (typical.sizeRatio(t) >= StragglerRatio && explained >= excess / 2.0) "data-skew"
    else Seq(
      "gc-straggler" -> (t.gcMs - typical.gc),
      "fetch-straggler" -> (t.fetchWaitMs - typical.fetch),
      "compute-skew" -> (t.cpuMs - typical.cpu),
      "blocked-straggler" -> (t.blockedMs - typical.blocked),
      "slow-start" -> (t.overheadMs - typical.overhead)
    ).maxBy(_._2)._1
  }

  private def stragglers(app: App, s: SimStage, slow: Map[String, Double]): Option[Finding] = {
    if (s.units.length < MinPartitions) return None
    val typical = new Typical(s.units)
    // Retried partitions are judged by the attempt that worked. The repeats are a separate finding.
    val hot = s.units.filter { u =>
      u.task.duration >= typical.duration * StragglerRatio && u.task.duration - typical.duration >= MinExcessMs &&
      !slow.contains(u.task.host)
    }
    if (hot.isEmpty) return None
    val excessByCause = hot.groupMapReduce(u => causeOf(u.task, u.task.duration - typical.duration, typical))(_.task.duration - typical.duration)(_ + _)
    val (cause, _) = excessByCause.toVector.sortBy { case (c, ms) => (-ms, c) }.head
    val worst = hot.maxBy(_.task.duration).task
    val evidence = new ArrayBuffer[String]()
    evidence += s"${hot.length} of ${s.units.length} partitions ran at least ${Text.ratio(StragglerRatio)} the median of ${Text.time(typical.duration)}"
    evidence += s"worst: partition ${worst.partition} on ${worst.host}, ${Text.time(worst.duration)}, " +
      s"${Text.ratio(typical.sizeRatio(worst))} the median size, ${Text.bytes(worst.bytesIn)} and ${worst.recordsIn} records in"
    evidence += s"its run time: cpu ${Text.time(worst.cpuMs)}, gc ${Text.time(worst.gcMs)}, " +
      s"fetch wait ${Text.time(worst.fetchWaitMs)}, blocked ${Text.time(worst.blockedMs)}"
    if (worst.spilledBytes > 0) evidence += s"it spilled ${Text.bytes(worst.spilledBytes)} to disk"
    val hotIds = hot.iterator.map(_.task.partition).toSet
    val target = math.max(1L, typical.duration)
    def fix(stage: SimStage): SimStage =
      if (stage.id != s.id) stage
      else if (cause == "data-skew") stage.copy(units = stage.units.flatMap(u => if (hotIds(u.task.partition)) split(u, target) else Vector(u)))
      else stage.copy(units = stage.units.map(u => if (hotIds(u.task.partition)) u.copy(duration = math.min(u.duration, target)) else u))
    Some(Finding(cause, Vector(s.id), app.labelOf(app.stages(s.id)), evidence.toVector, Advice(cause), _.mapStages(fix)))
  }

  /** Cuts one unit into equal pieces no longer than `target`, conserving its total work. */
  def split(u: Work, target: Long): Vector[Work] = {
    val pieces = math.max(1L, (u.duration + target - 1) / target).toInt
    Vector.tabulate(pieces)(i => u.copy(duration = u.duration / pieces + (if (i < u.duration % pieces) 1 else 0)))
  }

  private def retries(app: App, s: SimStage): Option[Finding] = {
    val stage = app.stages(s.id)
    val failed = stage.tasks.filter(t => !t.succeeded && !t.speculative)
    val lost = s.units.iterator.map(u => math.max(0L, u.duration - u.task.duration)).sum
    if (lost < MinExcessMs) return None
    val hosts = failed.groupBy(_.host).toVector.sortBy { case (h, ts) => (-ts.length, h) }.take(3)
    val evidence = Vector(
      s"${failed.length} attempts did not finish and ${Text.time(lost)} of slot time was spent before the attempt that counted",
      s"stage attempts: ${stage.attempts}"
    ) ++ (if (hosts.isEmpty) None else Some("by host: " + hosts.map { case (h, ts) => s"$h ${ts.length}" }.mkString(", ")))
    Some(Finding("retries", Vector(s.id), app.labelOf(stage), evidence,
      "Read the first failure in this stage. A stage that is retried usually lost an executor and its shuffle files",
      _.mapStages(x => if (x.id != s.id) x else x.copy(units = x.units.map(u => u.copy(duration = math.min(u.duration, u.task.duration)))))))
  }

  private def gcPressure(app: App, s: SimStage): Option[Finding] = {
    val run = s.units.iterator.map(_.task.runMs).sum
    val gc = s.units.iterator.map(_.task.gcMs).sum
    if (gc < MinGcMs || gc <= run * GcBudget) return None
    def excess(t: TaskRun): Long = math.max(0L, t.gcMs - (t.runMs * GcBudget).toLong)
    val spilled = s.units.iterator.map(_.task.spilledBytes).sum
    Some(Finding("gc-pressure", Vector(s.id), app.labelOf(app.stages(s.id)),
      Vector(s"GC took ${Text.percent(gc, run)} of task run time (${Text.time(gc)} of ${Text.time(run)})") ++
        (if (spilled > 0) Some(s"the stage spilled ${Text.bytes(spilled)} to disk") else None),
      "Use fewer cores per executor or more executor memory, or raise the partition count so each task holds less",
      _.mapStages(x => if (x.id != s.id) x else x.copy(units = x.units.map(u => u.copy(duration = math.max(0L, u.duration - excess(u.task))))))))
  }

  private def tooFewPartitions(app: App, s: SimStage): Option[Finding] = {
    val n = s.units.length
    val work = s.units.iterator.map(_.duration).sum
    val target = math.max(TinyTaskMs, work / math.max(1, app.peakSlots))
    if (n >= app.peakSlots || s.units.iterator.map(_.duration).max < math.max(MinDriverGapMs, 2 * target)) return None
    Some(Finding("too-few-partitions", Vector(s.id), app.labelOf(app.stages(s.id)),
      Vector(s"$n partitions on a cluster with ${app.peakSlots} slots, longest ran ${Text.time(s.units.iterator.map(_.duration).max)}"),
      "Repartition before this stage. Look for coalesce, a gzip input that cannot be split, a JDBC read without bounds or a global sort",
      _.mapStages(x => if (x.id != s.id) x else x.copy(units = x.units.flatMap(split(_, target))))))
  }

  private def tinyTasks(app: App, s: SimStage): Option[Finding] = {
    val n = s.units.length
    val typical = new Typical(s.units)
    val total = s.units.iterator.map(_.duration).sum
    val overhead = s.units.iterator.map(_.task.overheadMs).sum
    if (n < TinyTaskCount || typical.run >= TinyTaskMs || overhead < total * TinyOverheadShare) return None
    val work = s.units.iterator.map(_.task.runMs).sum
    val target = math.max(app.peakSlots.toLong, work / TinyTaskMs + 1).toInt
    val group = math.max(1, n / math.max(1, target))
    if (group < 2) return None
    def merge(us: Vector[Work]): Work = Work(us.iterator.map(_.task.runMs).sum + typical.overhead, us.head.task)
    Some(Finding("tiny-tasks", Vector(s.id), app.labelOf(app.stages(s.id)),
      Vector(s"$n tasks with a median run time of ${Text.time(typical.run)}, ${Text.percent(overhead, total)} of slot time is task overhead"),
      s"Aim for about ${(n + group - 1) / group} partitions. Compact small input files or lower spark.sql.shuffle.partitions",
      _.mapStages(x => if (x.id != s.id) x else x.copy(units = x.units.grouped(group).map(merge).toVector))))
  }

  private def slowHost(host: String, ratio: Double, model: SimModel): Finding = {
    val count = model.stages.iterator.map(_.units.count(_.task.host == host)).sum
    Finding("slow-host", Vector.empty, host,
      Vector(s"tasks on this host ran ${Text.ratio(ratio)} as long as the same work elsewhere, across $count partitions"),
      "Replace or drain the node. Check for a noisy neighbour, a failing disk or CPU throttling",
      _.mapStages(s => s.copy(units = s.units.map(u => if (u.task.host == host) u.copy(duration = (u.duration / ratio).toLong) else u))))
  }

  private def driverGaps(app: App, clock: WallClock): Option[Finding] = {
    val long = clock.driverGaps.filter { case (from, to) => to - from >= MinDriverGapMs }
    if (long.isEmpty) return None
    def neighbour(from: Long, to: Long): String = {
      val before = app.jobs.filter(_.completed <= from).sortBy(j => (j.completed, j.id)).lastOption
      val after = app.jobs.filter(_.submitted >= to).sortBy(j => (j.submitted, j.id)).headOption
      (before, after) match {
        case (Some(b), Some(a)) => s"between job ${b.id} (${b.label}) and job ${a.id} (${a.label})"
        case (None, Some(a))    => s"before job ${a.id} (${a.label})"
        case (Some(b), None)    => s"after the last job ${b.id} (${b.label})"
        case _                  => "no job ran"
      }
    }
    val endingAt = long.iterator.map { case (from, to) => to -> (to - from) }.toMap
    val beforeJob = app.jobs.iterator.flatMap(j => endingAt.get(j.submitted).map(j.id -> _)).toMap
    val top = long.sortBy { case (from, to) => (from - to, from) }.take(3)
    Some(Finding("driver-gaps", Vector.empty, "driver code between jobs",
      s"${long.length} ${if (long.length == 1) "gap" else "gaps"} of at least ${Text.time(MinDriverGapMs)}, ${Text.time(long.iterator.map(g => g._2 - g._1).sum)} in total" +:
        top.map { case (from, to) => s"${Text.time(to - from)} ${neighbour(from, to)}" },
      "Executors sit idle here. Look for collect and toPandas, file listing, commit renames, planning of huge queries and sleep",
      m => m.copy(
        jobs = m.jobs.map(j => j.copy(offset = math.max(0L, j.offset - beforeJob.getOrElse(j.id, 0L)))),
        tail = math.max(0L, m.tail - long.iterator.collect { case (from, to) if to == app.end => to - from }.sum))))
  }

  def candidates(app: App, clock: WallClock, model: SimModel): Vector[Finding] = {
    val slow = slowHosts(model)
    val perStage = model.stages.flatMap(s =>
      stragglers(app, s, slow) ++ retries(app, s) ++ gcPressure(app, s) ++ tooFewPartitions(app, s) ++ tinyTasks(app, s))
    perStage ++ slow.toVector.sortBy(_._1).map { case (h, r) => slowHost(h, r, model) } ++ driverGaps(app, clock)
  }
}

// ---------------------------------------------------------------- Audit

final case class ScaleRow(factor: Double, slots: Int, wall: Long, slotMillis: Long)

final case class Audit(
    app: App,
    clock: WallClock,
    replay: SimResult,
    floor: Long,
    scales: Vector[ScaleRow],
    findings: Vector[Ranked],
    taskMillis: Long,
    cpuMillis: Long,
    wastedMillis: Long
) {
  def replayError: Double = if (app.wall == 0) 0.0 else math.abs(replay.wall - app.wall).toDouble / app.wall
  def trusted: Boolean = replayError <= Audit.MaxReplayError
  def utilization: Double = if (app.slotMillis == 0) 0.0 else taskMillis.toDouble / app.slotMillis
  def bestSaving: Double = if (replay.wall == 0 || findings.isEmpty) 0.0 else findings.head.savedMs.toDouble / replay.wall

  /** Smallest simulated cluster that stays within `tolerance` of the replayed run. */
  def rightSize(tolerance: Double): Option[ScaleRow] =
    if (!trusted) None else scales.filter(r => r.factor < 1 && r.wall <= replay.wall * (1 + tolerance)).sortBy(_.factor).headOption
}

object Audit {
  val MaxReplayError = 0.15
  val MinSavingShare = 0.01
  val MinSavingMs = 100L

  def of(app: App, factors: Vector[Double]): Audit = {
    val clock = WallClock.of(app)
    val charged = clock.byBucket.valuesIterator.sum
    if (charged != app.wall) throw new IllegalStateException(s"accounted for $charged ms of ${app.wall} ms")
    val model = SimModel.of(app)
    val replay = model.run()
    val scales = factors.distinct.sorted.map { f =>
      val scaled = model.scaled(f)
      val r = if (f == 1.0) replay else scaled.run()
      ScaleRow(f, if (scaled.capacity.isEmpty) 0 else scaled.capacity.map(_._2).max, r.wall, r.slotMillis)
    }
    val threshold = math.max(MinSavingMs, (replay.wall * MinSavingShare).toLong)
    def elapsed(id: Int): Long = { val s = app.stages(id); s.completed - s.submitted }
    // Stages cannot give back more wall clock than they took, so short ones are not worth a replay each.
    def longEnough(f: Finding): Boolean = f.stageIds.isEmpty || f.stageIds.iterator.map(elapsed).sum >= threshold
    val findings = grouped(Diagnosis.candidates(app, clock, model), elapsed)
      .filter(longEnough)
      .map(f => Ranked(f, replay.wall - f.fix(model).run().wall))
      .filter(_.savedMs >= threshold)
      .sortBy(r => (-r.savedMs, r.finding.kind, r.finding.title))
    val tasks = app.stages.valuesIterator.flatMap(_.tasks.iterator).toVector
    Audit(app, clock, replay, model.unbounded.run().wall, scales, findings,
      tasks.iterator.map(_.duration).sum, tasks.iterator.map(_.cpuMs).sum, tasks.iterator.filterNot(_.succeeded).map(_.duration).sum)
  }

  /** Merges one problem seen in many stages of a loop, where each stage alone is too small to notice. */
  private def grouped(findings: Vector[Finding], elapsed: Int => Long): Vector[Finding] =
    findings.groupBy(f => (f.kind, f.title)).valuesIterator.map { same =>
      if (same.length == 1) same.head
      else {
        val worst = same.maxBy(f => f.stageIds.iterator.map(elapsed).sum)
        val ids = same.flatMap(_.stageIds).sorted
        worst.copy(stageIds = ids, fix = m => same.foldLeft(m)((acc, f) => f.fix(acc)),
          evidence = s"seen in ${ids.length} stages with this name, the longest is stage ${worst.stageIds.mkString(",")}:" +: worst.evidence)
      }
    }.toVector
}

/** Where the time went between two runs. The rows add up to the difference in wall clock exactly. */
final case class Delta(bucket: Bucket, label: String, before: Long, after: Long) {
  def change: Long = after - before
}

object Delta {
  def between(before: Audit, after: Audit): Vector[Delta] = {
    def charges(a: Audit): Map[(Bucket, String), Long] = {
      val staged = a.clock.byStage.toVector.map { case ((b, id), ms) => ((b, a.app.labelOf(a.app.stages(id))), ms) }
      val rest = Bucket.all.map { b =>
        ((b, ""), a.clock.of(b) - a.clock.byStage.iterator.collect { case ((k, _), ms) if k == b => ms }.sum)
      }
      (staged ++ rest).groupMapReduce(_._1)(_._2)(_ + _).filter(_._2 != 0)
    }
    val x = charges(before)
    val y = charges(after)
    (x.keySet ++ y.keySet).toVector
      .map { case k @ (b, label) => Delta(b, label, x.getOrElse(k, 0L), y.getOrElse(k, 0L)) }
      .filter(_.change != 0)
      .sortBy(d => (-math.abs(d.change), d.bucket.key, d.label))
  }
}

// ---------------------------------------------------------------- Output

object Text {
  private val MaxLabel = 90

  /** One printable line: log text reaches a terminal, so control characters must not. */
  def oneLine(s: String): String = {
    val flat = s.map(c => if (Character.isISOControl(c)) ' ' else c).trim.replaceAll(" {2,}", " ")
    // A path in a call site hides the part that matters, so keep only the file name.
    val short = flat.replaceAll("(?<= at )\\S*/(?=[^/\\s]+:\\d+$)", "")
    if (short.length <= MaxLabel) short else short.take(MaxLabel - 3) + "..."
  }

  def time(ms: Long): String = {
    val a = math.abs(ms)
    val body =
      if (a < 1000) s"${a}ms"
      else if (a < 60000) String.format(Locale.ROOT, "%.1fs", Double.box(math.floor(a / 100.0) / 10))
      else if (a < 3600000) s"${a / 60000}m${two(a / 1000 % 60)}s"
      else s"${a / 3600000}h${two(a / 60000 % 60)}m"
    if (ms < 0) "-" + body else body
  }

  private def two(n: Long): String = if (n < 10) s"0$n" else n.toString

  def signed(ms: Long): String = if (ms > 0) "+" + time(ms) else time(ms)

  def percent(part: Long, whole: Long): String = share(if (whole == 0) 0.0 else part.toDouble / whole)
  def share(x: Double): String = String.format(Locale.ROOT, "%.1f%%", Double.box(x * 100))
  def ratio(x: Double): String = String.format(Locale.ROOT, if (x < 10) "%.1fx" else "%.0fx", Double.box(x))

  def factor(x: Double): String = java.math.BigDecimal.valueOf(x).stripTrailingZeros.toPlainString + "x"

  def bytes(n: Long): String = {
    val units = Vector("B", "KiB", "MiB", "GiB", "TiB", "PiB")
    var value = n.toDouble
    var i = 0
    while (value >= 1024 && i < units.length - 1) { value /= 1024; i += 1 }
    if (i == 0) s"$n B" else String.format(Locale.ROOT, "%.1f %s", Double.box(value), units(i))
  }

  def hours(slotMs: Long): String = String.format(Locale.ROOT, "%.2f", Double.box(slotMs / 3600000.0))

  def render(a: Audit, o: Options, baseline: Option[Audit]): String = {
    val out = new java.lang.StringBuilder
    def line(s: String = ""): Unit = out.append(s).append('\n')
    def row(cells: (String, Int)*): Unit =
      line(("  " + cells.map { case (s, w) => if (w > 0) s.reverse.padTo(w, ' ').reverse else s.padTo(-w, ' ') }.mkString("  ")).replaceAll("\\s+$", ""))

    line(s"${a.app.name} (${a.app.appId}, Spark ${a.app.sparkVersion})")
    line(s"wall clock ${time(a.app.wall)}, ${a.app.jobs.length} jobs, ${a.app.stages.valuesIterator.count(_.ran)} stages, peak ${a.app.peakSlots} slots")
    line(s"slots were busy ${share(a.utilization)} of the time they were held, ${share(if (a.taskMillis == 0) 0 else a.cpuMillis.toDouble / a.taskMillis)} of busy time was JVM CPU")
    if (a.wastedMillis > 0) line(s"${time(a.wastedMillis)} of task time went to attempts that failed or were killed")
    a.app.warnings.foreach(w => line(s"warning: $w"))
    line()
    line("Where the wall clock went")
    for (b <- Bucket.all if a.clock.of(b) > 0)
      row((time(a.clock.of(b)), 9), (percent(a.clock.of(b), a.app.wall), 6), (b.key, -13), (b.meaning, -1))
    line()
    line(s"Replay ${time(a.replay.wall)} against ${time(a.app.wall)} observed, off by ${share(a.replayError)}")
    if (!a.trusted) line(s"The model does not explain this run to within ${share(Audit.MaxReplayError)}. Treat everything below as a hint only")
    if (a.app.dynamicAllocation) line("Dynamic allocation was on. The rows below scale the executor timeline that was recorded")
    if (a.app.fairScheduler) line("The FAIR scheduler was on. The replay uses FIFO order")
    line()
    line("What a different cluster size would do")
    row(("cores", 6), ("slots", 6), ("wall", 9), ("change", 9), ("slot hours", 10))
    for (r <- a.scales)
      row((factor(r.factor), 6), (r.slots.toString, 6), (time(r.wall), 9), (signed(r.wall - a.replay.wall), 9), (hours(r.slotMillis), 10))
    row(("any", 6), ("", 6), (time(a.floor), 9), (signed(a.floor - a.replay.wall), 9), ("floor, no cluster is faster than this", -1))
    a.rightSize(o.tolerance).foreach(r =>
      line(s"  ${r.slots} slots instead of ${a.app.peakSlots} stay within ${share(o.tolerance)} of this wall clock"))
    line()
    if (a.findings.isEmpty) line(s"No single fix saves ${share(Audit.MinSavingShare)} of the wall clock or more")
    else {
      line("Fixes by simulated wall clock saved, each on its own, savings do not add up")
      for ((r, i) <- a.findings.take(o.top).zipWithIndex) {
        val where = r.finding.stageIds match {
          case Vector()   => ""
          case Vector(id) => s"stage $id: "
          case ids        => s"${ids.length} stages: "
        }
        line(s"  ${i + 1}. ${time(r.savedMs)} (${percent(r.savedMs, a.replay.wall)}) ${r.finding.kind}, $where${r.finding.title}")
        r.finding.evidence.foreach(e => line(s"       $e"))
        line(s"       -> ${r.finding.action}")
      }
      if (a.findings.length > o.top) line(s"  smaller ones not shown: ${a.findings.length - o.top}, raise --top to see them")
    }
    for (b <- baseline) {
      line()
      line(s"Against the baseline: ${time(b.app.wall)} then, ${time(a.app.wall)} now, ${signed(a.app.wall - b.app.wall)}")
      val rows = Delta.between(b, a)
      for (d <- rows.take(o.top)) row((signed(d.change), 9), (d.bucket.key, -13), (s"${time(d.before)} -> ${time(d.after)}", -20), (d.label, -1))
      val rest = rows.drop(o.top)
      if (rest.nonEmpty) row((signed(rest.iterator.map(_.change).sum), 9), (s"${rest.length} smaller changes", -1))
    }
    out.toString
  }

  def json(a: Audit, o: Options, baseline: Option[Audit]): String = {
    val fields = Vector[(String, Any)](
      "application" -> a.app.name,
      "applicationId" -> a.app.appId,
      "sparkVersion" -> a.app.sparkVersion,
      "wallMs" -> a.app.wall,
      "peakSlots" -> a.app.peakSlots,
      "slotMs" -> a.app.slotMillis,
      "taskMs" -> a.taskMillis,
      "wastedTaskMs" -> a.wastedMillis,
      "utilization" -> a.utilization,
      "warnings" -> a.app.warnings,
      "buckets" -> Obj(Bucket.all.map(b => b.key -> a.clock.of(b))),
      "replay" -> Obj(Vector("wallMs" -> a.replay.wall, "error" -> a.replayError, "trusted" -> a.trusted)),
      "floorMs" -> a.floor,
      "scales" -> a.scales.map(r => Obj(Vector("factor" -> r.factor, "slots" -> r.slots, "wallMs" -> r.wall, "slotMs" -> r.slotMillis))),
      "rightSizeSlots" -> a.rightSize(o.tolerance).map(_.slots).orNull[Any],
      "findings" -> a.findings.map(r => Obj(Vector(
        "kind" -> r.finding.kind, "stageIds" -> r.finding.stageIds,
        "title" -> r.finding.title, "savedMs" -> r.savedMs, "evidence" -> r.finding.evidence, "action" -> r.finding.action)))
    ) ++ baseline.map(b => "baseline" -> Obj(Vector(
      "wallMs" -> b.app.wall,
      "changeMs" -> (a.app.wall - b.app.wall),
      "changes" -> Delta.between(b, a).map(d => Obj(Vector("bucket" -> d.bucket.key, "label" -> d.label, "beforeMs" -> d.before, "afterMs" -> d.after)))
    )))
    encode(Obj(fields)) + "\n"
  }

  final case class Obj(fields: Vector[(String, Any)])

  def encode(value: Any): String = value match {
    case null       => "null"
    case Obj(fs)    => fs.map { case (k, v) => encode(k) + ":" + encode(v) }.mkString("{", ",", "}")
    case v: Seq[_]  => v.map(encode).mkString("[", ",", "]")
    case d: Double  => if (d.isNaN || d.isInfinite) "null" else java.math.BigDecimal.valueOf(d).toPlainString
    case s: String =>
      val b = new java.lang.StringBuilder("\"")
      s.foreach {
        case '"'          => b.append("\\\"")
        case '\\'         => b.append("\\\\")
        case c if c < ' ' => b.append(String.format(Locale.ROOT, "\\u%04x", Int.box(c.toInt)))
        case c            => b.append(c)
      }
      b.append('"').toString
    case other => other.toString
  }
}

// ---------------------------------------------------------------- Command line

final case class Options(
    log: String = "",
    baseline: Option[String] = None,
    json: Boolean = false,
    top: Int = 5,
    factors: Vector[Double] = Vector(0.25, 0.5, 0.75, 1.0, 1.5, 2.0, 4.0),
    tolerance: Double = 0.10,
    minUtilization: Option[Double] = None,
    maxSaving: Option[Double] = None,
    maxRegression: Option[Double] = None
)

object SparkWallClockAuditor {
  val ExitOk = 0
  val ExitGateFailed = 1
  val ExitBadInput = 2
  val ExitCannotJudge = 3

  val Usage: String =
    """usage: SparkWallClockAuditor [options] <event log file or eventlog_v2 directory>
      |
      |  --baseline <log>          an earlier run of the same application to compare with
      |  --format text|json        report format, default text
      |  --top N                   findings and baseline rows to print, default 5
      |  --scale A,B,C             cluster sizes to simulate as multiples, default 0.25,0.5,0.75,1,1.5,2,4
      |  --tolerance PCT           slowdown accepted when suggesting a smaller cluster, default 10
      |  --min-utilization PCT     fail when slots were busy less than this
      |  --max-saving PCT          fail when one fix would save more than this share of the wall clock
      |  --max-regression PCT      fail when the run is this much slower than the baseline
      |
      |exit codes: 0 ok, 1 a gate failed, 2 bad usage or unreadable log, 3 a gate was set but the log cannot answer it
      |""".stripMargin

  def parseArgs(args: List[String], o: Options = Options()): Options = args match {
    case Nil =>
      if (o.log.isEmpty) throw new BadInput("no event log given")
      if (o.maxRegression.nonEmpty && o.baseline.isEmpty) throw new BadInput("--max-regression needs --baseline")
      o
    case "--baseline" :: v :: rest        => parseArgs(rest, o.copy(baseline = Some(v)))
    case "--format" :: "text" :: rest     => parseArgs(rest, o.copy(json = false))
    case "--format" :: "json" :: rest     => parseArgs(rest, o.copy(json = true))
    case "--top" :: v :: rest             => parseArgs(rest, o.copy(top = v.toIntOption.filter(_ > 0).getOrElse(throw new BadInput(s"--top needs a positive number, got $v"))))
    case "--scale" :: v :: rest =>
      val fs = v.split(',').toVector.map(x => number("--scale", x.stripSuffix("x")))
      if (fs.exists(f => f <= 0 || f > 1000)) throw new BadInput("--scale takes multiples above 0 and up to 1000")
      parseArgs(rest, o.copy(factors = fs))
    case "--tolerance" :: v :: rest       => parseArgs(rest, o.copy(tolerance = percentArg("--tolerance", v)))
    case "--min-utilization" :: v :: rest => parseArgs(rest, o.copy(minUtilization = Some(percentArg("--min-utilization", v))))
    case "--max-saving" :: v :: rest      => parseArgs(rest, o.copy(maxSaving = Some(percentArg("--max-saving", v))))
    case "--max-regression" :: v :: rest  => parseArgs(rest, o.copy(maxRegression = Some(percentArg("--max-regression", v))))
    case flag :: _ if flag.startsWith("--") => throw new BadInput(s"unknown option or missing value: $flag")
    case path :: rest =>
      if (o.log.nonEmpty) throw new BadInput(s"more than one log given: ${o.log} and $path. Use --baseline to compare two runs")
      parseArgs(rest, o.copy(log = path))
  }

  private def number(flag: String, v: String): Double =
    v.trim.toDoubleOption.filter(d => !d.isNaN && !d.isInfinite).getOrElse(throw new BadInput(s"$flag needs a number, got $v"))

  private def percentArg(flag: String, v: String): Double = {
    val n = number(flag, v.stripSuffix("%"))
    if (n < 0) throw new BadInput(s"$flag cannot be negative")
    n / 100
  }

  /** Gate verdicts: the exit code and one line per gate that did not pass. */
  def judge(a: Audit, o: Options, baseline: Option[Audit]): (Int, Vector[String]) = {
    val failed = new ArrayBuffer[String]()
    val unknown = new ArrayBuffer[String]()
    val partial = a.app.warnings.nonEmpty
    for (min <- o.minUtilization) {
      if (a.app.slotMillis == 0) unknown += "min-utilization: the log has no executors"
      else if (partial) unknown += "min-utilization: the log is incomplete, see the warnings"
      else if (a.utilization < min) failed += s"min-utilization: slots were busy ${Text.share(a.utilization)}, the limit is ${Text.share(min)}"
    }
    for (max <- o.maxSaving) {
      if (partial) unknown += "max-saving: the log is incomplete, see the warnings"
      else if (!a.trusted) unknown += s"max-saving: the replay is off by ${Text.share(a.replayError)}"
      else if (a.bestSaving > max) failed += s"max-saving: ${a.findings.head.finding.kind} costs ${Text.share(a.bestSaving)}, the limit is ${Text.share(max)}"
    }
    for (max <- o.maxRegression; b <- baseline) {
      if (partial || b.app.warnings.nonEmpty) unknown += "max-regression: one of the logs is incomplete, see the warnings"
      else if (b.app.wall == 0) unknown += "max-regression: the baseline has no wall clock"
      else {
        val growth = (a.app.wall - b.app.wall).toDouble / b.app.wall
        if (growth > max) failed += s"max-regression: ${Text.share(growth)} slower than the baseline, the limit is ${Text.share(max)}"
      }
    }
    val code = if (failed.nonEmpty) ExitGateFailed else if (unknown.nonEmpty) ExitCannotJudge else ExitOk
    (code, failed.toVector ++ unknown)
  }

  def run(args: List[String], out: String => Unit, err: String => Unit): Int =
    if (args.contains("--help") || args.contains("-h")) { out(Usage); ExitOk }
    else
      try {
        val o = parseArgs(args)
        val audit = Audit.of(EventLog.load(Paths.get(o.log)), o.factors)
        val baseline = o.baseline.map(b => Audit.of(EventLog.load(Paths.get(b)), Vector(1.0)))
        baseline.foreach(_.app.warnings.foreach(w => err(s"baseline warning: $w\n")))
        out(if (o.json) Text.json(audit, o, baseline) else Text.render(audit, o, baseline))
        val (code, messages) = judge(audit, o, baseline)
        messages.foreach(m => err(s"gate $m\n"))
        code
      } catch {
        case e: BadInput    => err(s"error: ${e.getMessage}\n"); ExitBadInput
        case e: IOException => err(s"error: ${e.getClass.getSimpleName}: ${e.getMessage}\n"); ExitBadInput
        case e: java.nio.file.InvalidPathException => err(s"error: ${e.getMessage}\n"); ExitBadInput
      }

  def main(args: Array[String]): Unit = {
    val utf8 = new java.io.PrintStream(new java.io.FileOutputStream(java.io.FileDescriptor.out), false, "UTF-8")
    val code = run(args.toList, s => utf8.print(s), s => System.err.print(s))
    utf8.flush()
    if (code != ExitOk) System.exit(code)
  }
}
