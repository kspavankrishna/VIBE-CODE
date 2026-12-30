# Classpath Linkage Auditor

Finds the `NoSuchMethodError`, `NoClassDefFoundError` and `AbstractMethodError` waiting in your JVM classpath before you deploy it. It reads the bytecode of every jar, applies the same linking rules as the JVM and shows the call path from your own code to the broken call.

**Language:** Kotlin | **Lines:** 2434 | **Added:** 2026-12-29

## What this solves

You bump one dependency. The build is green, the tests pass and the service starts. Two hours later a request takes a path nobody tested and dies with this:

```text
java.lang.NoSuchMethodError: 'void org.yaml.snakeyaml.parser.ParserImpl.<init>(
    org.yaml.snakeyaml.reader.StreamReader, org.yaml.snakeyaml.LoaderOptions)'
```

This is dependency hell on the JVM. Library A was compiled against version 2 of a jar and Gradle or Maven picked version 1 because something else asked for it. Your compiler never sees the problem, because it only compiles your code. It does not check whether the jars you downloaded still fit each other.

The usual tools do not answer the real question:

- **`mvn dependency:tree` and `gradle dependencies`** show that versions differ. They cannot tell you if the difference breaks anything. Most of the time it does not.
- **Duplicate class checkers** list overlapping jars and leave you to guess which overlap matters.
- **A plain scan for missing references** reports hundreds of hits on a healthy Spring or Netty classpath, because libraries contain code for optional dependencies you never installed. After a week nobody reads the output.

This tool checks every reference the way the JVM would, then works out which broken ones your application can reach.

## Why I built it

I wanted a check for CI that fails for one reason only: this deployment will throw a linkage error on a path you can hit, here is the path and here is the jar to change. If it stays quiet on a healthy classpath, people keep it switched on.

The second reason was trust. Linking rules are full of corners and it is easy to write a checker that looks right and is wrong. So the test suite does not only compare against my own expectations. It generates libraries, changes them, runs real programs on HotSpot and insists that the prediction matches what the JVM throws.

## When to use it

- You get `NoSuchMethodError`, `NoSuchFieldError` or `NoClassDefFoundError` at runtime and want to know which jar is wrong.
- You are upgrading Spring Boot, Jackson, Guava, Netty, gRPC, Kotlin or the JDK and want a safety check in the pull request.
- You exclude or force transitive dependencies in Gradle or Maven and want proof that the result still links.
- You build a small runtime image with `jlink` and need to know that no module is missing.
- You move from `javax` to `jakarta` and want to see which jars still disagree.
- You ship a shaded jar, a war or a Spring Boot fat jar and want to audit the thing you actually ship.

It checks a flat classpath. It does not model OSGi, JPMS module paths or plugin class loaders that hide classes from each other.

## How it works

**Building the classpath.** `ClasspathLoader` expands what you pass in the way the JVM would. It opens Spring Boot jars and wars, follows `Class-Path` in the manifest, expands `lib/*` and picks the right class from multi release jars for the target Java version. The first copy of a class wins, as it does at runtime.

**The target runtime.** `TargetJdk` reads class headers from the JDK you will run on, not the one you build with. Point `--jdk-home` at another JDK or at a `jlink` image. It knows which packages each module exports, so use of internal JDK classes is caught too.

**Reading bytecode.** `ClassFileParser` is a small class file parser with no dependencies. It walks the instructions of every method and records each field, method and class they touch, including the ones hidden in lambdas and method references. References that exist in the constant pool but are never executed are ignored.

**Linking rules.** `Linker` follows the JVM specification for resolving members, checking access and selecting the method for a virtual call. Each finding has a `Kind`, which is the exact error you would see:

| Error | Typical cause |
|---|---|
| `NoClassDefFoundError` | A class was removed, or a class catches an exception type that is gone |
| `NoSuchMethodError` | A method was removed, or only its return type changed |
| `NoSuchFieldError` | A field was removed or changed type |
| `IncompatibleClassChangeError` | Static became instance, a class became an interface, or something became final or sealed |
| `AbstractMethodError` | An interface gained a method that an older implementation does not have |
| `IllegalAccessError` | Something became private, or a JDK package is not exported |
| `InstantiationError` | A class became abstract |
| `UnsupportedClassVersionError` | A jar was compiled for a newer Java than the target |

**Reachability.** `Reachability` starts from your classes and follows calls. A call on an interface only leads to implementations that are created somewhere on a reachable path. This is called rapid type analysis. The JDK is treated as a black box: if a reachable object overrides a JDK method such as `Runnable.run`, that method is assumed to be called. Class literals, `ServiceLoader` providers and strings that name a class on the classpath are followed as well.

**Guards.** Libraries probe for features by calling something and catching the error. `swallows` checks that the handler really recovers. The hidden `catch Throwable` that the compiler generates for try with resources only rethrows, so it does not count. A caught `NoClassDefFoundError` does not excuse a `NoSuchMethodError` in the same block. `Track` keeps this apart for each kind of error along each call path.

**Tiers.** Every finding ends up in one `Tier`:

| Tier | Meaning | Fails CI by default |
|---|---|---|
| `REACHABLE` | Your code can hit it and nothing catches it | Yes |
| `OPTIONAL` | Only libraries ask for it and that library is not installed in any version | No |
| `GUARDED` | Reachable, but the code catches the error | No |
| `UNREACHED` | Broken, but no path from your code was found | No |

`isLibraryPresent` separates the first two. If other classes from the same package are on the classpath, you have the wrong version and that is a real problem. If nothing from that library is there, it is most likely an optional integration.

**Naming the cause.** One wrong jar can produce dozens of findings. `appendCauses` groups them so the first lines tell you which jar does not fit which.

## Usage

You need Java 11 or newer to run it and the Kotlin compiler to build it. The tests run on JDK 21 with Kotlin 2.1 and I also ran the tool on Java 11 and 17. There are no other dependencies.

```bash
kotlinc ClasspathLinkageAuditor.kt -include-runtime -d auditor.jar
java -jar auditor.jar build/classes/java/main:libs/a.jar:libs/b.jar
java -jar auditor.jar app-boot.jar
```

On Windows use `;` between entries, the same as for `java -cp`.

With Maven, write the classpath to a file and pass it with `@`:

```bash
mvn dependency:build-classpath -Dmdep.outputFile=cp.txt
java -jar auditor.jar target/classes @cp.txt
```

With Gradle, add a task that prints the runtime classpath:

```kotlin
tasks.register("printClasspath") {
    dependsOn("classes")
    val path = sourceSets["main"].runtimeClasspath
    doLast { println(path.asPath) }
}
```

```bash
./gradlew -q printClasspath > cp.txt
java -jar auditor.jar @cp.txt
```

Gradle also lists resource folders that may not exist. They are skipped with a note, the same way `java` skips them. A missing jar stops the audit with exit code 2.

This is real output for an app that reads YAML with Jackson 2.18.2 while SnakeYAML is held back at 1.26. I cut the first finding and shortened nothing else:

```text
Target      JDK 21.0.13.1 at /usr/lib/jvm/java-21-openjdk-amd64
Classpath   6 entries, 1275 classes
Reached     7484 methods from 1 application class

REACHABLE  2  application code can hit these
  Cause: snakeyaml-1.26.jar does not match jackson-dataformat-yaml-2.18.2.jar. 2 findings

2. NoSuchMethodError  org.yaml.snakeyaml.parser.ParserImpl.<init>(org.yaml.snakeyaml.reader.StreamReader, org.yaml.snakeyaml.LoaderOptions): void
   Why     the class has no method with this exact signature
   Found   org.yaml.snakeyaml.parser.ParserImpl is loaded from snakeyaml-1.26.jar
   Found   it has <init>(org.yaml.snakeyaml.reader.StreamReader): void
   Found   it has <init>(org.yaml.snakeyaml.scanner.Scanner): void
   At      com.fasterxml.jackson.dataformat.yaml.YAMLParser.<init>(YAMLParser.java:196) in jackson-dataformat-yaml-2.18.2.jar
   Path    app.Main.main(Main.java:6)
           -> com.fasterxml.jackson.databind.ObjectMapper.readTree(ObjectMapper.java:3281)
           -> com.fasterxml.jackson.core.JsonFactory.createParser(JsonFactory.java:1357)
           -> com.fasterxml.jackson.dataformat.yaml.YAMLFactory._createParser(YAMLFactory.java:15)
           -> com.fasterxml.jackson.dataformat.yaml.YAMLFactory._createParser(YAMLFactory.java:518)
           -> com.fasterxml.jackson.dataformat.yaml.YAMLParser.<init>(YAMLParser.java:196)
```

Running that app throws the same error at the same line, `YAMLParser.java:196`. With SnakeYAML 2.3 the app works and the audit has no findings at all.

| Option | What it does |
|---|---|
| `--jdk-home DIR` | JDK or `jlink` image to check against. Default is the running one |
| `--app GLOB` | Classpath entries that hold your code, matched on file name |
| `--root GLOB` | Classes that are your code. Use it for shaded jars, such as `com.acme.**` |
| `--provided PATH` | Jars the container supplies, such as the servlet API. Used for lookups and not audited |
| `--ignore GLOB` | Skip findings whose target class matches |
| `--add-exports M/P` | Same meaning as the `java` flag |
| `--add-modules M` | Same meaning as the `java` flag |
| `--baseline FILE` | Hide known findings unless they got worse |
| `--write-baseline FILE` | Save the current findings and exit 0 |
| `--fail-on TIER` | `reachable`, `optional`, `guarded`, `unreached` or `never` |
| `--all` | List every finding |
| `--json` | Print the full report as JSON |

Exit code 0 means passed, 1 means findings at or above `--fail-on` and 2 means bad input.

If you pass neither `--app` nor `--root`, your code is `BOOT-INF/classes` or `WEB-INF/classes` when there is one. Otherwise it is every class directory on the classpath. If there are only jars, it is the first one.

To add it to a project that already has problems, save a baseline and commit it:

```bash
java -jar auditor.jar --write-baseline linkage-baseline.txt @cp.txt
java -jar auditor.jar --baseline linkage-baseline.txt @cp.txt
```

The baseline stores the tier of each finding. If something was unreached when you accepted it and a code change makes it reachable, it comes back.

Run the tests with a JDK 17 or newer. The two numbers are optional: a random seed and how many library changes to try.

```bash
kotlinc ClasspathLinkageAuditor.kt ClasspathLinkageAuditorTest.kt -include-runtime -d tests.jar
java -cp tests.jar ClasspathLinkageAuditorTestKt 1 40
```

## Notes

**How I checked it.** The fuzz test builds a random Java library, compiles small programs against it, applies random breaking changes and runs each program on HotSpot. Every way of touching a type gets its own program, so one wrong prediction cannot hide behind another. Over 12 seeds that was 78,341 programs and the audit agreed with the JVM on all of them, apart from 49 `BootstrapMethodError` cases that are out of scope as described below. I also broke the linking rules on purpose to confirm that the tests notice.

**The fuzzer taught me things.** The JVM resolves every type named in a lambda's signature, so a method reference can fail with `IllegalAccessError` even when the method itself is fine. When two interfaces bring clashing default methods, HotSpot throws `AbstractMethodError` for a call through the interface and `IncompatibleClassChangeError` for a call through the class. The tool copies both.

**It found a bug in itself.** I first wrote that it runs on Java 11. Then I pointed it at its own jar with a Java 11 runtime in `--jdk-home` and it reported `NoSuchMethodError java.util.stream.Stream.toList(): java.util.List`. That method arrived in Java 16. Running it on Java 11 crashed at the line it named. It is fixed now.

**Noise on healthy classpaths.** A small Spring 6.2 app with Logback that runs fine has 0 reachable findings, 78 optional ones and 205 unreached ones. A plain scan would show all of them as errors.

**Speed.** 46 classpath entries with 18,490 classes took 2.5 seconds on a 4 core cloud machine.

**Reachable is a careful guess.** The audit assumes that every branch can run. A finding behind a feature flag you never turn on is still listed as reachable. Nothing is executed, so it cannot know.

**Unreached is not proof of safety.** Class names built at runtime, Spring auto configuration files and libraries that call methods by reflection are invisible to static analysis. Your own classes are all treated as entry points, which covers most dependency injection. For the rest, run with `--fail-on unreached` once in a while and read the list.

**A forgotten dependency can look optional.** If you exclude a whole library that another library truly needs, it shows up as `OPTIONAL`. Your own code asking for a missing class is always `REACHABLE`. Use `--fail-on optional` together with a baseline if you want the strict version.

**Catching Throwable in your own code does not count as a guard.** In a library it is usually a feature probe. In an application it is usually a request handler that turns the crash into a 500 and the feature is still broken.

**Out of scope.** When a class stops extending a type that callers assign it to, the JVM throws `VerifyError`, or `BootstrapMethodError` for a lambda. Predicting that needs data flow analysis, which this tool does not do. It also does not know about methods that the JDK itself calls on your drivers and finds missing.

**Order inside a wildcard.** The JVM does not promise an order for `lib/*`. The audit sorts by file name and warns you when two jars from the same wildcard contain different versions of a class.
