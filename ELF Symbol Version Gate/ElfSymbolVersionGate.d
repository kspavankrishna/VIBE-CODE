module ElfSymbolVersionGate;

import std.algorithm.comparison : max, min;
import std.algorithm.iteration : map;
import std.algorithm.searching : all, any, canFind, startsWith;
import std.algorithm.sorting : sort;
import std.array : join, split;
import std.ascii : isDigit;
import std.conv : to;
import std.file : DirEntry, SpanMode, dirEntries, exists, getSize, isDir;
import std.format : format;
import std.getopt : getopt;
import std.json : JSONValue;
import std.mmfile : MmFile;
import std.path : baseName, globMatch;
import std.stdio : stderr, writeln, writefln;
import std.string : lastIndexOf, indexOf;
import std.zip : ZipArchive, ArchiveMember;

enum string ToolName = "ElfSymbolVersionGate";
enum string SchemaId = "elf-symbol-version-gate/1";

enum int ExitOk = 0;
enum int ExitGate = 1;
enum int ExitUsage = 2;

enum ulong DefaultMaxBytes = 4UL << 30;
enum size_t DefaultSampleSymbols = 8;
enum size_t DefaultFindingLines = 20;
enum ulong MaxVersionRecords = 65_536;
enum ulong MaxSymbols = 16_000_000;
enum ulong MaxDynamicEntries = 1_000_000;
enum size_t MinElfHeader = 52;

enum uint PtLoad = 1;
enum uint PtDynamic = 2;
enum uint PtInterp = 3;
enum ulong PnXnum = 0xffff;
enum uint ShtDynsym = 11;

enum ulong DtNull = 0;
enum ulong DtNeeded = 1;
enum ulong DtHash = 4;
enum ulong DtStrtab = 5;
enum ulong DtSymtab = 6;
enum ulong DtStrsz = 10;
enum ulong DtSyment = 11;
enum ulong DtSoname = 14;
enum ulong DtRpath = 15;
enum ulong DtRunpath = 29;
enum ulong DtGnuHash = 0x6ffffef5;
enum ulong DtVersym = 0x6ffffff0;
enum ulong DtVerdef = 0x6ffffffc;
enum ulong DtVerdefnum = 0x6ffffffd;
enum ulong DtVerneed = 0x6ffffffe;
enum ulong DtVerneednum = 0x6fffffff;

enum ubyte StbLocal = 0;
enum ubyte StbGlobal = 1;
enum ubyte StbWeak = 2;
enum ubyte StbGnuUnique = 10;

enum ubyte SttNotype = 0;
enum ubyte SttObject = 1;
enum ubyte SttFunc = 2;
enum ubyte SttSection = 3;
enum ubyte SttFile = 4;
enum ubyte SttCommon = 5;
enum ubyte SttTls = 6;
enum ubyte SttGnuIfunc = 10;

enum ubyte StvDefault = 0;
enum ubyte StvProtected = 3;

enum ushort ShnUndef = 0;
enum ushort ShnAbs = 0xfff1;

enum ushort VersymHidden = 0x8000;
enum ushort VersymIndexMask = 0x7fff;
enum ushort VerFlagBase = 0x1;
enum ushort VerFlagWeak = 0x2;

enum string LevelViolation = "violation";
enum string LevelWarning = "warning";
enum string LevelInfo = "info";

enum string UsageText = `usage:
  ElfSymbolVersionGate check [options] PATH...
  ElfSymbolVersionGate diff  [options] OLD NEW
  ElfSymbolVersionGate profiles

PATH, OLD and NEW may be ELF files, directories (walked recursively, symlinks
skipped) or zip based archives such as .whl, .jar, .apk and .aar.

options:
  --profile NAME          start from a named ceiling set (see: profiles)
  --max NS=VERSION        ceiling for one version namespace, repeatable,
                          overrides the profile (e.g. --max GLIBC=2.28)
  --allow-private         accept GLIBC_PRIVATE style requirements
  --allow-needed GLOB     allowed DT_NEEDED library, repeatable; when given,
                          anything else that is not bundled is a violation
  --symbols N             symbols shown per requirement, 0 for all (default 8)
  --max-bytes N           skip files and archive members larger than N bytes
  --fail-on-floor-raise   diff: a raised version floor is a violation
  --strict                warnings also fail the gate
  --json                  machine readable report on stdout

exit codes: 0 pass, 1 gate failed, 2 usage or input error`;

final class ElfError : Exception
{
    this(string msg, string file = __FILE__, size_t line = __LINE__) { super(msg, file, line); }
}

final class UsageError : Exception
{
    this(string msg, string file = __FILE__, size_t line = __LINE__) { super(msg, file, line); }
}

struct Profile
{
    string name;
    string glibc;
    string glibcxx;
    string note;
}

immutable Profile[] Profiles = [
    Profile("manylinux2014", "2.17", "3.4.19", "CentOS 7 userland, alias of manylinux_2_17"),
    Profile("manylinux_2_17", "2.17", "3.4.19", "CentOS 7 userland"),
    Profile("manylinux_2_28", "2.28", "3.4.25", "AlmaLinux 8 and RHEL 8 userland"),
    Profile("manylinux_2_34", "2.34", "3.4.29", "AlmaLinux 9 and RHEL 9 userland"),
    Profile("rhel8", "2.28", "3.4.25", "RHEL 8, Rocky 8, AlmaLinux 8"),
    Profile("rhel9", "2.34", "3.4.29", "RHEL 9, Rocky 9, AlmaLinux 9"),
    Profile("amazonlinux2", "2.26", "3.4.24", "Amazon Linux 2"),
    Profile("amazonlinux2023", "2.34", "3.4.29", "Amazon Linux 2023"),
    Profile("debian11", "2.31", "3.4.28", "Debian 11 bullseye"),
    Profile("debian12", "2.36", "3.4.30", "Debian 12 bookworm"),
    Profile("ubuntu20.04", "2.31", "3.4.28", "Ubuntu 20.04 focal"),
    Profile("ubuntu22.04", "2.35", "3.4.30", "Ubuntu 22.04 jammy"),
    Profile("ubuntu24.04", "2.39", "3.4.33", "Ubuntu 24.04 noble"),
];

// ---------------------------------------------------------------------------
// Bounds checked byte access
// ---------------------------------------------------------------------------

struct Bytes
{
    const(ubyte)[] data;
    bool little;

    void need(ulong off, ulong n) const
    {
        if (off > data.length || n > data.length - off)
            throw new ElfError(format("read of %d bytes at offset 0x%x runs past the end of the %d byte file",
                n, off, data.length));
    }

    ubyte u8(ulong off) const
    {
        need(off, 1);
        return data[cast(size_t) off];
    }

    ushort u16(ulong off) const
    {
        need(off, 2);
        const o = cast(size_t) off;
        const uint b0 = data[o];
        const uint b1 = data[o + 1];
        return cast(ushort)(little ? (b0 | (b1 << 8)) : ((b0 << 8) | b1));
    }

    uint u32(ulong off) const
    {
        need(off, 4);
        const o = cast(size_t) off;
        uint v = 0;
        foreach (i; 0 .. 4)
        {
            const uint bv = data[o + i];
            v |= little ? (bv << (8 * i)) : (bv << (8 * (3 - i)));
        }
        return v;
    }

    ulong u64(ulong off) const
    {
        need(off, 8);
        const o = cast(size_t) off;
        ulong v = 0;
        foreach (i; 0 .. 8)
        {
            const ulong bv = data[o + i];
            v |= little ? (bv << (8 * i)) : (bv << (8 * (7 - i)));
        }
        return v;
    }

    /// NUL terminated string starting at off that must end before `end`.
    string cstr(ulong off, ulong end) const
    {
        if (end > data.length)
            end = data.length;
        if (off >= end)
            throw new ElfError(format("string at offset 0x%x lies outside its table", off));
        const s = cast(size_t) off;
        const e = cast(size_t) end;
        foreach (i; s .. e)
            if (data[i] == 0)
                return printable(data[s .. i]);
        throw new ElfError(format("string at offset 0x%x is not NUL terminated inside its table", off));
    }
}

/// Symbol and library names are bytes, not UTF-8. Escape anything outside
/// printable ASCII so terminals and JSON encoders never choke on them.
string printable(const(ubyte)[] raw)
{
    bool clean = true;
    foreach (c; raw)
        if (c < 0x20 || c >= 0x7f)
        {
            clean = false;
            break;
        }
    if (clean)
        return (cast(const(char)[]) raw).idup;
    char[] outBuf;
    outBuf.reserve(raw.length + 16);
    foreach (c; raw)
    {
        if (c < 0x20 || c >= 0x7f)
            outBuf ~= format("\\x%02x", c);
        else
            outBuf ~= cast(char) c;
    }
    return outBuf.idup;
}

bool hasElfMagic(const(ubyte)[] d)
{
    return d.length >= 4 && d[0] == 0x7f && d[1] == 'E' && d[2] == 'L' && d[3] == 'F';
}

bool hasZipMagic(const(ubyte)[] d)
{
    return d.length >= 4 && d[0] == 'P' && d[1] == 'K'
        && ((d[2] == 3 && d[3] == 4) || (d[2] == 5 && d[3] == 6));
}

/// The SysV ELF hash. glibc compares vna_hash before it compares names, so a
/// record whose hash disagrees with its name can never be satisfied.
uint elfHash(string s)
{
    uint h = 0;
    foreach (char c; s)
    {
        h = (h << 4) + cast(ubyte) c;
        const g = h & 0xf000_0000;
        if (g)
            h ^= g >> 24;
        h &= ~g;
    }
    return h;
}

// ---------------------------------------------------------------------------
// Version tags such as GLIBC_2.2.5, GLIBCXX_3.4.30, CXXABI_TM_1, GLIBC_PRIVATE
// ---------------------------------------------------------------------------

struct VersionTag
{
    string raw;
    string ns;
    string label;
    uint[] parts;
    bool numeric;
}

VersionTag parseTag(string raw)
{
    VersionTag t;
    t.raw = raw;
    t.ns = raw;
    const cut = raw.lastIndexOf('_');
    if (cut <= 0 || cast(size_t) cut + 1 >= raw.length)
        return t;
    string rest = raw[cast(size_t) cut + 1 .. $];
    t.ns = raw[0 .. cast(size_t) cut];
    t.label = rest;
    if (!isDigit(rest[0]))
        return t;
    uint[] parts;
    foreach (piece; rest.split('.'))
    {
        if (piece.length == 0 || piece.length > 9 || !piece.all!(c => isDigit(c)))
            return t;
        parts ~= piece.to!uint;
    }
    t.parts = parts;
    t.numeric = true;
    return t;
}

int compareParts(const(uint)[] a, const(uint)[] b)
{
    foreach (i; 0 .. max(a.length, b.length))
    {
        const x = i < a.length ? a[i] : 0;
        const y = i < b.length ? b[i] : 0;
        if (x != y)
            return x < y ? -1 : 1;
    }
    return 0;
}

int compareTags(const VersionTag a, const VersionTag b)
{
    if (a.ns != b.ns)
        return a.ns < b.ns ? -1 : 1;
    if (a.numeric != b.numeric)
        return a.numeric ? -1 : 1;
    if (!a.numeric)
        return a.label == b.label ? 0 : (a.label < b.label ? -1 : 1);
    return compareParts(a.parts, b.parts);
}

string partsText(const(uint)[] parts)
{
    return parts.map!(p => p.to!string).join(".");
}

// ---------------------------------------------------------------------------
// ELF model
// ---------------------------------------------------------------------------

struct Segment
{
    uint type;
    ulong offset;
    ulong vaddr;
    ulong filesz;
}

struct Section
{
    uint type;
    ulong addr;
    ulong offset;
    ulong size;
    ulong entsize;
    uint info;
}

struct Need
{
    string library;
    string version_;
    ushort index;
    bool weak;
    bool hashOk;
    size_t refs;
    size_t weakRefs;
    string[] sample;
}

struct Export
{
    string name;
    string version_;
    bool defaultVersion;
    ubyte bind;
    ubyte type;
    ubyte visibility;
    ulong size;

    string key() const { return name ~ "@" ~ version_; }

    string display() const
    {
        if (version_.length == 0)
            return name;
        return name ~ (defaultVersion ? "@@" : "@") ~ version_;
    }
}

struct Image
{
    string display;
    bool is64;
    bool little;
    ushort etype;
    ushort machine;
    bool hasDynamic;
    string interp;
    string soname;
    string[] needed;
    string[] runpath;
    string runpathTag;
    Need[] needs;
    string[] versionDefs;
    string baseVersion;
    Export[] exports;
    size_t undefinedCount;
    string[] warnings;
}

Segment readSegment(const Bytes b, bool is64, ulong o)
{
    Segment s;
    s.type = b.u32(o);
    if (is64)
    {
        s.offset = b.u64(o + 8);
        s.vaddr = b.u64(o + 16);
        s.filesz = b.u64(o + 32);
    }
    else
    {
        s.offset = b.u32(o + 4);
        s.vaddr = b.u32(o + 8);
        s.filesz = b.u32(o + 16);
    }
    return s;
}

Section readSection(const Bytes b, bool is64, ulong o)
{
    Section s;
    s.type = b.u32(o + 4);
    if (is64)
    {
        s.addr = b.u64(o + 16);
        s.offset = b.u64(o + 24);
        s.size = b.u64(o + 32);
        s.info = b.u32(o + 44);
        s.entsize = b.u64(o + 56);
    }
    else
    {
        s.addr = b.u32(o + 12);
        s.offset = b.u32(o + 16);
        s.size = b.u32(o + 20);
        s.info = b.u32(o + 28);
        s.entsize = b.u32(o + 36);
    }
    return s;
}

Section[] readSections(const Bytes b, bool is64, ulong shoff, ulong shentsize, ulong shnum, ref ulong phnum)
{
    const ulong minEnt = is64 ? 64 : 40;
    if (shentsize < minEnt)
        throw new ElfError(format("section header entry size %d is smaller than %d", shentsize, minEnt));
    if (shoff >= b.data.length)
        throw new ElfError("section header table starts past the end of the file");
    const first = readSection(b, is64, shoff);
    if (shnum == 0)
        shnum = first.size;
    if (phnum == PnXnum)
        phnum = first.info;
    if (shnum > (b.data.length - shoff) / shentsize)
        throw new ElfError(format("%d section headers do not fit in the file", shnum));
    Section[] secs;
    secs.reserve(cast(size_t) shnum);
    foreach (i; 0 .. shnum)
        secs ~= readSection(b, is64, shoff + i * shentsize);
    return secs;
}

/// Parses what the dynamic loader parses: program headers, PT_DYNAMIC and the
/// tables it points at. Section headers are only a fallback because strip
/// tools and packers are free to remove or corrupt them.
Image parseElf(string display, const(ubyte)[] data, size_t sampleCap)
{
    if (data.length < MinElfHeader || !hasElfMagic(data))
        throw new ElfError("not an ELF file or truncated before the ELF header ends");
    const cls = data[4];
    const enc = data[5];
    if (cls != 1 && cls != 2)
        throw new ElfError(format("unknown ELF class %d", cls));
    if (enc != 1 && enc != 2)
        throw new ElfError(format("unknown ELF data encoding %d", enc));

    Image img;
    img.display = display;
    img.is64 = cls == 2;
    img.little = enc == 1;
    const is64 = img.is64;
    const b = Bytes(data, img.little);
    img.etype = b.u16(16);
    img.machine = b.u16(18);

    ulong phoff, shoff, phentsize, phnum, shentsize, shnum;
    if (is64)
    {
        if (data.length < 64)
            throw new ElfError("truncated ELF64 header");
        phoff = b.u64(32);
        shoff = b.u64(40);
        phentsize = b.u16(54);
        phnum = b.u16(56);
        shentsize = b.u16(58);
        shnum = b.u16(60);
    }
    else
    {
        phoff = b.u32(28);
        shoff = b.u32(32);
        phentsize = b.u16(42);
        phnum = b.u16(44);
        shentsize = b.u16(46);
        shnum = b.u16(48);
    }

    Section[] secs;
    if (shoff != 0)
    {
        try
            secs = readSections(b, is64, shoff, shentsize, shnum, phnum);
        catch (ElfError e)
        {
            if (phnum == PnXnum)
                throw new ElfError("program header count is stored in section 0 but section headers are unreadable: " ~ e.msg);
            img.warnings ~= "section headers ignored: " ~ e.msg;
        }
    }

    Segment[] segs;
    if (phnum)
    {
        const ulong minPh = is64 ? 56 : 32;
        if (phentsize < minPh)
            throw new ElfError(format("program header entry size %d is smaller than %d", phentsize, minPh));
        if (phoff >= data.length || phnum > (data.length - phoff) / phentsize)
            throw new ElfError("program header table does not fit in the file");
        foreach (i; 0 .. phnum)
            segs ~= readSegment(b, is64, phoff + i * phentsize);
    }

    ptrdiff_t dynIdx = -1;
    foreach (i, ref s; segs)
    {
        if (s.type == PtDynamic && dynIdx < 0)
            dynIdx = cast(ptrdiff_t) i;
        if (s.type == PtInterp)
        {
            try
            {
                const end = s.filesz >= data.length ? data.length : s.offset + s.filesz;
                img.interp = b.cstr(s.offset, end);
            }
            catch (ElfError e)
                img.warnings ~= "PT_INTERP unreadable: " ~ e.msg;
        }
    }
    if (dynIdx < 0)
        return img;
    img.hasDynamic = true;

    ulong resolve(ulong vaddr, string what)
    {
        foreach (ref s; segs)
            if (s.type == PtLoad && vaddr >= s.vaddr && vaddr - s.vaddr < s.filesz)
            {
                const off = s.offset + (vaddr - s.vaddr);
                if (off >= data.length)
                    throw new ElfError(format("%s at 0x%x maps past the end of the file, it looks truncated", what, vaddr));
                return off;
            }
        foreach (ref s; secs)
            if (s.addr != 0 && s.addr == vaddr && s.offset < data.length)
                return s.offset;
        throw new ElfError(format("%s address 0x%x is not inside any loadable segment", what, vaddr));
    }

    // Dynamic table.
    const ds = segs[cast(size_t) dynIdx];
    const ulong dentSize = is64 ? 16 : 8;
    if (ds.offset >= data.length)
        throw new ElfError("PT_DYNAMIC starts past the end of the file");
    const ulong dynCount = min(min(ds.filesz, data.length - ds.offset) / dentSize, MaxDynamicEntries);
    ulong[ulong] dyn;
    ulong[] neededOffs;
    bool sawNull = false;
    foreach (i; 0 .. dynCount)
    {
        const o = ds.offset + i * dentSize;
        const ulong tag = is64 ? b.u64(o) : b.u32(o);
        const ulong val = is64 ? b.u64(o + 8) : b.u32(o + 4);
        if (tag == DtNull)
        {
            sawNull = true;
            break;
        }
        if (tag == DtNeeded)
            neededOffs ~= val;
        else
            dyn[tag] = val;
    }
    if (!sawNull)
        img.warnings ~= "dynamic table has no DT_NULL terminator";

    ulong strOff = 0;
    ulong strEnd = 0;
    bool haveStr = false;
    if (auto p = DtStrtab in dyn)
    {
        strOff = resolve(*p, "DT_STRTAB");
        const strSz = dyn.get(DtStrsz, 0UL);
        if (strSz == 0)
            img.warnings ~= "DT_STRSZ missing, string reads are bounded by the file size only";
        strEnd = (strSz != 0 && strSz <= data.length - strOff) ? strOff + strSz : data.length;
        haveStr = true;
    }

    string dstr(ulong off)
    {
        if (!haveStr)
            throw new ElfError("dynamic table references strings but has no DT_STRTAB");
        if (off >= strEnd - strOff)
            throw new ElfError(format("string offset 0x%x is outside the %d byte dynamic string table", off, strEnd - strOff));
        return b.cstr(strOff + off, strEnd);
    }

    foreach (o; neededOffs)
        img.needed ~= dstr(o);
    if (auto p = DtSoname in dyn)
        img.soname = dstr(*p);
    if (auto p = DtRunpath in dyn)
    {
        img.runpath = dstr(*p).split(':');
        img.runpathTag = "RUNPATH";
        if (DtRpath in dyn)
            img.warnings ~= "both DT_RPATH and DT_RUNPATH are set, the loader ignores DT_RPATH";
    }
    else if (auto rp = DtRpath in dyn)
    {
        img.runpath = dstr(*rp).split(':');
        img.runpathTag = "RPATH";
    }

    string[ushort] versionNames;

    // Version requirements: Elf_Verneed records with Elf_Vernaux children.
    if (auto p = DtVerneed in dyn)
    {
        ulong off = resolve(*p, "DT_VERNEED");
        ulong limit = MaxVersionRecords;
        if (auto q = DtVerneednum in dyn)
            limit = min(*q, MaxVersionRecords);
        ulong records = 0;
        foreach (n; 0 .. limit)
        {
            const vnVersion = b.u16(off);
            const vnCnt = b.u16(off + 2);
            const vnFile = b.u32(off + 4);
            const vnAux = b.u32(off + 8);
            const vnNext = b.u32(off + 12);
            if (vnVersion != 1)
                img.warnings ~= format("verneed record at 0x%x has vn_version %d, expected 1", off, vnVersion);
            string lib = dstr(vnFile);
            ulong a = off + vnAux;
            foreach (k; 0 .. vnCnt)
            {
                const hash = b.u32(a);
                const flags = b.u16(a + 4);
                const other = b.u16(a + 6);
                const nameOff = b.u32(a + 8);
                const next = b.u32(a + 12);
                Need nd;
                nd.library = lib;
                nd.version_ = dstr(nameOff);
                nd.index = other;
                nd.weak = (flags & VerFlagWeak) != 0;
                nd.hashOk = elfHash(nd.version_) == hash;
                img.needs ~= nd;
                versionNames[other] = nd.version_;
                if (++records > MaxVersionRecords)
                    throw new ElfError("more than 65536 version requirement records, refusing to continue");
                if (next == 0)
                {
                    if (k + 1 < vnCnt)
                        img.warnings ~= format("verneed for %s promises %d entries but the chain ends after %d", lib, vnCnt, k + 1);
                    break;
                }
                a += next;
            }
            if (vnNext == 0)
                break;
            off += vnNext;
        }
    }

    // Version definitions: Elf_Verdef records, first Elf_Verdaux is the name.
    if (auto p = DtVerdef in dyn)
    {
        ulong off = resolve(*p, "DT_VERDEF");
        ulong limit = MaxVersionRecords;
        if (auto q = DtVerdefnum in dyn)
            limit = min(*q, MaxVersionRecords);
        foreach (n; 0 .. limit)
        {
            const vdVersion = b.u16(off);
            const vdFlags = b.u16(off + 2);
            const vdNdx = b.u16(off + 4);
            const vdCnt = b.u16(off + 6);
            const vdAux = b.u32(off + 12);
            const vdNext = b.u32(off + 16);
            if (vdVersion != 1)
                img.warnings ~= format("verdef record at 0x%x has vd_version %d, expected 1", off, vdVersion);
            if (vdCnt > 0)
            {
                string vname = dstr(b.u32(off + vdAux));
                versionNames[vdNdx] = vname;
                if (vdFlags & VerFlagBase)
                    img.baseVersion = vname;
                else
                    img.versionDefs ~= vname;
            }
            if (vdNext == 0)
                break;
            off += vdNext;
        }
    }

    ulong countSymbols(ulong symAddr, ulong syment)
    {
        foreach (ref s; secs)
            if (s.type == ShtDynsym && s.addr == symAddr && s.entsize >= syment && s.size % s.entsize == 0)
                return s.size / s.entsize;
        if (auto p = DtGnuHash in dyn)
        {
            const off = resolve(*p, "DT_GNU_HASH");
            const nbuckets = b.u32(off);
            const symoffset = b.u32(off + 4);
            const bloomSize = b.u32(off + 8);
            const ulong word = is64 ? 8 : 4;
            const ulong bucketsOff = off + 16 + cast(ulong) bloomSize * word;
            const ulong chainOff = bucketsOff + cast(ulong) nbuckets * 4;
            uint top = 0;
            foreach (i; 0 .. cast(ulong) nbuckets)
                top = max(top, b.u32(bucketsOff + i * 4));
            if (top == 0)
                return symoffset;
            if (top < symoffset)
                throw new ElfError("DT_GNU_HASH bucket points below symoffset");
            ulong idx = top;
            while (true)
            {
                if (idx >= MaxSymbols)
                    throw new ElfError("DT_GNU_HASH chain never terminates");
                if (b.u32(chainOff + (idx - symoffset) * 4) & 1)
                    break;
                ++idx;
            }
            return idx + 1;
        }
        if (auto p = DtHash in dyn)
            return b.u32(resolve(*p, "DT_HASH") + 4);
        throw new ElfError("cannot size the dynamic symbol table: no SHT_DYNSYM, DT_GNU_HASH or DT_HASH");
    }

    auto symPtr = DtSymtab in dyn;
    if (symPtr is null)
    {
        if (img.needs.length)
            img.warnings ~= "version requirements present but no DT_SYMTAB, symbol attribution skipped";
        return img;
    }
    const symOff = resolve(*symPtr, "DT_SYMTAB");
    const ulong minSyment = is64 ? 24 : 16;
    const ulong syment = dyn.get(DtSyment, minSyment);
    if (syment < minSyment)
        throw new ElfError(format("DT_SYMENT %d is smaller than %d", syment, minSyment));
    const nsym = countSymbols(*symPtr, syment);
    if (nsym > MaxSymbols)
        throw new ElfError(format("%d dynamic symbols is beyond the %d safety cap", nsym, MaxSymbols));
    if (nsym > (data.length - symOff) / syment)
        throw new ElfError("dynamic symbol table runs past the end of the file");

    bool hasVersym = false;
    ulong verOff = 0;
    if (auto p = DtVersym in dyn)
    {
        verOff = resolve(*p, "DT_VERSYM");
        if (nsym > (data.length - verOff) / 2)
            throw new ElfError("DT_VERSYM table runs past the end of the file");
        hasVersym = true;
    }

    size_t[ushort] needPos;
    foreach (k, ref nd; img.needs)
        needPos[nd.index] = k;

    size_t unknownIndex = 0;
    foreach (i; 1 .. nsym)
    {
        const so = symOff + i * syment;
        const nameOff = b.u32(so);
        ubyte info, other;
        ushort shndx;
        ulong size;
        if (is64)
        {
            info = b.u8(so + 4);
            other = b.u8(so + 5);
            shndx = b.u16(so + 6);
            size = b.u64(so + 16);
        }
        else
        {
            size = b.u32(so + 8);
            info = b.u8(so + 12);
            other = b.u8(so + 13);
            shndx = b.u16(so + 14);
        }
        const ubyte bind = cast(ubyte)(info >> 4);
        const ubyte type = cast(ubyte)(info & 0xf);
        const ubyte vis = cast(ubyte)(other & 3);
        const ushort vs = hasVersym ? b.u16(verOff + 2 * i) : cast(ushort) 1;
        const ushort vidx = cast(ushort)(vs & VersymIndexMask);
        const bool hidden = (vs & VersymHidden) != 0;
        string name = nameOff ? dstr(nameOff) : "";

        if (shndx == ShnUndef)
        {
            if (bind == StbLocal || name.length == 0)
                continue;
            img.undefinedCount++;
            if (vidx >= 2)
            {
                if (auto p = vidx in needPos)
                {
                    auto nd = &img.needs[*p];
                    nd.refs++;
                    if (bind == StbWeak)
                        nd.weakRefs++;
                    if (sampleCap == 0 || nd.sample.length < sampleCap)
                        nd.sample ~= name;
                }
                else
                    unknownIndex++;
            }
            continue;
        }

        if (vidx == 0)
            continue;
        if (bind != StbGlobal && bind != StbWeak && bind != StbGnuUnique)
            continue;
        if (vis != StvDefault && vis != StvProtected)
            continue;
        if (type == SttSection || type == SttFile || name.length == 0)
            continue;
        string ver = "";
        if (vidx >= 2)
        {
            if (auto p = vidx in versionNames)
                ver = *p;
            else
                unknownIndex++;
        }
        if (shndx == ShnAbs && ver.length && name == ver)
            continue;
        img.exports ~= Export(name, ver, !hidden, bind, type, vis, size);
    }
    if (unknownIndex)
        img.warnings ~= format("%d symbols carry a version index with no matching verneed or verdef record", unknownIndex);
    return img;
}

// ---------------------------------------------------------------------------
// Input collection: files, directories and zip archives (wheels, jars, apks)
// ---------------------------------------------------------------------------

struct Loaded
{
    string display;
    string rel;
    bool ok;
    string error;
    Image img;
}

final class Collector
{
    ulong maxBytes;
    size_t sampleCap;
    Loaded[] items;
    string[] notes;
    size_t skipped;

    this(ulong maxBytes, size_t sampleCap)
    {
        this.maxBytes = maxBytes;
        this.sampleCap = sampleCap;
    }

    void addPath(string path)
    {
        if (!exists(path))
            throw new UsageError("no such file or directory: " ~ path);
        if (!isDir(path))
        {
            addFile(path, baseName(path), false);
            return;
        }
        string root = path;
        while (root.length > 1 && root[$ - 1] == '/')
            root = root[0 .. $ - 1];
        string[] files;
        try
        {
            foreach (DirEntry e; dirEntries(root, SpanMode.breadth, false))
            {
                if (e.isSymlink)
                    continue;
                if (e.isFile)
                    files ~= e.name;
            }
        }
        catch (Exception ex)
            notes ~= format("%s: directory walk stopped early: %s", root, ex.msg);
        files.sort();
        const prefix = root ~ "/";
        foreach (f; files)
            addFile(f, f.startsWith(prefix) ? f[prefix.length .. $] : baseName(f), true);
    }

    void addFile(string path, string rel, bool fromWalk)
    {
        ulong size;
        try
            size = getSize(path);
        catch (Exception ex)
        {
            notes ~= format("%s: cannot stat: %s", path, ex.msg);
            skipped++;
            return;
        }
        if (size < 4)
        {
            if (!fromWalk)
                notes ~= path ~ ": file is too small to be ELF or zip, skipped";
            skipped++;
            return;
        }
        if (size > maxBytes)
        {
            notes ~= format("%s: skipped, %d bytes is over --max-bytes %d", path, size, maxBytes);
            skipped++;
            return;
        }
        MmFile mm;
        try
            mm = new MmFile(path);
        catch (Exception ex)
        {
            items ~= Loaded(path, rel, false, "cannot map file: " ~ ex.msg);
            return;
        }
        scope (exit)
            destroy(mm);
        auto data = cast(const(ubyte)[]) mm[];
        if (hasElfMagic(data))
            parseInto(path, rel, data);
        else if (hasZipMagic(data))
            addArchive(path, mm);
        else
        {
            skipped++;
            if (!fromWalk)
                notes ~= path ~ ": not an ELF file or zip archive, skipped";
        }
    }

    void addArchive(string path, MmFile mm)
    {
        ZipArchive zip;
        try
            zip = new ZipArchive(mm[]);
        catch (Exception ex)
        {
            items ~= Loaded(path, baseName(path), false, "unreadable zip archive: " ~ ex.msg);
            return;
        }
        auto names = zip.directory.keys;
        names.sort();
        foreach (name; names)
        {
            ArchiveMember m = zip.directory[name];
            if (name.length == 0 || name[$ - 1] == '/')
                continue;
            if (m.expandedSize < MinElfHeader)
                continue;
            if (m.expandedSize > maxBytes)
            {
                notes ~= format("%s!%s: skipped, %d bytes expanded is over --max-bytes", path, name, m.expandedSize);
                skipped++;
                continue;
            }
            const display = path ~ "!" ~ name;
            ubyte[] bytes;
            try
                bytes = zip.expand(m);
            catch (Exception ex)
            {
                items ~= Loaded(display, name, false, "archive member could not be expanded: " ~ ex.msg);
                continue;
            }
            if (hasElfMagic(bytes))
                parseInto(display, name, bytes);
        }
    }

    void parseInto(string display, string rel, const(ubyte)[] data)
    {
        try
            items ~= Loaded(display, rel, true, "", parseElf(display, data, sampleCap));
        catch (Exception ex)
            items ~= Loaded(display, rel, false, ex.msg);
    }

    size_t okCount() const
    {
        size_t n = 0;
        foreach (ref it; items)
            if (it.ok)
                n++;
        return n;
    }
}

// ---------------------------------------------------------------------------
// Policy
// ---------------------------------------------------------------------------

final class Policy
{
    string label = "none";
    VersionTag[string] ceilings;
    bool allowPrivate;
    string[] allowNeeded;

    bool hasRules() const { return ceilings.length > 0 || allowNeeded.length > 0; }

    string describe() const
    {
        string[] parts;
        foreach (ns; ceilings.keys.dup.sort())
            parts ~= format("%s <= %s", ns, partsText(ceilings[ns].parts));
        if (allowNeeded.length)
            parts ~= "needed in {" ~ allowNeeded.dup.join(", ") ~ "}";
        if (allowPrivate)
            parts ~= "private versions allowed";
        return parts.length ? label ~ ": " ~ parts.join(", ") : label ~ ": report only, no ceilings";
    }
}

VersionTag ceilingTag(string ns, string ver)
{
    auto t = parseTag(ns ~ "_" ~ ver);
    if (!t.numeric || t.ns != ns)
        throw new UsageError(format("bad ceiling %s=%s, expected something like GLIBC=2.28", ns, ver));
    return t;
}

Policy buildPolicy(string profile, string[] maxes, bool allowPrivate, string[] allowNeeded)
{
    auto pol = new Policy;
    if (profile.length)
    {
        bool found = false;
        foreach (ref p; Profiles)
            if (p.name == profile)
            {
                pol.ceilings["GLIBC"] = ceilingTag("GLIBC", p.glibc);
                pol.ceilings["GLIBCXX"] = ceilingTag("GLIBCXX", p.glibcxx);
                pol.label = p.name;
                found = true;
                break;
            }
        if (!found)
            throw new UsageError("unknown profile " ~ profile ~ ", run the profiles command for the list");
    }
    foreach (m; maxes)
    {
        const eq = m.indexOf('=');
        if (eq <= 0 || cast(size_t) eq + 1 >= m.length)
            throw new UsageError("--max expects NS=VERSION, got " ~ m);
        const ns = m[0 .. cast(size_t) eq];
        pol.ceilings[ns] = ceilingTag(ns, m[cast(size_t) eq + 1 .. $]);
        if (pol.label == "none")
            pol.label = "custom";
        else if (!pol.label.canFind("+custom"))
            pol.label ~= "+custom";
    }
    pol.allowPrivate = allowPrivate;
    pol.allowNeeded = allowNeeded;
    if (allowNeeded.length && pol.label == "none")
        pol.label = "custom";
    return pol;
}

// ---------------------------------------------------------------------------
// Findings and helpers
// ---------------------------------------------------------------------------

struct Finding
{
    string level;
    string code;
    string file;
    string detail;
}

struct FloorEntry
{
    VersionTag tag;
    string file;
    string library;
}

struct NeedRow
{
    Need need;
    VersionTag tag;
    string status;
}

struct FileReport
{
    Loaded item;
    NeedRow[] rows;
    FloorEntry[string] floor;
    bool musl;
}

string machineName(ushort m)
{
    switch (m)
    {
    case 3: return "i386";
    case 8: return "mips";
    case 20: return "ppc";
    case 21: return "ppc64";
    case 22: return "s390x";
    case 40: return "arm";
    case 62: return "x86_64";
    case 183: return "aarch64";
    case 243: return "riscv";
    case 258: return "loongarch";
    default: return format("machine-%d", m);
    }
}

string typeName(const Image img)
{
    switch (img.etype)
    {
    case 1: return "relocatable object";
    case 2: return "executable";
    case 3: return img.interp.length ? "PIE executable" : "shared object";
    case 4: return "core dump";
    default: return format("type-%d", img.etype);
    }
}

string describeImage(const Image img)
{
    return format("%s, ELF%s %s endian, %s", machineName(img.machine), img.is64 ? "64" : "32",
        img.little ? "little" : "big", typeName(img));
}

string kindClass(ubyte t)
{
    switch (t)
    {
    case SttFunc:
    case SttGnuIfunc:
        return "function";
    case SttObject:
    case SttCommon:
        return "object";
    case SttTls:
        return "tls";
    default:
        return "notype";
    }
}

string describeRefs(Need nd)
{
    if (nd.refs == 0)
        return "no symbol references it, but the loader checks every version requirement so it still fails";
    string s = format("%d symbol%s", nd.refs, nd.refs == 1 ? "" : "s");
    if (nd.weakRefs)
        s ~= format(" (%d weak)", nd.weakRefs);
    if (nd.sample.length)
        s ~= ": " ~ nd.sample.join(", ") ~ (nd.refs > nd.sample.length ? ", ..." : "");
    return s;
}

FloorEntry[string] floorOf(const Image img, string file, bool[string][string] provided)
{
    FloorEntry[string] floor;
    foreach (ref nd; img.needs)
    {
        if (auto set = nd.library in provided)
            if (nd.version_ in *set)
                continue;
        auto t = parseTag(nd.version_);
        if (!t.numeric)
            continue;
        auto cur = t.ns in floor;
        if (cur is null || compareTags(t, cur.tag) > 0)
            floor[t.ns] = FloorEntry(t, file, nd.library);
    }
    return floor;
}

size_t countLevel(const Finding[] fs, string level)
{
    size_t n = 0;
    foreach (ref f; fs)
        if (f.level == level)
            n++;
    return n;
}

JSONValue jstrings(const string[] xs)
{
    JSONValue[] a;
    foreach (string x; xs)
        a ~= JSONValue(x);
    return JSONValue(a);
}

JSONValue jfloor(FloorEntry[string] floor)
{
    JSONValue[string] o;
    foreach (ns; floor.keys.sort())
    {
        JSONValue[string] e;
        e["version"] = JSONValue(partsText(floor[ns].tag.parts));
        e["requirement"] = JSONValue(floor[ns].tag.raw);
        e["library"] = JSONValue(floor[ns].library);
        e["file"] = JSONValue(floor[ns].file);
        o[ns] = JSONValue(e);
    }
    return JSONValue(o);
}

JSONValue jfindings(const Finding[] fs)
{
    JSONValue[] a;
    foreach (ref f; fs)
    {
        JSONValue[string] o;
        o["level"] = JSONValue(f.level);
        o["code"] = JSONValue(f.code);
        o["file"] = JSONValue(f.file);
        o["detail"] = JSONValue(f.detail);
        a ~= JSONValue(o);
    }
    return JSONValue(a);
}

/// Prints findings grouped per file and code, capped so a library that lost
/// four thousand symbols does not bury the rest of the report.
void printFindings(const Finding[] fs, size_t cap)
{
    size_t[string] shown;
    size_t[string] hidden;
    string[] order;
    foreach (ref f; fs)
    {
        const k = f.level ~ "\x1f" ~ f.code ~ "\x1f" ~ f.file;
        const n = shown.get(k, 0);
        if (cap == 0 || n < cap)
        {
            writefln("  %-9s %-26s %s", f.level, f.code, f.file);
            writefln("            %s", f.detail);
            shown[k] = n + 1;
        }
        else
        {
            if (k !in hidden)
                order ~= k;
            hidden[k] = hidden.get(k, 0) + 1;
        }
    }
    foreach (k; order)
    {
        const parts = k.split('\x1f');
        writefln("  %-9s %-26s %s", parts[0], parts[1], parts[2]);
        writefln("            %d more like this, use --json or --symbols 0 to see all", hidden[k]);
    }
}

// ---------------------------------------------------------------------------
// check
// ---------------------------------------------------------------------------

int runCheck(Policy pol, string[] paths, ulong maxBytes, size_t sampleCap, bool json, bool strict)
{
    if (paths.length == 0)
        throw new UsageError("check needs at least one PATH");
    auto c = new Collector(maxBytes, sampleCap);
    foreach (p; paths)
        c.addPath(p);
    if (c.items.length == 0)
        throw new UsageError("no ELF files found in the given paths");

    bool[string][string] provided;
    foreach (ref it; c.items)
        if (it.ok && it.img.soname.length)
        {
            provided[it.img.soname][""] = true;
            foreach (v; it.img.versionDefs)
                provided[it.img.soname][v] = true;
        }

    Finding[] fs;
    FileReport[] reports;
    FloorEntry[string] global;
    bool[ushort] machines;

    foreach (ref it; c.items)
    {
        FileReport r;
        r.item = it;
        if (!it.ok)
        {
            fs ~= Finding(LevelViolation, "unparseable", it.display, it.error);
            reports ~= r;
            continue;
        }
        auto img = it.img;
        foreach (w; img.warnings)
            fs ~= Finding(LevelWarning, "elf-anomaly", it.display, w);
        if (!img.hasDynamic)
        {
            fs ~= Finding(LevelInfo, "static", it.display, "no PT_DYNAMIC segment, nothing for the dynamic loader to check");
            reports ~= r;
            continue;
        }
        machines[img.machine] = true;

        r.musl = img.interp.canFind("ld-musl") || img.needed.any!(n => n.startsWith("libc.musl-"));
        if (r.musl && ("GLIBC" in pol.ceilings) !is null)
            fs ~= Finding(LevelViolation, "musl-under-glibc", it.display,
                "linked against musl libc, it will not load on a glibc system whatever its version requirements say");

        bool usesBundle = false;
        foreach (ref nd; img.needs)
        {
            NeedRow row;
            row.need = nd;
            row.tag = parseTag(nd.version_);
            auto ceiling = row.tag.ns in pol.ceilings;
            bool bundled = false;
            if (auto set = nd.library in provided)
                bundled = (nd.version_ in *set) !is null;
            const level = nd.weak ? LevelWarning : LevelViolation;

            if (!nd.hashOk)
            {
                row.status = "hash";
                fs ~= Finding(LevelViolation, "hash-mismatch", it.display,
                    format("%s from %s: vna_hash does not match the name, the loader compares the hash first and will reject it",
                        nd.version_, nd.library));
            }
            else if (bundled)
            {
                row.status = "bundled";
                usesBundle = true;
            }
            else if (!row.tag.numeric)
            {
                if (ceiling !is null || row.tag.label == "PRIVATE")
                {
                    row.status = "private";
                    if (!pol.allowPrivate)
                        fs ~= Finding(pol.hasRules() ? level : LevelWarning, "private-version", it.display,
                            format("%s from %s is a private interface with no compatibility promise; %s",
                                nd.version_, nd.library, describeRefs(nd)));
                }
                else
                    row.status = "free";
            }
            else if (ceiling is null)
                row.status = "free";
            else if (compareTags(row.tag, *ceiling) > 0)
            {
                row.status = "over";
                fs ~= Finding(level, "version-ceiling", it.display,
                    format("%s from %s is newer than the %s %s ceiling%s; %s", nd.version_, nd.library,
                        row.tag.ns, partsText(ceiling.parts), nd.weak ? " (weak requirement, loader only warns)" : "",
                        describeRefs(nd)));
            }
            else
                row.status = "ok";
            r.rows ~= row;
        }
        r.rows.sort!((a, b) => a.need.library < b.need.library
            || (a.need.library == b.need.library && compareTags(a.tag, b.tag) < 0));

        r.floor = floorOf(img, it.display, provided);
        foreach (ns, fe; r.floor)
        {
            auto cur = ns in global;
            if (cur is null || compareTags(fe.tag, cur.tag) > 0)
                global[ns] = fe;
        }

        if (pol.allowNeeded.length)
            foreach (lib; img.needed)
                if ((lib in provided) is null && !pol.allowNeeded.any!(p => globMatch(lib, p)))
                    fs ~= Finding(LevelViolation, "needed-not-allowed", it.display,
                        format("DT_NEEDED %s is not in the allowed set and no scanned file provides it", lib));

        if (usesBundle && img.runpath.length == 0)
            fs ~= Finding(LevelWarning, "bundled-no-runpath", it.display,
                "relies on a bundled library for some versions but has no RUNPATH, the loader may pick the system copy");
        reports ~= r;
    }

    if (machines.length > 1)
    {
        string[] names;
        foreach (m; machines.keys.sort())
            names ~= machineName(m);
        fs ~= Finding(LevelWarning, "mixed-architecture", "(all)",
            "scanned files target more than one architecture: " ~ names.join(", "));
    }

    const violations = countLevel(fs, LevelViolation);
    const warnings = countLevel(fs, LevelWarning);
    const failed = violations > 0 || (strict && warnings > 0);

    if (json)
    {
        JSONValue[] files;
        foreach (ref r; reports)
        {
            JSONValue[string] o;
            o["path"] = JSONValue(r.item.display);
            o["ok"] = JSONValue(r.item.ok);
            if (!r.item.ok)
            {
                o["error"] = JSONValue(r.item.error);
                files ~= JSONValue(o);
                continue;
            }
            const img = r.item.img;
            o["machine"] = JSONValue(machineName(img.machine));
            o["class"] = JSONValue(img.is64 ? "ELF64" : "ELF32");
            o["endian"] = JSONValue(img.little ? "little" : "big");
            o["type"] = JSONValue(typeName(img));
            o["dynamic"] = JSONValue(img.hasDynamic);
            o["soname"] = JSONValue(img.soname);
            o["interp"] = JSONValue(img.interp);
            o["runpath"] = jstrings(img.runpath);
            o["runpathTag"] = JSONValue(img.runpathTag);
            o["needed"] = jstrings(img.needed);
            o["musl"] = JSONValue(r.musl);
            o["exports"] = JSONValue(cast(long) img.exports.length);
            o["undefined"] = JSONValue(cast(long) img.undefinedCount);
            JSONValue[] reqs;
            foreach (ref row; r.rows)
            {
                JSONValue[string] q;
                q["library"] = JSONValue(row.need.library);
                q["version"] = JSONValue(row.need.version_);
                q["namespace"] = JSONValue(row.tag.ns);
                q["status"] = JSONValue(row.status);
                q["weak"] = JSONValue(row.need.weak);
                q["references"] = JSONValue(cast(long) row.need.refs);
                q["symbols"] = jstrings(row.need.sample);
                reqs ~= JSONValue(q);
            }
            o["requires"] = JSONValue(reqs);
            o["floor"] = jfloor(r.floor);
            files ~= JSONValue(o);
        }
        JSONValue[string] pj;
        pj["label"] = JSONValue(pol.label);
        JSONValue[string] ceil;
        foreach (ns, t; pol.ceilings)
            ceil[ns] = JSONValue(partsText(t.parts));
        pj["ceilings"] = JSONValue(ceil);
        pj["allowPrivate"] = JSONValue(pol.allowPrivate);
        pj["allowNeeded"] = jstrings(pol.allowNeeded);

        JSONValue[string] sum;
        sum["files"] = JSONValue(cast(long) c.items.length);
        sum["unreadable"] = JSONValue(cast(long)(c.items.length - c.okCount()));
        sum["skipped"] = JSONValue(cast(long) c.skipped);
        sum["violations"] = JSONValue(cast(long) violations);
        sum["warnings"] = JSONValue(cast(long) warnings);

        JSONValue[string] root;
        root["schema"] = JSONValue(SchemaId);
        root["tool"] = JSONValue(ToolName);
        root["command"] = JSONValue("check");
        root["policy"] = JSONValue(pj);
        root["files"] = JSONValue(files);
        root["findings"] = jfindings(fs);
        root["floor"] = jfloor(global);
        root["notes"] = jstrings(c.notes);
        root["summary"] = JSONValue(sum);
        root["verdict"] = JSONValue(failed ? "fail" : "pass");
        writeln(JSONValue(root).toPrettyString());
        return failed ? ExitGate : ExitOk;
    }

    writefln("ELF Symbol Version Gate: check");
    writefln("policy %s", pol.describe());
    foreach (ref r; reports)
    {
        writeln();
        writeln(r.item.display);
        if (!r.item.ok)
        {
            writefln("  unreadable: %s", r.item.error);
            continue;
        }
        const img = r.item.img;
        writefln("  %s", describeImage(img));
        if (!img.hasDynamic)
        {
            writeln("  statically linked, no dynamic requirements");
            continue;
        }
        if (img.soname.length)
            writefln("  soname %s", img.soname);
        if (img.runpath.length)
            writefln("  %s %s", img.runpathTag, img.runpath.dup.join(":"));
        if (img.needed.length)
            writefln("  needed %s", img.needed.dup.join(" "));
        foreach (ref row; r.rows)
            writefln("    %-8s %-22s %-24s %s", row.status, row.need.library, row.need.version_, describeRefs(row.need));
        if (r.floor.length)
        {
            string[] fl;
            foreach (ns; r.floor.keys.sort())
                fl ~= ns ~ " " ~ partsText(r.floor[ns].tag.parts);
            writefln("  floor %s", fl.join(", "));
        }
    }

    writeln();
    if (fs.length)
    {
        writeln("findings");
        printFindings(fs, DefaultFindingLines);
        writeln();
    }
    foreach (n; c.notes)
        writefln("note %s", n);
    writeln("summary");
    writefln("  files %d, unreadable %d, skipped %d", c.items.length, c.items.length - c.okCount(), c.skipped);
    if (global.length)
        foreach (ns; global.keys.sort())
            writefln("  floor %-8s %-10s from %s via %s", ns, partsText(global[ns].tag.parts),
                global[ns].library, global[ns].file);
    writefln("  violations %d, warnings %d", violations, warnings);
    writefln("  verdict %s", failed ? "FAIL" : "PASS");
    return failed ? ExitGate : ExitOk;
}

// ---------------------------------------------------------------------------
// diff
// ---------------------------------------------------------------------------

void diffPair(Image o, Image n, string label, bool failOnFloorRaise, size_t sampleCap, ref Finding[] fs)
{
    const sonameBump = o.soname.length && n.soname.length && o.soname != n.soname;
    const breakLevel = sonameBump ? LevelInfo : LevelViolation;
    if (sonameBump)
        fs ~= Finding(LevelInfo, "soname-changed", label,
            format("SONAME %s became %s, existing binaries keep loading the old file so breaks below are expected",
                o.soname, n.soname));

    Export[string] newByKey;
    Export[][string] newByName;
    foreach (e; n.exports)
    {
        if ((e.key in newByKey) is null)
            newByKey[e.key] = e;
        newByName[e.name] ~= e;
    }

    bool[string] oldKeys;
    foreach (e; o.exports)
    {
        const k = e.key;
        if (k in oldKeys)
            continue;
        oldKeys[k] = true;
        if (auto m = k in newByKey)
        {
            const ka = kindClass(e.type);
            const kb = kindClass(m.type);
            if (ka != kb)
                fs ~= Finding(breakLevel, "type-changed", label,
                    format("%s changed from %s to %s, callers and copy relocations both break", e.display, ka, kb));
            else if ((ka == "object" || ka == "tls") && e.size != m.size && e.size != 0 && m.size != 0)
                fs ~= Finding(breakLevel, "size-changed", label,
                    format("%s %s changed size from %d to %d bytes; executables with a copy relocation reserved the old size",
                        ka, e.display, e.size, m.size));
            if (e.bind == StbGlobal && m.bind == StbWeak)
                fs ~= Finding(LevelWarning, "binding-weakened", label,
                    format("%s went from GLOBAL to WEAK, interposition order can change", e.display));
            if (ka == "object" && e.visibility == StvDefault && m.visibility == StvProtected)
                fs ~= Finding(LevelWarning, "protected-object", label,
                    format("%s became PROTECTED, executables with a copy relocation for it can fail to link or load", e.display));
        }
        else if (e.version_.length == 0 && (e.name in newByName) !is null
            && newByName[e.name].any!(x => x.defaultVersion))
            fs ~= Finding(LevelWarning, "unversioned-now-versioned", label,
                format("%s is now only exported with a version; old unversioned references rely on the loader fallback", e.name));
        else
            fs ~= Finding(breakLevel, "symbol-removed", label,
                format("%s %s is gone, binaries linked against it fail with an undefined symbol error",
                    kindClass(e.type), e.display));
    }

    string[] added;
    size_t addedCount = 0;
    bool[string] addedSeen;
    foreach (e; n.exports)
    {
        if (e.key in oldKeys || e.key in addedSeen)
            continue;
        addedSeen[e.key] = true;
        addedCount++;
        if (sampleCap == 0 || added.length < sampleCap)
            added ~= e.display;
    }
    if (addedCount)
        fs ~= Finding(LevelInfo, "symbols-added", label,
            format("%d new exports: %s%s", addedCount, added.join(", "), addedCount > added.length ? ", ..." : ""));

    bool[string][string] none;
    auto fo = floorOf(o, label, none);
    auto fn = floorOf(n, label, none);
    const raiseLevel = failOnFloorRaise ? LevelViolation : LevelWarning;
    foreach (ns; fn.keys.sort())
    {
        auto before = ns in fo;
        if (before is null)
            fs ~= Finding(raiseLevel, "floor-raised", label,
                format("new requirement on %s %s from %s, older systems may not have it", ns,
                    partsText(fn[ns].tag.parts), fn[ns].library));
        else if (compareTags(fn[ns].tag, before.tag) > 0)
            fs ~= Finding(raiseLevel, "floor-raised", label,
                format("%s floor rose from %s to %s (%s from %s)", ns, partsText(before.tag.parts),
                    partsText(fn[ns].tag.parts), fn[ns].tag.raw, fn[ns].library));
    }

    bool[string] oldNeeded;
    foreach (l; o.needed)
        oldNeeded[l] = true;
    foreach (l; n.needed)
        if ((l in oldNeeded) is null)
            fs ~= Finding(LevelInfo, "needed-added", label, "new DT_NEEDED dependency " ~ l);
}

string matchKey(const Loaded l)
{
    return l.img.soname.length ? "soname:" ~ l.img.soname : "path:" ~ l.rel;
}

int runDiff(string oldPath, string newPath, ulong maxBytes, size_t sampleCap, bool failOnFloorRaise, bool json, bool strict)
{
    auto co = new Collector(maxBytes, sampleCap);
    auto cn = new Collector(maxBytes, sampleCap);
    co.addPath(oldPath);
    cn.addPath(newPath);

    Finding[] fs;
    foreach (ref it; co.items)
        if (!it.ok)
            fs ~= Finding(LevelViolation, "unparseable", it.display, it.error);
    foreach (ref it; cn.items)
        if (!it.ok)
            fs ~= Finding(LevelViolation, "unparseable", it.display, it.error);

    Loaded[] olds, news;
    foreach (ref it; co.items)
        if (it.ok && it.img.hasDynamic)
            olds ~= it;
    foreach (ref it; cn.items)
        if (it.ok && it.img.hasDynamic)
            news ~= it;
    if (olds.length == 0 || news.length == 0)
        throw new UsageError("diff needs at least one dynamically linked ELF file on each side");

    string[] pairs;
    if (olds.length == 1 && news.length == 1)
    {
        const label = olds[0].rel == news[0].rel ? olds[0].rel : olds[0].rel ~ " -> " ~ news[0].rel;
        diffPair(olds[0].img, news[0].img, label, failOnFloorRaise, sampleCap, fs);
        pairs ~= label;
    }
    else
    {
        size_t[string] newIdx;
        foreach (i, ref it; news)
        {
            const k = matchKey(it);
            if (k in newIdx)
                fs ~= Finding(LevelWarning, "duplicate-key", it.display, "another new file already uses " ~ k ~ ", only the first is compared");
            else
                newIdx[k] = i;
        }
        bool[string] matched;
        bool[string] oldSeen;
        foreach (ref it; olds)
        {
            const k = matchKey(it);
            if (k in oldSeen)
            {
                fs ~= Finding(LevelWarning, "duplicate-key", it.display, "another old file already uses " ~ k ~ ", only the first is compared");
                continue;
            }
            oldSeen[k] = true;
            if (auto p = k in newIdx)
            {
                matched[k] = true;
                const label = it.img.soname.length ? it.img.soname : it.rel;
                diffPair(it.img, news[*p].img, label, failOnFloorRaise, sampleCap, fs);
                pairs ~= label;
            }
            else
                fs ~= Finding(it.img.soname.length ? LevelViolation : LevelWarning, "library-removed", it.display,
                    "present in the old set with no counterpart in the new set (" ~ k ~ ")");
        }
        foreach (k, i; newIdx)
            if ((k in matched) is null)
                fs ~= Finding(LevelInfo, "library-added", news[i].display, "new in this release (" ~ k ~ ")");
    }

    const violations = countLevel(fs, LevelViolation);
    const warnings = countLevel(fs, LevelWarning);
    const failed = violations > 0 || (strict && warnings > 0);

    if (json)
    {
        JSONValue[string] sum;
        sum["pairs"] = JSONValue(cast(long) pairs.length);
        sum["violations"] = JSONValue(cast(long) violations);
        sum["warnings"] = JSONValue(cast(long) warnings);
        JSONValue[string] root;
        root["schema"] = JSONValue(SchemaId);
        root["tool"] = JSONValue(ToolName);
        root["command"] = JSONValue("diff");
        root["old"] = JSONValue(oldPath);
        root["new"] = JSONValue(newPath);
        root["compared"] = jstrings(pairs);
        root["findings"] = jfindings(fs);
        root["notes"] = jstrings(co.notes ~ cn.notes);
        root["summary"] = JSONValue(sum);
        root["verdict"] = JSONValue(failed ? "fail" : "pass");
        writeln(JSONValue(root).toPrettyString());
        return failed ? ExitGate : ExitOk;
    }

    writeln("ELF Symbol Version Gate: diff");
    writefln("old %s", oldPath);
    writefln("new %s", newPath);
    writefln("compared %d: %s", pairs.length, pairs.join(", "));
    writeln();
    if (fs.length)
    {
        writeln("findings");
        printFindings(fs, sampleCap == 0 ? 0 : DefaultFindingLines);
        writeln();
    }
    foreach (n; co.notes ~ cn.notes)
        writefln("note %s", n);
    writefln("summary: violations %d, warnings %d, verdict %s", violations, warnings, failed ? "FAIL" : "PASS");
    return failed ? ExitGate : ExitOk;
}

// ---------------------------------------------------------------------------
// entry point
// ---------------------------------------------------------------------------

int runProfiles()
{
    writefln("%-18s %-7s %-9s %s", "profile", "GLIBC", "GLIBCXX", "userland");
    foreach (ref p; Profiles)
        writefln("%-18s %-7s %-9s %s", p.name, p.glibc, p.glibcxx, p.note);
    return ExitOk;
}

int run(string[] args)
{
    if (args.length < 2 || args[1] == "help" || args[1] == "--help" || args[1] == "-h")
    {
        writeln(UsageText);
        return args.length < 2 ? ExitUsage : ExitOk;
    }
    const cmd = args[1];
    string[] rest = args[0] ~ args[2 .. $];

    string profile;
    string[] maxes;
    string[] allowNeeded;
    bool allowPrivate, json, strict, failOnFloorRaise;
    size_t symbols = DefaultSampleSymbols;
    ulong maxBytes = DefaultMaxBytes;

    getopt(rest,
        "profile", &profile,
        "max", &maxes,
        "allow-private", &allowPrivate,
        "allow-needed", &allowNeeded,
        "symbols", &symbols,
        "max-bytes", &maxBytes,
        "fail-on-floor-raise", &failOnFloorRaise,
        "strict", &strict,
        "json", &json);
    const positional = rest[1 .. $];
    foreach (p; positional)
        if (p.startsWith("--"))
            throw new UsageError("unknown option " ~ p);

    switch (cmd)
    {
    case "profiles":
        return runProfiles();
    case "check":
    {
        auto pol = buildPolicy(profile, maxes, allowPrivate, allowNeeded);
        return runCheck(pol, positional.dup, maxBytes, symbols, json, strict);
    }
    case "diff":
        if (positional.length != 2)
            throw new UsageError("diff takes exactly two paths: OLD NEW");
        if (profile.length || maxes.length || allowNeeded.length)
            throw new UsageError("diff does not take ceilings, run check on the new build for that");
        return runDiff(positional[0], positional[1], maxBytes, symbols, failOnFloorRaise, json, strict);
    default:
        throw new UsageError("unknown command " ~ cmd);
    }
}

int main(string[] args)
{
    try
        return run(args);
    catch (UsageError e)
    {
        stderr.writeln(ToolName, ": ", e.msg);
        stderr.writeln();
        stderr.writeln(UsageText);
        return ExitUsage;
    }
    catch (Exception e)
    {
        stderr.writeln(ToolName, ": ", e.msg);
        return ExitUsage;
    }
}
