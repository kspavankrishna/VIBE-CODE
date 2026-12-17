#Requires -Version 5.1
<#
    CheckoutPortabilityAuditor.ps1

    Reads the index of a git repository and reports every tracked path that
    will not check out, will check out as something else, or will stop working
    after checkout on Windows, macOS or Linux: case and Unicode normalization
    collisions, Windows reserved names and illegal characters, paths over
    MAX_PATH, symlinks that dangle or only resolve on a case insensitive disk,
    shell scripts with CRLF, batch files with LF, forced text conversion of
    binary files and lost executable bits.

    Nothing is written to the repository. The only commands run are read only
    git plumbing calls.

    Exit codes: 0 clean, 1 findings at or above -FailOn, 2 usage or runtime
    error.

    See README.md in this folder for the design notes and limits.
#>

[CmdletBinding()]
param(
    [string]$Repository = (Get-Location).Path,

    [ValidateSet('Windows', 'MacOS', 'Linux')]
    [string[]]$Platform = @('Windows', 'MacOS', 'Linux'),

    [string]$CheckoutRoot,

    [ValidateRange(64, 32767)]
    [int]$MaxPath = 260,

    [string]$ChangedSince,

    [string]$BaselinePath,

    [switch]$UpdateBaseline,

    [string[]]$DisableRule = @(),

    [ValidateSet('Text', 'Json', 'GitHub')]
    [string]$Format = 'Text',

    [string]$OutputPath,

    [ValidateSet('None', 'Info', 'Warning', 'Error')]
    [string]$FailOn = 'Error',

    [ValidateRange(1, 100000)]
    [int]$MaxPerRule = 25,

    [string]$GitPath = 'git',

    [switch]$NoWorktreeSniff
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'

$script:SchemaVersion = 1
$script:SeverityRank = @{ None = 99; Info = 0; Warning = 1; Error = 2 }
$script:Ordinal = [System.StringComparer]::Ordinal
$script:OrdinalIgnoreCase = [System.StringComparer]::OrdinalIgnoreCase

$script:MaxComponentBytes = 255
$script:MaxComponentUtf16 = 255
$script:DirectoryPathReserve = 12
$script:ShebangSniffBytes = 2

$script:Findings = New-Object 'System.Collections.Generic.List[object]'
$script:Notes = New-Object 'System.Collections.Generic.List[string]'

class AuditAbort : System.Exception {
    [int]$Code
    AuditAbort([string]$message, [int]$code) : base($message) { $this.Code = $code }
}

# Rule catalogue. Severity is the default severity, Platforms lists the checkout
# targets on which the problem shows up. A rule is skipped when none of its
# platforms is in -Platform.
$script:Rules = [ordered]@{
    NonUtf8Path            = @{ Severity = 'Error';   Platforms = @('Windows', 'MacOS')
        Title = 'Path is not valid UTF-8'
        Fix   = 'Rename the file with a UTF-8 name using git mv on a Linux checkout.' }
    CaseCollision          = @{ Severity = 'Error';   Platforms = @('Windows', 'MacOS')
        Title = 'Paths differ only by letter case'
        Fix   = 'Rename or delete all but one of the paths. On a case insensitive disk only one of them survives checkout.' }
    NormalizationCollision = @{ Severity = 'Error';   Platforms = @('MacOS')
        Title = 'Paths differ only by Unicode normalization'
        Fix   = 'Keep the precomposed (NFC) spelling and remove the other one.' }
    DirectoryCaseSplit     = @{ Severity = 'Warning'; Platforms = @('Windows', 'MacOS')
        Title = 'One directory is spelled with two different cases'
        Fix   = 'Pick one spelling and git mv the files under the other one into it.' }
    DecomposedPath         = @{ Severity = 'Warning'; Platforms = @('MacOS')
        Title = 'Path is stored in decomposed Unicode form'
        Fix   = 'Rename to the NFC spelling. With core.precomposeUnicode on, macOS git reports this path as deleted plus untracked.' }
    ReservedName           = @{ Severity = 'Error';   Platforms = @('Windows')
        Title = 'Path uses a Windows reserved device name'
        Fix   = 'Rename the file or directory. Windows refuses to create CON, PRN, AUX, NUL, COMn and LPTn with any extension.' }
    IllegalCharacter       = @{ Severity = 'Error';   Platforms = @('Windows')
        Title = 'Path contains a character Windows does not allow'
        Fix   = 'Rename to remove < > : " | ? * backslash and control characters.' }
    TrailingDotOrSpace     = @{ Severity = 'Error';   Platforms = @('Windows')
        Title = 'Path component ends with a dot or a space'
        Fix   = 'Rename. Win32 strips trailing dots and spaces so the file is created under another name.' }
    PathTooLong            = @{ Severity = 'Error';   Platforms = @('Windows')
        Title = 'Full path exceeds the Windows path limit'
        Fix   = 'Shorten the path, check out into a shorter root or require core.longpaths plus the LongPathsEnabled policy on every machine.' }
    ComponentTooLong       = @{ Severity = 'Error';   Platforms = @('Windows', 'MacOS', 'Linux')
        Title = 'One path component is longer than 255 units'
        Fix   = 'Shorten the file or directory name. No mainstream file system stores a longer component.' }
    SymlinkOnWindows       = @{ Severity = 'Info';    Platforms = @('Windows')
        Title = 'Symbolic link in the tree'
        Fix   = 'On Windows this becomes a text file holding the target unless core.symlinks is true and the user may create links.' }
    SymlinkAbsolute        = @{ Severity = 'Warning'; Platforms = @('Windows', 'MacOS', 'Linux')
        Title = 'Symbolic link points to an absolute path'
        Fix   = 'Use a relative target. An absolute target only resolves on the machine that created it.' }
    SymlinkEscapesRepo     = @{ Severity = 'Warning'; Platforms = @('Windows', 'MacOS', 'Linux')
        Title = 'Symbolic link points outside the repository'
        Fix   = 'Point the link at a tracked path or vendor the target.' }
    SymlinkDangling        = @{ Severity = 'Warning'; Platforms = @('Windows', 'MacOS', 'Linux')
        Title = 'Symbolic link target is not tracked'
        Fix   = 'Track the target, fix the link or remove it. A generated target is fine: disable this rule or baseline the path.' }
    SymlinkCaseMismatch    = @{ Severity = 'Error';   Platforms = @('Linux')
        Title = 'Symbolic link target only matches with case ignored'
        Fix   = 'Fix the spelling of the target. The link works on macOS and Windows and dangles on Linux.' }
    ScriptCrlfInIndex      = @{ Severity = 'Error';   Platforms = @('MacOS', 'Linux')
        Title = 'Script is committed with CRLF line endings'
        Fix   = 'Add "eol=lf" for it in .gitattributes then run git add --renormalize. The kernel reads the interpreter name with the carriage return attached.' }
    ScriptEolCrlfPinned    = @{ Severity = 'Error';   Platforms = @('Windows', 'MacOS', 'Linux')
        Title = 'Script is pinned to CRLF by .gitattributes'
        Fix   = 'Change the attribute to eol=lf. Every checkout gets a script the kernel cannot start.' }
    ScriptEolUnpinned      = @{ Severity = 'Warning'; Platforms = @('Windows')
        Title = 'Script line endings are not pinned to LF'
        Fix   = 'Add "*.sh text eol=lf" or a matching line to .gitattributes. A Windows clone with core.autocrlf=true gets CRLF and breaks in containers and WSL.' }
    BatchLfEndings         = @{ Severity = 'Warning'; Platforms = @('Windows')
        Title = 'Batch file is not pinned to CRLF'
        Fix   = 'Add "*.bat text eol=crlf" and "*.cmd text eol=crlf" to .gitattributes. cmd.exe misreads labels in LF only files.' }
    PhantomDiff            = @{ Severity = 'Warning'; Platforms = @('Windows', 'MacOS', 'Linux')
        Title = 'File has CRLF in the index but attributes ask for normalization'
        Fix   = 'Run git add --renormalize on it and commit. Until then git status shows it modified right after a clean clone.' }
    BinaryForcedText       = @{ Severity = 'Error';   Platforms = @('Windows', 'MacOS', 'Linux')
        Title = 'Binary content is forced through text conversion'
        Fix   = 'Mark it "-text" or "binary" in .gitattributes, or use "text=auto" where the rule now says "text".' }
    MixedLineEndings       = @{ Severity = 'Info';    Platforms = @('Windows', 'MacOS', 'Linux')
        Title = 'File mixes CRLF and LF line endings'
        Fix   = 'Normalize it once. Editors that fix endings on save will otherwise produce whole file diffs.' }
    ScriptNotExecutable    = @{ Severity = 'Warning'; Platforms = @('MacOS', 'Linux')
        Title = 'File starts with a shebang but is not executable'
        Fix   = 'Run git update-index --chmod=+x on it. This usually comes from a commit made on Windows.' }
    SpuriousExecBit        = @{ Severity = 'Info';    Platforms = @('MacOS', 'Linux')
        Title = 'Data file carries the executable bit'
        Fix   = 'Run git update-index --chmod=-x on it. Mode only diffs appear when a file passes through a share or an archive.' }
}

$script:ReservedNames = New-Object 'System.Collections.Generic.HashSet[string]' ($script:OrdinalIgnoreCase)
foreach ($name in @('CON', 'PRN', 'AUX', 'NUL', 'CONIN$', 'CONOUT$')) { [void]$script:ReservedNames.Add($name) }
foreach ($prefix in @('COM', 'LPT')) {
    foreach ($suffix in @('0', '1', '2', '3', '4', '5', '6', '7', '8', '9', [string][char]0x00B9, [string][char]0x00B2, [string][char]0x00B3)) {
        [void]$script:ReservedNames.Add($prefix + $suffix)
    }
}

$script:IllegalChars = New-Object 'System.Collections.Generic.HashSet[char]'
foreach ($c in '<>:"|?*\'.ToCharArray()) { [void]$script:IllegalChars.Add($c) }

function New-NameSet {
    param([string[]]$Names)
    $set = New-Object 'System.Collections.Generic.HashSet[string]' ($script:OrdinalIgnoreCase)
    foreach ($n in $Names) { [void]$set.Add($n) }
    return , $set
}

$script:ShellExtensions = New-NameSet @('.sh', '.bash', '.zsh', '.ksh', '.fish', '.bats', '.command')
$script:ShellFileNames = New-NameSet @('gradlew', 'mvnw', 'configure', 'install-sh', 'docker-entrypoint', 'entrypoint')
$script:BatchExtensions = New-NameSet @('.bat', '.cmd')
$script:DataExtensions = New-NameSet @(
    '.md', '.txt', '.json', '.yml', '.yaml', '.toml', '.xml', '.html', '.htm', '.css', '.csv', '.lock',
    '.png', '.jpg', '.jpeg', '.gif', '.svg', '.ico', '.webp', '.pdf', '.zip', '.gz', '.woff', '.woff2',
    '.ttf', '.map', '.ini', '.cfg', '.conf', '.properties', '.gitignore', '.gitattributes')

$script:IndexLineRegex = New-Object System.Text.RegularExpressions.Regex (
    '\A(?<mode>[0-7]{6}) (?<oid>[0-9a-f]{40,64}) (?<stage>[0-3])\ti/(?<index>\S*)\s+w/(?<work>\S*)\s+attr/(?<attr>[^\t]*)\t(?<path>.*)\z',
    [System.Text.RegularExpressions.RegexOptions]::Singleline)

$script:NonAsciiRegex = New-Object System.Text.RegularExpressions.Regex ('[^\x00-\x7F]')
$script:IllegalCharRegex = New-Object System.Text.RegularExpressions.Regex ('[\x00-\x1F<>:"|?*\\]')

# ---------------------------------------------------------------------------
# Process plumbing
# ---------------------------------------------------------------------------

function ConvertTo-ProcessArgument {
    # Quotes one argument with the MSVCRT rules that ProcessStartInfo.Arguments
    # is parsed with on every platform. ArgumentList does not exist on .NET
    # Framework, which is what Windows PowerShell 5.1 runs on.
    param([string]$Value)
    if ($Value.Length -gt 0 -and $Value.IndexOfAny([char[]]@(' ', "`t", "`n", "`v", '"')) -lt 0) {
        return $Value
    }
    $sb = New-Object System.Text.StringBuilder
    $backslash = [char]92
    [void]$sb.Append('"')
    $pendingBackslashes = 0
    foreach ($ch in $Value.ToCharArray()) {
        if ($ch -eq $backslash) {
            $pendingBackslashes++
            continue
        }
        if ($ch -eq [char]'"') {
            [void]$sb.Append($backslash, ($pendingBackslashes * 2) + 1)
            [void]$sb.Append('"')
        }
        else {
            if ($pendingBackslashes -gt 0) { [void]$sb.Append($backslash, $pendingBackslashes) }
            [void]$sb.Append($ch)
        }
        $pendingBackslashes = 0
    }
    if ($pendingBackslashes -gt 0) { [void]$sb.Append($backslash, $pendingBackslashes * 2) }
    [void]$sb.Append('"')
    return $sb.ToString()
}

function Invoke-Git {
    # Runs git and returns stdout as one UTF-8 decoded string. The pipeline is
    # avoided on purpose: it decodes with the console code page and splits on
    # newlines, both of which corrupt NUL separated path lists.
    param(
        [Parameter(Mandatory = $true)][string[]]$Arguments,
        [switch]$AllowFailure
    )
    $all = New-Object 'System.Collections.Generic.List[string]'
    $all.Add('-C')
    $all.Add($script:RepoRoot)
    $all.Add('-c')
    $all.Add('core.quotepath=off')
    foreach ($a in $Arguments) { $all.Add($a) }
    $quoted = New-Object 'System.Collections.Generic.List[string]'
    foreach ($a in $all) { $quoted.Add((ConvertTo-ProcessArgument -Value $a)) }

    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $GitPath
    $psi.Arguments = [string]::Join(' ', $quoted.ToArray())
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.StandardOutputEncoding = New-Object System.Text.UTF8Encoding ($false)
    $psi.StandardErrorEncoding = New-Object System.Text.UTF8Encoding ($false)
    # The audit is read only. Without this, ls-files may take the index lock to
    # write back refreshed stat data and collide with a git running next to it.
    $psi.EnvironmentVariables['GIT_OPTIONAL_LOCKS'] = '0'

    $process = New-Object System.Diagnostics.Process
    $process.StartInfo = $psi
    try {
        try {
            [void]$process.Start()
        }
        catch {
            throw [AuditAbort]::new("Cannot start '$GitPath': $($_.Exception.Message)", 2)
        }
        # Drain stderr on a task so a chatty git cannot fill the pipe and block
        # while stdout is being read.
        $stderrTask = $process.StandardError.ReadToEndAsync()
        $stdout = $process.StandardOutput.ReadToEnd()
        $process.WaitForExit()
        $stderr = $stderrTask.GetAwaiter().GetResult()
        $code = $process.ExitCode
    }
    finally {
        $process.Dispose()
    }
    if ($code -ne 0 -and -not $AllowFailure) {
        $detail = $stderr.Trim()
        if ($detail.Length -eq 0) { $detail = '(no stderr)' }
        throw [AuditAbort]::new("git $($Arguments[0]) exited with code ${code}: $detail", 2)
    }
    return [pscustomobject]@{ ExitCode = $code; StdOut = $stdout; StdErr = $stderr }
}

function Split-NulList {
    param([string]$Text)
    $items = New-Object 'System.Collections.Generic.List[string]'
    if ([string]::IsNullOrEmpty($Text)) { return , $items }
    foreach ($part in $Text.Split([char]0)) {
        if ($part.Length -gt 0) { $items.Add($part) }
    }
    return , $items
}

# ---------------------------------------------------------------------------
# Findings
# ---------------------------------------------------------------------------

function Test-RuleEnabled {
    param([string]$Rule)
    if (-not $script:Rules.Contains($Rule)) { return $false }
    if ($script:DisabledRules.Contains($Rule)) { return $false }
    foreach ($p in $script:Rules[$Rule].Platforms) {
        if ($script:TargetPlatforms.Contains($p)) { return $true }
    }
    return $false
}

function Add-Finding {
    param(
        [Parameter(Mandatory = $true)][string]$Rule,
        [Parameter(Mandatory = $true)][string]$Path,
        [Parameter(Mandatory = $true)][string]$Message,
        [string[]]$Related = @()
    )
    if (-not (Test-RuleEnabled -Rule $Rule)) { return }
    $meta = $script:Rules[$Rule]
    $hit = New-Object 'System.Collections.Generic.List[string]'
    foreach ($p in $meta.Platforms) {
        if ($script:TargetPlatforms.Contains($p)) { $hit.Add($p) }
    }
    $script:Findings.Add([pscustomobject]@{
            Rule      = $Rule
            Severity  = [string]$meta.Severity
            Path      = $Path
            Message   = $Message
            Related   = @($Related)
            Platforms = $hit.ToArray()
        })
}

function Get-Fingerprint {
    param($Finding)
    return ($Finding.Rule + '|' + $Finding.Path)
}

function Format-Visible {
    # Makes control characters and invalid code units visible so a report line
    # can never be forged or broken by a hostile file name.
    param([string]$Text)
    $sb = New-Object System.Text.StringBuilder
    foreach ($ch in $Text.ToCharArray()) {
        $code = [int]$ch
        if ($code -lt 0x20 -or $code -eq 0x7F -or ($code -ge 0x80 -and $code -le 0x9F) -or $code -eq 0x2028 -or $code -eq 0x2029 -or $code -eq 0x202E -or $code -eq 0x200B -or $code -eq 0xFEFF) {
            [void]$sb.Append('\u{0:X4}' -f $code)
        }
        else {
            [void]$sb.Append($ch)
        }
    }
    return $sb.ToString()
}

# ---------------------------------------------------------------------------
# Index loading
# ---------------------------------------------------------------------------

function Read-Index {
    $result = Invoke-Git -Arguments @('ls-files', '-s', '--eol', '-z')
    $entries = New-Object 'System.Collections.Generic.List[object]'
    $seen = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    $unmerged = 0
    $unparsed = 0
    foreach ($record in (Split-NulList -Text $result.StdOut)) {
        $m = $script:IndexLineRegex.Match($record)
        if (-not $m.Success) {
            $unparsed++
            continue
        }
        $path = $m.Groups['path'].Value
        if ($m.Groups['stage'].Value -cne '0') { $unmerged++ }
        if (-not $seen.Add($path)) { continue }
        $attrTokens = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
        foreach ($token in $m.Groups['attr'].Value.Split(@(' '), [System.StringSplitOptions]::RemoveEmptyEntries)) {
            [void]$attrTokens.Add($token)
        }
        $entries.Add([pscustomobject]@{
                Path     = $path
                Mode     = $m.Groups['mode'].Value
                Oid      = $m.Groups['oid'].Value
                IndexEol = $m.Groups['index'].Value
                Attr     = $attrTokens
            })
    }
    if ($unparsed -gt 0) {
        throw [AuditAbort]::new("Could not parse $unparsed record(s) from git ls-files. This git version prints a format the auditor does not know.", 2)
    }
    if ($unmerged -gt 0) {
        $script:Notes.Add("The index holds $unmerged unmerged stage entries. Each conflicted path was audited once, using its first stage.")
    }
    return , $entries
}

function Get-ChangedPaths {
    param([string]$Base)
    $mergeBase = Invoke-Git -Arguments @('merge-base', $Base, 'HEAD') -AllowFailure
    if ($mergeBase.ExitCode -ne 0) {
        throw [AuditAbort]::new("Cannot find a merge base between '$Base' and HEAD: $($mergeBase.StdErr.Trim()). In CI this usually means a shallow clone: fetch with enough depth.", 2)
    }
    $baseCommit = $mergeBase.StdOut.Trim()
    $diff = Invoke-Git -Arguments @('diff', '--cached', '--name-only', '-z', '--no-renames', '--diff-filter=ACMT', $baseCommit)
    $set = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    foreach ($p in (Split-NulList -Text $diff.StdOut)) { [void]$set.Add($p) }
    # A changed .gitattributes can alter the line ending verdict of any file,
    # so in that case the diff scope cannot be trusted for attribute rules.
    $script:AttributesChanged = $false
    foreach ($p in $set) {
        if ($p -ceq '.gitattributes' -or $p.EndsWith('/.gitattributes', [System.StringComparison]::Ordinal)) {
            $script:AttributesChanged = $true
        }
    }
    return , $set
}

# ---------------------------------------------------------------------------
# Path shape rules
# ---------------------------------------------------------------------------

function Get-NfcForm {
    # Returns the NFC form, or $null when the string cannot be normalized
    # (unpaired surrogates). Callers treat $null as "leave the string alone".
    param([string]$Text)
    try {
        if ($Text.IsNormalized([System.Text.NormalizationForm]::FormC)) { return $Text }
        return $Text.Normalize([System.Text.NormalizationForm]::FormC)
    }
    catch [System.ArgumentException] {
        return $null
    }
}

function Test-AsciiOnly {
    param([string]$Text)
    return (-not $script:NonAsciiRegex.IsMatch($Text))
}

function Test-ComponentShape {
    # Checks one path component. Each distinct component string is checked once
    # per audit, the caller remembers which path first used it.
    param([string]$Component, [string]$OwnerPath)

    $shown = Format-Visible -Text $Component

    $badChars = New-Object 'System.Collections.Generic.List[string]'
    $badSeen = New-Object 'System.Collections.Generic.HashSet[char]'
    if ($script:IllegalCharRegex.IsMatch($Component)) {
        foreach ($ch in $Component.ToCharArray()) {
            if (([int]$ch -lt 0x20 -or $script:IllegalChars.Contains($ch)) -and $badSeen.Add($ch)) {
                if ([int]$ch -lt 0x20) { $badChars.Add(('U+{0:X4}' -f [int]$ch)) } else { $badChars.Add([string]$ch) }
            }
        }
    }
    if ($badChars.Count -gt 0) {
        Add-Finding -Rule 'IllegalCharacter' -Path $OwnerPath -Message ("Component '{0}' contains {1}" -f $shown, [string]::Join(' ', $badChars.ToArray()))
    }

    $last = $Component[$Component.Length - 1]
    if ($last -eq [char]'.' -or $last -eq [char]' ') {
        $what = 'a dot'
        if ($last -eq [char]' ') { $what = 'a space' }
        Add-Finding -Rule 'TrailingDotOrSpace' -Path $OwnerPath -Message ("Component '{0}' ends with {1}" -f $shown, $what)
    }

    # Windows decides on the text before the first dot, with trailing spaces
    # removed. So "nul.txt", "NUL .tar.gz" and "aux" are all the device.
    $stem = $Component
    $dot = $stem.IndexOf('.')
    if ($dot -ge 0) { $stem = $stem.Substring(0, $dot) }
    $stem = $stem.TrimEnd(' ')
    if ($script:ReservedNames.Contains($stem)) {
        Add-Finding -Rule 'ReservedName' -Path $OwnerPath -Message ("Component '{0}' resolves to the {1} device" -f $shown, $stem.ToUpperInvariant())
    }

    $utf8Bytes = [System.Text.Encoding]::UTF8.GetByteCount($Component)
    if ($utf8Bytes -gt $script:MaxComponentBytes -or $Component.Length -gt $script:MaxComponentUtf16) {
        Add-Finding -Rule 'ComponentTooLong' -Path $OwnerPath -Message ("Component is {0} UTF-8 bytes and {1} UTF-16 units, the limit is 255 of either" -f $utf8Bytes, $Component.Length)
    }
}

function Test-PathShapes {
    param($Entries)
    $componentsSeen = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    $longDirsSeen = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    $rootLength = $script:CheckoutRootText.Length
    # MAX_PATH counts the terminating NUL, so the longest usable path is one
    # shorter. CreateDirectory keeps another 12 characters back for an 8.3 name.
    $fileLimit = $MaxPath - 1
    $dirLimit = $MaxPath - 1 - $script:DirectoryPathReserve

    foreach ($entry in $Entries) {
        $path = $entry.Path

        if ($path.IndexOf([char]0xFFFD) -ge 0) {
            Add-Finding -Rule 'NonUtf8Path' -Path $path -Message 'The stored name holds bytes that are not UTF-8. APFS rejects it and Windows git writes a different name'
        }

        if (-not (Test-AsciiOnly -Text $path)) {
            $nfc = Get-NfcForm -Text $path
            if ($null -ne $nfc -and -not [string]::Equals($nfc, $path, [System.StringComparison]::Ordinal)) {
                Add-Finding -Rule 'DecomposedPath' -Path $path -Message 'The name is not NFC. Precomposed spelling differs from the stored one'
            }
        }

        foreach ($component in $path.Split('/')) {
            if ($component.Length -eq 0) { continue }
            if ($componentsSeen.Add($component)) {
                Test-ComponentShape -Component $component -OwnerPath $path
            }
        }

        $fullLength = $rootLength + 1 + $path.Length
        if ($fullLength -gt $fileLimit) {
            Add-Finding -Rule 'PathTooLong' -Path $path -Message ("{0} characters under '{1}', {2} over the limit of {3}" -f $fullLength, $script:CheckoutRootText, ($fullLength - $fileLimit), $fileLimit)
        }
        else {
            $slash = $path.LastIndexOf('/')
            if ($slash -gt 0) {
                $dirLength = $rootLength + 1 + $slash
                if ($dirLength -gt $dirLimit) {
                    $dir = $path.Substring(0, $slash)
                    if ($longDirsSeen.Add($dir)) {
                        Add-Finding -Rule 'PathTooLong' -Path $path -Message ("Directory '{0}' is {1} characters under '{2}', the directory limit is {3}" -f (Format-Visible -Text $dir), $dirLength, $script:CheckoutRootText, $dirLimit)
                    }
                }
            }
        }
    }
}

# ---------------------------------------------------------------------------
# Collision rules
# ---------------------------------------------------------------------------

function Get-FoldKey {
    # The key under which a case insensitive, normalization insensitive file
    # system would store the name. NFC first, then invariant upper case, then
    # NFC again because upper casing can produce a new composable sequence.
    param([string]$Text)
    if (Test-AsciiOnly -Text $Text) { return $Text.ToUpperInvariant() }
    $nfc = Get-NfcForm -Text $Text
    if ($null -eq $nfc) { return $Text.ToUpperInvariant() }
    $upper = $nfc.ToUpperInvariant()
    $again = Get-NfcForm -Text $upper
    if ($null -eq $again) { return $upper }
    return $again
}

function Get-CollisionKind {
    # Classifies a set of distinct spellings that share one fold key.
    param([string[]]$Spellings)
    $byNfc = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    $byCase = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    foreach ($s in $Spellings) {
        $nfc = Get-NfcForm -Text $s
        if ($null -eq $nfc) { $nfc = $s }
        [void]$byNfc.Add($nfc)
        [void]$byCase.Add($s.ToUpperInvariant())
    }
    # "Mixed" needs both folds for at least one pair. "MixedWithCasePair" also
    # has a pair that collides by case alone, which matters on Windows.
    if ($byNfc.Count -eq 1) { return 'Normalization' }
    if ($byCase.Count -eq 1) { return 'Case' }
    if ($byCase.Count -lt $Spellings.Length) { return 'MixedWithCasePair' }
    return 'Mixed'
}

function Test-Collisions {
    param($Entries)

    # fold key of a full path or directory prefix -> node
    $nodes = New-Object 'System.Collections.Generic.Dictionary[string,object]' ($script:Ordinal)
    $dirSpellingsSeen = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)

    foreach ($entry in $Entries) {
        $path = $entry.Path
        $parts = $path.Split('/')
        $prefix = ''
        $foldPrefix = ''
        for ($i = 0; $i -lt $parts.Length; $i++) {
            $isLeaf = ($i -eq $parts.Length - 1)
            if ($i -eq 0) {
                $prefix = $parts[0]
                $foldPrefix = Get-FoldKey -Text $parts[0]
            }
            else {
                $prefix = $prefix + '/' + $parts[$i]
                $foldPrefix = $foldPrefix + '/' + (Get-FoldKey -Text $parts[$i])
            }
            if (-not $isLeaf -and -not $dirSpellingsSeen.Add($prefix)) { continue }

            $node = $null
            if (-not $nodes.TryGetValue($foldPrefix, [ref]$node)) {
                $node = [pscustomobject]@{
                    Files    = New-Object 'System.Collections.Generic.List[string]'
                    Dirs     = New-Object 'System.Collections.Generic.List[string]'
                    DirOwner = New-Object 'System.Collections.Generic.Dictionary[string,string]' ($script:Ordinal)
                }
                $nodes.Add($foldPrefix, $node)
            }
            if ($isLeaf) {
                $node.Files.Add($prefix)
            }
            else {
                $node.Dirs.Add($prefix)
                $node.DirOwner[$prefix] = $path
            }
        }
    }

    foreach ($pair in $nodes.GetEnumerator()) {
        $node = $pair.Value
        if (($node.Files.Count + $node.Dirs.Count) -lt 2) { continue }

        $files = $node.Files.ToArray()
        $dirs = $node.Dirs.ToArray()
        [Array]::Sort($files, $script:Ordinal)
        [Array]::Sort($dirs, $script:Ordinal)

        if ($files.Length -ge 1) {
            # Two files, or a file and a directory, want the same name.
            $all = New-Object 'System.Collections.Generic.List[string]'
            foreach ($f in $files) { $all.Add($f) }
            foreach ($d in $dirs) { $all.Add($d + '/') }
            $spellings = New-Object 'System.Collections.Generic.List[string]'
            foreach ($f in $files) { $spellings.Add($f) }
            foreach ($d in $dirs) { $spellings.Add($d) }
            $kind = Get-CollisionKind -Spellings $spellings.ToArray()
            $rule = 'CaseCollision'
            if ($kind -ceq 'Normalization') { $rule = 'NormalizationCollision' }
            # NTFS folds case but not normalization, so a collision that needs
            # both only exists on macOS. The rule table cannot express that.
            $scope = ''
            if ($kind -ceq 'Mixed') {
                if (-not $script:TargetPlatforms.Contains('MacOS')) { continue }
                $scope = ' (needs both case folding and Unicode normalization, so macOS only)'
            }
            elseif ($kind -ceq 'MixedWithCasePair') {
                $scope = ' (some of them only after Unicode normalization, which is macOS only)'
            }
            $shape = 'file'
            if ($dirs.Length -gt 0) { $shape = 'file and directory' }
            $primary = $files[0]
            $others = New-Object 'System.Collections.Generic.List[string]'
            foreach ($a in $all) {
                if (-not [string]::Equals($a, $primary, [System.StringComparison]::Ordinal)) { $others.Add($a) }
            }
            $shownOthers = New-Object 'System.Collections.Generic.List[string]'
            foreach ($o in $others) { $shownOthers.Add((Format-Visible -Text $o)) }
            Add-Finding -Rule $rule -Path $primary -Related $others.ToArray() -Message ("{0} {1} paths collapse into one name{2}: also {3}" -f $all.Count, $shape, $scope, [string]::Join(', ', $shownOthers.ToArray()))
            continue
        }

        # Directories only. The parents may already differ, which is reported
        # at the parent, so only speak up when the last component differs.
        $lastComponents = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
        foreach ($d in $dirs) {
            $slash = $d.LastIndexOf('/')
            [void]$lastComponents.Add($d.Substring($slash + 1))
        }
        if ($lastComponents.Count -lt 2) { continue }
        $kind = Get-CollisionKind -Spellings $dirs
        $how = 'case'
        if ($kind -ceq 'Normalization') { $how = 'Unicode normalization' }
        elseif ($kind -cne 'Case') { $how = 'case and Unicode normalization' }
        if (($kind -ceq 'Normalization' -or $kind -ceq 'Mixed') -and -not $script:TargetPlatforms.Contains('MacOS')) { continue }
        $shownDirs = New-Object 'System.Collections.Generic.List[string]'
        foreach ($d in $dirs) { $shownDirs.Add((Format-Visible -Text $d) + '/') }
        $owner = $node.DirOwner[$dirs[0]]
        $related = New-Object 'System.Collections.Generic.List[string]'
        for ($i = 1; $i -lt $dirs.Length; $i++) { $related.Add($node.DirOwner[$dirs[$i]]) }
        Add-Finding -Rule 'DirectoryCaseSplit' -Path $owner -Related $related.ToArray() -Message ("Directory spelled {0} ways that differ by {1}: {2}. They merge into one directory on checkout" -f $dirs.Length, $how, [string]::Join(' ', $shownDirs.ToArray()))
    }
}

# ---------------------------------------------------------------------------
# Symlink rules
# ---------------------------------------------------------------------------

function Resolve-LinkTarget {
    # Resolves a relative link target against the directory of the link, purely
    # on strings. Returns $null when the target climbs out of the repository.
    param([string]$LinkPath, [string]$Target)
    $stack = New-Object 'System.Collections.Generic.List[string]'
    $linkParts = $LinkPath.Split('/')
    for ($i = 0; $i -lt $linkParts.Length - 1; $i++) { $stack.Add($linkParts[$i]) }
    foreach ($part in $Target.Split('/')) {
        if ($part.Length -eq 0 -or $part -ceq '.') { continue }
        if ($part -ceq '..') {
            if ($stack.Count -eq 0) { return $null }
            $stack.RemoveAt($stack.Count - 1)
            continue
        }
        $stack.Add($part)
    }
    return [string]::Join('/', $stack.ToArray())
}

function Test-Symlinks {
    param($Entries)

    $links = New-Object 'System.Collections.Generic.List[object]'
    foreach ($entry in $Entries) {
        if ($entry.Mode -ceq '120000') { $links.Add($entry) }
    }
    if ($links.Count -eq 0) { return }

    $wanted = $false
    foreach ($rule in @('SymlinkOnWindows', 'SymlinkAbsolute', 'SymlinkEscapesRepo', 'SymlinkDangling', 'SymlinkCaseMismatch')) {
        if (Test-RuleEnabled -Rule $rule) { $wanted = $true }
    }
    if (-not $wanted) { return }

    # Every tracked file and every directory implied by one, exact and folded.
    $exact = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    $folded = New-Object 'System.Collections.Generic.Dictionary[string,string]' ($script:Ordinal)
    foreach ($entry in $Entries) {
        $p = $entry.Path
        while ($true) {
            if (-not $exact.Add($p)) { break }
            $key = $p.ToUpperInvariant()
            if (-not $folded.ContainsKey($key)) { $folded.Add($key, $p) }
            $slash = $p.LastIndexOf('/')
            if ($slash -le 0) { break }
            $p = $p.Substring(0, $slash)
        }
    }

    foreach ($link in $links) {
        $blob = Invoke-Git -Arguments @('cat-file', 'blob', $link.Oid) -AllowFailure
        if ($blob.ExitCode -ne 0) {
            $script:Notes.Add("Could not read the target of symlink '$(Format-Visible -Text $link.Path)': $($blob.StdErr.Trim())")
            continue
        }
        $target = $blob.StdOut
        $shownTarget = Format-Visible -Text $target

        Add-Finding -Rule 'SymlinkOnWindows' -Path $link.Path -Message ("Link to '{0}'" -f $shownTarget)

        $isAbsolute = $target.StartsWith('/', [System.StringComparison]::Ordinal) -or $target.StartsWith('\', [System.StringComparison]::Ordinal) -or ($target.Length -ge 2 -and $target[1] -eq [char]':' -and [char]::IsLetter($target[0]))
        if ($isAbsolute) {
            Add-Finding -Rule 'SymlinkAbsolute' -Path $link.Path -Message ("Target '{0}' is absolute" -f $shownTarget)
            continue
        }
        if ($target.Trim().Length -eq 0) {
            Add-Finding -Rule 'SymlinkDangling' -Path $link.Path -Message 'Target is empty'
            continue
        }

        $resolved = Resolve-LinkTarget -LinkPath $link.Path -Target $target
        if ($null -eq $resolved) {
            Add-Finding -Rule 'SymlinkEscapesRepo' -Path $link.Path -Message ("Target '{0}' climbs above the repository root" -f $shownTarget)
            continue
        }
        if ($resolved.Length -eq 0 -or $exact.Contains($resolved)) { continue }

        $actual = $null
        if ($folded.TryGetValue($resolved.ToUpperInvariant(), [ref]$actual)) {
            Add-Finding -Rule 'SymlinkCaseMismatch' -Path $link.Path -Related @($actual) -Message ("Target '{0}' resolves to '{1}' but the tracked path is '{2}'" -f $shownTarget, (Format-Visible -Text $resolved), (Format-Visible -Text $actual))
        }
        else {
            Add-Finding -Rule 'SymlinkDangling' -Path $link.Path -Message ("Target '{0}' resolves to '{1}', which is not tracked" -f $shownTarget, (Format-Visible -Text $resolved))
        }
    }
}

# ---------------------------------------------------------------------------
# Line ending and mode rules
# ---------------------------------------------------------------------------

function Get-LeafName {
    param([string]$Path)
    $slash = $Path.LastIndexOf('/')
    if ($slash -lt 0) { return $Path }
    return $Path.Substring($slash + 1)
}

function Get-LeafExtension {
    # Extension including the dot, or '' when there is none. A leading dot
    # alone (".gitignore") counts as the extension so dot files can be listed.
    param([string]$Leaf)
    $dot = $Leaf.LastIndexOf('.')
    if ($dot -lt 0) { return '' }
    return $Leaf.Substring($dot)
}

function Test-WorktreeShebang {
    # $true or $false when the working tree copy could be read, $null when it
    # could not. Only the first two bytes are read.
    param([string]$Path)
    if ($NoWorktreeSniff) { return $null }
    if ($Path.IndexOf([char]0) -ge 0) { return $null }
    $stream = $null
    try {
        $full = [System.IO.Path]::Combine($script:RepoRoot, $Path)
        $stream = New-Object System.IO.FileStream ($full, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Read, [System.IO.FileShare]::ReadWrite)
        $buffer = New-Object byte[] $script:ShebangSniffBytes
        $read = $stream.Read($buffer, 0, $buffer.Length)
        return ($read -eq 2 -and $buffer[0] -eq 0x23 -and $buffer[1] -eq 0x21)
    }
    catch {
        return $null
    }
    finally {
        if ($null -ne $stream) { $stream.Dispose() }
    }
}

function Test-ContentRules {
    param($Entries)

    $sniffFailures = 0
    foreach ($entry in $Entries) {
        if ($entry.Mode -cne '100644' -and $entry.Mode -cne '100755') { continue }

        $path = $entry.Path
        $leaf = Get-LeafName -Path $path
        $ext = Get-LeafExtension -Leaf $leaf
        $isExecutable = ($entry.Mode -ceq '100755')
        $indexEol = $entry.IndexEol
        $isTextInIndex = ($indexEol -ceq 'lf' -or $indexEol -ceq 'crlf' -or $indexEol -ceq 'mixed')
        $hasCrlfInIndex = ($indexEol -ceq 'crlf' -or $indexEol -ceq 'mixed')

        $attr = $entry.Attr
        $eolLf = $attr.Contains('eol=lf')
        $eolCrlf = $attr.Contains('eol=crlf')
        $noConversion = $attr.Contains('-text')
        # "text=auto" lets git decide and since git 2.10 it leaves files that
        # already hold CRLF in the index alone. A bare "text" always converts.
        $forcedText = $attr.Contains('text')

        $isBatch = $script:BatchExtensions.Contains($ext)
        $isShellByName = $script:ShellExtensions.Contains($ext) -or $script:ShellFileNames.Contains($leaf)

        $shebang = $null
        if ($isTextInIndex -and -not $isBatch -and ($isExecutable -or $isShellByName -or $ext.Length -eq 0)) {
            $shebang = Test-WorktreeShebang -Path $path
            if ($null -eq $shebang) { $sniffFailures++ }
        }
        $isScript = $isTextInIndex -and -not $isBatch -and ($isShellByName -or $shebang -eq $true)

        if ($isScript) {
            if ($hasCrlfInIndex) {
                Add-Finding -Rule 'ScriptCrlfInIndex' -Path $path -Message ("Index content is '{0}'. Checkout never converts CRLF to LF, whatever .gitattributes says" -f $indexEol)
            }
            elseif ($eolCrlf) {
                Add-Finding -Rule 'ScriptEolCrlfPinned' -Path $path -Message 'Attributes resolve to eol=crlf for this script'
            }
            elseif (-not $eolLf -and -not $noConversion) {
                $current = [string]::Join(' ', @($attr))
                if ($current.Length -eq 0) { $current = 'none' }
                Add-Finding -Rule 'ScriptEolUnpinned' -Path $path -Message ("Text attributes are '{0}', so the working tree ending follows each machine's core.autocrlf" -f $current)
            }
            if ($shebang -eq $true -and -not $isExecutable) {
                Add-Finding -Rule 'ScriptNotExecutable' -Path $path -Message 'Mode is 100644 and the first two bytes are #!'
            }
        }

        # Checkout never turns LF into CRLF unless an attribute or the local
        # core.autocrlf asks for it, so only eol=crlf makes the result certain.
        if ($isBatch -and ($indexEol -ceq 'lf' -or $indexEol -ceq 'mixed') -and -not $eolCrlf) {
            $why = "index content is '$indexEol' and nothing forces CRLF on checkout"
            if ($eolLf) { $why = 'attributes resolve to eol=lf' }
            elseif ($noConversion) { $why = "index content is '$indexEol' and attributes say -text" }
            Add-Finding -Rule 'BatchLfEndings' -Path $path -Message ("A checkout can produce LF endings: {0}" -f $why)
        }

        if ($hasCrlfInIndex -and $forcedText) {
            Add-Finding -Rule 'PhantomDiff' -Path $path -Message ("Index content is '{0}' while attributes are '{1}'" -f $indexEol, [string]::Join(' ', @($attr)))
        }

        if ($indexEol -ceq '-text' -and $forcedText) {
            Add-Finding -Rule 'BinaryForcedText' -Path $path -Message ("Git sees binary content (NUL bytes or bare carriage returns) but attributes are '{0}'. Line ending conversion will rewrite the bytes" -f [string]::Join(' ', @($attr)))
        }

        if ($indexEol -ceq 'mixed' -and -not $isScript) {
            Add-Finding -Rule 'MixedLineEndings' -Path $path -Message 'Both CRLF and LF line endings are present in the committed content'
        }

        if ($isExecutable -and $script:DataExtensions.Contains($ext) -and $shebang -ne $true) {
            Add-Finding -Rule 'SpuriousExecBit' -Path $path -Message ("Mode is 100755 on a '{0}' file" -f $ext)
        }
    }
    if ($sniffFailures -gt 0 -and -not $NoWorktreeSniff) {
        $script:Notes.Add("$sniffFailures candidate script file(s) could not be read from the working tree, so shebang detection fell back to file names for them.")
    }
}

# ---------------------------------------------------------------------------
# Scope, baseline and output
# ---------------------------------------------------------------------------

function Select-ChangedFindings {
    param($ChangedPaths)
    $attributeRules = New-NameSet @('ScriptEolCrlfPinned', 'ScriptEolUnpinned', 'BatchLfEndings', 'PhantomDiff', 'BinaryForcedText')
    $kept = New-Object 'System.Collections.Generic.List[object]'
    foreach ($f in $script:Findings) {
        $touches = $ChangedPaths.Contains($f.Path)
        if (-not $touches) {
            foreach ($r in $f.Related) {
                $candidate = $r.TrimEnd('/')
                if ($ChangedPaths.Contains($candidate)) { $touches = $true; break }
                # A related directory counts when any changed path lives in it.
                if ($r.EndsWith('/', [System.StringComparison]::Ordinal)) {
                    foreach ($c in $ChangedPaths) {
                        if ($c.StartsWith($r, [System.StringComparison]::Ordinal)) { $touches = $true; break }
                    }
                    if ($touches) { break }
                }
            }
        }
        if (-not $touches -and $script:AttributesChanged -and $attributeRules.Contains($f.Rule)) { $touches = $true }
        if ($touches) { $kept.Add($f) }
    }
    return , $kept
}

function Read-Baseline {
    param([string]$Path)
    $set = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    # .NET resolves relative paths against the process directory, which is not
    # the PowerShell location after a Set-Location.
    $full = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Path)
    if (-not [System.IO.File]::Exists($full)) {
        throw [AuditAbort]::new("Baseline file '$Path' does not exist. Create it with -UpdateBaseline.", 2)
    }
    try {
        $text = [System.IO.File]::ReadAllText($full, [System.Text.Encoding]::UTF8)
        $doc = $text | ConvertFrom-Json
    }
    catch {
        throw [AuditAbort]::new("Baseline file '$Path' is not readable JSON: $($_.Exception.Message)", 2)
    }
    $hasSchema = $null -ne $doc -and ($doc.PSObject.Properties.Name -contains 'schema')
    $hasList = $null -ne $doc -and ($doc.PSObject.Properties.Name -contains 'suppressions')
    if (-not $hasSchema -or -not $hasList -or [int]$doc.schema -ne $script:SchemaVersion) {
        throw [AuditAbort]::new("Baseline file '$Path' is not a schema $($script:SchemaVersion) baseline written by this tool.", 2)
    }
    foreach ($item in @($doc.suppressions)) {
        if ($null -ne $item) { [void]$set.Add([string]$item) }
    }
    return , $set
}

function Write-Utf8File {
    param([string]$Path, [string]$Text)
    $full = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Path)
    [System.IO.File]::WriteAllText($full, $Text, (New-Object System.Text.UTF8Encoding ($false)))
}

function Write-Baseline {
    param([string]$Path, $Findings)
    $prints = New-Object 'System.Collections.Generic.List[string]'
    $seen = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
    foreach ($f in $Findings) {
        $print = Get-Fingerprint -Finding $f
        if ($seen.Add($print)) { $prints.Add($print) }
    }
    $prints.Sort($script:Ordinal)
    $doc = [ordered]@{
        schema       = $script:SchemaVersion
        tool         = 'CheckoutPortabilityAuditor'
        suppressions = $prints.ToArray()
    }
    Write-Utf8File -Path $Path -Text ((ConvertTo-Json -InputObject $doc -Depth 4) + "`n")
}

function Get-SortedFindings {
    # Errors first, then by rule, path and message, all ordinal so the report
    # is byte for byte the same on every machine and culture.
    param($Findings)
    $items = $Findings.ToArray()
    $keys = New-Object string[] $items.Length
    for ($i = 0; $i -lt $items.Length; $i++) {
        $f = $items[$i]
        $keys[$i] = [string]::Concat([string](9 - $script:SeverityRank[$f.Severity]), '|', $f.Rule, '|', $f.Path, '|', $f.Message)
    }
    [Array]::Sort($keys, $items, $script:Ordinal)
    return , $items
}

function Get-Counts {
    param($Findings)
    $counts = @{ Error = 0; Warning = 0; Info = 0 }
    foreach ($f in $Findings) { $counts[$f.Severity] = $counts[$f.Severity] + 1 }
    return $counts
}

function Format-TextReport {
    param($Sorted, [int]$EntryCount, [int]$Suppressed, [int]$OutOfScope, [string[]]$StaleBaseline)
    $lines = New-Object 'System.Collections.Generic.List[string]'
    $counts = Get-Counts -Findings $Sorted
    $lines.Add("Checkout portability audit of $($script:RepoRoot)")
    $lines.Add("Tracked paths: $EntryCount   Targets: $([string]::Join(', ', $Platform))   Windows root: $($script:CheckoutRootText)")
    $lines.Add('')

    $currentRule = ''
    $shownForRule = 0
    $hiddenForRule = 0
    for ($i = 0; $i -lt $Sorted.Length; $i++) {
        $f = $Sorted[$i]
        if ($f.Rule -cne $currentRule) {
            if ($hiddenForRule -gt 0) { $lines.Add("    ... and $hiddenForRule more, raise -MaxPerRule or use -Format Json to see them") }
            if ($currentRule.Length -gt 0) { $lines.Add('') }
            $currentRule = $f.Rule
            $shownForRule = 0
            $hiddenForRule = 0
            $meta = $script:Rules[$f.Rule]
            $lines.Add(("[{0}] {1}: {2}" -f $f.Severity.ToUpperInvariant(), $f.Rule, $meta.Title))
            $lines.Add("    Affects: $([string]::Join(', ', $f.Platforms))")
            $lines.Add("    Fix: $($meta.Fix)")
        }
        if ($shownForRule -ge $MaxPerRule) {
            $hiddenForRule++
            continue
        }
        $shownForRule++
        $lines.Add(("    - {0}" -f (Format-Visible -Text $f.Path)))
        $lines.Add(("      {0}" -f $f.Message))
    }
    if ($hiddenForRule -gt 0) { $lines.Add("    ... and $hiddenForRule more, raise -MaxPerRule or use -Format Json to see them") }
    if ($Sorted.Length -gt 0) { $lines.Add('') }

    foreach ($note in $script:Notes) { $lines.Add("Note: $note") }
    if ($StaleBaseline.Length -gt 0) {
        $lines.Add("Note: $($StaleBaseline.Length) baseline entries no longer match anything. Rerun with -UpdateBaseline to drop them.")
    }
    $summary = "Summary: $($counts.Error) error(s), $($counts.Warning) warning(s), $($counts.Info) info"
    if ($Suppressed -gt 0) { $summary += ", $Suppressed suppressed by baseline" }
    if ($OutOfScope -gt 0) { $summary += ", $OutOfScope outside the -ChangedSince scope" }
    $lines.Add($summary)
    return [string]::Join([Environment]::NewLine, $lines.ToArray())
}

function Format-JsonReport {
    param($Sorted, [int]$EntryCount, [int]$Suppressed, [int]$OutOfScope, [string[]]$StaleBaseline)
    $counts = Get-Counts -Findings $Sorted
    $items = New-Object 'System.Collections.Generic.List[object]'
    foreach ($f in $Sorted) {
        $meta = $script:Rules[$f.Rule]
        $items.Add([ordered]@{
                rule      = $f.Rule
                severity  = $f.Severity
                path      = $f.Path
                message   = $f.Message
                related   = @($f.Related)
                platforms = @($f.Platforms)
                title     = $meta.Title
                fix       = $meta.Fix
            })
    }
    $doc = [ordered]@{
        schema        = $script:SchemaVersion
        repository    = $script:RepoRoot
        checkoutRoot  = $script:CheckoutRootText
        platforms     = @($Platform)
        trackedPaths  = $EntryCount
        counts        = [ordered]@{ error = $counts.Error; warning = $counts.Warning; info = $counts.Info }
        suppressed    = $Suppressed
        outOfScope    = $OutOfScope
        staleBaseline = @($StaleBaseline)
        notes         = @($script:Notes.ToArray())
        findings      = @($items.ToArray())
    }
    return (ConvertTo-Json -InputObject $doc -Depth 6)
}

function ConvertTo-WorkflowData {
    param([string]$Text)
    return $Text.Replace('%', '%25').Replace("`r", '%0D').Replace("`n", '%0A')
}

function ConvertTo-WorkflowProperty {
    param([string]$Text)
    return (ConvertTo-WorkflowData -Text $Text).Replace(':', '%3A').Replace(',', '%2C')
}

function Format-GitHubReport {
    param($Sorted, [int]$Suppressed, [int]$OutOfScope)
    $lines = New-Object 'System.Collections.Generic.List[string]'
    foreach ($f in $Sorted) {
        $command = 'notice'
        if ($f.Severity -ceq 'Error') { $command = 'error' }
        elseif ($f.Severity -ceq 'Warning') { $command = 'warning' }
        $meta = $script:Rules[$f.Rule]
        $body = "{0}. {1} Fix: {2}" -f $meta.Title, $f.Message, $meta.Fix
        $lines.Add(("::{0} file={1},title={2}::{3}" -f $command, (ConvertTo-WorkflowProperty -Text $f.Path), (ConvertTo-WorkflowProperty -Text $f.Rule), (ConvertTo-WorkflowData -Text $body)))
    }
    $counts = Get-Counts -Findings $Sorted
    $lines.Add("Checkout portability: $($counts.Error) error(s), $($counts.Warning) warning(s), $($counts.Info) info, $Suppressed suppressed, $OutOfScope out of scope")
    return [string]::Join([Environment]::NewLine, $lines.ToArray())
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

function Invoke-Audit {
    $script:TargetPlatforms = New-NameSet $Platform
    $script:DisabledRules = New-NameSet @()
    foreach ($rule in $DisableRule) {
        if (-not $script:Rules.Contains($rule)) {
            throw [AuditAbort]::new("Unknown rule '$rule' in -DisableRule. Known rules: $([string]::Join(', ', @($script:Rules.Keys)))", 2)
        }
        [void]$script:DisabledRules.Add($rule)
    }
    if ($UpdateBaseline -and [string]::IsNullOrEmpty($BaselinePath)) {
        throw [AuditAbort]::new('-UpdateBaseline needs -BaselinePath.', 2)
    }

    $resolved = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Repository)
    if (-not (Test-Path -LiteralPath $resolved -PathType Container)) {
        throw [AuditAbort]::new("Repository path '$Repository' is not a directory.", 2)
    }
    $script:RepoRoot = $resolved
    $top = Invoke-Git -Arguments @('rev-parse', '--show-toplevel') -AllowFailure
    if ($top.ExitCode -ne 0) {
        throw [AuditAbort]::new("'$resolved' is not inside a git work tree: $($top.StdErr.Trim())", 2)
    }
    $script:RepoRoot = $top.StdOut.TrimEnd("`r", "`n")

    if ([string]::IsNullOrEmpty($CheckoutRoot)) {
        # The layout of a GitHub hosted Windows runner: D:\a\<repo>\<repo>.
        $repoName = [System.IO.Path]::GetFileName($script:RepoRoot.TrimEnd('/', '\'))
        if ([string]::IsNullOrEmpty($repoName)) { $repoName = 'repo' }
        $script:CheckoutRootText = 'D:\a\' + $repoName + '\' + $repoName
    }
    else {
        $script:CheckoutRootText = $CheckoutRoot.TrimEnd('/', '\')
    }

    $entries = Read-Index
    Test-PathShapes -Entries $entries
    Test-Collisions -Entries $entries
    Test-Symlinks -Entries $entries
    Test-ContentRules -Entries $entries

    $outOfScope = 0
    $script:AttributesChanged = $false
    $active = $script:Findings
    if (-not [string]::IsNullOrEmpty($ChangedSince)) {
        $changed = Get-ChangedPaths -Base $ChangedSince
        $scoped = Select-ChangedFindings -ChangedPaths $changed
        $outOfScope = $active.Count - $scoped.Count
        $active = $scoped
    }

    if ($UpdateBaseline) {
        Write-Baseline -Path $BaselinePath -Findings $active
        $message = "Baseline written to $BaselinePath with $($active.Count) finding(s)."
        if (-not [string]::IsNullOrEmpty($ChangedSince)) {
            $message += ' Warning: -ChangedSince was set, so findings outside that scope are not in the baseline.'
        }
        Write-Output $message
        return 0
    }

    $suppressed = 0
    $stale = @()
    if (-not [string]::IsNullOrEmpty($BaselinePath)) {
        $baseline = Read-Baseline -Path $BaselinePath
        $used = New-Object 'System.Collections.Generic.HashSet[string]' ($script:Ordinal)
        $kept = New-Object 'System.Collections.Generic.List[object]'
        foreach ($f in $active) {
            $print = Get-Fingerprint -Finding $f
            if ($baseline.Contains($print)) {
                [void]$used.Add($print)
                $suppressed++
            }
            else {
                $kept.Add($f)
            }
        }
        $active = $kept
        # With a diff scope most of the baseline is expected to be unused, so
        # staleness is only meaningful for a full audit.
        if ([string]::IsNullOrEmpty($ChangedSince)) {
            $staleList = New-Object 'System.Collections.Generic.List[string]'
            foreach ($print in $baseline) {
                if (-not $used.Contains($print)) { $staleList.Add($print) }
            }
            $staleList.Sort($script:Ordinal)
            $stale = $staleList.ToArray()
        }
    }

    $sorted = Get-SortedFindings -Findings $active
    $report = ''
    switch ($Format) {
        'Json' { $report = Format-JsonReport -Sorted $sorted -EntryCount $entries.Count -Suppressed $suppressed -OutOfScope $outOfScope -StaleBaseline $stale }
        'GitHub' { $report = Format-GitHubReport -Sorted $sorted -Suppressed $suppressed -OutOfScope $outOfScope }
        default { $report = Format-TextReport -Sorted $sorted -EntryCount $entries.Count -Suppressed $suppressed -OutOfScope $outOfScope -StaleBaseline $stale }
    }

    if ([string]::IsNullOrEmpty($OutputPath)) {
        Write-Output $report
    }
    else {
        Write-Utf8File -Path $OutputPath -Text ($report + "`n")
    }

    $threshold = $script:SeverityRank[$FailOn]
    foreach ($f in $sorted) {
        if ($script:SeverityRank[$f.Severity] -ge $threshold) { return 1 }
    }
    return 0
}

$exitCode = 2
try {
    # Invoke-Audit writes the report to the success stream and returns the exit
    # code as its last object, so peel the code off and pass the rest through.
    $emitted = @(Invoke-Audit)
    if ($emitted.Count -eq 0 -or $emitted[$emitted.Count - 1] -isnot [int]) {
        throw [AuditAbort]::new('Internal error: the audit did not produce an exit code.', 2)
    }
    $exitCode = [int]$emitted[$emitted.Count - 1]
    for ($i = 0; $i -lt $emitted.Count - 1; $i++) { Write-Output $emitted[$i] }
}
catch [AuditAbort] {
    [Console]::Error.WriteLine("CheckoutPortabilityAuditor: $($_.Exception.Message)")
    $exitCode = $_.Exception.Code
}
catch {
    [Console]::Error.WriteLine("CheckoutPortabilityAuditor: unexpected failure: $($_.Exception.Message)")
    [Console]::Error.WriteLine($_.ScriptStackTrace)
    $exitCode = 2
}
exit $exitCode
