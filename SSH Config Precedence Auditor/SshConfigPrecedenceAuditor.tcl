#!/usr/bin/env tclsh
# SshConfigPrecedenceAuditor.tcl: see README.md in this folder.

package require Tcl 8.6

namespace eval ::sca {
    variable version 1.0.0
    variable R
    array set R {}
    variable nextId 0
    variable roots {}
    variable files {}
    variable staticFindings {}
    variable opt
    array set opt {}
    variable S
    array set S {}
    variable sevRank {info 0 low 1 medium 2 high 3}

    # OpenSSH client keywords (ssh_config, 9.x and 10.x). Matching is case insensitive.
    variable keywords {
        Host Match AddKeysToAgent AddressFamily BatchMode BindAddress BindInterface
        CanonicalDomains CanonicalizeFallbackLocal CanonicalizeHostname CanonicalizeMaxDots
        CanonicalizePermittedCNAMEs CASignatureAlgorithms CertificateFile ChannelTimeout
        CheckHostIP Ciphers ClearAllForwardings Compression ConnectionAttempts ConnectTimeout
        ControlMaster ControlPath ControlPersist DynamicForward EnableEscapeCommandline
        EnableSSHKeysign EscapeChar ExitOnForwardFailure FingerprintHash
        ForkAfterAuthentication ForwardAgent ForwardX11 ForwardX11Timeout ForwardX11Trusted
        GatewayPorts GlobalKnownHostsFile GSSAPIAuthentication GSSAPIDelegateCredentials
        HashKnownHosts HostbasedAcceptedAlgorithms HostbasedAuthentication HostKeyAlgorithms
        HostKeyAlias HostName IdentitiesOnly IdentityAgent IdentityFile IgnoreUnknown Include
        IPQoS KbdInteractiveAuthentication KbdInteractiveDevices KexAlgorithms
        KnownHostsCommand LocalCommand LocalForward LogLevel LogVerbose MACs
        NoHostAuthenticationForLocalhost NumberOfPasswordPrompts ObscureKeystrokeTiming
        PasswordAuthentication PermitLocalCommand PermitRemoteOpen PKCS11Provider Port
        PreferredAuthentications ProxyCommand ProxyJump ProxyUseFdpass
        PubkeyAcceptedAlgorithms PubkeyAuthentication RekeyLimit RemoteCommand RemoteForward
        RequestTTY RequiredRSASize RevokedHostKeys SecurityKeyProvider SendEnv
        ServerAliveCountMax ServerAliveInterval SessionType SetEnv StdinNull
        StreamLocalBindMask StreamLocalBindUnlink StrictHostKeyChecking SyslogFacility Tag
        TCPKeepAlive Tunnel TunnelDevice UpdateHostKeys User UserKnownHostsFile
        VerifyHostKeyDNS VisualHostKey XAuthLocation
    }
    # Old spellings that OpenSSH still maps onto a current keyword.
    variable aliases {
        pubkeyacceptedkeytypes PubkeyAcceptedAlgorithms
        hostbasedkeytypes HostbasedAcceptedAlgorithms
        hostbasedacceptedkeytypes HostbasedAcceptedAlgorithms
        challengeresponseauthentication KbdInteractiveAuthentication
        keepalive TCPKeepAlive
        dsaauthentication PubkeyAuthentication
        smartcarddevice PKCS11Provider
    }
    # Keywords OpenSSH parses only to warn that they do nothing.
    variable deprecated {
        protocol cipher rsaauthentication rhostsrsaauthentication rhostsauthentication
        compressionlevel useroaming useprivilegedport fallbacktorsh usersh
        globalknownhostsfile2 userknownhostsfile2
    }
    # Accepted by vendor builds only. Upstream OpenSSH refuses to start on them.
    variable vendor {
        usekeychain {Apple's ssh on macOS}
        gssapikeyexchange {Debian and Red Hat GSSAPI patches}
        gssapiclientidentity {Debian and Red Hat GSSAPI patches}
        gssapiserveridentity {Debian and Red Hat GSSAPI patches}
        gssapirenewalforcesrekey {Debian and Red Hat GSSAPI patches}
        gssapitrustdns {Debian and Red Hat GSSAPI patches}
        gssapikexalgorithms {Debian and Red Hat GSSAPI patches}
    }
    # Keywords where every occurrence adds to a list instead of first value winning.
    variable accumulate {IdentityFile CertificateFile LocalForward RemoteForward DynamicForward SendEnv}
    # Keywords whose value is the raw rest of the line.
    variable rawKeywords {ProxyCommand LocalCommand RemoteCommand KnownHostsCommand}
    # Keywords that take more than one argument on the same line.
    variable multiArg {
        Host Match SendEnv SetEnv CanonicalDomains CanonicalizePermittedCNAMEs
        GlobalKnownHostsFile UserKnownHostsFile LocalForward RemoteForward PermitRemoteOpen
        Include LogVerbose ChannelTimeout RekeyLimit IPQoS AddKeysToAgent ProxyJump
    }
    # Keywords that share one first wins slot.
    variable sharedSlot {ProxyCommand proxy ProxyJump proxy}
    variable pureFlags {
        BatchMode CheckHostIP ClearAllForwardings Compression EnableEscapeCommandline
        EnableSSHKeysign ExitOnForwardFailure ForkAfterAuthentication ForwardX11
        ForwardX11Trusted GatewayPorts GSSAPIAuthentication GSSAPIDelegateCredentials
        HashKnownHosts HostbasedAuthentication IdentitiesOnly KbdInteractiveAuthentication
        NoHostAuthenticationForLocalhost PasswordAuthentication PermitLocalCommand
        ProxyUseFdpass StdinNull StreamLocalBindUnlink TCPKeepAlive VisualHostKey
    }
    variable enumValues {
        StrictHostKeyChecking {yes no ask off accept-new true false}
        ControlMaster {yes no ask auto autoask true false}
        RequestTTY {yes no force auto true false}
        AddressFamily {any inet inet6}
        UpdateHostKeys {yes no ask true false}
        VerifyHostKeyDNS {yes no ask true false}
        CanonicalizeHostname {yes no always none true false}
        CanonicalizeFallbackLocal {yes no true false}
        Tunnel {yes no point-to-point ethernet true false}
        FingerprintHash {md5 sha256}
        PubkeyAuthentication {yes no unbound host-bound true false}
        SessionType {none subsystem default}
        LogLevel {quiet fatal error info verbose debug debug1 debug2 debug3}
    }
    variable numeric {
        ConnectionAttempts ConnectTimeout ServerAliveInterval ServerAliveCountMax
        NumberOfPasswordPrompts CanonicalizeMaxDots RequiredRSASize
    }
    variable tokenKeywords {
        CertificateFile ControlPath IdentityAgent IdentityFile KnownHostsCommand
        LocalCommand LocalForward ProxyCommand RemoteCommand RemoteForward
        RevokedHostKeys UserKnownHostsFile HostName
    }
    variable validTokens {% C d f H h I i j K k L l n p r T t u}
    variable matchCriteria {all canonical final exec localnetwork host originalhost tagged user localuser version sessiontype command}
    variable indeterminate {exec localnetwork version sessiontype command}

    variable weak {
        Ciphers {3des-cbc aes128-cbc aes192-cbc aes256-cbc blowfish-cbc cast128-cbc arcfour arcfour128 arcfour256 rijndael-cbc@lysator.liu.se}
        KexAlgorithms {diffie-hellman-group1-sha1 diffie-hellman-group14-sha1 diffie-hellman-group-exchange-sha1}
        MACs {hmac-md5 hmac-md5-96 hmac-sha1-96 hmac-ripemd160 hmac-md5-etm@openssh.com hmac-md5-96-etm@openssh.com hmac-sha1-96-etm@openssh.com}
        HostKeyAlgorithms {ssh-rsa ssh-dss ssh-rsa-cert-v01@openssh.com ssh-dss-cert-v01@openssh.com}
        PubkeyAcceptedAlgorithms {ssh-rsa ssh-dss ssh-rsa-cert-v01@openssh.com ssh-dss-cert-v01@openssh.com}
        HostbasedAcceptedAlgorithms {ssh-rsa ssh-dss ssh-rsa-cert-v01@openssh.com ssh-dss-cert-v01@openssh.com}
        CASignatureAlgorithms {ssh-rsa ssh-dss}
    }

    # Include recursion limit in readconf.c (READCONF_MAX_DEPTH).
    variable maxIncludeDepth 16
    # Portable unix socket path budget: macOS and the BSDs give sun_path 104 bytes.
    variable socketPathMax 103
    variable socketPathMaxLinux 107
    # ssh binds the control socket under "<path>.<16 hex digits>" first, then renames it.
    variable socketTempSuffix 17
    variable maxJumpDepth 16
}

# ------------------------------------------------------------------ helpers

proc ::sca::canonKeyword {raw} {
    variable keywords
    variable aliases
    set low [string tolower $raw]
    foreach k $keywords {
        if {[string tolower $k] eq $low} { return [list $k 0] }
    }
    if {[dict exists $aliases $low]} { return [list [dict get $aliases $low] 1] }
    return {}
}

proc ::sca::slotOf {kw} {
    variable sharedSlot
    if {[dict exists $sharedSlot $kw]} { return [dict get $sharedSlot $kw] }
    return $kw
}

proc ::sca::disp {path} {
    variable opt
    if {$path eq "cmdline"} { return "command line" }
    set h $opt(home)
    if {$h ne "" && [string first "$h/" $path] == 0} {
        return "~/[string range $path [expr {[string length $h] + 1}] end]"
    }
    return $path
}

proc ::sca::loc {id} {
    variable R
    if {$id eq "cmdline"} { return "command line" }
    set r $R($id)
    if {[dict get $r file] eq "cmdline"} { return "command line" }
    if {[dict get $r line] == 0} { return [disp [dict get $r file]] }
    return "[disp [dict get $r file]]:[dict get $r line]"
}

proc ::sca::globMatch {pat str {nocase 1}} {
    set p [string map {\\ \\\\ [ \\[ ] \\]} $pat]
    if {$nocase} { return [string match -nocase $p $str] }
    return [string match $p $str]
}

# Same contract as match_pattern_list() in OpenSSH: 1 match, 0 no match,
# -1 when a negated entry matched (which beats any positive match).
proc ::sca::matchPatternList {str patterns {nocase 1}} {
    set got 0
    foreach p [split $patterns ,] {
        set neg 0
        if {[string index $p 0] eq "!"} { set neg 1; set p [string range $p 1 end] }
        if {[globMatch $p $str $nocase]} {
            if {$neg} { return -1 }
            set got 1
        }
    }
    return $got
}

proc ::sca::isWild {p} { return [expr {[string first * $p] >= 0 || [string first ? $p] >= 0}] }

# OpenSSH argv_split(): whitespace separated words, single and double quotes,
# backslash escapes for quotes, backslash and space, '#' at a word start ends the line.
proc ::sca::argvSplit {s} {
    set out {}
    set n [string length $s]
    set i 0
    while {$i < $n} {
        while {$i < $n && ([string index $s $i] eq " " || [string index $s $i] eq "\t")} { incr i }
        if {$i >= $n} break
        if {[string index $s $i] eq "#"} break
        set arg ""
        set quote ""
        while {$i < $n} {
            set c [string index $s $i]
            if {$c eq "\\"} {
                set d [string index $s [expr {$i + 1}]]
                if {$d eq "'" || $d eq "\"" || $d eq "\\" || ($quote eq "" && $d eq " ")} {
                    append arg $d
                    incr i 2
                    continue
                }
                append arg $c
                incr i
                continue
            }
            if {$quote eq "" && ($c eq " " || $c eq "\t")} break
            if {$quote eq "" && ($c eq "\"" || $c eq "'")} { set quote $c; incr i; continue }
            if {$quote ne "" && $c eq $quote} { set quote ""; incr i; continue }
            append arg $c
            incr i
        }
        if {$quote ne ""} { return -code error "unterminated quote" }
        lappend out $arg
    }
    return $out
}

proc ::sca::showArgs {args_} {
    set out {}
    foreach a $args_ {
        if {$a eq "" || [regexp {[ \t"']} $a]} {
            lappend out "\"[string map {\\ \\\\ \" \\\"} $a]\""
        } else {
            lappend out $a
        }
    }
    return [join $out " "]
}

proc ::sca::addStatic {sev code id msg {hint ""}} {
    variable staticFindings
    lappend staticFindings [dict create severity $sev code $code rec $id message $msg hint $hint]
}

proc ::sca::tokensIn {value} {
    set found {}
    set n [string length $value]
    for {set i 0} {$i < $n} {incr i} {
        if {[string index $value $i] eq "%"} {
            incr i
            lappend found [string index $value $i]
        }
    }
    return $found
}

proc ::sca::expandTilde {path} {
    variable opt
    if {$path eq "~"} { return $opt(home) }
    if {[string range $path 0 1] eq "~/"} { return "$opt(home)/[string range $path 2 end]" }
    return $path
}

# ------------------------------------------------------------------ parsing

proc ::sca::newRec {fields} {
    variable R
    variable nextId
    set id [incr nextId]
    set R($id) [dict merge [dict create id $id] $fields]
    return $id
}

proc ::sca::readLines {path} {
    set fh [open $path r]
    fconfigure $fh -translation auto -encoding utf-8
    set data [read $fh]
    close $fh
    return [split $data \n]
}

proc ::sca::checkPerms {path id} {
    global tcl_platform
    if {$tcl_platform(platform) ne "unix"} return
    if {[catch {file attributes $path -permissions} perm]} return
    scan $perm %o mode
    set owner ""
    catch {set owner [file attributes $path -owner]}
    set bad {}
    if {![file owned $path] && $owner ne "root"} { lappend bad "owned by $owner" }
    if {$mode & 0022} { lappend bad [format "mode %04o is group or world writable" [expr {$mode & 07777}]] }
    if {[llength $bad]} {
        addStatic high config-permissions $id \
            "ssh refuses this file with \"Bad owner or permissions\": [join $bad {, }]" \
            "chmod 600 [disp $path] and make sure you own it"
    }
}

# Parses one file into a node {path records}. kind is user or system, it decides
# where relative Include paths are anchored. stack holds the files above us.
proc ::sca::loadFile {path kind checkPerm inheritBlock depth stack includeRec} {
    variable files
    variable maxIncludeDepth
    set node [dict create path $path records {}]
    if {$path in $stack} {
        addStatic high include-cycle $includeRec \
            "Include loops back to [disp $path], ssh aborts with \"Too many recursive configuration includes\"" \
            "remove the Include that points back up the chain"
        return $node
    }
    if {$depth > $maxIncludeDepth} {
        addStatic high include-depth $includeRec \
            "Include nesting is deeper than $maxIncludeDepth levels, ssh aborts" ""
        return $node
    }
    if {[catch {readLines $path} lines]} {
        return -code error "cannot read [disp $path]: $lines"
    }
    if {$path ni $files} { lappend files $path }
    if {$checkPerm} { checkPerms $path [newRec [dict create file $path line 0 type meta block $inheritBlock]] }
    set stack [linear $stack $path]
    set block $inheritBlock
    set slotsInBlock [dict create]
    set lineNo 0
    set recs {}
    foreach line $lines {
        incr lineNo
        set line [string trimright $line " \t\r\n\f"]
        set id [parseLine $line $path $lineNo $block $kind $depth $stack]
        if {$id eq ""} continue
        lappend recs $id
        variable R
        set type [dict get $R($id) type]
        if {$type eq "host" || $type eq "match"} {
            set block $id
            set slotsInBlock [dict create]
        } elseif {$type eq "directive"} {
            variable accumulate
            set kw [dict get $R($id) kw]
            if {$kw ni $accumulate} {
                set slot [slotOf $kw]
                if {[dict exists $slotsInBlock $slot]} {
                    set first [dict get $slotsInBlock $slot]
                    dict set R($id) repeated $first
                    addStatic medium repeated-in-block $id \
                        "$kw can never take effect here: [loc $first] already set [dict get $R($first) kw] in the same block and the first value wins" \
                        "delete one of the two lines"
                } else {
                    dict set slotsInBlock $slot $id
                }
            }
        } elseif {$type eq "include"} {
            set slotsInBlock [dict create]
        }
    }
    dict set node records $recs
    return $node
}

proc ::sca::linear {list item} { lappend list $item; return $list }

proc ::sca::parseLine {line path lineNo block kind depth stack} {
    variable R
    variable rawKeywords
    variable multiArg
    variable deprecated
    variable vendor
    set s [string trimleft $line " \t"]
    if {$s eq "" || [string index $s 0] eq "#"} { return "" }
    if {![regexp {^([^ \t=]+)(.*)$} $s -> rawKw rest]} { return "" }
    set rest [string trimleft $rest " \t"]
    if {[string index $rest 0] eq "="} { set rest [string trimleft [string range $rest 1 end] " \t"] }
    set base [dict create file $path line $lineNo block $block name $rawKw raw $rest]
    if {[catch {argvSplit $rest} words]} {
        set id [newRec [dict merge $base [dict create type broken kw $rawKw args {}]]]
        addStatic high bad-quotes $id "unterminated quote, ssh rejects the whole file" "close the quote"
        return $id
    }
    set low [string tolower $rawKw]
    set ck [canonKeyword $rawKw]
    if {$ck eq ""} {
        if {$low in $deprecated} {
            set id [newRec [dict merge $base [dict create type deprecated kw $rawKw args $words]]]
            addStatic low deprecated-keyword $id "$rawKw is obsolete, ssh prints a warning and ignores it" "delete the line"
            return $id
        }
        set vend ""
        if {[dict exists $vendor $low]} { set vend [dict get $vendor $low] }
        return [newRec [dict merge $base [dict create type unknown kw $rawKw lowkw $low vendor $vend args $words]]]
    }
    lassign $ck kw isAlias
    dict set base kw $kw
    dict set base args $words
    dict set base alias $isAlias
    if {$kw in $rawKeywords} {
        dict set base value $rest
    } else {
        dict set base value [showArgs $words]
    }
    switch -- $kw {
        Host {
            set id [newRec [dict merge $base [dict create type host patterns $words]]]
            set block $id
            dict set R($id) block $id
            checkHostLine $id $words
            return $id
        }
        Match {
            set id [newRec [dict merge $base [dict create type match crit {}]]]
            dict set R($id) block $id
            dict set R($id) crit [parseMatch $id $words]
            return $id
        }
        Include {
            set id [newRec [dict merge $base [dict create type include children {}]]]
            if {![llength $words]} {
                addStatic high missing-argument $id "Include needs at least one path" ""
                return $id
            }
            if {$block ne ""} {
                addStatic info include-conditional $id \
                    "Include sits inside the block at [loc $block], so everything it pulls in applies only when that block matches" \
                    "move it above the first Host line if it was meant to be global"
            }
            variable R
            dict set R($id) children [expandInclude $id $words $kind $block $depth $stack]
            return $id
        }
    }
    set id [newRec [dict merge $base [dict create type directive]]]
    validateDirective $id $kw $words $rest
    return $id
}

proc ::sca::checkHostLine {id patterns} {
    if {![llength $patterns]} {
        addStatic high missing-argument $id "Host needs at least one pattern" ""
        return
    }
    set pos 0
    foreach p $patterns {
        if {[string index $p 0] ne "!"} { incr pos }
        if {[regexp {[A-Z]} $p]} {
            addStatic medium uppercase-host-pattern $id \
                "Host pattern $p contains capital letters, ssh lowercases the destination and compares Host patterns case sensitively, so it never matches" \
                "write it as [string tolower $p]"
        }
    }
    if {$pos == 0} {
        addStatic medium negated-only-host $id \
            "Host [join $patterns { }] contains only negated patterns, so it never matches anything" \
            "add a positive pattern, for example Host * [join $patterns { }]"
    }
}

proc ::sca::parseMatch {id words} {
    variable matchCriteria
    set crit {}
    set i 0
    set names {}
    while {$i < [llength $words]} {
        set tok [lindex $words $i]
        incr i
        set neg 0
        if {[string index $tok 0] eq "!"} { set neg 1; set tok [string range $tok 1 end] }
        set name [string tolower $tok]
        if {$name ni $matchCriteria} {
            addStatic high bad-match $id "Match criterion \"$tok\" is not supported, ssh refuses the file" ""
            continue
        }
        lappend names $name
        if {$name in {all canonical final}} {
            lappend crit [dict create name $name neg $neg arg ""]
            continue
        }
        if {$i >= [llength $words]} {
            addStatic high missing-argument $id "Match $name needs an argument" ""
            break
        }
        lappend crit [dict create name $name neg $neg arg [lindex $words $i]]
        incr i
    }
    if {![llength $words]} {
        addStatic high missing-argument $id "Match needs at least one criterion" ""
    }
    if {"all" in $names} {
        foreach n $names {
            if {$n ni {all canonical final}} {
                addStatic high bad-match $id "Match all cannot be combined with $n" ""
                break
            }
        }
    }
    return $crit
}

proc ::sca::expandInclude {id words kind block depth stack} {
    variable opt
    variable R
    set children {}
    foreach w $words {
        if {$kind eq "system" && [string index $w 0] eq "~"} {
            addStatic high bad-include $id "Include in a system config may not start with ~" ""
            continue
        }
        set p [expandTilde $w]
        if {[string index $p 0] ne "/"} {
            if {$kind eq "user"} {
                set p [file join $opt(home) .ssh $p]
            } else {
                set p [file join $opt(sysdir) $p]
            }
        }
        if {[regexp {[*?\[]} $p]} {
            set matches [lsort [glob -nocomplain -- $p]]
        } else {
            set matches [expr {[file exists $p] ? [list $p] : {}}]
        }
        if {![llength $matches]} {
            addStatic info include-missing $id "Include $w matched no files, ssh skips it silently" ""
            continue
        }
        foreach m $matches {
            if {[file isdirectory $m]} {
                addStatic low include-directory $id "Include $w matched the directory [disp $m]" "use a glob such as config.d/*"
                continue
            }
            if {[catch {loadFile $m $kind 1 $block [expr {$depth + 1}] $stack $id} node]} {
                addStatic high include-unreadable $id $node ""
                continue
            }
            lappend children $node
        }
    }
    return $children
}

proc ::sca::validateDirective {id kw words rest} {
    variable multiArg
    variable rawKeywords
    variable pureFlags
    variable enumValues
    variable numeric
    variable tokenKeywords
    variable validTokens
    set n [llength $words]
    if {$n == 0 || ($n == 1 && [lindex $words 0] eq "")} {
        addStatic high missing-argument $id "$kw has no value, ssh stops with \"Missing argument\"" ""
        return
    }
    set v [lindex $words 0]
    set lv [string tolower $v]
    if {$kw ni $multiArg && $kw ni $rawKeywords && $n > 1} {
        addStatic high extra-arguments $id \
            "$kw takes one value but got $n words, ssh stops with \"extra arguments at end of line\"" \
            "quote the value if it contains spaces"
    }
    if {$kw in $pureFlags && $lv ni {yes no true false}} {
        addStatic high bad-flag-value $id "$kw expects yes or no, got \"$v\"" ""
    }
    if {[dict exists $enumValues $kw] && $lv ni [dict get $enumValues $kw]} {
        addStatic high bad-flag-value $id "$kw does not accept \"$v\", valid values: [join [dict get $enumValues $kw] {, }]" ""
    }
    if {$kw in $numeric && ![string is integer -strict $v] && $lv ne "none"} {
        addStatic high bad-number $id "$kw expects a number, got \"$v\"" ""
    }
    if {$kw eq "Port"} {
        if {[string is integer -strict $v]} {
            if {$v < 1 || $v > 65535} { addStatic high bad-port $id "Port $v is outside 1 to 65535" "" }
        } elseif {![regexp {^[A-Za-z][A-Za-z0-9-]*$} $v]} {
            addStatic high bad-port $id "Port \"$v\" is neither a number nor a service name" ""
        }
    }
    if {$kw in $tokenKeywords} {
        set allowed $validTokens
        if {$kw eq "HostName"} { set allowed {% h} }
        set value [expr {$kw in $rawKeywords ? $rest : [join $words " "]}]
        foreach t [tokensIn $value] {
            if {$t ni $allowed} {
                if {$t eq ""} {
                    addStatic high unknown-token $id "$kw ends with a bare %, write %% for a literal percent sign" ""
                } else {
                    addStatic high unknown-token $id "$kw uses %$t, ssh fails at connect time with \"unknown key %$t\"" \
                        "allowed tokens: %[join $allowed { %}]"
                }
            }
        }
    }
}

# Builds the tree of files ssh would read, in the order it reads them.
proc ::sca::load {} {
    variable opt
    variable roots
    set roots {}
    if {$opt(F) ne ""} {
        if {[string tolower $opt(F)] ne "none"} {
            if {![file readable $opt(F)]} { return -code error "cannot open config file [disp $opt(F)]" }
            lappend roots [loadFile [file normalize $opt(F)] user 0 "" 0 {} ""]
        }
    } else {
        set uc [file join $opt(home) .ssh config]
        if {[file readable $uc]} { lappend roots [loadFile $uc user 1 "" 0 {} ""] }
    }
    if {$opt(system) ne "" && [string tolower $opt(system)] ne "none" && [file readable $opt(system)]} {
        lappend roots [loadFile [file normalize $opt(system)] system 0 "" 0 {} ""]
    }
}

# ------------------------------------------------------------------ evaluation

proc ::sca::slotGet {slot} {
    variable S
    if {[dict exists $S(slots) $slot]} { return [dict get $S(slots) $slot] }
    return {}
}

proc ::sca::currentHostname {} {
    variable S
    set h [slotGet HostName]
    if {$h eq ""} { return $S(host) }
    set v [string map [list %h $S(host) %% %] [dict get $h value]]
    return [string tolower $v]
}

proc ::sca::currentUser {} {
    variable S
    set u [slotGet User]
    if {$u eq ""} { return $S(localuser) }
    return [dict get $u value]
}

proc ::sca::hostLineMatches {id} {
    variable R
    variable S
    set active 0
    foreach p [dict get $R($id) patterns] {
        set neg 0
        if {[string index $p 0] eq "!"} { set neg 1; set p [string range $p 1 end] }
        if {[globMatch $p $S(matchhost) 0]} {
            if {$neg} { return 0 }
            set active 1
        }
    }
    return $active
}

proc ::sca::matchLineMatches {id} {
    variable R
    variable S
    variable opt
    variable indeterminate
    set result 1
    foreach c [dict get $R($id) crit] {
        set name [dict get $c name]
        set arg [dict get $c arg]
        set neg [dict get $c neg]
        switch -- $name {
            all { set v 1 }
            canonical - final {
                set S(wantFinal) 1
                set v [expr {$S(pass) == 2}]
            }
            host {
                set h [expr {$S(pass) == 2 ? $S(finalhost) : [currentHostname]}]
                set v [expr {[matchPatternList $h $arg 1] == 1}]
            }
            originalhost { set v [expr {[matchPatternList $S(original) $arg 1] == 1}] }
            user { set v [expr {[matchPatternList [currentUser] $arg 0] == 1}] }
            localuser { set v [expr {[matchPatternList $S(localuser) $arg 0] == 1}] }
            tagged {
                set t [slotGet Tag]
                set tv [expr {$t eq "" ? "" : [dict get $t value]}]
                set v [expr {[matchPatternList $tv $arg 0] == 1}]
            }
            default {
                set key [string map {exec assumeExec localnetwork assumeLocalnetwork} $name]
                set v [expr {[info exists opt($key)] && $opt($key)}]
                set akey "$id|$name|$arg"
                if {$akey ni $S(assumeKeys)} {
                    lappend S(assumeKeys) $akey
                    lappend S(assumptions) [dict create rec $id criterion $name arg $arg assumed [expr {$v ? "true" : "false"}]]
                }
            }
        }
        if {$neg} { set v [expr {!$v}] }
        if {!$v} { set result 0 }
    }
    return $result
}

proc ::sca::event {id status {by ""}} {
    variable S
    lappend S(events) [dict create rec $id status $status by $by pass $S(pass)]
}

proc ::sca::applyDirective {id} {
    variable R
    variable S
    variable accumulate
    set r $R($id)
    set kw [dict get $r kw]
    set value [dict get $r value]
    if {$kw in $accumulate} {
        if {![dict exists $S(multi) $kw]} { dict set S(multi) $kw {} }
        foreach e [dict get $S(multi) $kw] {
            if {[dict get $e rec] eq $id} { event $id repeat $id; return }
        }
        dict lappend S(multi) $kw [dict create value $value rec $id]
        event $id accumulated
        return
    }
    set slot [slotOf $kw]
    if {[dict exists $S(slots) $slot]} {
        set by [dict get $S(slots) $slot rec]
        if {$by eq $id} { event $id repeat $id; return }
        event $id shadowed $by
        return
    }
    dict set S(slots) $slot [dict create kw $kw value $value args [dict get $r args] rec $id pass $S(pass)]
    event $id effective
}

proc ::sca::ignoredUnknown {lowkw} {
    set ig [slotGet IgnoreUnknown]
    if {$ig eq ""} { return 0 }
    return [expr {[matchPatternList $lowkw [dict get $ig value] 1] == 1}]
}

proc ::sca::walk {node activeName nevermatch} {
    upvar 1 $activeName active
    variable R
    variable S
    foreach id [dict get $node records] {
        set r $R($id)
        switch -- [dict get $r type] {
            host {
                set active [expr {$nevermatch ? 0 : [hostLineMatches $id]}]
            }
            match {
                set m [matchLineMatches $id]
                set active [expr {$nevermatch ? 0 : $m}]
            }
            include {
                set oactive $active
                foreach child [dict get $r children] {
                    walk $child active [expr {$nevermatch || !$oactive}]
                    set active $oactive
                }
            }
            unknown {
                if {$S(pass) == 1 && ![ignoredUnknown [dict get $r lowkw]]} {
                    set vend [dict get $r vendor]
                    if {$vend ne ""} {
                        hostFinding medium vendor-keyword $id \
                            "[dict get $r name] is only understood by $vend, upstream OpenSSH refuses to start" \
                            "put \"IgnoreUnknown [dict get $r name]\" above it, near the top of the file"
                    } else {
                        hostFinding high unknown-keyword $id \
                            "unknown keyword [dict get $r name], ssh stops with \"Bad configuration option\"" \
                            "fix the spelling, or list it in IgnoreUnknown before this line"
                    }
                }
            }
            directive {
                if {$active} { applyDirective $id }
            }
        }
    }
}

proc ::sca::hostFinding {sev code id msg {hint ""}} {
    variable S
    lappend S(findings) [dict create severity $sev code $code rec $id message $msg hint $hint]
}

proc ::sca::cmdlineRec {kw value} {
    return [newRec [dict create file cmdline line 0 block "" type directive kw $kw name $kw \
        args [list $value] value $value raw $value alias 0]]
}

# Splits "user@host", "ssh://user@host:port" or a plain alias.
proc ::sca::splitDestination {dest} {
    set user ""
    set port ""
    if {[regexp -nocase {^ssh://(.*)$} $dest -> rest]} {
        set dest $rest
        if {[regexp {^(.*)@([^@]*)$} $dest -> user dest]} {}
        if {[regexp {^\[(.*)\](?::([0-9]+))?$} $dest -> h p]} {
            set dest $h
            set port $p
        } elseif {[regexp {^([^:]*):([0-9]+)$} $dest -> h p]} {
            set dest $h
            set port $p
        }
    } elseif {[regexp {^(.*)@([^@]*)$} $dest -> u h]} {
        set user $u
        set dest $h
    }
    return [list $user $dest $port]
}

# Resolves one destination the way ssh does: command line first, then the
# config files in order, then a final pass when canonicalisation or Match
# final asks for it. Returns a dict and leaves no global side effects behind.
proc ::sca::evaluate {dest {cli {}}} {
    variable S
    variable opt
    variable roots
    variable R
    lassign [splitDestination $dest] duser host dport
    array unset S
    set S(host) [string tolower $host]
    set S(original) [string tolower $host]
    set S(matchhost) $S(host)
    set S(finalhost) $S(host)
    set S(localuser) $opt(localuser)
    set S(slots) [dict create]
    set S(multi) [dict create]
    set S(events) {}
    set S(findings) {}
    set S(assumptions) {}
    set S(assumeKeys) {}
    set S(wantFinal) 0
    set S(pass) 1
    if {[dict exists $cli user] && [dict get $cli user] ne ""} { set duser [dict get $cli user] }
    if {[dict exists $cli port] && [dict get $cli port] ne ""} { set dport [dict get $cli port] }
    foreach o [expr {[dict exists $cli options] ? [dict get $cli options] : {}}] {
        if {[regexp -nocase {^\s*(include|host|match)\M} $o]} continue
        set id [parseLine $o cmdline 0 "" user 0 {}]
        if {$id ne "" && [dict get $R($id) type] eq "directive"} {
            dict set R($id) file cmdline
            applyDirective $id
        }
    }
    if {$duser ne ""} { applyDirective [cmdlineRec User $duser] }
    if {$dport ne ""} { applyDirective [cmdlineRec Port $dport] }
    if {[dict exists $cli tag] && [dict get $cli tag] ne ""} { applyDirective [cmdlineRec Tag [dict get $cli tag]] }
    foreach node $roots {
        set active 1
        walk $node active 0
    }
    set passes 1
    set canon [slotGet CanonicalizeHostname]
    set canonVal [expr {$canon eq "" ? "no" : [string tolower [dict get $canon value]]}]
    if {$canonVal in {yes true always} || $S(wantFinal)} {
        set S(pass) 2
        set passes 2
        set fh [currentHostname]
        set proxied [expr {[slotGet proxy] ne "" && [string tolower [dict get [slotGet proxy] value]] ne "none"}]
        if {$opt(canonical) ne "" && ($canonVal eq "always" || ($canonVal in {yes true} && !$proxied))} {
            set fh [string tolower $opt(canonical)]
        }
        set S(finalhost) $fh
        set S(matchhost) $fh
        foreach node $roots {
            set active 1
            walk $node active 0
        }
    }
    set port [slotGet Port]
    return [dict create \
        destination $dest original $S(original) hostname [expr {$passes == 2 ? $S(finalhost) : [currentHostname]}] \
        user [currentUser] port [expr {$port eq "" ? 22 : [dict get $port value]}] passes $passes \
        slots $S(slots) multi $S(multi) events $S(events) \
        findings $S(findings) assumptions $S(assumptions)]
}

# ------------------------------------------------------------------ checks

proc ::sca::scopeOf {blockId} {
    variable R
    if {$blockId eq "" || $blockId eq "cmdline"} { return global }
    set r $R($blockId)
    if {[dict get $r type] eq "host"} {
        set pos {}
        foreach p [dict get $r patterns] {
            if {[string index $p 0] ne "!"} { lappend pos $p }
        }
        if {![llength $pos]} { return never }
        foreach p $pos { if {[isWild $p]} { return wildcard } }
        return specific
    }
    set hostCrit 0
    foreach c [dict get $r crit] {
        set name [dict get $c name]
        if {$name eq "all"} { return global }
        if {$name in {host originalhost} && ![dict get $c neg]} {
            incr hostCrit
            foreach p [split [dict get $c arg] ,] {
                if {[string index $p 0] ne "!" && [isWild $p]} { return wildcard }
            }
        }
    }
    return [expr {$hostCrit ? "specific" : "wildcard"}]
}

proc ::sca::recScope {id} {
    variable R
    if {$id eq "cmdline"} { return specific }
    if {[dict get $R($id) file] eq "cmdline"} { return specific }
    return [scopeOf [dict get $R($id) block]]
}

proc ::sca::broad {id} { return [expr {[recScope $id] ne "specific"}] }

proc ::sca::blockLabel {id} {
    variable R
    if {[dict get $R($id) file] eq "cmdline"} { return "the command line" }
    set b [dict get $R($id) block]
    if {$b eq ""} { return "the global section" }
    return "[dict get $R($b) kw] [dict get $R($b) value]"
}

proc ::sca::expandTokens {value res} {
    variable opt
    set map [list %% % %h [dict get $res hostname] %n [dict get $res original] \
        %p [dict get $res port] %r [dict get $res user] %u $opt(localuser) \
        %d $opt(home) %C [string repeat x 40] %L $opt(shorthost) %l $opt(longhost) \
        %i 1000 %k [dict get $res hostname] %j "" %T NONE]
    return [expandTilde [string map $map $value]]
}

proc ::sca::checkHost {res} {
    variable R
    variable weak
    variable socketPathMax
    variable socketPathMaxLinux
    variable socketTempSuffix
    set out {}
    set slots [dict get $res slots]
    set get {{slots kw} {
        if {[dict exists $slots $kw]} { return [dict get $slots $kw] }
        return {}
    }}
    set f [apply $get $slots ForwardAgent]
    if {$f ne ""} {
        set v [string tolower [dict get $f value]]
        if {$v ni {no false}} {
            set id [dict get $f rec]
            if {[broad $id]} {
                lappend out [list high agent-forwarding $id \
                    "ForwardAgent $v from [blockLabel $id] reaches every host it covers, root on any of them can use your keys while you are connected" \
                    "set ForwardAgent only in a Host block for the machine that needs it, or use ProxyJump instead"]
            } else {
                lappend out [list low agent-forwarding $id \
                    "ForwardAgent $v in [blockLabel $id]: root on that host can use your agent while you are connected" \
                    "prefer ProxyJump when the agent is only needed to hop further"]
            }
        }
    }
    set sh [apply $get $slots StrictHostKeyChecking]
    if {$sh ne "" && [string tolower [dict get $sh value]] in {no off false}} {
        set id [dict get $sh rec]
        lappend out [list [expr {[broad $id] ? "high" : "medium"}] host-key-checking-off $id \
            "StrictHostKeyChecking [dict get $sh value] from [blockLabel $id] accepts any host key, a man in the middle goes unnoticed" \
            "use accept-new, which trusts the first key and still catches changed keys"]
    }
    set kh [apply $get $slots UserKnownHostsFile]
    if {$kh ne "" && "/dev/null" in [dict get $kh args]} {
        set id [dict get $kh rec]
        lappend out [list [expr {[broad $id] ? "high" : "medium"}] known-hosts-devnull $id \
            "UserKnownHostsFile /dev/null from [blockLabel $id] forgets every host key, so no key change is ever detected" \
            "keep a real known_hosts file, a separate one per environment if needed"]
    }
    set x11 [apply $get $slots ForwardX11]
    set x11t [apply $get $slots ForwardX11Trusted]
    if {$x11 ne "" && $x11t ne "" && [string tolower [dict get $x11 value]] in {yes true}
        && [string tolower [dict get $x11t value]] in {yes true}} {
        set id [dict get $x11t rec]
        lappend out [list [expr {[broad $id] ? "medium" : "low"}] x11-trusted $id \
            "trusted X11 forwarding lets the remote side read keystrokes and screen contents of your whole display" \
            "use ForwardX11Trusted no unless a specific app breaks without it"]
    }
    dict for {kw names} $weak {
        set e [apply $get $slots $kw]
        if {$e eq ""} continue
        set v [dict get $e value]
        if {[string index $v 0] eq "-"} continue
        set list [string trimleft $v "+^"]
        set hits {}
        foreach item [split $list ,] {
            foreach w $names {
                if {[globMatch $item $w] && $w ni $hits} { lappend hits $w }
            }
        }
        if {[llength $hits]} {
            set id [dict get $e rec]
            lappend out [list [expr {[broad $id] ? "medium" : "low"}] weak-algorithm $id \
                [expr {[broad $id] ? "$kw enables [join $hits {, }] for every host [blockLabel $id] covers" : "$kw enables [join $hits {, }] in [blockLabel $id]"}] \
                "keep legacy algorithms inside a Host block for the one device that needs them"]
        }
    }
    set cm [apply $get $slots ControlMaster]
    set cp [apply $get $slots ControlPath]
    if {$cm ne "" && [string tolower [dict get $cm value]] in {yes true auto autoask ask} && $cp ne ""
        && [string tolower [dict get $cp value]] ne "none"} {
        set path [dict get $cp value]
        set id [dict get $cp rec]
        set toks [tokensIn $path]
        if {"C" ni $toks && !("h" in $toks && "p" in $toks && "r" in $toks)} {
            lappend out [list medium control-path-collision $id \
                "ControlPath $path does not include %C or all of %h %p %r, different destinations can share one master connection" \
                "use something like ~/.ssh/cm-%C"]
        }
        set expanded [expandTokens $path $res]
        set len [expr {[string length $expanded] + $socketTempSuffix}]
        if {$len > $socketPathMaxLinux} {
            lappend out [list high control-path-length $id \
                "ControlPath expands to about $len bytes with the temporary suffix, over the unix socket limit everywhere, ssh fails with \"path too long\"" \
                "shorten the directory, %C is a fixed 40 characters"]
        } elseif {$len > $socketPathMax} {
            lappend out [list medium control-path-length $id \
                "ControlPath expands to about $len bytes with the temporary suffix, too long for macOS and BSD sockets" \
                "shorten the directory, %C is a fixed 40 characters"]
        }
        if {[regexp {^/(tmp|var/tmp|dev/shm)/[^/]*$} $expanded]} {
            lappend out [list low control-path-shared-dir $id \
                "ControlPath lives directly in a shared temp directory, another local user can predict the name" \
                "keep sockets under ~/.ssh or a 0700 directory"]
        }
    }
    set ids [expr {[dict exists [dict get $res multi] IdentityFile] ? [dict get [dict get $res multi] IdentityFile] : {}}]
    if {[llength $ids]} {
        set io [apply $get $slots IdentitiesOnly]
        set ia [apply $get $slots IdentityAgent]
        set ioOn [expr {$io ne "" && [string tolower [dict get $io value]] in {yes true}}]
        set iaOff [expr {$ia ne "" && [string tolower [dict get $ia value]] eq "none"}]
        if {!$ioOn && !$iaOff} {
            set first [dict get [lindex $ids 0] rec]
            lappend out [list low identities-not-only $first \
                "IdentityFile is set but IdentitiesOnly is not, ssh still offers every agent key and can hit the server's MaxAuthTries" \
                "add IdentitiesOnly yes next to the IdentityFile"]
        }
        foreach e $ids {
            set v [dict get $e value]
            if {[string tolower $v] eq "none" || [string first "\$\{" $v] >= 0} continue
            set p [expandTokens $v $res]
            if {[string first % $p] >= 0} continue
            if {![file exists $p]} {
                lappend out [list low identity-file-missing [dict get $e rec] \
                    "IdentityFile [disp $p] does not exist, ssh skips it without an error" ""]
            }
        }
    }
    set ch [apply $get $slots CanonicalizeHostname]
    if {$ch ne "" && [string tolower [dict get $ch value]] in {yes true always} && [apply $get $slots CanonicalDomains] eq ""} {
        lappend out [list low canonicalize-no-domains [dict get $ch rec] \
            "CanonicalizeHostname is on but CanonicalDomains is empty, nothing will be canonicalised" ""]
    }
    set result {}
    foreach o $out {
        lassign $o sev code id msg hint
        lappend result [dict create severity $sev code $code rec $id message $msg hint $hint]
    }
    return $result
}

proc ::sca::parseJump {value} {
    set hops {}
    foreach hop [split $value ,] {
        lassign [splitDestination [string trim $hop]] u h p
        if {[regexp {^\[(.*)\](?::[0-9]+)?$} $h -> inner]} {
            set h $inner
        } elseif {[regexp {^([^:]*):[0-9]+$} $h -> hh]} {
            set h $hh
        }
        if {$h ne ""} { lappend hops [string tolower $h] }
    }
    return $hops
}

# Follows ProxyJump the way ssh spawns it: the hop closest to the target is
# reached through the earlier hops (forced with -J), and the first hop uses
# its own config, which may jump again.
proc ::sca::jumpCycle {dest} {
    variable maxJumpDepth
    lassign [splitDestination $dest] u h p
    set path [list [string tolower $h]]
    set recs {}
    set cur $dest
    for {set d 0} {$d < $maxJumpDepth} {incr d} {
        set res [evaluate $cur]
        set slots [dict get $res slots]
        if {![dict exists $slots proxy]} { return {} }
        set px [dict get $slots proxy]
        if {[dict get $px kw] ne "ProxyJump" || [string tolower [dict get $px value]] eq "none"} { return {} }
        lappend recs [dict get $px rec]
        set hops [parseJump [dict get $px value]]
        if {![llength $hops]} { return {} }
        foreach hop [lreverse $hops] {
            if {$hop in $path} { return [list [linear $path $hop] $recs] }
            lappend path $hop
        }
        set cur [lindex $hops 0]
    }
    return [list $path $recs]
}

proc ::sca::jumpFindings {dest} {
    set c [jumpCycle $dest]
    if {$c eq ""} { return {} }
    lassign $c path recs
    set id [lindex $recs end]
    set last [lindex $path end]
    set hint "add a Host [lindex $path end] block with ProxyJump none above the block that sets it"
    if {[llength $path] > 1 && [lindex $path end] eq [lindex $path end-1]} {
        set msg "$last jumps through itself: ProxyJump from [blockLabel $id] also covers the jump host, ssh spawns itself until it fails"
    } else {
        set msg "ProxyJump chain loops: [join $path { -> }]"
    }
    return [list [dict create severity high code proxy-jump-cycle rec $id message $msg hint $hint]]
}

# Explains shadowed lines for one resolved destination.
proc ::sca::shadowFindings {res} {
    variable R
    set out {}
    foreach e [dict get $res events] {
        if {[dict get $e status] ne "shadowed"} continue
        set id [dict get $e rec]
        if {[dict exists $R($id) repeated]} continue
        set by [dict get $e by]
        set kw [dict get $R($id) kw]
        set bykw [expr {$by eq "cmdline" ? $kw : [dict get $R($by) kw]}]
        if {$kw eq $bykw} continue
        lappend out [dict create severity low code proxy-conflict rec $id \
            message "$kw is ignored because $bykw at [loc $by] claimed the proxy slot first, ssh uses only one of the two" \
            hint "set ProxyJump none or ProxyCommand none in the block that should not proxy, above [blockLabel $by]"]
    }
    return $out
}

# ------------------------------------------------------------------ discovery

proc ::sca::walkRecs {node script} {
    variable R
    foreach id [dict get $node records] {
        uplevel 1 [list set id $id]
        uplevel 1 $script
        if {[dict get $R($id) type] eq "include"} {
            foreach child [dict get $R($id) children] { uplevel 1 [list ::sca::walkRecs $child $script] }
        }
    }
}

proc ::sca::allRecs {} {
    variable roots
    set ids {}
    foreach n $roots { walkRecs $n { lappend ids $id } }
    return $ids
}

proc ::sca::discoverHosts {} {
    variable R
    set hosts {}
    foreach id [allRecs] {
        set r $R($id)
        if {[dict get $r type] eq "host"} {
            foreach p [dict get $r patterns] {
                if {[string index $p 0] ne "!" && ![isWild $p] && $p ne ""} { lappend hosts [string tolower $p] }
            }
        } elseif {[dict get $r type] eq "match"} {
            foreach c [dict get $r crit] {
                if {[dict get $c name] in {host originalhost} && ![dict get $c neg]} {
                    foreach p [split [dict get $c arg] ,] {
                        if {[string index $p 0] ne "!" && ![isWild $p] && $p ne ""} { lappend hosts [string tolower $p] }
                    }
                }
            }
        }
    }
    return [lsort -unique $hosts]
}

# ------------------------------------------------------------------ reporting

proc ::sca::jstr {s} {
    set s [string map [list \\ \\\\ \" \\\" \n \\n \r \\r \t \\t] $s]
    if {[regexp {[\x00-\x1f]} $s]} {
        set o ""
        foreach ch [split $s ""] {
            scan $ch %c code
            if {$code < 32} { append o [format "\\u%04x" $code] } else { append o $ch }
        }
        set s $o
    }
    return "\"$s\""
}

proc ::sca::jobj {args} {
    set parts {}
    foreach {k v} $args { lappend parts "[jstr $k]: $v" }
    return "\{[join $parts {, }]\}"
}

proc ::sca::jarr {items} { return "\[[join $items {, }]\]" }

proc ::sca::jlist {strings} {
    set o {}
    foreach s $strings { lappend o [jstr $s] }
    return [jarr $o]
}

proc ::sca::findingJson {f} {
    variable R
    set id [dict get $f rec]
    set file ""
    set line 0
    if {$id ne "" && $id ne "cmdline"} {
        set file [disp [dict get $R($id) file]]
        set line [dict get $R($id) line]
    }
    set hosts [expr {[dict exists $f hosts] ? [dict get $f hosts] : {}}]
    return [jobj severity [jstr [dict get $f severity]] code [jstr [dict get $f code]] \
        file [jstr $file] line $line hosts [jlist $hosts] \
        message [jstr [dict get $f message]] hint [jstr [dict get $f hint]]]
}

proc ::sca::sortFindings {list} {
    variable sevRank
    variable R
    set keyed {}
    foreach f $list {
        set id [dict get $f rec]
        set file ""
        set line 0
        if {$id ne "" && $id ne "cmdline" && [info exists R($id)]} {
            set file [dict get $R($id) file]
            set line [dict get $R($id) line]
        }
        lappend keyed [list [expr {3 - [dict get $sevRank [dict get $f severity]]}] $file $line $f]
    }
    set out {}
    foreach k [lsort -command ::sca::cmpKeyed $keyed] { lappend out [lindex $k 3] }
    return $out
}

proc ::sca::cmpKeyed {a b} {
    foreach i {0 1 2} {
        set x [lindex $a $i]
        set y [lindex $b $i]
        if {$i == 1} {
            set c [string compare $x $y]
        } else {
            set c [expr {$x < $y ? -1 : ($x > $y ? 1 : 0)}]
        }
        if {$c != 0} { return $c }
    }
    return 0
}

proc ::sca::printFinding {f} {
    variable R
    set id [dict get $f rec]
    set where [expr {$id eq "" ? "" : [loc $id]}]
    puts [format "%-7s %-28s %s" [string toupper [dict get $f severity]] $where [dict get $f code]]
    puts "        [dict get $f message]"
    if {[dict exists $f hosts] && [llength [dict get $f hosts]]} {
        set hs [dict get $f hosts]
        set shown [lrange $hs 0 5]
        set more [expr {[llength $hs] - [llength $shown]}]
        puts "        hosts: [join $shown {, }][expr {$more > 0 ? " (+$more more)" : ""}]"
    }
    if {[dict get $f hint] ne ""} { puts "        fix: [dict get $f hint]" }
}

proc ::sca::countBy {findings} {
    set c [dict create high 0 medium 0 low 0 info 0]
    foreach f $findings { dict incr c [dict get $f severity] }
    return $c
}

proc ::sca::exitCode {findings} {
    variable opt
    variable sevRank
    if {$opt(failOn) eq "none"} { return 0 }
    set limit [dict get $sevRank $opt(failOn)]
    foreach f $findings {
        if {[dict get $sevRank [dict get $f severity]] >= $limit} { return 1 }
    }
    return 0
}

# ------------------------------------------------------------------ commands

proc ::sca::cmdResolve {dest cli} {
    variable opt
    variable R
    variable staticFindings
    set res [evaluate $dest $cli]
    set findings [concat [dict get $res findings] [checkHost $res] [jumpFindings $dest] [shadowFindings $res] $staticFindings]
    set findings [sortFindings [dedupe $findings]]
    if {$opt(format) eq "json"} {
        set eff {}
        dict for {slot e} [dict get $res slots] {
            set id [dict get $e rec]
            lappend eff [jobj keyword [jstr [dict get $e kw]] value [jstr [dict get $e value]] \
                file [jstr [expr {$id eq "cmdline" ? "command line" : [disp [dict get $R($id) file]]}]] \
                line [expr {$id eq "cmdline" ? 0 : [dict get $R($id) line]}] pass [dict get $e pass] \
                block [jstr [blockLabel $id]]]
        }
        dict for {kw list} [dict get $res multi] {
            foreach e $list {
                set id [dict get $e rec]
                lappend eff [jobj keyword [jstr $kw] value [jstr [dict get $e value]] \
                    file [jstr [disp [dict get $R($id) file]]] line [dict get $R($id) line] pass 0 \
                    block [jstr [blockLabel $id]]]
            }
        }
        set ign {}
        foreach e [dict get $res events] {
            if {[dict get $e status] ne "shadowed"} continue
            set id [dict get $e rec]
            lappend ign [jobj keyword [jstr [dict get $R($id) kw]] value [jstr [dict get $R($id) value]] \
                location [jstr [loc $id]] status [jstr [dict get $e status]] shadowedBy [jstr [loc [dict get $e by]]]]
        }
        set as {}
        foreach a [dict get $res assumptions] {
            lappend as [jobj location [jstr [loc [dict get $a rec]]] criterion [jstr [dict get $a criterion]] \
                argument [jstr [dict get $a arg]] assumed [dict get $a assumed]]
        }
        set fj {}
        foreach f $findings { lappend fj [findingJson $f] }
        puts [jobj tool [jstr ssh-config-precedence-auditor] version [jstr $::sca::version] mode [jstr resolve] \
            destination [jstr $dest] hostname [jstr [dict get $res hostname]] user [jstr [dict get $res user]] \
            port [jstr [dict get $res port]] passes [dict get $res passes] files [jlist [lmap p $::sca::files {disp $p}]] \
            effective [jarr $eff] ignored [jarr $ign] assumptions [jarr $as] findings [jarr $fj] \
            summary [summaryJson $findings]]
        return [exitCode $findings]
    }
    puts "Destination  $dest"
    puts "Resolves to  [dict get $res user]@[dict get $res hostname] port [dict get $res port]  ([dict get $res passes] [expr {[dict get $res passes] == 1 ? "pass" : "passes, final pass ran"}])"
    puts "Files read   [join [lmap p $::sca::files {disp $p}] {, }]"
    puts ""
    puts "Effective settings, in the order they were set"
    set rows {}
    foreach e [dict get $res events] {
        set id [dict get $e rec]
        set st [dict get $e status]
        if {$st ni {effective accumulated}} continue
        lappend rows [list [dict get $R($id) kw] [dict get $R($id) value] [loc $id] [blockLabel $id] [expr {$st eq "accumulated" ? " (adds)" : ""}]]
    }
    if {![llength $rows]} { puts "  (nothing set, ssh uses built in defaults)" }
    foreach r $rows {
        lassign $r kw val where blk add
        if {[string length $val] > 46} { set val "[string range $val 0 42]..." }
        puts [format "  %-26s %-46s %s  %s%s" $kw $val $where $blk $add]
    }
    set ignored [lmap e [dict get $res events] {expr {[dict get $e status] eq "shadowed" ? $e : [continue]}}]
    if {[llength $ignored]} {
        puts ""
        puts "Ignored, an earlier line already set the value"
        foreach e $ignored {
            set id [dict get $e rec]
            set val [dict get $R($id) value]
            if {[string length $val] > 40} { set val "[string range $val 0 36]..." }
            puts [format "  %-28s %-24s %-40s lost to %s" [loc $id] [dict get $R($id) kw] $val [loc [dict get $e by]]]
        }
    }
    if {[llength [dict get $res assumptions]]} {
        puts ""
        puts "Assumptions (never executed or probed)"
        foreach a [dict get $res assumptions] {
            puts "  [loc [dict get $a rec]]  Match [dict get $a criterion] [dict get $a arg]  assumed [dict get $a assumed]"
        }
    }
    puts ""
    set shown [lmap f $findings {expr {[dict get $f severity] eq "info" && !$opt(verbose) ? [continue] : $f}}]
    if {![llength $shown]} {
        puts "No findings."
    } else {
        puts "Findings"
        foreach f $shown { printFinding $f }
    }
    printSummary $findings
    return [exitCode $findings]
}

proc ::sca::dedupe {findings} {
    set seen {}
    set out {}
    foreach f $findings {
        set k "[dict get $f code]|[dict get $f rec]|[dict get $f message]"
        if {$k in $seen} continue
        lappend seen $k
        lappend out $f
    }
    return $out
}

proc ::sca::summaryJson {findings} {
    set c [countBy $findings]
    return [jobj high [dict get $c high] medium [dict get $c medium] low [dict get $c low] info [dict get $c info]]
}

proc ::sca::printSummary {findings} {
    set c [countBy $findings]
    puts ""
    puts "Summary: [dict get $c high] high, [dict get $c medium] medium, [dict get $c low] low, [dict get $c info] info"
}

proc ::sca::cmdAudit {cli} {
    variable opt
    variable R
    variable staticFindings
    variable accumulate
    set hosts [discoverHosts]
    foreach h $opt(hosts) { lappend hosts [string tolower $h] }
    set hosts [lsort -unique $hosts]
    set probe [string tolower $opt(probe)]
    set targets $hosts
    if {$probe ne "" && $probe ni $targets} { lappend targets $probe }
    set agg [dict create]
    array set applicable {}
    array set effective {}
    array set lostTo {}
    foreach h $targets {
        set label [expr {$h eq $probe && $h ni $hosts ? "$h (probe)" : $h}]
        set res [evaluate $h $cli]
        foreach e [dict get $res events] {
            set id [dict get $e rec]
            if {[dict get $R($id) file] eq "cmdline"} continue
            if {![info exists applicable($id)]} { set applicable($id) 0; set effective($id) 0; set lostTo($id) {} }
            if {[dict get $e status] eq "repeat"} continue
            incr applicable($id)
            if {[dict get $e status] in {effective accumulated}} {
                incr effective($id)
            } else {
                set by [dict get $e by]
                if {$by ni $lostTo($id)} { lappend lostTo($id) $by }
            }
        }
        foreach f [concat [dict get $res findings] [checkHost $res] [jumpFindings $h]] {
            set k "[dict get $f code]|[dict get $f rec]|[dict get $f message]"
            if {![dict exists $agg $k]} { dict set agg $k [dict replace $f hosts {}] }
            set cur [dict get $agg $k]
            dict lappend cur hosts $label
            dict set agg $k $cur
        }
    }
    set findings [dict values $agg]
    foreach id [lsort -integer [array names applicable]] {
        if {$applicable($id) == 0 || $effective($id) > 0} continue
        if {[dict exists $R($id) repeated]} continue
        set kw [dict get $R($id) kw]
        if {$kw in $accumulate} continue
        set sev [expr {[recScope $id] eq "specific" ? "medium" : "low"}]
        set by [lmap b $lostTo($id) {loc $b}]
        lappend findings [dict create severity $sev code dead-directive rec $id hosts {} \
            message "$kw [dict get $R($id) value] in [blockLabel $id] never takes effect for any audited host, it always loses to [join $by {, }]" \
            hint "move this block above the one that sets $kw first, first value wins in ssh_config"]
    }
    set findings [sortFindings [dedupe [concat $findings $staticFindings]]]
    if {!$opt(verbose)} {
        set findings [lmap f $findings {expr {[dict get $f severity] eq "info" ? [continue] : $f}}]
    }
    if {$opt(format) eq "json"} {
        set fj {}
        foreach f $findings { lappend fj [findingJson $f] }
        puts [jobj tool [jstr ssh-config-precedence-auditor] version [jstr $::sca::version] mode [jstr audit] \
            files [jlist [lmap p $::sca::files {disp $p}]] hosts [jlist $hosts] probe [jstr $probe] \
            findings [jarr $fj] summary [summaryJson $findings]]
        return [exitCode $findings]
    }
    puts "Audited [llength $hosts] host aliases[expr {$probe ne "" && $probe ni $hosts ? " plus probe $probe" : ""}] across [llength $::sca::files] files"
    puts "Files: [join [lmap p $::sca::files {disp $p}] {, }]"
    puts ""
    if {![llength $findings]} {
        puts "No findings."
    } else {
        foreach f $findings { printFinding $f; puts "" }
    }
    printSummary $findings
    return [exitCode $findings]
}

proc ::sca::usage {} {
    return {usage:
  tclsh SshConfigPrecedenceAuditor.tcl resolve DESTINATION [options]
  tclsh SshConfigPrecedenceAuditor.tcl audit [options]
  tclsh SshConfigPrecedenceAuditor.tcl version

DESTINATION is an alias, user@alias or ssh://user@alias:port.

options:
  -F FILE                 user config to read (default ~/.ssh/config). Like ssh -F,
                          giving it skips the system config unless -system is also set.
  -system FILE            system config (default /etc/ssh/ssh_config, "none" to skip)
  -home DIR               home directory used for ~ and relative Include (default $HOME)
  -l USER                 remote user from the command line, like ssh -l
  -p PORT                 port from the command line, like ssh -p
  -P TAG                  tag from the command line, like ssh -P (for Match tagged)
  -o KEYWORD=VALUE        command line option, repeatable, like ssh -o
  -local-user NAME        local user name for Match localuser and %u
  -assume-exec BOOL       result to assume for every Match exec (default false)
  -assume-localnetwork BOOL  result to assume for Match localnetwork (default false)
  -canonical NAME         hostname that DNS canonicalisation would produce
  -hosts a,b,c            extra destinations to audit beyond the discovered aliases
  -probe NAME             stand in for "any other host" in audit (default unlisted-host.invalid, "" to skip)
  -format text|json       output format (default text)
  -fail-on LEVEL          high, medium, low or none: exit 1 at or above it (default high)
  -verbose                also print info findings

exit codes: 0 clean, 1 findings at or above -fail-on, 2 usage or unreadable input}
}

proc ::sca::defaults {} {
    variable opt
    global env tcl_platform
    array unset opt
    set home [expr {[info exists env(HOME)] ? $env(HOME) : ""}]
    array set opt [list F "" system /etc/ssh/ssh_config systemSet 0 home $home user "" port "" tag "" \
        options {} localuser [expr {[info exists env(USER)] ? $env(USER) : $tcl_platform(user)}] \
        assumeExec 0 assumeLocalnetwork 0 canonical "" hosts {} probe unlisted-host.invalid \
        format text failOn high verbose 0 shorthost [info hostname] longhost [info hostname]]
    set opt(sysdir) /etc/ssh
}

proc ::sca::reset {} {
    variable R
    variable nextId
    variable roots
    variable files
    variable staticFindings
    array unset R
    array set R {}
    set nextId 0
    set roots {}
    set files {}
    set staticFindings {}
}

proc ::sca::parseBool {v} {
    switch -- [string tolower $v] {
        1 - yes - true - on { return 1 }
        0 - no - false - off { return 0 }
    }
    return -code error "expected true or false, got \"$v\""
}

# Parses options into opt and returns the leftover positional words.
proc ::sca::parseOptions {argv} {
    variable opt
    set pos {}
    set i 0
    set need {{name} {
        upvar 1 i i argv argv
        incr i
        if {$i >= [llength $argv]} { return -code error "$name needs a value" }
        return [lindex $argv $i]
    }}
    while {$i < [llength $argv]} {
        set a [lindex $argv $i]
        switch -- $a {
            -F { set opt(F) [expandTilde [apply $need $a]] }
            -system { set opt(system) [apply $need $a]; set opt(systemSet) 1 }
            -home { set opt(home) [file normalize [apply $need $a]] }
            -l { set opt(user) [apply $need $a] }
            -p { set opt(port) [apply $need $a] }
            -P { set opt(tag) [apply $need $a] }
            -o { lappend opt(options) [apply $need $a] }
            -local-user { set opt(localuser) [apply $need $a] }
            -assume-exec { set opt(assumeExec) [parseBool [apply $need $a]] }
            -assume-localnetwork { set opt(assumeLocalnetwork) [parseBool [apply $need $a]] }
            -canonical { set opt(canonical) [apply $need $a] }
            -hosts { foreach h [split [apply $need $a] ,] { if {[string trim $h] ne ""} { lappend opt(hosts) [string trim $h] } } }
            -probe { set opt(probe) [apply $need $a] }
            -format {
                set opt(format) [apply $need $a]
                if {$opt(format) ni {text json}} { return -code error "-format must be text or json" }
            }
            -fail-on {
                set opt(failOn) [string tolower [apply $need $a]]
                if {$opt(failOn) ni {high medium low none}} { return -code error "-fail-on must be high, medium, low or none" }
            }
            -verbose { set opt(verbose) 1 }
            -h - -help - --help { return -code error help }
            default {
                if {[string index $a 0] eq "-" && $a ne "-"} { return -code error "unknown option $a" }
                lappend pos $a
            }
        }
        incr i
    }
    if {$opt(F) ne "" && !$opt(systemSet)} { set opt(system) none }
    if {$opt(system) ne "none" && $opt(system) ne ""} { set opt(sysdir) [file dirname [file normalize $opt(system)]] }
    return $pos
}

proc ::sca::cliDict {} {
    variable opt
    return [dict create user $opt(user) port $opt(port) tag $opt(tag) options $opt(options)]
}

proc ::sca::main {argv} {
    variable opt
    defaults
    reset
    set cmd [lindex $argv 0]
    if {$cmd in {"" -h -help --help help}} { puts [usage]; return [expr {$cmd eq "" ? 2 : 0}] }
    if {$cmd eq "version"} { puts "ssh-config-precedence-auditor $::sca::version"; return 0 }
    if {$cmd ni {resolve audit}} { puts stderr "unknown command $cmd\n\n[usage]"; return 2 }
    if {[catch {parseOptions [lrange $argv 1 end]} pos]} {
        if {$pos eq "help"} { puts [usage]; return 0 }
        puts stderr "error: $pos"
        return 2
    }
    if {[catch {load} err]} {
        puts stderr "error: $err"
        return 2
    }
    if {$cmd eq "resolve"} {
        if {[llength $pos] != 1} { puts stderr "resolve needs exactly one destination\n\n[usage]"; return 2 }
        return [cmdResolve [lindex $pos 0] [cliDict]]
    }
    if {[llength $pos]} { puts stderr "audit takes no positional arguments, use -hosts"; return 2 }
    return [cmdAudit [cliDict]]
}

if {[info exists ::argv0] && [info script] ne "" &&
    [file normalize [info script]] eq [file normalize $::argv0]} {
    exit [::sca::main $::argv]
}
