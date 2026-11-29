#!/usr/bin/env tclsh
# Run with: tclsh TestSshConfigPrecedenceAuditor.tcl
# Exits 0 when every check passes, 1 otherwise.

package require Tcl 8.6
source [file join [file dirname [file normalize [info script]]] SshConfigPrecedenceAuditor.tcl]

set ::passed 0
set ::failed 0

proc check {name cond} {
    if {[uplevel 1 [list expr $cond]]} {
        incr ::passed
    } else {
        incr ::failed
        puts "FAIL $name"
    }
}

set base [file join [expr {[info exists ::env(TMPDIR)] ? $::env(TMPDIR) : "/tmp"}] scatest[pid]]
file delete -force $base
set home [file join $base home]
file mkdir [file join $home .ssh conf.d]

proc writeFile {path text {mode 0600}} {
    file mkdir [file dirname $path]
    set fh [open $path w]
    puts -nonewline $fh $text
    close $fh
    file attributes $path -permissions $mode
    return $path
}

# Loads a config into a fresh state. Extra words go straight to parseOptions.
proc setup {text args} {
    global home
    writeFile [file join $home .ssh config] $text
    ::sca::defaults
    ::sca::reset
    ::sca::parseOptions [concat [list -home $home -system none -local-user alice -probe unlisted-host.invalid] $args]
    ::sca::load
}

proc slot {res kw} {
    set kw [::sca::slotOf $kw]
    set s [dict get $res slots]
    if {![dict exists $s $kw]} { return "" }
    return [dict get $s $kw value]
}

proc codes {findings} { return [lmap f $findings {dict get $f code}] }

proc staticCodes {} { return [codes $::sca::staticFindings] }

proc hostCodes {dest} {
    set res [::sca::evaluate $dest]
    return [codes [concat [dict get $res findings] [::sca::checkHost $res] [::sca::jumpFindings $dest] [::sca::shadowFindings $res]]]
}

# ---- first value wins, and the classic "Host * at the top" bug
setup {
Host *
    User ops
    ForwardAgent yes
Host db1
    User postgres
    HostName 10.0.0.5
}
set r [::sca::evaluate db1]
check "first value wins over later specific block" {[slot $r User] eq "ops"}
check "hostname from specific block" {[dict get $r hostname] eq "10.0.0.5"}
set shadow [lmap e [dict get $r events] {expr {[dict get $e status] eq "shadowed" ? [dict get $::sca::R([dict get $e rec]) kw] : [continue]}}]
check "shadowed User recorded" {"User" in $shadow}
check "agent forwarding on wildcard is high" {"agent-forwarding" in [hostCodes db1]}
set f [lsearch -inline -index 1 [lmap x [::sca::checkHost $r] {list [dict get $x severity] [dict get $x code]}] agent-forwarding]
check "agent forwarding severity" {[lindex $f 0] eq "high"}

# ---- command line beats config
set r [::sca::evaluate db1 [dict create user root port 2222]]
check "-l beats config" {[slot $r User] eq "root"}
check "-p beats config" {[dict get $r port] eq "2222"}
set r [::sca::evaluate postgres@db1]
check "user@host beats config" {[dict get $r user] eq "postgres"}
set r [::sca::evaluate ssh://bob@db1:2200]
check "ssh uri user and port" {[dict get $r user] eq "bob" && [dict get $r port] eq "2200"}
set r [::sca::evaluate db1 [dict create options {ForwardAgent=no}]]
check "-o beats config" {[slot $r ForwardAgent] eq "no"}

# ---- negation and patterns
setup {
Host *.prod !bastion.prod
    ProxyJump bastion.prod
Host !foo
    User nobody
Host w?b
    Port 2201
}
set r [::sca::evaluate api.prod]
check "wildcard host gets jump" {[slot $r ProxyJump] eq "bastion.prod"}
set r [::sca::evaluate bastion.prod]
check "negated pattern excludes bastion" {[slot $r ProxyJump] eq ""}
check "negated only host flagged" {"negated-only-host" in [staticCodes]}
set r [::sca::evaluate web]
check "question mark glob" {[slot $r Port] eq "2201"}
check "never matching block ignored" {[slot $r User] eq ""}
set r [::sca::evaluate WEB]
check "destination is lowercased before matching" {[slot $r Port] eq "2201"}
setup {
Host Mixed
    Compression yes
Match host Other
    LogLevel ERROR
}
check "capitalised Host pattern never matches" {[slot [::sca::evaluate mixed] Compression] eq ""}
check "capitalised Host pattern flagged" {"uppercase-host-pattern" in [staticCodes]}
check "Match host is case insensitive" {[slot [::sca::evaluate other] LogLevel] eq "ERROR"}

# ---- ProxyJump loop through a wildcard
setup {
Host *
    ProxyJump bastion
}
check "jump host jumping through itself" {"proxy-jump-cycle" in [hostCodes app]}
setup {
Host bastion
    ProxyJump none
Host *
    ProxyJump bastion
}
check "ProxyJump none breaks the loop" {"proxy-jump-cycle" ni [hostCodes app]}
setup {
Host a
    ProxyJump b
Host b
    ProxyJump a
}
check "two host jump loop" {"proxy-jump-cycle" in [hostCodes a]}

# ---- ProxyCommand and ProxyJump share one slot
setup {
Host edge
    ProxyCommand ssh -W %h:%p gw
Host *
    ProxyJump other
}
set r [::sca::evaluate edge]
check "ProxyCommand claims proxy slot" {[dict get [dict get $r slots] proxy kw] eq "ProxyCommand"}
check "proxy conflict reported" {"proxy-conflict" in [hostCodes edge]}

# ---- Match: host after HostName substitution, originalhost, user, exec assumption
setup {
Host short
    HostName long.example.com
Match host long.example.com
    Port 2022
Match originalhost short user deploy
    Compression yes
Match exec "test -f /nonexistent"
    LogLevel DEBUG
}
set r [::sca::evaluate short]
check "Match host sees HostName" {[slot $r Port] eq "2022"}
check "Match user uses local user when unset" {[slot $r Compression] eq ""}
check "exec assumed false" {[slot $r LogLevel] eq ""}
check "exec assumption recorded" {[llength [dict get $r assumptions]] == 1}
set r [::sca::evaluate deploy@short]
check "Match user sees command line user" {[slot $r Compression] eq "yes"}
setup {
Match exec "true"
    LogLevel DEBUG
} -assume-exec true
set r [::sca::evaluate anything]
check "exec assumed true" {[slot $r LogLevel] eq "DEBUG"}

# ---- final pass
setup {
Host short
    HostName short.corp.example
Host short.corp.example
    User corp
Match final host *.corp.example
    Port 2200
}
set r [::sca::evaluate short]
check "final pass ran" {[dict get $r passes] == 2}
check "final pass Host sees new hostname" {[slot $r User] eq "corp"}
check "Match final applied" {[slot $r Port] eq "2200"}

# ---- canonicalization with a supplied name
setup {
CanonicalizeHostname yes
CanonicalDomains corp.example
Host *.corp.example
    User canon
} -canonical web.corp.example
set r [::sca::evaluate web]
check "canonical name used in final pass" {[slot $r User] eq "canon"}

# ---- Include: relative to ~/.ssh, glob order, conditional include, NEVERMATCH
writeFile [file join $home .ssh conf.d 10-a.conf] "Host inc\n    User from-a\n"
writeFile [file join $home .ssh conf.d 20-b.conf] "Host inc\n    User from-b\n    Port 2300\n"
writeFile [file join $home .ssh only-work.conf] "Host *\n    Compression yes\n"
setup {
Include conf.d/*.conf
Host work
    Include only-work.conf
}
set r [::sca::evaluate inc]
check "include glob sorted and first wins" {[slot $r User] eq "from-a"}
check "later include file still adds" {[slot $r Port] eq "2300"}
check "include in inactive block never matches" {[slot $r Compression] eq ""}
set r [::sca::evaluate work]
check "include in active block applies" {[slot $r Compression] eq "yes"}
check "conditional include noted" {"include-conditional" in [staticCodes]}

# ---- include cycle
writeFile [file join $home .ssh loop.conf] "Include loop.conf\n"
setup {Include loop.conf
}
check "include cycle detected" {"include-cycle" in [staticCodes]}

# ---- unknown, vendor and IgnoreUnknown ordering
setup {
Host *
    UseKeychain yes
    Compresion yes
}
set c [hostCodes x]
check "vendor keyword flagged" {"vendor-keyword" in $c}
check "typo flagged high" {"unknown-keyword" in $c}
setup {
IgnoreUnknown UseKeychain
Host *
    UseKeychain yes
}
check "IgnoreUnknown before keyword silences it" {"vendor-keyword" ni [hostCodes x]}
setup {
Host *
    UseKeychain yes
IgnoreUnknown UseKeychain
}
check "IgnoreUnknown after keyword is too late" {"vendor-keyword" in [hostCodes x]}

# ---- syntax and values
setup {
Port=2222
User = "first last"
ForwardX11 maybe
Port 99999
IdentityFile "~/unterminated
ControlPath ~/.ssh/cm-%q
Ciphers aes128-ctr aes256-ctr
Protocol 2
}
set sc [staticCodes]
check "equals syntax parsed" {[slot [::sca::evaluate z] Port] eq "2222"}
check "quoted value with space" {[slot [::sca::evaluate z] User] eq "\"first last\""}
check "bad flag" {"bad-flag-value" in $sc}
check "bad port" {"bad-port" in $sc}
check "bad quotes" {"bad-quotes" in $sc}
check "unknown token" {"unknown-token" in $sc}
check "extra arguments" {"extra-arguments" in $sc}
check "deprecated" {"deprecated-keyword" in $sc}
check "repeated in block" {"repeated-in-block" in $sc}

# ---- inline comments and argv quoting rules
check "comment ends line" {[::sca::argvSplit {22 # trailing}] eq {22}}
check "quoted hash kept" {[::sca::argvSplit {"a #b" c}] eq [list "a #b" c]}
check "escaped space" {[::sca::argvSplit {a\ b}] eq [list "a b"]}
check "mid word quote" {[::sca::argvSplit {pre"x y"post}] eq [list "prex ypost"]}

# ---- security posture checks
setup {
Host legacy
    KexAlgorithms +diffie-hellman-group1-sha1
    HostKeyAlgorithms +ssh-rsa
Host *
    StrictHostKeyChecking no
    UserKnownHostsFile /dev/null
    ControlMaster auto
    ControlPath /tmp/%r@%h
    IdentityFile ~/.ssh/does-not-exist
}
set c [hostCodes legacy]
check "weak kex" {"weak-algorithm" in $c}
check "host key checking off" {"host-key-checking-off" in $c}
check "known hosts dev null" {"known-hosts-devnull" in $c}
check "control path collision" {"control-path-collision" in $c}
check "control path shared dir" {"control-path-shared-dir" in $c}
check "identities only" {"identities-not-only" in $c}
check "identity file missing" {"identity-file-missing" in $c}
setup {
Host *
    ControlMaster auto
    ControlPath ~/.ssh/a/very/long/directory/structure/for/control/sockets/that/goes/on/and/on/forever/%C
}
check "control path too long" {"control-path-length" in [hostCodes x]}

# ---- SetEnv first line wins as a whole (checked against OpenSSH 9.6), IdentityFile accumulates
setup {
Host box
    SetEnv A=1 B=2
    IdentityFile ~/.ssh/one
Host *
    SetEnv A=9 C=3
    IdentityFile ~/.ssh/two
}
set r [::sca::evaluate box]
check "setenv first line wins whole" {[slot $r SetEnv] eq "A=1 B=2"}
check "identity files accumulate" {[llength [dict get [dict get $r multi] IdentityFile]] == 2}

# ---- permissions
setup "Host *\n    User x\n"
file attributes [file join $home .ssh config] -permissions 0666
::sca::reset
::sca::load
check "world writable config" {"config-permissions" in [staticCodes]}

# ---- audit end to end: dead directive in a specific block
setup {
Host *
    User ops
Host db1
    User postgres
}
set out [exec [info nameofexecutable] [file join [file dirname [file normalize [info script]]] SshConfigPrecedenceAuditor.tcl] \
    audit -home $home -system none -format json -fail-on none]
check "audit json reports dead directive" {[string first "\"dead-directive\"" $out] >= 0}
check "audit json lists host" {[string first "\"db1\"" $out] >= 0}
set rc [catch {exec [info nameofexecutable] [file join [file dirname [file normalize [info script]]] SshConfigPrecedenceAuditor.tcl] \
    audit -home $home -system none -fail-on medium} msg opts]
check "audit exits 1 at medium" {$rc == 1 && [dict get $opts -errorcode] eq "CHILDSTATUS [lindex [dict get $opts -errorcode] 1] 1"}

# ---- differential check against the real client, when one is installed
if {[auto_execok ssh] ne ""} {
    set cfg [writeFile [file join $base diff.conf] {
Host short
    HostName short.corp.example
Host short.corp.example
    Compression yes
Match final host *.corp.example
    Port 2200
Host alias2
    HostName real-%h.example
Match host real-alias2.example
    User matched
Host *.prod !bastion.prod
    ProxyJump bastion.prod
Host edge
    ProxyCommand nc %h %p
Host Mixed
    LogLevel ERROR
Host x
    SetEnv A=1 B=2
Host *
    User ops
    ProxyJump other
    SetEnv A=9 C=3
}]
    foreach dest {short alias2 api.prod bastion.prod edge mixed x random} {
        set real [dict create]
        if {[catch {exec ssh -G -F $cfg $dest 2>@1} out]} { set out "" }
        foreach line [split $out \n] {
            set k [lindex $line 0]
            if {$k in {user hostname port proxyjump proxycommand compression loglevel}} {
                dict set real $k [lrange $line 1 end]
            }
        }
        ::sca::defaults
        ::sca::reset
        ::sca::parseOptions [list -F $cfg -home $home -local-user $::tcl_platform(user)]
        ::sca::load
        set r [::sca::evaluate $dest]
        set mine [dict create user [dict get $r user] hostname [dict get $r hostname] port [dict get $r port] \
            compression no loglevel INFO]
        dict for {slotName e} [dict get $r slots] {
            set k [string tolower [dict get $e kw]]
            if {$k in {proxyjump proxycommand compression loglevel}} { dict set mine $k [dict get $e value] }
        }
        foreach k [lsort -unique [concat [dict keys $real] [dict keys $mine]]] {
            set a [expr {[dict exists $real $k] ? [dict get $real $k] : ""}]
            set b [expr {[dict exists $mine $k] ? [dict get $mine $k] : ""}]
            check "ssh -G agrees on $k for $dest ($a vs $b)" {$a eq $b}
        }
    }
} else {
    puts "ssh not installed, skipping the differential check"
}

file delete -force $base
puts "passed $::passed, failed $::failed"
exit [expr {$::failed > 0}]
