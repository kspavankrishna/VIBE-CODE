#!/usr/bin/env tclsh
# Run with: tclsh TestSdcTimingExceptionAuditor.tcl
# Exits 0 when every check passes, 1 otherwise.

package require Tcl 8.6-
set here [file dirname [file normalize [info script]]]
set auditor [file join $here SdcTimingExceptionAuditor.tcl]
source $auditor

set passed 0
set failed 0
close [file tempfile base]
set dir $base.d
file mkdir $dir

proc check {name got want} {
    if {$got eq $want} { incr ::passed; return }
    incr ::failed
    puts "FAIL $name\n  got:  $got\n  want: $want"
}

proc save {name text} {
    set path [file join $::dir $name]
    file mkdir [file dirname $path]
    set fh [open $path w]
    fconfigure $fh -encoding utf-8
    puts -nonewline $fh $text
    close $fh
    return $path
}

# Runs one constraint text and returns "CODE:line" for each finding.
proc audit {text {inventory ""} {settings {}}} {
    set settings [dict merge {defines {} roots {}} $settings]
    if {$inventory ne ""} { dict set settings inventory [save inventory.txt $inventory] }
    return [lmap f [::sdc::audit [list [save case.sdc $text]] $settings] {
        return -level 0 [dict get $f code]:[dict get $f line]
    }]
}

proc message {code} {
    foreach f $::sdc::S(findings) { if {[dict get $f code] eq $code} { return [dict get $f message] } }
    return ""
}

proc checkCodes {name text want args} { check $name [audit $text {*}$args] $want }

# ---- requirements recorded from OpenSTA (OpenROAD 2.0-12381), register to register, launch
# clock a and capture clock b. Columns: Ta Wa Tb Wb constraints setup hold
foreach {name ta wa tb wb cmds setup hold} {
    same        10 {0 5} 10 {0 5} {} 10 0
    s2          10 {0 5} 10 {0 5} {set_multicycle_path 2 -setup -from $a -to $b} 20 10
    bare        10 {0 5} 10 {0 5} {set_multicycle_path 2 -from $a -to $b} 20 10
    s2h1        10 {0 5} 10 {0 5} {set_multicycle_path 2 -setup -to $b; set_multicycle_path 1 -hold -to $b} 20 0
    fast2slow   10 {0 5} 30 {0 15} {} 10 0
    f2sStart    10 {0 5} 30 {0 15} {set_multicycle_path 3 -setup -start -to $b} 30 20
    f2sStartH   10 {0 5} 30 {0 15} {set_multicycle_path 3 -setup -start -to $b; set_multicycle_path 2 -hold -to $b} 30 0
    slow2fast   30 {0 15} 10 {0 5} {} 10 0
    s2fRace     30 {0 15} 10 {0 5} {set_multicycle_path 3 -setup -to $b; set_multicycle_path 2 -hold -to $b} 30 -40
    s2fGood     30 {0 15} 10 {0 5} {set_multicycle_path 3 -setup -to $b; set_multicycle_path 2 -hold -end -to $b} 30 0
    fraction    8 {0 4} 6.4 {0 3.2} {} 1.6 0
    offset      10 {0 5} 15 {2 9} {} 2 -3
    launchLate  10 {3 5} 15 {0 9} {} 2 -3
    tight       10 {0 5} 9 {0 4.5} {} 1 0
    fromBeatsTo 10 {0 5} 10 {0 5} {set_multicycle_path 3 -setup -from $a; set_multicycle_path 5 -setup -to $b} 30 20
    laterWins   10 {0 5} 10 {0 5} {set_multicycle_path 5 -setup -from $a; set_multicycle_path 3 -setup -from $a} 30 20
    holdKept    10 {0 5} 10 {0 5} {set_multicycle_path 2 -hold -from $a; set_multicycle_path 3 -from $a} 30 0
    setupKept   8 {0 2} 10 {1 4} {set_multicycle_path 3 -setup -from $a; set_multicycle_path 1 -from $a; set_multicycle_path 2 -hold -to $b} 21 19
    zero        10 {0 5} 10 {0 5} {set_multicycle_path 0 -setup -from $a} 0 -10
} {
    set head "create_clock -name a -period $ta -waveform {$wa} \[get_ports a\]
create_clock -name b -period $tb -waveform {$wb} \[get_ports b\]
set a \[get_clocks a\]; set b \[get_clocks b\]\n"
    audit $head$cmds
    set r [::sdc::pairRequirement a b]
    check "OpenSTA $name" [list [::sdc::rFmt [dict get $r setupReq]] [::sdc::rFmt [dict get $r holdReq]]] [list $setup $hold]
}

# ---- exact arithmetic
check "decimal is exact" [::sdc::parseNumber 3.333] {3333 1000}
check "exponent" [::sdc::parseNumber 2.5e-1] {1 4}
check "expr output snaps" [::sdc::parseNumber [expr {10.0 / 3}]] {10 3}
check "leading zero is decimal" [::sdc::parseNumber 010] {10 1}
check "junk rejected" [catch { ::sdc::parseNumber 5ns }] 1
check "negative modulo" [::sdc::rMod {-3 1} {5 1}] {2 1}

# ---- glob containment
foreach {o oh i ih want} {
    u/a* 0 u/ab* 0 1   u/ab* 0 u/a* 0 0   u/* 0 u/x/y 0 0   data[*] 0 data[3] 0 1
    data[0] 0 data0 0 0   a? 0 a* 0 0   a* 0 a? 0 1   r* 1 u/x/r1 0 1   r* 0 r1 1 0   * 1 u/v 0 1
} { check "contains $o $i" [::sdc::globContains $o $oh $i $ih] $want }

# ---- findings
set two {create_clock -name a -period 10 [get_ports a]
create_clock -name b -period 7 [get_ports b]
}
set async "${two}set_clock_groups -asynchronous -group a -group b\n"

checkCodes "clean file" "$async" {}
checkCodes "unrelated clocks" $two CLK005:2
checkCodes "typo in clock" "${async}set_false_path -from \[get_clocks aa\]" {QRY001:4 QRY002:4}
checkCodes "quiet hides the query, not the empty list" "${async}set_false_path -from \[get_clocks -quiet zz\]" QRY002:4
checkCodes "used before defined" "set_clock_uncertainty 0.1 \[get_clocks a\]\ncreate_clock -name a -period 5 \[get_ports a\]" QRY003:1
checkCodes "overwritten clock" "create_clock -name a -period 5 \[get_ports c\]\ncreate_clock -name b -period 6 \[get_ports c\]" CLK001:2
checkCodes "added clock" "create_clock -name a -period 5 \[get_ports c\]\ncreate_clock -name b -period 5 -add \[get_ports c\]\nset_clock_groups -logically_exclusive -group a -group b" {}
checkCodes "clock redefined" "create_clock -name a -period 5 \[get_ports c\]\ncreate_clock -name a -period 6 \[get_ports c\]" CLK002:2
checkCodes "rounded period" "create_clock -name a -period 10 \[get_ports a\]\ncreate_clock -name b -period 3.333 \[get_ports b\]" CLK004:2
check "rounded text" [string match "*3 to 1*" [message CLK004]] 1
checkCodes "exact third from expr" "create_clock -name a -period 10 \[get_ports a\]\ncreate_clock -name b -period \[expr 10.0/3\] \[get_ports b\]" CLK005:2
checkCodes "harmonic virtual clock is quiet" "create_clock -name a -period 10 \[get_ports a\]\ncreate_clock -name v -period 10" {}
checkCodes "unresolved master" "create_generated_clock -name g -source \[get_pins pll/in\] -divide_by 2 \[get_pins pll/out\]" CLK003:1

checkCodes "single group" "${two}set_clock_groups -asynchronous -group \[get_clocks a\]" GRP001:3
checkCodes "clock in two groups" "${two}set_clock_groups -asynchronous -group {a b} -group b" GRP002:3
checkCodes "allow_paths does not cut" "${two}set_clock_groups -asynchronous -allow_paths -group a -group b" CLK005:2
set gen "${two}create_generated_clock -name g -source \[get_ports a\] -divide_by 2 \[get_pins d/Q\]\n"
checkCodes "generated clock escapes" "${gen}set_clock_groups -asynchronous -group a -group b" GRP003:4
checkCodes "generated clocks included" "${gen}set_clock_groups -asynchronous -group \[get_clocks -include_generated_clocks a\] -group b" {}

checkCodes "lone setup multicycle" "${async}set_multicycle_path 2 -setup -to \[get_pins x/D\]" MCP001:4
checkCodes "paired multicycle" "${async}set_multicycle_path 2 -setup -to \[get_pins x/D\]\nset_multicycle_path 1 -hold -to \[get_pins x/D\]" {}
checkCodes "hold written pin by pin" "${async}set_multicycle_path 2 -setup -to \[get_pins {x/D y/D}\]\nset_multicycle_path 1 -hold -to \[get_pins x/D\]\nset_multicycle_path 1 -hold -to \[get_pins y/D\]" {}
checkCodes "hold misses one pin" "${async}set_multicycle_path 2 -setup -to \[get_pins {x/D y/D}\]\nset_multicycle_path 1 -hold -to \[get_pins x/D\]" MCP001:4
checkCodes "off by one hold" "${async}set_multicycle_path 2 -setup -to \[get_pins x/D\]\nset_multicycle_path 2 -hold -to \[get_pins x/D\]" MCP002:4
checkCodes "lone hold" "${async}set_multicycle_path 1 -hold -to \[get_pins x/D\]" MCP003:4
checkCodes "hold cut on purpose" "${async}set_multicycle_path 2 -setup -to \[get_pins x/D\]\nset_false_path -hold -to \[get_pins x/D\]" {}
set div "create_clock -name f -period 5 \[get_ports f\]\ncreate_generated_clock -name s -source \[get_ports f\] -divide_by 4 \[get_pins d/Q\]\n"
checkCodes "slow to fast hold in the wrong unit" "${div}set_multicycle_path 4 -setup -from \[get_clocks s\] -to \[get_clocks f\]\nset_multicycle_path 3 -hold -from \[get_clocks s\] -to \[get_clocks f\]" MCP002:3
check "race amount" [string match "*to -45 ns instead of 0*" [message MCP002]] 1
checkCodes "slow to fast done right" "${div}set_multicycle_path 4 -setup -from \[get_clocks s\] -to \[get_clocks f\]\nset_multicycle_path 3 -hold -end -from \[get_clocks s\] -to \[get_clocks f\]" {}
checkCodes "zero multiplier" "${div}set_multicycle_path 0 -setup -from \[get_clocks f\] -to \[get_clocks f\]" MCP004:3

checkCodes "group beats max delay" "${async}set_max_delay 3 -from \[get_clocks a\] -to \[get_clocks b\]" EXC001:4
checkCodes "group beats max delay on pins, with inventory" "${async}set_max_delay 3 -from \[get_pins ra/CK\] -to \[get_pins rb/D\]" EXC001:4 "cell ra a\ncell rb b\npin ra/CK\npin rb/D"
checkCodes "no claim without the inventory" "${async}set_max_delay 3 -from \[get_pins ra/CK\] -to \[get_pins rb/D\]" {}
checkCodes "false path beats multicycle" "${async}set_false_path -to \[get_cells s*\]\nset_multicycle_path 2 -to \[get_pins s1/D\]" EXC001:5
checkCodes "one side survives" "${async}set_false_path -hold -to \[get_cells s*\]\nset_multicycle_path 2 -setup -to \[get_pins s1/D\]" {}
checkCodes "redundant" "${async}set_false_path -to \[get_cells s*\]\nset_false_path -to \[get_cells s1\]" EXC002:5
checkCodes "conflict" "${async}set_max_delay 3 -to \[get_pins x/D\]\nset_max_delay 4 -to \[get_pins x/D\]" EXC003:4
checkCodes "tie with a wider line" "${async}set_max_delay 3 -to \[get_pins x*/D\]\nset_max_delay 4 -to \[get_pins x1/D\]" EXC006:5
checkCodes "from pin wins over to pin" "${async}set_max_delay 3 -to \[get_pins x/D\]\nset_max_delay 4 -from \[get_pins y/C\] -to \[get_pins x/D\]" {}
checkCodes "whole design" "${async}set_false_path" EXC004:4
checkCodes "one direction" "${two}set_false_path -from \[get_clocks a\] -to \[get_clocks b\]" EXC005:3
checkCodes "bus index is not a character class" "${async}set_false_path -to \[get_ports {q\[*\]}\]\nset_false_path -to \[get_ports {q\[0\]}\]" EXC002:5
checkCodes "reset_path" "${async}set_multicycle_path 2 -setup -to \[get_pins x/D\]\nreset_path -to \[get_pins x/D\]" {}
checkCodes "through narrows" "${async}set_false_path -through \[get_pins m/Z\]\nset_max_delay 2 -through \[get_pins m/Z\] -to \[get_pins x/D\]" EXC001:5

checkCodes "DDR without add_delay" "${async}set_input_delay -clock a 1 \[get_ports d\]\nset_input_delay -clock a -clock_fall 1 \[get_ports d\]" IOD001:5
checkCodes "DDR with add_delay" "${async}set_input_delay -clock a 1 \[get_ports d\]\nset_input_delay -clock a -clock_fall -add_delay 1 \[get_ports d\]" {}
checkCodes "delay eats the period" "${async}set_input_delay -clock a 11 \[get_ports d\]" IOD002:4
checkCodes "max only" "${async}set_input_delay -clock a -max 2 \[get_ports d\]" IOD003:4
checkCodes "uncovered port" "${async}" IOD004:1 "port a input\nport b input\nport d input"
checkCodes "inventory query" "${async}set_false_path -to \[get_ports nope\]" {IOD004:1 QRY001:4 QRY002:4} "port a input\nport b input\nport d input"

# ---- evaluation
checkCodes "loops keep file lines" "$async\nforeach p {x y} {\n  set_multicycle_path 2 \\\n    -setup -to \[get_pins \$p/D\]\n}" {MCP001:6 MCP001:6}
checkCodes "procs keep file lines" "${async}proc mc {p} {\n  set_multicycle_path 2 -setup -to \$p\n}\nmc \[get_pins x/D\]" MCP001:5
checkCodes "Tcl error" "${async}set x \$missing" TCL001:4
check "marked incomplete" $::sdc::S(incomplete) 1
checkCodes "define" "${async}set_max_delay \$::env(LIMIT) -to \[get_pins x/D\]" {} "" {defines {LIMIT 3}}
checkCodes "unknown command" "${async}set_magic 1\nset_magic 2" TCL002:4
checkCodes "blocked commands" "${async}exec touch /tmp/never\nopen /etc/passwd" {TCL003:4 TCL003:5}
checkCodes "endless loop" "while 1 {}" TCL001:1 "" {timeLimit 1}
checkCodes "option prefixes" "${two}set_clock_groups -async -group a -group b" {}
checkCodes "unknown option" "${async}set_false_path -form \[get_clocks a\]" ARG001:4
save sub/inner.sdc "set_multicycle_path 2 -setup -to \[get_pins x/D\]\n"
checkCodes "source" "${async}source sub/inner.sdc" MCP001:1
check "source file name" [file tail [dict get [lindex $::sdc::S(findings) 0] file]] inner.sdc
checkCodes "unbraced bus index" "${async}set_max_delay 3 -to \[get_ports q\[0\]\]\nset_max_delay 3 -to \[get_ports {q\[0\]}\]" EXC002:4
check "unbraced index text" [dict get [lindex $::sdc::S(exceptions) 0] to] {{%port%q[0]}}
checkCodes "source outside" "${async}source ../../etc/hosts" TCL003:4

# ---- waivers
set mc "set_multicycle_path 2 -setup \\\n   -to \[get_pins x/D\]"
checkCodes "waived" "$async# sdc-audit: allow MCP001 enable is held\n$mc" {}
checkCodes "waiver without a reason" "$async# sdc-audit: allow MCP001\n$mc" {WVR001:4 MCP001:5}
checkCodes "stale waiver" "$async# sdc-audit: allow MCP002 old\n$mc" {WVR002:4 MCP001:5}

# ---- command line
proc run {args} {
    set rc 0
    if {[catch { exec [info nameofexecutable] $::auditor {*}$args 2>@1 } out opts]} {
        set rc [lindex [dict get $opts -errorcode] 2]
    }
    return [list $rc $out]
}
set clean [save clean.sdc $async]
set warn [save warn.sdc $two]
check "exit clean" [lindex [run $clean] 0] 0
check "exit warning only" [lindex [run $warn] 0] 0
check "exit fail on warn" [lindex [run --fail-on warn $warn] 0] 1
check "exit example" [lindex [run [file join $here ExampleSoc.sdc]] 0] 1
check "exit incomplete" [lindex [run [save bad.sdc "error boom"]] 0] 2
check "exit usage" [lindex [run --nope] 0] 64
check "exit missing file" [lindex [run nothere.sdc] 0] 64
check "exit bad inventory" [lindex [run --inventory [save bad.txt "widget x"] $clean] 0] 64
if {![catch { package require json }]} {
    set doc [::json::json2dict [lindex [run --format json --matrix [file join $here ExampleSoc.sdc]] 1]]
    check "json findings" [llength [dict get $doc findings]] [dict get $doc summary error]
    check "json pairs" [llength [dict get $doc clockPairs]] 25
}

file delete -force $dir $base
puts "$passed passed, $failed failed"
exit [expr {$failed > 0}]
