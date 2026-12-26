#!/usr/bin/env tclsh
# Static auditor for SDC and XDC timing constraints. See README.md.

package require Tcl 8.6-

namespace eval ::sdc {
    variable VERSION 1.0.0

    # code -> {severity title}
    variable CODES {
        TCL001 {error "constraint file stopped with a Tcl error"}
        TCL002 {warn  "command not modelled"}
        TCL003 {error "blocked command"}
        ARG001 {error "bad command arguments"}
        QRY001 {error "query matches nothing"}
        QRY002 {error "empty object list, constraint dropped"}
        QRY003 {error "clock used before it is defined"}
        CLK001 {error "clock definition overwritten"}
        CLK002 {error "clock name defined twice"}
        CLK003 {note  "generated clock master not resolved"}
        CLK004 {error "clock pair has no usable common period"}
        CLK005 {warn  "unrelated clocks timed as synchronous"}
        GRP001 {error "clock group with a single group"}
        GRP002 {error "clock listed in two groups"}
        GRP003 {error "generated clock escapes the clock group"}
        MCP001 {error "setup multicycle leaves hold check too tight"}
        MCP002 {error "hold multicycle goes past the race check"}
        MCP003 {warn  "hold multicycle without a setup multicycle"}
        MCP004 {error "multicycle leaves no setup time"}
        EXC001 {error "exception can never take effect"}
        EXC002 {note  "redundant exception"}
        EXC003 {error "conflicting exceptions on the same paths"}
        EXC004 {error "exception applies to the whole design"}
        EXC005 {warn  "false path covers one direction only"}
        EXC006 {warn  "equally specific exceptions overlap"}
        IOD001 {error "I/O delay overwritten"}
        IOD002 {warn  "I/O delay uses the whole period"}
        IOD003 {warn  "I/O delay has only one side"}
        IOD004 {warn  "ports without an I/O delay"}
        WVR001 {error "waiver without a reason"}
        WVR002 {warn  "waiver matches no finding"}
    }

    variable RANK {note 0 warn 1 error 2}

    # Known constraint commands that do not change clock pairs or path exceptions.
    variable IGNORED {
        set_units set_load set_drive set_driving_cell set_input_transition set_fanout_load
        set_max_fanout set_max_transition set_max_capacitance set_min_capacitance set_max_area
        set_clock_latency set_clock_uncertainty set_clock_transition set_propagated_clock
        unset_propagated_clock set_clock_gating_check set_clock_sense set_sense set_case_analysis
        set_logic_zero set_logic_one set_logic_dc set_disable_timing set_operating_conditions
        set_wire_load_model set_wire_load_mode set_wire_load_selection_group set_timing_derate
        set_dont_touch set_dont_use set_dont_touch_network set_ideal_network set_ideal_net
        set_ideal_latency set_ideal_transition set_port_fanout_number set_min_porosity set_resistance
        set_data_check set_max_time_borrow set_level_shifter_strategy set_level_shifter_threshold
        set_max_dynamic_power set_max_leakage_power set_voltage create_voltage_area set_property
        set_hierarchy_separator set_bus_skew set_system_jitter set_input_jitter set_external_delay
        current_design current_instance group_path set_min_pulse_width set_annotated_delay
        set_annotated_check set_clock_jitter set_cmd_units set_pvt
    }

    # Tcl commands that a constraint file must not run during an audit.
    variable BLOCKED {
        exec open socket cd pwd glob exit load unload fconfigure encoding vwait after update
        fileevent interp trace
    }
}

# ---- exact rational arithmetic ---------------------------------------------

proc ::sdc::gcd {a b} {
    set a [expr {abs($a)}]
    set b [expr {abs($b)}]
    while {$b != 0} { lassign [list $b [expr {$a % $b}]] a b }
    return $a
}

proc ::sdc::rat {n {d 1}} {
    if {$d == 0} { error "division by zero in a clock ratio" }
    if {$d < 0} { set n [expr {-$n}]; set d [expr {-$d}] }
    set g [gcd $n $d]
    if {$g == 0} { return {0 1} }
    return [list [expr {$n / $g}] [expr {$d / $g}]]
}

proc ::sdc::rAdd {a b} {
    lassign $a an ad; lassign $b bn bd
    rat [expr {$an * $bd + $bn * $ad}] [expr {$ad * $bd}]
}
proc ::sdc::rMul {a b} {
    lassign $a an ad; lassign $b bn bd
    rat [expr {$an * $bn}] [expr {$ad * $bd}]
}
proc ::sdc::rDiv {a b} { rMul $a [list [lindex $b 1] [lindex $b 0]] }
proc ::sdc::rSub {a b} { rAdd $a [rMul $b {-1 1}] }
proc ::sdc::rCmp {a b} {
    lassign $a an ad; lassign $b bn bd
    set l [expr {$an * $bd}]
    set r [expr {$bn * $ad}]
    return [expr {$l < $r ? -1 : $l > $r}]
}
proc ::sdc::rMin {a b} { expr {[rCmp $a $b] <= 0 ? $a : $b} }
proc ::sdc::rSign {a} { rCmp $a {0 1} }
proc ::sdc::rGcd {a b} {
    lassign $a an ad; lassign $b bn bd
    rat [gcd [expr {$an * $bd}] [expr {$bn * $ad}]] [expr {$ad * $bd}]
}
# Tcl integer division floors, so this is a true modulo with a result in [0, m).
proc ::sdc::rMod {a m} {
    lassign [rDiv $a $m] qn qd
    rSub $a [rMul $m [list [expr {$qn / $qd}] 1]]
}
proc ::sdc::rDouble {a} { expr {double([lindex $a 0]) / [lindex $a 1]} }

proc ::sdc::rFmt {a} {
    set s [format %.4f [rDouble $a]]
    if {[string match *.* $s]} { set s [string trimright [string trimright $s 0] .] }
    if {$s eq "-0" || $s eq ""} { set s 0 }
    if {$s eq "0" && [rSign $a] != 0} { set s [format %.3g [rDouble $a]] }
    return $s
}

# Parses a decimal literal exactly. A value with 12 or more significant digits came out of
# [expr], so it is snapped to the simple fraction it was meant to be.
proc ::sdc::parseNumber {text} {
    set t [string trim $text]
    if {![regexp {^([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d{1,3}))?$} $t -> sign int frac ex]
            || "$int$frac" eq ""} {
        error "\"$text\" is not a number"
    }
    scan "$int$frac" %lld digits
    if {$ex eq ""} { set ex 0 } else { scan $ex %d ex }
    set exp [expr {$ex - [string length $frac]}]
    if {$sign eq "-"} { set digits [expr {-$digits}] }
    if {$exp >= 0} {
        set r [rat [expr {$digits * 10 ** $exp}]]
    } else {
        set r [rat $digits [expr {10 ** (-$exp)}]]
    }
    if {[string length [string trimleft "$int$frac" 0]] >= 12} {
        set near [nearestFraction $r 1000]
        if {[relError $near $r] < 1e-11} { return $near }
    }
    return $r
}

proc ::sdc::relError {a b} {
    if {[rSign $b] == 0} { return [expr {[rSign $a] == 0 ? 0.0 : 1.0}] }
    expr {abs([rDouble [rDiv [rSub $a $b] $b]])}
}

# Last continued fraction convergent whose denominator stays within the limit.
proc ::sdc::nearestFraction {r maxDen} {
    lassign $r n d
    lassign {0 1 1 0} p0 p1 q0 q1
    while {$d != 0} {
        set a [expr {$n / $d}]
        set p2 [expr {$a * $p1 + $p0}]
        set q2 [expr {$a * $q1 + $q0}]
        if {$q2 > $maxDen} break
        lassign [list $p1 $p2 $q1 $q2 $d [expr {$n - $a * $d}]] p0 p1 q0 q1 n d
    }
    return [rat $p1 $q1]
}

# ---- glob patterns -----------------------------------------------------------

# SDC globs know only * and ?. Square brackets are bus indexes, not character classes, and
# * does not cross the hierarchy separator.
proc ::sdc::globRegexp {pattern hier} {
    set out ""
    foreach ch [split $pattern ""] {
        switch -- $ch {
            *       { append out {[^/]*} }
            ?       { append out {[^/]} }
            default {
                if {![string is alnum -strict $ch] && $ch ne "_"} { append out \\ }
                append out $ch
            }
        }
    }
    return [expr {$hier ? "^(?:.*/)?$out\$" : "^$out\$"}]
}

proc ::sdc::isGlob {pattern} { regexp {[*?]} $pattern }

# True when every name matched by the inner pattern is also matched by the outer one. A
# wildcard in the inner pattern can only be absorbed by an equal or wider outer wildcard.
proc ::sdc::globContains {outer outerHier inner innerHier} {
    if {$outer eq $inner && $outerHier == $innerHier} { return 1 }
    if {$innerHier && !$outerHier} { return 0 }
    set innerText [string map {* \u0001 ? \u0002} $inner]
    set out ""
    foreach ch [split $outer ""] {
        switch -- $ch {
            *       { append out {[^/]*} }
            ?       { append out {[^/\u0001]} }
            default {
                if {![string is alnum -strict $ch] && $ch ne "_"} { append out \\ }
                append out $ch
            }
        }
    }
    set re [expr {$outerHier ? "^(?:.*/)?$out\$" : "^$out\$"}]
    return [regexp -- $re $innerText]
}

# ---- object tokens -------------------------------------------------------------
# get_* commands hand back a Tcl list of self describing tokens: %kind<mode>%text. Mode is
# empty for a name or glob, ^ for a -hierarchical glob and ? for a query kept as opaque text.

proc ::sdc::token {kind mode text} { return "%$kind$mode%$text" }

proc ::sdc::tokenParts {tok} {
    if {[regexp {^%(clock|port|pin|cell|net|any)([\^?]?)%(.*)$} $tok -> kind mode text]} {
        return [list $kind $mode $text]
    }
    return ""
}

proc ::sdc::tokenLabel {tok} {
    lassign [tokenParts $tok] kind mode text
    if {$mode eq "?"} { return "\[$text\]" }
    return "$kind $text"
}

proc ::sdc::labelList {toks {max 3}} {
    set out {}
    foreach t [lrange $toks 0 $max-1] { lappend out [tokenLabel $t] }
    set more [expr {[llength $toks] - $max}]
    if {$more > 0} { lappend out "$more more" }
    return [join $out ", "]
}

# ---- state -------------------------------------------------------------------------

proc ::sdc::reset {} {
    variable S
    catch { interp delete $S(child) }
    array unset S
    array set S {
        child "" files {} sourceDepth 0 findings {} seq 0 excluded {} sawUnknown {}
        exceptions {} groups {} clocks {} clockOrder {} iodelays {} waivers {}
        inv {} invKinds {} invClocks {} invDirs {} invRaw {} pendingClocks {} generated {}
        maxCycles 1000 timeLimit 10 unit ns roots {} defines {} counts {} incomplete 0
        opaque 0 unchecked 0
    }
    array unset ::sdc::relCache
    array unset ::sdc::cutCache
}

proc ::sdc::defaultFindingLoc {} { return {"" 0} }

proc ::sdc::finding {code loc message {fix ""}} {
    variable S
    variable CODES
    set sev [lindex [dict get $CODES $code] 0]
    set rec [dict create code $code severity $sev file [lindex $loc 0] line [lindex $loc 1] \
        message $message fix $fix]
    # A loop or a repeated query reports once per line.
    if {$rec ni $S(findings)} { lappend S(findings) $rec }
}

# Innermost frame of the running constraint file. Works inside loops, procs and nested
# brackets because the file is run through source and not through eval.
proc ::sdc::here {} {
    variable S
    set child $S(child)
    if {[catch { interp eval $child {info frame} } depth]} { return [defaultFindingLoc] }
    for {set i $depth} {$i > 0} {incr i -1} {
        if {[catch { interp eval $child [list info frame $i] } f]} continue
        if {[dict exists $f file] && [dict get $f file] in $S(files)} {
            return [list [dict get $f file] [dict get $f line]]
        }
    }
    return [defaultFindingLoc]
}

proc ::sdc::locText {loc} {
    lassign $loc file line
    return "[file tail $file]:$line"
}

# ---- argument parsing -----------------------------------------------------------------

# spec: option name -> flag | value | multi. Unique prefixes are accepted, as in SDC tools.
proc ::sdc::parseArgs {cmd spec argv} {
    set opts [dict create]
    set pos {}
    set n [llength $argv]
    for {set i 0} {$i < $n} {incr i} {
        set a [lindex $argv $i]
        if {![regexp {^-[A-Za-z]} $a]} { lappend pos $a; continue }
        set name [string range $a 1 end]
        if {![dict exists $spec $name]} {
            set hits [lsearch -all -inline -glob [dict keys $spec] $name*]
            if {[llength $hits] != 1} {
                set why [expr {[llength $hits] ? "is ambiguous" : "is not an option of this command"}]
                finding ARG001 [here] "$cmd: $a $why, constraint dropped"
                return ""
            }
            set name [lindex $hits 0]
        }
        switch -- [dict get $spec $name] {
            flag { dict set opts $name 1 }
            default {
                if {[incr i] >= $n} {
                    finding ARG001 [here] "$cmd: -$name needs a value, constraint dropped"
                    return ""
                }
                if {[dict get $spec $name] eq "multi"} {
                    dict lappend opts $name [lindex $argv $i]
                } else {
                    dict set opts $name [lindex $argv $i]
                }
            }
        }
    }
    return [list $opts $pos]
}

proc ::sdc::opt {opts name {default ""}} {
    if {[dict exists $opts $name]} { return [dict get $opts $name] }
    return $default
}

proc ::sdc::numberArg {cmd text what} {
    if {[catch { parseNumber $text } r]} {
        finding ARG001 [here] "$cmd: $what $r, constraint dropped"
        return ""
    }
    return $r
}

# ---- object queries ----------------------------------------------------------------------

proc ::sdc::inventoryMatch {kind pattern mode} {
    variable S
    if {![dict exists $S(inv) $kind]} { return {} }
    if {$mode eq "regexp" || $mode eq "regexp-nocase"} {
        set flags [expr {$mode eq "regexp" ? {} : {-nocase}}]
        return [lsearch -all -inline {*}$flags -regexp [dict keys [dict get $S(inv) $kind]] "^(?:$pattern)\$"]
    }
    if {$mode eq "" && ![isGlob $pattern]} {
        return [expr {[dict exists $S(inv) $kind $pattern] ? [list $pattern] : {}}]
    }
    set nocase [expr {[string match *nocase $mode] ? {-nocase} : {}}]
    set re [globRegexp $pattern [string match ^* $mode]]
    return [lsearch -all -inline {*}$nocase -regexp [dict keys [dict get $S(inv) $kind]] $re]
}

proc ::sdc::cmdGetObjects {kind args} {
    variable S
    set cmd get_${kind}s
    set spec {
        quiet flag hierarchical flag regexp flag nocase flag exact flag leaf flag
        filter value of_objects value hsc value match_style value segments flag
        top_net_of_hierarchical_group flag
    }
    set parsed [parseArgs $cmd $spec $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    if {[dict exists $opts filter] || [dict exists $opts of_objects] || [llength $pos] == 0} {
        incr S(opaque)
        return [list [token $kind ? [string trim "$cmd $args"]]]
    }
    set known [expr {$kind in $S(invKinds)}]
    set mode ""
    if {[opt $opts hierarchical 0]} { append mode ^ }
    if {[opt $opts regexp 0]} { set mode regexp }
    if {[opt $opts nocase 0]} { set mode "$mode[expr {$mode eq "regexp" ? "-" : ""}]nocase" }
    set out {}
    foreach p [flattenPatterns $pos] {
        if {[tokenParts $p] ne ""} { lappend out $p; continue }
        if {!$known} {
            incr S(unchecked)
            if {[regexp {regexp|nocase} $mode]} {
                lappend out [token $kind ? "$cmd $args"]
            } else {
                lappend out [token $kind $mode $p]
            }
            continue
        }
        set hits [inventoryMatch $kind $p $mode]
        if {[llength $hits] == 0} {
            if {![opt $opts quiet 0]} {
                finding QRY001 [here] "$cmd \"$p\" matches nothing in the inventory" \
                    "Every constraint built on this query is silently weaker or dropped. Fix the name or delete the line."
            }
            continue
        }
        foreach h $hits { lappend out [token $kind "" $h] }
    }
    return [lsort -unique $out]
}

proc ::sdc::flattenPatterns {values} {
    set out {}
    foreach v $values {
        if {[catch { llength $v } n]} { lappend out $v; continue }
        foreach e $v { lappend out $e }
    }
    return $out
}

proc ::sdc::clockNames {pattern {re 0} {nocase 0}} {
    variable S
    if {!$re && !$nocase && ![isGlob $pattern]} {
        return [expr {[dict exists $S(clocks) $pattern] ? [list $pattern] : {}}]
    }
    set rx [expr {$re ? "^(?:$pattern)\$" : [string map {{[^/]*} .* {[^/]} .} [globRegexp $pattern 0]]}]
    set flag [expr {$nocase ? {-nocase} : {}}]
    return [lsearch -all -inline {*}$flag -regexp $S(clockOrder) $rx]
}

proc ::sdc::cmdGetClocks {args} {
    variable S
    set spec {
        quiet flag regexp flag nocase flag include_generated_clocks flag of_objects value filter value
        match_style value
    }
    set parsed [parseArgs get_clocks $spec $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    if {[dict exists $opts filter]} {
        incr S(opaque)
        return [list [token clock ? "get_clocks $args"]]
    }
    set names {}
    if {[dict exists $opts of_objects]} {
        foreach t [resolveObjects [dict get $opts of_objects] {port pin cell net}] {
            set c [concat [clocksOnSource $t] [objectClocks $t from]]
            if {[llength $c] == 0} {
                incr S(opaque)
                return [list [token clock ? "get_clocks $args"]]
            }
            lappend names {*}$c
        }
    } elseif {[llength $pos] == 0} {
        set names $S(clockOrder)
    }
    foreach p [flattenPatterns $pos] {
        lassign [tokenParts $p] kind mode text
        if {$kind eq "clock"} { set p $text }
        set hits [clockNames $p [opt $opts regexp 0] [opt $opts nocase 0]]
        if {[llength $hits] == 0 && ![opt $opts quiet 0]} {
            lappend S(pendingClocks) [list $p [here] [opt $opts regexp 0]]
        }
        lappend names {*}$hits
    }
    if {[opt $opts include_generated_clocks 0]} {
        for {set i 0} {$i < [llength $names]} {incr i} {
            foreach c $S(clockOrder) {
                if {[clockMaster $c] eq [lindex $names $i] && $c ni $names} { lappend names $c }
            }
        }
    }
    set out {}
    foreach n [lsort -unique $names] { lappend out [token clock "" $n] }
    return $out
}

proc ::sdc::cmdAllClocks {args} {
    variable S
    return [lmap c $S(clockOrder) { token clock "" $c }]
}

proc ::sdc::cmdAllPorts {dir args} {
    variable S
    if {[llength $args] == 0 && "port" in $S(invKinds) && [dict size $S(invDirs)]} {
        set out {}
        dict for {p d} $S(invDirs) {
            if {$d eq $dir || $d eq "inout"} { lappend out [token port "" $p] }
        }
        return $out
    }
    incr S(opaque)
    return [list [token port ? [string trim "all_${dir}s $args"]]]
}

proc ::sdc::cmdAllRegisters {args} {
    variable S
    incr S(opaque)
    return [list [token cell ? [string trim "all_registers $args"]]]
}

# Turns whatever was passed as an object list into tokens. Bare names are looked up in SDC
# order: clocks, ports, pins, cells, nets.
proc ::sdc::resolveObjects {value kinds} {
    variable S
    set out {}
    if {[catch { llength $value } n]} { set value [list $value] }
    foreach e $value {
        if {[tokenParts $e] ne "" && ![regexp {\s%(?:clock|port|pin|cell|net)[\^?]?%} $e]} { lappend out $e; continue }
        if {![catch { llength $e } n] && $n > 1} {
            lappend out {*}[resolveObjects $e $kinds]
            continue
        }
        if {$e eq ""} continue
        set hits {}
        foreach k $kinds {
            if {$k eq "clock"} {
                set names [clockNames $e]
            } else {
                set names [inventoryMatch $k $e ""]
            }
            if {[llength $names]} {
                set hits [lmap x $names { token $k "" $x }]
                break
            }
        }
        if {[llength $hits]} { lappend out {*}$hits; continue }
        if {$kinds eq "clock"} {
            lappend S(pendingClocks) [list $e [here] 0]
            continue
        }
        set guess [expr {[string match */* $e] ? "pin" : "port"}]
        if {$guess ni $kinds} { set guess [lindex $kinds end] }
        if {$guess in $S(invKinds)} {
            finding QRY001 [here] "\"$e\" matches no clock or design object" \
                "Fix the name or delete the line."
            continue
        }
        incr S(unchecked)
        lappend out [token $guess "" $e]
    }
    return [lsort -unique $out]
}

# ---- clocks ------------------------------------------------------------------------------

proc ::sdc::clockField {name field} {
    variable S
    if {![dict exists $S(clocks) $name $field]} { return "" }
    return [dict get $S(clocks) $name $field]
}

proc ::sdc::clockMaster {name} { clockField $name master }

proc ::sdc::clocksOnSource {tok} {
    variable S
    set out {}
    foreach c $S(clockOrder) {
        if {$tok in [dict get $S(clocks) $c sources]} { lappend out $c }
    }
    return $out
}

proc ::sdc::addClock {name rec add} {
    variable S
    set loc [dict get $rec loc]
    set replaced {}
    if {!$add} {
        foreach src [dict get $rec sources] {
            foreach c [clocksOnSource $src] {
                if {$c ne $name && $c ni $replaced} { lappend replaced $c }
            }
        }
    }
    foreach old $replaced {
        # A clock keeps its other source objects, it disappears only when none are left.
        set left [lmap s [clockField $old sources] {
            if {$s in [dict get $rec sources]} continue
            set s
        }]
        if {[llength $left]} { dict set S(clocks) $old sources $left; continue }
        finding CLK001 $loc \
            "clock $name replaces clock $old on [labelList [dict get $rec sources] 1] (defined at [locText [clockField $old loc]])" \
            "Add -add to keep both clocks. Constraints that name $old no longer constrain anything."
        dict unset S(clocks) $old
        set S(clockOrder) [lsearch -all -inline -exact -not $S(clockOrder) $old]
        dict set S(excluded) $old $loc
    }
    if {[dict exists $S(clocks) $name]} {
        set old [dict get $S(clocks) $name]
        set same 1
        foreach k {kind period rise fall sources spec} {
            if {[dict get $old $k] ne [dict get $rec $k]} { set same 0 }
        }
        if {!$same && [dict get $old kind] ne "external"} {
            finding CLK002 $loc \
                "clock $name was already defined at [locText [dict get $old loc]] with a different definition" \
                "The later definition wins. Rename one of them or remove the stale line."
        }
    } else {
        lappend S(clockOrder) $name
    }
    dict set S(clocks) $name $rec
}

proc ::sdc::cmdCreateClock {args} {
    set spec { name value period value waveform value add flag comment value }
    set parsed [parseArgs create_clock $spec $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    if {![dict exists $opts period]} {
        finding ARG001 [here] "create_clock: -period is missing, constraint dropped"
        return ""
    }
    set period [numberArg create_clock [dict get $opts period] "-period"]
    if {$period eq ""} { return "" }
    if {[rSign $period] <= 0} {
        finding ARG001 [here] "create_clock: -period must be greater than zero, constraint dropped"
        return ""
    }
    set sources [resolveObjects [join $pos] {port pin cell net}]
    if {[llength $pos] && ![llength $sources]} {
        finding QRY002 [here] "create_clock: the source object list is empty, so the clock drives nothing" \
            "With no source object the clock is virtual or rejected, depending on the tool."
        if {![dict exists $opts name]} { return "" }
    }
    set name [opt $opts name]
    if {$name eq ""} {
        if {![llength $sources]} {
            finding ARG001 [here] "create_clock: needs -name or a source object, constraint dropped"
            return ""
        }
        set name [lindex [tokenParts [lindex $sources 0]] 2]
    }
    set rise {0 1}
    set fall [rDiv $period {2 1}]
    if {[dict exists $opts waveform]} {
        set w [dict get $opts waveform]
        if {[llength $w] < 2 || [llength $w] % 2} {
            finding ARG001 [here] "create_clock: -waveform needs an even number of edges, constraint dropped"
            return ""
        }
        set edges {}
        foreach e $w {
            set v [numberArg create_clock $e "-waveform"]
            if {$v eq ""} { return "" }
            if {[llength $edges] && [rCmp $v [lindex $edges end]] <= 0} {
                finding ARG001 [here] "create_clock: -waveform edges must increase, constraint dropped"
                return ""
            }
            lappend edges $v
        }
        if {[rCmp [rSub [lindex $edges end] [lindex $edges 0]] $period] >= 0} {
            finding ARG001 [here] "create_clock: -waveform is longer than one period, constraint dropped"
            return ""
        }
        lassign $edges rise fall
    }
    set kind [expr {[llength $sources] ? "primary" : "virtual"}]
    addClock $name [dict create name $name kind $kind period $period rise $rise fall $fall \
        sources $sources master "" root $name spec "" loc [here]] [opt $opts add 0]
    return ""
}

proc ::sdc::cmdCreateGeneratedClock {args} {
    variable S
    set spec {
        name value source value divide_by value multiply_by value duty_cycle value invert flag
        edges value edge_shift value combinational flag add flag master_clock value comment value
        pll_output value pll_feedback value
    }
    set parsed [parseArgs create_generated_clock $spec $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    if {![dict exists $opts source]} {
        finding ARG001 [here] "create_generated_clock: -source is missing, constraint dropped"
        return ""
    }
    foreach k {divide_by multiply_by} {
        if {[dict exists $opts $k] && (![string is integer -strict [dict get $opts $k]] || [dict get $opts $k] < 1)} {
            finding ARG001 [here] "create_generated_clock: -$k must be a positive integer, constraint dropped"
            return ""
        }
    }
    foreach k {edges edge_shift} {
        if {[dict exists $opts $k] && [llength [dict get $opts $k]] != 3} {
            finding ARG001 [here] "create_generated_clock: -$k needs three values, constraint dropped"
            return ""
        }
    }
    set sources [resolveObjects [join $pos] {port pin cell net}]
    if {![llength $sources]} {
        finding QRY002 [here] "create_generated_clock: the target object list is empty, constraint dropped"
        return ""
    }
    set name [opt $opts name [lindex [tokenParts [lindex $sources 0]] 2]]
    set src [resolveObjects [dict get $opts source] {port pin cell net}]
    set wanted ""
    if {[dict exists $opts master_clock]} {
        set wanted [lindex [resolveObjects [dict get $opts master_clock] clock] 0]
        if {$wanted ne ""} { set wanted [lindex [tokenParts $wanted] 2] }
    }
    set numeric [dict filter $opts key divide_by multiply_by duty_cycle invert edges edge_shift combinational]
    set master [findMaster $name $src $wanted]
    set rec [dict create name $name kind generated period "" rise "" fall "" sources $sources \
        master $master root $name spec [list $numeric $src $wanted] loc [here]]
    addClock $name $rec [opt $opts add 0]
    return ""
}

proc ::sdc::findMaster {name src wanted} {
    variable S
    if {$wanted ne ""} { return $wanted }
    set hits {}
    foreach s $src {
        foreach c [clocksOnSource $s] { if {$c ne $name && $c ni $hits} { lappend hits $c } }
        if {[llength $hits] == 0} {
            foreach c [objectClocks $s from] { if {$c ne $name && $c ni $hits} { lappend hits $c } }
        }
    }
    return [expr {[llength $hits] == 1 ? [lindex $hits 0] : ""}]
}

# Waveform of a generated clock, computed from its master once every file has been read.
proc ::sdc::resolveGenerated {name {stack {}}} {
    variable S
    if {[clockField $name kind] ni {generated external}} return
    if {[clockField $name kind] eq "generated" && [clockField $name period] ne ""} return
    set rec [dict get $S(clocks) $name]
    if {[dict get $rec kind] eq "external"} {
        set m [dict get $rec master]
        if {$m ne "" && [dict exists $S(clocks) $m] && $name ni $stack} {
            resolveGenerated $m [concat $stack $name]
            dict set S(clocks) $name root [clockField $m root]
        }
        return
    }
    lassign [dict get $rec spec] opts src wanted
    set master [findMaster $name $src $wanted]
    if {$master eq "" || ![dict exists $S(clocks) $master] || $name in $stack} {
        if {$name ni $stack} {
            finding CLK003 [dict get $rec loc] \
                "generated clock $name: no single master clock found on [labelList $src 1], so its period is unknown" \
                "Add -master_clock, or give the source object a clock in the inventory file. Numeric checks skip this clock."
        }
        return
    }
    resolveGenerated $master [concat $stack $name]
    set T [clockField $master period]
    if {$T eq ""} return
    set mr [clockField $master rise]
    set mf [clockField $master fall]
    if {[dict exists $opts edges]} {
        set times {}
        set shifts [opt $opts edge_shift {0 0 0}]
        foreach e [dict get $opts edges] sh $shifts {
            if {![string is integer -strict $e] || $e < 1} {
                finding ARG001 [dict get $rec loc] "create_generated_clock: -edges needs positive integers"
                return
            }
            set base [expr {$e % 2 ? $mr : $mf}]
            set t [rAdd $base [rMul $T [list [expr {($e - 1) / 2}] 1]]]
            if {[catch { parseNumber $sh } shr]} {
                finding ARG001 [dict get $rec loc] "create_generated_clock: -edge_shift $shr"
                return
            }
            lappend times [rAdd $t $shr]
        }
        lassign $times rise fall end
        set period [rSub $end $rise]
    } elseif {[opt $opts multiply_by 1] > 1 || [dict exists $opts duty_cycle]} {
        set k [list 1 [opt $opts multiply_by 1]]
        set period [rMul $T $k]
        set rise [rMul $mr $k]
        if {[dict exists $opts duty_cycle]} {
            if {[catch { parseNumber [dict get $opts duty_cycle] } duty]} {
                finding ARG001 [dict get $rec loc] "create_generated_clock: -duty_cycle $duty"
                return
            }
            set fall [rAdd $rise [rMul $period [rDiv $duty {100 1}]]]
        } else {
            set fall [rMul $mf $k]
        }
    } else {
        set d [opt $opts divide_by 1]
        set period [rMul $T [list $d 1]]
        if {$d == 1} {
            lassign [list $mr $mf] rise fall
        } elseif {($d & ($d - 1)) == 0} {
            set rise $mr
            set fall [rAdd $mr [rDiv $period {2 1}]]
        } else {
            set rise [rMul $mr [list $d 1]]
            set fall [rMul $mf [list $d 1]]
        }
    }
    if {[rSign $period] <= 0} {
        finding ARG001 [dict get $rec loc] "create_generated_clock: $name ends up with a period of [rFmt $period]"
        return
    }
    if {[opt $opts invert 0]} { lassign [list $fall [rAdd $rise $period]] rise fall }
    dict set S(clocks) $name period $period
    dict set S(clocks) $name rise $rise
    dict set S(clocks) $name fall $fall
    dict set S(clocks) $name master $master
    dict set S(clocks) $name root [clockField $master root]
}

# ---- edge relations --------------------------------------------------------------------------

# Launch and capture edges are two arithmetic progressions, so every capture minus launch
# distance sits in one residue class modulo gcd(Tlaunch, Tcapture). The setup requirement is
# the smallest positive member of that class and the default hold requirement is the member
# just below it. No edge list is built, so the cost does not depend on the common period.
proc ::sdc::relation {a b {ea rise} {eb rise}} {
    variable S
    variable relCache
    set key [list $a $b $ea $eb]
    if {[info exists relCache($key)]} { return $relCache($key) }
    set out ""
    set Ta [clockField $a period]
    set Tb [clockField $b period]
    if {$Ta ne "" && $Tb ne ""} {
        set g [rGcd $Ta $Tb]
        set s [rMod [rSub [clockField $b $eb] [clockField $a $ea]] $g]
        if {[rSign $s] == 0} { set s $g }
        set cycles [expr {max([lindex [rDiv $Ta $g] 0], [lindex [rDiv $Tb $g] 0])}]
        set out [dict create setup $s hold [rSub $s $g] cycles $cycles \
            expandable [expr {$cycles <= $S(maxCycles)}] Ta $Ta Tb $Tb]
    }
    return [set relCache($key) $out]
}

# How far a multicycle pair moves the hold check away from its default place.
proc ::sdc::holdShift {setupN setupRef holdM holdRef Ta Tb} {
    set Ts [expr {$setupRef eq "start" ? $Ta : $Tb}]
    set Th [expr {$holdRef eq "start" ? $Ta : $Tb}]
    rSub [rMul $Ts [list [expr {$setupN - 1}] 1]] [rMul $Th [list $holdM 1]]
}

# ---- exceptions ---------------------------------------------------------------------------------

proc ::sdc::pathSpec {} {
    return {
        from value rise_from value fall_from value to value rise_to value fall_to value
        through multi rise_through multi fall_through multi rise flag fall flag
        setup flag hold flag comment value reset_path flag
    }
}

# Reads -from, -through and -to. Returns "" when an option was given but resolved to nothing.
proc ::sdc::readPath {cmd opts} {
    set path [dict create from {} fromEdge both through {} to {} toEdge both edge both]
    foreach end {from to} {
        foreach {o edge} [list $end both rise_$end rise fall_$end fall] {
            if {![dict exists $opts $o]} continue
            set toks [resolveObjects [dict get $opts $o] {clock port pin cell net}]
            if {![llength $toks]} {
                finding QRY002 [here] "$cmd: -$o resolved to an empty list, so the constraint is dropped" \
                    "OpenSTA prints a warning and ignores the whole command. The paths keep their default timing."
                return ""
            }
            dict set path $end $toks
            dict set path ${end}Edge $edge
        }
    }
    foreach {o edge} {through both rise_through rise fall_through fall} {
        foreach v [opt $opts $o] {
            set toks [resolveObjects $v {port pin cell net}]
            if {![llength $toks]} {
                finding QRY002 [here] "$cmd: -$o resolved to an empty list, so the constraint is dropped"
                return ""
            }
            dict lappend path through [list $edge $toks]
        }
    }
    if {[opt $opts rise 0] != [opt $opts fall 0]} {
        dict set path edge [expr {[opt $opts rise 0] ? "rise" : "fall"}]
    }
    return $path
}

proc ::sdc::addException {type sides path fields} {
    variable S
    # Priority order from the SDC documentation: false path, then max and min delay, then
    # multicycle. Inside one type the more specific endpoint wins: from pin, to pin, through,
    # from clock, to clock.
    set bits 0
    foreach {end pinBit clkBit} {from 16 2 to 8 1} {
        set toks [dict get $path $end]
        if {![llength $toks]} continue
        set clocksOnly 1
        foreach t $toks { if {[lindex [tokenParts $t] 0] ne "clock"} { set clocksOnly 0; break } }
        incr bits [expr {$clocksOnly ? $clkBit : $pinBit}]
    }
    if {[llength [dict get $path through]]} { incr bits 4 }
    set rank [dict get {false 3 max 2 min 2 mcp 1} $type]
    set rec [dict merge $path $fields [dict create type $type sides $sides \
        rank [expr {$rank * 32 + $bits}] seq [incr S(seq)] loc [here] id [llength $S(exceptions)] removed 0]]
    foreach end {from to} { dict set rec ${end}Index [endpointIndex [dict get $path $end]] }
    lappend S(exceptions) $rec
}

# exact: token -> 1, clocks: name -> 1, loose: tokens that need a containment test
proc ::sdc::endpointIndex {toks} {
    set exact [dict create]
    set clocks [dict create]
    set loose {}
    foreach t $toks {
        dict set exact $t 1
        lassign [tokenParts $t] kind mode text
        if {$mode eq "?"} continue
        if {$kind eq "clock"} {
            dict set clocks $text 1
        } elseif {$kind eq "cell" || $mode eq "^" || [isGlob $text]} {
            regexp {^[^*?]*} $text literal
            lappend loose [list $kind $mode $text $literal [string length $literal]]
        }
    }
    return [list $exact $clocks $loose]
}

proc ::sdc::resetPaths {path sides} {
    variable S
    set probe [dict merge $path [dict create fromIndex [endpointIndex [dict get $path from]] \
        toIndex [endpointIndex [dict get $path to]]]]
    set out {}
    foreach e $S(exceptions) {
        if {[pathCovers $probe $e]} {
            set left [lmap s [dict get $e sides] { if {$s in $sides} continue; set s }]
            dict set e sides $left
            if {![llength $left]} { dict set e removed 1 }
        }
        lappend out $e
    }
    set S(exceptions) $out
}

proc ::sdc::sidesFrom {opts} {
    set s [opt $opts setup 0]
    set h [opt $opts hold 0]
    if {$s == $h} { return {setup hold} }
    return [expr {$s ? "setup" : "hold"}]
}

proc ::sdc::cmdSetFalsePath {args} {
    set parsed [parseArgs set_false_path [pathSpec] $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    set path [readPath set_false_path $opts]
    if {$path eq ""} { return "" }
    set sides [sidesFrom $opts]
    if {[opt $opts reset_path 0]} { resetPaths $path $sides }
    if {![llength [dict get $path from]] && ![llength [dict get $path to]] && ![llength [dict get $path through]]} {
        finding EXC004 [here] "set_false_path has no -from, -through or -to, so it would cut every path in the design" \
            "Tools reject this or switch off timing completely. Name the paths."
        return ""
    }
    addException false $sides $path {}
    return ""
}

proc ::sdc::delayCommand {type args} {
    set cmd set_${type}_delay
    set spec [dict merge [pathSpec] {datapath_only flag ignore_clock_latency flag probe flag}]
    set parsed [parseArgs $cmd $spec $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    if {[llength $pos] != 1} {
        finding ARG001 [here] "$cmd: expected one delay value, got [llength $pos], constraint dropped"
        return ""
    }
    set value [numberArg $cmd [lindex $pos 0] "delay"]
    if {$value eq ""} { return "" }
    set path [readPath $cmd $opts]
    if {$path eq ""} { return "" }
    set only [opt $opts datapath_only 0]
    set side [expr {$type eq "max" ? "setup" : "hold"}]
    if {[opt $opts reset_path 0]} { resetPaths $path $side }
    addException $type $side $path [dict create value $value datapathOnly $only]
    return ""
}

proc ::sdc::cmdSetMulticyclePath {args} {
    set spec [dict merge [pathSpec] {start flag end flag}]
    set parsed [parseArgs set_multicycle_path $spec $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    set n [lindex $pos 0]
    if {[llength $pos] != 1 || ![string is integer -strict $n]} {
        finding ARG001 [here] "set_multicycle_path: expected one whole number of cycles, got \"[join $pos]\", constraint dropped"
        return ""
    }
    set path [readPath set_multicycle_path $opts]
    if {$path eq ""} { return "" }
    set s [opt $opts setup 0]
    set h [opt $opts hold 0]
    # With neither flag the number applies to setup and hold gets a multiplier of 0.
    set bare [expr {!$s && !$h}]
    set sides [sidesFrom $opts]
    if {[opt $opts reset_path 0]} { resetPaths $path $sides }
    set ref ""
    if {[opt $opts start 0]} { set ref start }
    if {[opt $opts end 0]} { set ref end }
    set setupRef [expr {$ref eq "" ? "end" : $ref}]
    set holdRef [expr {$ref eq "" ? "start" : $ref}]
    addException mcp $sides $path [dict create value [list $n 1] setupN $n holdM [expr {$bare ? 0 : $n}] \
        setupRef $setupRef holdRef $holdRef bare $bare]
    return ""
}

proc ::sdc::cmdResetPath {args} {
    set parsed [parseArgs reset_path [dict merge [pathSpec] {all flag}] $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    set path [readPath reset_path $opts]
    if {$path ne ""} { resetPaths $path [sidesFrom $opts] }
    return ""
}

proc ::sdc::cmdSetClockGroups {args} {
    variable S
    set spec {
        name value group multi asynchronous flag physically_exclusive flag logically_exclusive flag
        exclusive flag allow_paths flag comment value
    }
    set parsed [parseArgs set_clock_groups $spec $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    set kind ""
    foreach k {asynchronous physically_exclusive logically_exclusive exclusive} {
        if {[opt $opts $k 0]} { lappend kind $k }
    }
    if {[llength $kind] != 1} {
        finding ARG001 [here] "set_clock_groups: give exactly one of -asynchronous, -physically_exclusive or -logically_exclusive, constraint dropped"
        return ""
    }
    set groups {}
    set seen [dict create]
    set empty 0
    set raw [opt $opts group]
    foreach g $raw {
        set names {}
        foreach t [resolveObjects $g clock] {
            lassign [tokenParts $t] tk mode text
            if {$tk ne "clock"} {
                finding ARG001 [here] "set_clock_groups: [tokenLabel $t] is not a clock"
                continue
            }
            if {$mode eq "?"} { continue }
            if {[dict exists $seen $text] && [dict get $seen $text] != [llength $groups]} {
                finding GRP002 [here] "clock $text is in more than one -group of the same command" \
                    "The clock ends up asynchronous to itself or the command is rejected. Keep it in one group."
            }
            dict set seen $text [llength $groups]
            lappend names $text
        }
        if {[llength $names]} { lappend groups [lsort -unique $names] } else { incr empty }
    }
    if {[llength $groups] == 0} {
        finding QRY002 [here] "set_clock_groups: no -group resolved to a clock, constraint dropped"
        return ""
    }
    if {$empty} {
        finding QRY002 [here] "set_clock_groups: $empty of [llength $raw] groups resolved to no known clock" \
            "The clocks in that group stay synchronous to everything. If the tool derives them itself, list them in the inventory file."
    }
    if {[llength $groups] == 1 && [llength $raw] == 1} {
        set others [lmap c $S(clockOrder) { if {$c in [lindex $groups 0]} continue; set c }]
        finding GRP001 [here] \
            "set_clock_groups has one -group, which cuts {[join [lindex $groups 0] { }]} from every other clock in the design, including clocks added later" \
            [expr {[llength $others]
                ? "Clocks cut here right now: [join [lrange $others 0 7] {, }]. Name the other side with a second -group."
                : "Name the other side with a second -group."}]
    }
    if {[opt $opts allow_paths 0]} { return "" }
    lappend S(groups) [dict create kind $kind groups $groups loc [here] single [expr {[llength $raw] == 1}]]
    return ""
}

# ---- I/O delays ------------------------------------------------------------------------------------

proc ::sdc::ioDelayCommand {dir args} {
    variable S
    set cmd set_${dir}_delay
    set spec {
        clock value clock_fall flag level_sensitive flag rise flag fall flag max flag min flag
        add_delay flag network_latency_included flag source_latency_included flag reference_pin value
        comment value
    }
    set parsed [parseArgs $cmd $spec $args]
    if {$parsed eq ""} { return "" }
    lassign $parsed opts pos
    if {[llength $pos] < 2} {
        finding ARG001 [here] "$cmd: expected a delay value and a port list, constraint dropped"
        return ""
    }
    set value [numberArg $cmd [lindex $pos 0] "delay"]
    if {$value eq ""} { return "" }
    set ports [resolveObjects [join [lrange $pos 1 end]] {port pin}]
    if {![llength $ports]} {
        finding QRY002 [here] "$cmd: the port list is empty, constraint dropped"
        return ""
    }
    set clock ""
    if {[dict exists $opts clock]} {
        set c [resolveObjects [dict get $opts clock] clock]
        if {![llength $c]} {
            finding QRY002 [here] "$cmd: -clock resolved to nothing, constraint dropped"
            return ""
        }
        lassign [tokenParts [lindex $c 0]] - mode clock
        if {$mode eq "?"} { set clock "" }
    }
    set edge [expr {[opt $opts clock_fall 0] ? "fall" : "rise"}]
    set mm {}
    foreach m {max min} { if {[opt $opts $m 0]} { lappend mm $m } }
    if {![llength $mm]} { set mm {max min} }
    set loc [here]
    set hits {}
    foreach p $ports {
        set key [list $dir $p]
        set old [expr {[dict exists $S(iodelays) $key] ? [dict get $S(iodelays) $key] : {}}]
        set ref [list $clock $edge]
        if {![opt $opts add_delay 0]} {
            set keep {}
            foreach d $old {
                if {[dict get $d ref] eq $ref} { lappend keep $d } else { lappend hits [list $p $d] }
            }
            set old $keep
        }
        lappend old [dict create ref $ref value $value mm $mm loc $loc]
        dict set S(iodelays) $key $old
    }
    if {[llength $hits]} {
        lassign [lindex $hits 0] p d
        lassign [dict get $d ref] oc oe
        set n [llength [lsort -unique [lmap h $hits { lindex $h 0 }]]]
        finding IOD001 $loc \
            "$cmd without -add_delay removes the delay set at [locText [dict get $d loc]] against the $oe edge of $oc on [tokenLabel $p][expr {$n > 1 ? " and [expr {$n - 1}] more" : ""}]" \
            "Add -add_delay. Without it only the last clock edge is checked, which is how one half of a DDR interface goes untimed."
    }
    return ""
}

# ---- object to clock lookup ---------------------------------------------------------------------------

# Clocks that launch from (side from) or capture at (side to) an object. Empty when unknown.
proc ::sdc::objectClocks {tok side} {
    variable S
    lassign [tokenParts $tok] kind mode text
    if {$kind eq "clock"} { return [expr {$mode eq "?" ? {} : [list $text]}] }
    if {$mode ne ""} { return {} }
    if {[dict exists $S(invClocks) $kind $text]} { return [dict get $S(invClocks) $kind $text] }
    if {$kind eq "pin"} {
        set cell [string range $text 0 [string last / $text]-1]
        if {[dict exists $S(invClocks) cell $cell]} { return [dict get $S(invClocks) cell $cell] }
    }
    if {$kind eq "port"} {
        set key [list [expr {$side eq "from" ? "input" : "output"}] $tok]
        if {[dict exists $S(iodelays) $key]} {
            set out {}
            foreach d [dict get $S(iodelays) $key] {
                set c [lindex [dict get $d ref] 0]
                if {$c ne "" && $c ni $out} { lappend out $c }
            }
            return $out
        }
    }
    return {}
}

# Clocks of a whole endpoint list, or "" when any object is unknown.
proc ::sdc::endpointClocks {toks side} {
    set out [dict create]
    foreach t $toks {
        set c [objectClocks $t $side]
        if {![llength $c]} { return "" }
        foreach x $c { dict set out $x 1 }
    }
    return [dict keys $out]
}

# ---- path set containment -------------------------------------------------------------------------------

proc ::sdc::tokenInside {tok index side} {
    lassign $index exact clocks loose
    if {[dict exists $exact $tok]} { return 1 }
    lassign [tokenParts $tok] kind mode text
    if {$mode eq "?"} { return 0 }
    foreach l $loose {
        lassign $l lk lm lt literal size
        # The literal head of a pattern must match as is, which rejects most candidates cheaply.
        if {$lm eq "" && ![string equal -length $size $literal $text]} continue
        if {$lk eq $kind && [globContains $lt [expr {$lm eq "^"}] $text [expr {$mode eq "^"}]]} { return 1 }
        if {$lk eq "cell" && $kind eq "pin" && $mode eq ""
                && [globContains "$lt/*" [expr {$lm eq "^"}] $text 0]} { return 1 }
    }
    if {[dict size $clocks] && $kind ne "clock"} {
        set c [objectClocks $tok $side]
        if {[llength $c]} {
            foreach x $c { if {![dict exists $clocks $x]} { return 0 } }
            return 1
        }
    }
    return 0
}

proc ::sdc::endInside {inner outer side} {
    set oToks [dict get $outer $side]
    if {[dict get $outer ${side}Edge] ni [list both [dict get $inner ${side}Edge]]} { return 0 }
    if {![llength $oToks]} { return 1 }
    set iToks [dict get $inner $side]
    if {![llength $iToks]} { return 0 }
    set index [dict get $outer ${side}Index]
    foreach t $iToks { if {![tokenInside $t $index $side]} { return 0 } }
    return 1
}

# True when every path selected by inner is also selected by outer.
proc ::sdc::pathCovers {outer inner} {
    if {[dict get $outer edge] ni [list both [dict get $inner edge]]} { return 0 }
    if {![endInside $inner $outer from] || ![endInside $inner $outer to]} { return 0 }
    set it [dict get $inner through]
    set pos 0
    foreach o [dict get $outer through] {
        lassign $o oe ot
        set index [endpointIndex $ot]
        set found 0
        while {$pos < [llength $it] && !$found} {
            lassign [lindex $it $pos] ie toks
            incr pos
            if {$oe ni [list both $ie]} continue
            set found 1
            foreach t $toks { if {![tokenInside $t $index through]} { set found 0; break } }
        }
        if {!$found} { return 0 }
    }
    return 1
}

# Position of an exception in the fight for one side of a path. A multicycle without -setup or
# -hold gives way to one that names the side, when both are equally specific.
proc ::sdc::strength {e side} {
    set explicit [expr {[dict get $e type] ne "mcp" || ![dict get $e bare]}]
    return [list [dict get $e rank] $explicit [dict get $e seq]]
}

proc ::sdc::stronger {a b side} {
    foreach x [strength $a $side] y [strength $b $side] {
        if {$x != $y} { return [expr {$x > $y}] }
    }
    return 0
}

proc ::sdc::actsOn {e side} {
    if {$side in [dict get $e sides]} { return 1 }
    return 0
}

# Buckets exceptions by the names, or the literal head of the patterns, on their first usable
# endpoint. A path can only be covered by an exception found under its own name or a prefix.
proc ::sdc::buildIndex {} {
    variable S
    variable idx
    array unset idx
    array set idx { generic {} from {} to {} }
    foreach e $S(exceptions) {
        if {[dict get $e removed]} continue
        set id [dict get $e id]
        set placed 0
        foreach end {from to} {
            set toks [dict get $e $end]
            if {![llength $toks]} continue
            lassign [dict get $e ${end}Index] exact clocks loose
            if {[dict size $clocks]} continue
            set usable 1
            foreach l $loose { if {[lindex $l 1] ne "" || [lindex $l 4] == 0} { set usable 0; break } }
            if {!$usable} continue
            foreach t $toks { lappend idx($end,$t) $id }
            foreach l $loose {
                lappend idx($end/[lindex $l 3]) $id
                if {[lindex $l 4] ni $idx($end)} { lappend idx($end) [lindex $l 4] }
            }
            set placed 1
            break
        }
        if {!$placed} { lappend idx(generic) $id }
    }
}

proc ::sdc::candidates {path} {
    variable S
    variable idx
    set ids $idx(generic)
    foreach end {from to} {
        set t [lindex [dict get $path $end] 0]
        if {$t eq ""} continue
        if {[info exists idx($end,$t)]} { lappend ids {*}$idx($end,$t) }
        set text [lindex [tokenParts $t] 2]
        foreach size $idx($end) {
            set key $end/[string range $text 0 $size-1]
            if {[info exists idx($key)]} { lappend ids {*}$idx($key) }
        }
    }
    return [lmap i [lsort -integer -unique $ids] { lindex $S(exceptions) $i }]
}

# Strongest exception covering the path on one side, limited to the given types.
proc ::sdc::winner {path side types {skip -1}} {
    set best ""
    foreach e [candidates $path] {
        if {[dict get $e type] ni $types || [dict get $e id] == $skip || ![actsOn $e $side]} continue
        if {$best ne "" && ![stronger $e $best $side]} continue
        if {[pathCovers $e $path]} { set best $e }
    }
    return $best
}

proc ::sdc::makePath {from to {through {}} {base {}}} {
    set p [dict create from $from fromEdge both through $through to $to toEdge both edge both]
    foreach k {fromEdge toEdge edge} { if {[dict exists $base $k]} { dict set p $k [dict get $base $k] } }
    return $p
}

# The set_clock_groups command that cuts a clock pair, or "".
proc ::sdc::groupCut {a b} {
    variable S
    variable cutCache
    if {[info exists cutCache($a,$b)]} { return $cutCache($a,$b) }
    set hit ""
    if {$a ne $b} {
        foreach g $S(groups) {
            set ia -1
            set ib -1
            set i 0
            foreach names [dict get $g groups] {
                if {$a in $names} { set ia $i }
                if {$b in $names} { set ib $i }
                incr i
            }
            if {($ia >= 0 && $ib >= 0 && $ia != $ib) || ([dict get $g single] && $ia != $ib)} {
                set hit $g
                break
            }
        }
    }
    return [set cutCache($a,$b) $hit]
}

# State of one side of a clock pair, looking only at exceptions that cover the whole pair.
proc ::sdc::pairState {a b side} {
    set g [groupCut $a $b]
    if {$g ne ""} { return [dict create state group by $g] }
    set path [makePath [list [token clock "" $a]] [list [token clock "" $b]]]
    set w [winner $path $side {false max min}]
    if {$w ne ""} { return [dict create state [dict get $w type] by $w] }
    if {$side eq "hold"} {
        # -datapath_only on a max delay also removes the hold check.
        set m [winner $path setup {false max}]
        if {$m ne "" && [dict get $m type] eq "max" && [dict get $m datapathOnly]} {
            return [dict create state datapath by $m]
        }
    }
    return [dict create state timed by ""]
}

# Setup and hold requirement of a clock pair after multicycles, as rationals.
proc ::sdc::pairRequirement {a b} {
    set rel [relation $a $b]
    if {$rel eq ""} { return "" }
    set path [makePath [list [token clock "" $a]] [list [token clock "" $b]]]
    set s [winner $path setup mcp]
    set h [winner $path hold mcp]
    set n 1; set sr end; set m 0; set hr start
    if {$s ne ""} { set n [dict get $s setupN]; set sr [dict get $s setupRef] }
    if {$h ne ""} { set m [dict get $h holdM]; set hr [dict get $h holdRef] }
    set Ta [dict get $rel Ta]
    set Tb [dict get $rel Tb]
    set Ts [expr {$sr eq "start" ? $Ta : $Tb}]
    dict set rel setupReq [rAdd [dict get $rel setup] [rMul $Ts [list [expr {$n - 1}] 1]]]
    dict set rel holdReq [rAdd [dict get $rel hold] [holdShift $n $sr $m $hr $Ta $Tb]]
    dict set rel setupBy $s
    dict set rel holdBy $h
    return $rel
}

# ---- checks -----------------------------------------------------------------------------------------------

proc ::sdc::describe {e} {
    set name [dict get {false set_false_path max set_max_delay min set_min_delay mcp set_multicycle_path} [dict get $e type]]
    if {[dict exists $e value]} { append name " [rFmt [dict get $e value]]" }
    if {[dict get $e type] eq "mcp" && ![dict get $e bare]} {
        if {[llength [dict get $e sides]] == 1} { append name " -[dict get $e sides]" }
    }
    return "$name at [locText [dict get $e loc]]"
}

proc ::sdc::checkPendingClocks {} {
    variable S
    foreach p $S(pendingClocks) {
        lassign $p name loc re
        set later [clockNames $name $re]
        if {[llength $later]} {
            finding QRY003 $loc \
                "clock \"$name\" is used here but defined later, at [locText [clockField [lindex $later 0] loc]]" \
                "Constraint files run top to bottom. Move the clock definition above this line."
        } elseif {[dict exists $S(excluded) $name]} {
            finding QRY001 $loc "clock \"$name\" no longer exists, it was replaced at [locText [dict get $S(excluded) $name]]" \
                "Add -add to the later create_clock, or rename the reference."
        } else {
            set near [closest $name $S(clockOrder)]
            finding QRY001 $loc "no clock matches \"$name\"" \
                [expr {$near ne ""
                    ? "Did you mean $near?"
                    : "If the tool derives this clock itself, for example from an MMCM or PLL, list it in the inventory file."}]
        }
    }
}

proc ::sdc::closest {word words} {
    set best ""
    set bestD [expr {max(1, [string length $word] / 3) + 1}]
    foreach w $words {
        set d [editDistance [string tolower $word] [string tolower $w]]
        if {$d < $bestD} { set best $w; set bestD $d }
    }
    return $best
}

proc ::sdc::editDistance {a b} {
    set prev {}
    for {set j 0} {$j <= [string length $b]} {incr j} { lappend prev $j }
    set i 0
    foreach ca [split $a ""] {
        incr i
        set cur $i
        set j 0
        foreach cb [split $b ""] {
            incr j
            lappend cur [expr {min([lindex $prev $j] + 1, [lindex $cur end] + 1, [lindex $prev $j-1] + ($ca ne $cb))}]
        }
        set prev $cur
    }
    return [lindex $prev end]
}

proc ::sdc::timedBothSides {a b} {
    expr {[dict get [pairState $a $b setup] state] eq "timed"}
}

proc ::sdc::checkClockPairs {} {
    variable S
    set names $S(clockOrder)
    set byRoot [dict create]
    set unusable [dict create]
    set escaped [checkGroupEscapes]
    foreach a $names {
        foreach b $names {
            if {$a eq $b || [clockField $a root] eq [clockField $b root]} continue
            if {[lsearch -exact $names $a] > [lsearch -exact $names $b]} continue
            set ab [timedBothSides $a $b]
            set ba [timedBothSides $b $a]
            if {!$ab && !$ba} continue
            if {$ab != $ba} { checkOneDirection $a $b $ab; continue }
            if {[dict exists $escaped $a,$b] || [dict exists $escaped $b,$a]} continue
            set rel [relation $a $b]
            if {$rel eq ""} continue
            if {![dict get $rel expandable]} {
                set roots [lsort [list [clockField $a root] [clockField $b root]]]
                if {![dict exists $unusable $roots]} { reportNoCommonPeriod $a $b $rel }
                dict set unusable $roots 1
                continue
            }
            # A virtual clock usually stands for the far end of the same board clock.
            if {"virtual" in [list [clockField $a kind] [clockField $b kind]]
                    && [rCmp [rGcd [dict get $rel Ta] [dict get $rel Tb]] [rMin [dict get $rel Ta] [dict get $rel Tb]]] == 0} continue
            dict lappend byRoot [list [clockField $a root] [clockField $b root]] [list $a $b $rel]
        }
    }
    dict for {roots pairs} $byRoot {
        lassign [lindex $pairs 0] a b rel
        foreach p $pairs {
            if {[rCmp [dict get [lindex $p 2] setup] [dict get $rel setup]] < 0} { lassign $p a b rel }
        }
        set back [relation $b $a]
        set more [expr {[llength $pairs] > 1 ? " ([llength $pairs] clock pairs share these two roots, this is the tightest)" : ""}]
        finding CLK005 [clockField [lindex $roots 1] loc] \
            "clocks $a and $b come from different sources but are timed against each other: $a to $b gets [rFmt [dict get $rel setup]] $S(unit), $b to $a gets [rFmt [dict get $back setup]] $S(unit)$more" \
            "If they are asynchronous, use set_clock_groups -asynchronous and constrain the synchronisers. If they are phase locked, define one as a generated clock or waive this line."
    }
}

proc ::sdc::reportNoCommonPeriod {a b rel} {
    variable S
    set ratio [rDiv [dict get $rel Ta] [dict get $rel Tb]]
    lassign [set near [nearestFraction $ratio 10]] p q
    set loc [clockField $b loc]
    set tail "The edges only line up after [dict get $rel cycles] cycles and the tightest pair is [rFmt [dict get $rel setup]] $S(unit) apart"
    if {[relError $near $ratio] < 1.1e-3 && $p <= 10} {
        finding CLK004 $loc \
            "clocks $a ([rFmt [dict get $rel Ta]] $S(unit)) and $b ([rFmt [dict get $rel Tb]] $S(unit)) look like a $p to $q period ratio that was rounded. $tail" \
            "If one comes from the other, define it with create_generated_clock so the ratio is exact. If not, cut the pair with set_clock_groups -asynchronous."
    } else {
        finding CLK004 $loc \
            "clocks $a ([rFmt [dict get $rel Ta]] $S(unit)) and $b ([rFmt [dict get $rel Tb]] $S(unit)) are timed against each other. $tail" \
            "Tools stop expanding edges after about $S(maxCycles) cycles and pick an arbitrary pair, so the slack means nothing. Cut the pair with set_clock_groups -asynchronous."
    }
}

proc ::sdc::checkOneDirection {a b abTimed} {
    variable S
    if {$abTimed} { lassign [list $b $a] a b }
    set st [pairState $a $b setup]
    if {[dict get $st state] ne "false"} return
    set e [dict get $st by]
    finding EXC005 [dict get $e loc] "paths from $a to $b are cut, but paths from $b to $a are still timed" \
        "If the clocks are asynchronous, both directions are. Use set_clock_groups -asynchronous, or add the reverse set_false_path."
}

# Generated clocks do not inherit group membership from their master.
proc ::sdc::checkGroupEscapes {} {
    variable S
    set escaped [dict create]
    foreach g $S(groups) {
        if {[dict get $g single]} continue
        set all [concat {*}[dict get $g groups]]
        foreach d $S(clockOrder) {
            if {$d in $all} continue
            set own -1
            set via ""
            set c [clockMaster $d]
            set guard 0
            while {$c ne "" && [incr guard] < 100} {
                set i 0
                foreach names [dict get $g groups] {
                    if {$c in $names} { set own $i; set via $c }
                    incr i
                }
                if {$own >= 0} break
                set c [clockMaster $c]
            }
            if {$own < 0} continue
            set open {}
            set i 0
            foreach names [dict get $g groups] {
                if {$i != $own} {
                    foreach x $names {
                        if {[timedBothSides $d $x] || [timedBothSides $x $d]} { lappend open $x }
                    }
                }
                incr i
            }
            if {![llength $open]} continue
            foreach x $open { dict set escaped $d,$x 1 }
            finding GRP003 [dict get $g loc] \
                "generated clock $d comes from $via but is not in this group, so it is still timed against [join [lrange $open 0 3] {, }]" \
                "Write the group as \[get_clocks -include_generated_clocks $via\], or add $d by name."
        }
    }
    return $escaped
}

proc ::sdc::checkDeadExceptions {} {
    variable S
    foreach e $S(exceptions) {
        if {[dict get $e removed]} continue
        set killers {}
        set alive 0
        foreach side [dict get $e sides] {
            set k [killer $e $side]
            if {$k eq ""} { set alive 1 } else { lappend killers $k }
        }
        dict set S(dead) [dict get $e id] [expr {!$alive}]
        if {$alive} { checkRivals $e } else { reportDead $e [lindex $killers 0] }
    }
}

# True when nothing in the SDC precedence rules separates two exceptions on a side.
proc ::sdc::tied {a b side} {
    foreach x [lrange [strength $a $side] 0 1] y [lrange [strength $b $side] 0 1] {
        if {$x != $y} { return 0 }
    }
    return 1
}

proc ::sdc::checkRivals {e} {
    foreach k [candidates $e] {
        if {[dict get $k id] == [dict get $e id] || [sameEffect $e $k]} continue
        foreach side [dict get $e sides] {
            if {![actsOn $k $side] || ![tied $k $e $side] || ![pathCovers $k $e] || [pathCovers $e $k]} continue
            finding EXC006 [dict get $e loc] \
                "[describe $e] overlaps [describe $k], which is wider, equally specific and has a different value" \
                "Timing tools break this tie in different ways. Take these paths out of the wider line, or make this one more specific with a -from pin."
            return
        }
    }
}

# Names what overrides an exception on one side: {group g}, {beats k} or {same k}.
proc ::sdc::killer {e side} {
    set froms [endpointClocks [dict get $e from] from]
    set tos [endpointClocks [dict get $e to] to]
    if {[llength $froms] && [llength $tos]} {
        set g ""
        foreach a $froms {
            foreach b $tos {
                set g [groupCut $a $b]
                if {$g eq ""} break
            }
            if {$g eq ""} break
        }
        if {$g ne ""} { return [list group $g] }
    }
    set best ""
    foreach k [candidates $e] {
        if {[dict get $k id] == [dict get $e id] || ![actsOn $k $side]} continue
        # An earlier line still makes a narrower one redundant when both ask for the same thing.
        if {![stronger $k $e $side] && !([tied $k $e $side] && [sameEffect $k $e]
                && [pathCovers $k $e] && ![pathCovers $e $k])} continue
        if {$best ne "" && ![stronger $k $best $side]} continue
        if {![pathCovers $k $e]} continue
        # A tie with a wider exception is not a safe claim, checkRivals reports it.
        if {[tied $k $e $side] && ![sameEffect $k $e] && ![pathCovers $e $k]} continue
        set best $k
    }
    if {$best eq ""} { return "" }
    if {[dict get $best rank] > [dict get $e rank]} { return [list beats $best] }
    return [list same $best]
}

proc ::sdc::sameEffect {a b} {
    if {[dict get $a type] ne [dict get $b type]} { return 0 }
    foreach k {value setupRef holdRef} {
        if {[dict exists $a $k] && [dict get $a $k] ne [dict get $b $k]} { return 0 }
    }
    return 1
}

proc ::sdc::reportDead {e why} {
    lassign $why how by
    set loc [dict get $e loc]
    set what [lindex [describe $e] 0]
    if {$how eq "group"} {
        if {[dict get $e type] eq "false"} {
            finding EXC002 $loc "$what is redundant, set_clock_groups at [locText [dict get $by loc]] already cuts these clocks"
        } else {
            finding EXC001 $loc \
                "$what never applies: set_clock_groups at [locText [dict get $by loc]] cuts these clocks first and outranks every path exception" \
                "This is how CDC max delay limits vanish. Replace the clock group with set_max_delay on the synchroniser paths plus set_false_path on the rest, or drop this line."
        }
        return
    }
    if {[sameEffect $e $by]} {
        finding EXC002 $loc "$what is redundant, [describe $by] already covers the same paths with the same effect"
        return
    }
    if {$how eq "beats"} {
        set reason [expr {[dict get $e type] eq [dict get $by type]
            ? "names its endpoints more specifically" : "has higher priority"}]
        finding EXC001 $loc "$what never applies: [describe $by] covers every one of its paths and $reason" \
            "File order does not matter here. Narrow or remove the stronger exception, or delete this line."
        return
    }
    finding EXC003 $loc "$what is replaced by [describe $by], which selects the same paths with a different value" \
        "Nothing but file order and option spelling decides this one. Keep the line you mean."
}

# Clock pairs an exception can touch. Unknown ends give an empty name.
proc ::sdc::exceptionPairs {e} {
    variable S
    set froms [endpointClocks [dict get $e from] from]
    set tos [endpointClocks [dict get $e to] to]
    if {![llength $froms] && ![llength $tos]} { return {{"" ""}} }
    set known [lmap c $S(clockOrder) { if {[clockField $c period] eq ""} continue; set c }]
    if {![llength $froms]} {
        if {[llength [dict get $e from]]} { return [lmap t $tos { list "" $t }] }
        set froms $known
    }
    if {![llength $tos]} {
        if {[llength [dict get $e to]]} { return [lmap f $froms { list $f "" }] }
        set tos $known
    }
    set out {}
    foreach a $froms { foreach b $tos { lappend out [list $a $b] } }
    return $out
}

# Splits an exception into single endpoint paths so a hold exception written object by object
# is still matched against one setup exception that lists them all.
proc ::sdc::atoms {e} {
    set from [dict get $e from]
    set to [dict get $e to]
    if {max(1, [llength $from]) * max(1, [llength $to]) > 4096} {
        return [list [makePath $from $to [dict get $e through] $e]]
    }
    set out {}
    foreach f [expr {[llength $from] ? [lmap x $from { list $x }] : {{}}}] {
        foreach t [expr {[llength $to] ? [lmap x $to { list $x }] : {{}}}] {
            lappend out [makePath $f $t [dict get $e through] $e]
        }
    }
    return $out
}

proc ::sdc::checkMulticycles {} {
    variable S
    foreach e $S(exceptions) {
        if {[dict get $e type] ne "mcp" || [dict get $e removed] || [dict get $S(dead) [dict get $e id]]} continue
        if {"setup" in [dict get $e sides]} { checkSetupMulticycle $e } else { checkLoneHold $e }
    }
}

proc ::sdc::checkSetupMulticycle {e} {
    variable S
    set worst [dict create]
    foreach atom [atoms $e] {
        # A setup multicycle that loses to a max delay still moves the hold check.
        set w [winner $atom setup mcp]
        if {[dict get $w id] != [dict get $e id]} continue
        if {[winner $atom hold {false min}] ne ""} continue
        set h [winner $atom hold mcp]
        set m 0
        set hr start
        if {$h ne ""} { set m [dict get $h holdM]; set hr [dict get $h holdRef] }
        foreach pair [exceptionPairs [dict merge $e $atom]] {
            lassign [judgeHold $e $pair $m $hr] verdict amount
            if {$verdict eq "ok"} continue
            if {![dict exists $worst $verdict] || $amount > [dict get $worst $verdict amount]} {
                dict set worst $verdict [dict create amount $amount pair $pair atom $atom m $m hr $hr hold $h]
            }
        }
    }
    dict for {verdict w} $worst { reportMulticycle $e $verdict $w }
}

# Returns {ok|tight|race|nosetup amount}. Amounts are only used to pick the worst case.
proc ::sdc::judgeHold {e pair m holdRef} {
    lassign $pair a b
    set n [dict get $e setupN]
    set sref [dict get $e setupRef]
    if {$a eq "" || $b eq "" || [relation $a $b] eq ""} {
        if {$a ne "" && $b ne ""} { return ok }
        # Unknown clocks: count in cycles and assume one clock on both ends.
        if {$n < 1} { return [list nosetup 1] }
        set d [expr {$n - 1 - $m}]
        return [expr {$d > 0 ? [list tight $d] : $d < 0 ? [list race [expr {-$d}]] : "ok"}]
    }
    foreach side {setup hold} {
        if {[dict get [pairState $a $b $side] state] in {group false datapath}} { return ok }
    }
    set rel [relation $a $b]
    set Ts [expr {$sref eq "start" ? [dict get $rel Ta] : [dict get $rel Tb]}]
    set req [rAdd [dict get $rel setup] [rMul $Ts [list [expr {$n - 1}] 1]]]
    if {[rSign $req] <= 0} { return [list nosetup [rDouble [rMul $req {-1 1}]]] }
    set shift [holdShift $n $sref $m $holdRef [dict get $rel Ta] [dict get $rel Tb]]
    set sign [rSign $shift]
    if {$sign == 0} { return ok }
    return [list [expr {$sign > 0 ? "tight" : "race"}] [expr {abs([rDouble $shift])}]]
}

proc ::sdc::reportMulticycle {e verdict w} {
    variable S
    lassign [dict get $w pair] a b
    set n [dict get $e setupN]
    set sref [dict get $e setupRef]
    set m [dict get $w m]
    set hr [dict get $w hr]
    set known [expr {$a ne "" && $b ne ""}]
    set loc [dict get $e loc]
    set fix "Pair it with set_multicycle_path [expr {$n - 1}] -hold -$sref on the same paths."
    if {$known} {
        set rel [relation $a $b]
        set shift [holdShift $n $sref $m $hr [dict get $rel Ta] [dict get $rel Tb]]
        set hold [rAdd [dict get $rel hold] $shift]
        set Ts [expr {$sref eq "start" ? [dict get $rel Ta] : [dict get $rel Tb]}]
        set setup [rAdd [dict get $rel setup] [rMul $Ts [list [expr {$n - 1}] 1]]]
        set where "$a to $b"
    } else {
        set where [expr {[llength [dict get $e to]] ? "to [labelList [dict get $e to] 1]" : [llength [dict get $e from]] ? "from [labelList [dict get $e from] 1]" : "through [labelList [lindex [dict get $e through] 0 1] 1]"}]
    }
    set current [expr {[dict get $w hold] eq "" ? "no -hold multicycle covers it" : "the hold multiplier is $m counted in [dict get {start launch end capture} $hr] clock periods"}]
    switch -- $verdict {
        nosetup {
            finding MCP004 $loc \
                [expr {$known
                    ? "multiplier $n puts the capture edge at [rFmt $setup] $S(unit) after launch for $where"
                    : "multiplier $n puts the capture edge on or before the launch edge $where"}] \
                "A setup multiplier starts at 1, which is the normal single cycle check."
        }
        tight {
            finding MCP001 $loc \
                [expr {$known
                    ? "setup is relaxed to [rFmt $setup] $S(unit) for $where, but $current, so data must also stay stable for [rFmt $hold] $S(unit) (the default is [rFmt [dict get $rel hold]])"
                    : "setup is moved by [expr {$n - 1}] cycles $where, but $current, so hold is checked [expr {$n - 1 - $m}] cycles late"}] \
                "$fix Otherwise the tool pads these paths with delay cells or reports hold failures that are not real."
        }
        race {
            finding MCP002 $loc \
                [expr {$known
                    ? "for $where $current, which moves the hold check to [rFmt $hold] $S(unit) instead of [rFmt [dict get $rel hold]], so a real race passes timing"
                    : "$where setup moves by [expr {$n - 1}] cycles but hold moves back by $m, so a real race passes timing"}] \
                "$fix -hold counts in launch clock periods unless -end is given."
        }
    }
}

proc ::sdc::checkLoneHold {e} {
    variable S
    if {[dict get $e holdM] == 0} return
    foreach atom [atoms $e] {
        set w [winner $atom hold mcp]
        if {$w eq "" || [dict get $w id] != [dict get $e id]} continue
        if {[winner $atom hold {false min}] ne ""} continue
        if {[winner $atom setup mcp] ne ""} continue
        # A setup exception on part of these paths is judged from the setup side.
        set partial 0
        foreach o $S(exceptions) {
            if {[dict get $o type] eq "mcp" && ![dict get $o removed] && "setup" in [dict get $o sides]
                    && [pathCovers [dict merge $e $atom [dict create fromIndex [endpointIndex [dict get $atom from]] \
                        toIndex [endpointIndex [dict get $atom to]]]] $o]} { set partial 1; break }
        }
        if {$partial} continue
        finding MCP003 [dict get $e loc] \
            "hold moves by [dict get $e holdM] cycles but no setup multicycle covers the same paths, so the hold check sits before the launch edge" \
            "Check that both lines use the same -from and -to. If the setup line was deleted, delete this one too."
        return
    }
}

proc ::sdc::checkIoDelays {} {
    variable S
    set big [dict create]
    set half [dict create]
    dict for {key delays} $S(iodelays) {
        lassign $key dir port
        set sides [dict create]
        foreach d $delays {
            lassign [dict get $d ref] clock edge
            foreach m [dict get $d mm] { dict set sides [dict get $d ref] $m [dict get $d loc] }
            set T [clockField $clock period]
            if {$T ne "" && "max" in [dict get $d mm] && [rCmp [dict get $d value] $T] >= 0} {
                dict lappend big [list [dict get $d loc] $dir $clock [dict get $d value]] $port
            }
        }
        dict for {ref ms} $sides {
            if {[dict size $ms] == 1} {
                lassign $ms m loc
                dict lappend half [list $loc $dir $m] $port
            }
        }
    }
    dict for {k ports} $big {
        lassign $k loc dir clock value
        finding IOD002 $loc \
            "$dir delay [rFmt $value] $S(unit) on [labelList $ports] is at least the whole [rFmt [clockField $clock period]] $S(unit) period of $clock, so nothing is left inside the chip" \
            "Check the unit and the clock. If the capture edge is a later one, say so with set_multicycle_path."
    }
    dict for {k ports} $half {
        lassign $k loc dir m
        set other [dict get {max min min max} $m]
        set check [dict get {max hold min setup} $m]
        finding IOD003 $loc "$dir delay on [labelList $ports] has -$m but no -$other, so the $check check has no board delay to work with" \
            "Set both -max and -min."
    }
}

proc ::sdc::checkPortCoverage {} {
    variable S
    if {![dict size $S(invDirs)]} return
    set missing [dict create]
    dict for {p dir} $S(invDirs) {
        set tok [token port "" $p]
        if {[llength [clocksOnSource $tok]]} continue
        foreach d [expr {$dir eq "inout" ? {input output} : $dir}] {
            if {[dict exists $S(iodelays) [list $d $tok]]} continue
            set path [expr {$d eq "input" ? [makePath [list $tok] {}] : [makePath {} [list $tok]]}]
            if {[winner $path setup {false max}] ne ""} continue
            dict lappend missing $d $tok
        }
    }
    dict for {d toks} $missing {
        finding IOD004 [list [lindex $S(topFiles) 0] 1] \
            "[llength $toks] $d port[expr {[llength $toks] == 1 ? "" : "s"}] with no set_${d}_delay and no exception: [labelList $toks 6]" \
            "Unconstrained ports are left out of timing reports, not reported as failing."
    }
}

# ---- waivers -------------------------------------------------------------------------------------------------

# "# sdc-audit: allow CODE reason" covers the next command, or its own line when it follows code.
proc ::sdc::readWaivers {file text} {
    variable S
    set lines [split $text \n]
    set n [llength $lines]
    for {set i 0} {$i < $n} {incr i} {
        set line [lindex $lines $i]
        if {![regexp {^(.*)#\s*sdc-audit:\s*allow\s+([A-Z0-9,]+)\s*(.*)$} $line -> before codes reason]} continue
        set loc [list $file [expr {$i + 1}]]
        if {[string trim $reason] eq ""} {
            finding WVR001 $loc "waiver for $codes gives no reason, so it is ignored" "Write why after the code."
            continue
        }
        set first $i
        if {[string trim $before " \t;"] eq ""} {
            set first [expr {$i + 1}]
            while {$first < $n && [regexp {^\s*(#.*)?$} [lindex $lines $first]]} { incr first }
        }
        set last $first
        set cmd [lindex $lines $first]
        while {$last < $n - 1 && ([string match {*\\} [lindex $lines $last]] || ![info complete $cmd])} {
            incr last
            append cmd \n [lindex $lines $last]
        }
        foreach c [split $codes ,] {
            if {$c eq ""} continue
            lappend S(waivers) [dict create file $file from [expr {$first + 1}] to [expr {$last + 1}] \
                code $c reason $reason loc $loc used 0]
        }
    }
}

proc ::sdc::applyWaivers {} {
    variable S
    set kept {}
    set waived {}
    foreach f $S(findings) {
        set hit -1
        set i 0
        foreach w $S(waivers) {
            if {[dict get $w code] eq [dict get $f code] && [dict get $w file] eq [dict get $f file]
                    && [dict get $f line] >= [dict get $w from] && [dict get $f line] <= [dict get $w to]} {
                set hit $i
                break
            }
            incr i
        }
        if {$hit < 0 || [string match WVR* [dict get $f code]]} { lappend kept $f; continue }
        lset S(waivers) $hit [dict replace [lindex $S(waivers) $hit] used 1]
        lappend waived [dict replace $f reason [dict get [lindex $S(waivers) $hit] reason]]
    }
    set S(findings) $kept
    set S(waived) $waived
    foreach w $S(waivers) {
        if {![dict get $w used]} {
            finding WVR002 [dict get $w loc] "waiver for [dict get $w code] matches no finding" \
                "The problem is gone or the code is wrong. Delete the comment."
        }
    }
}

# ---- running constraint files --------------------------------------------------------------------------------------

proc ::sdc::cmdUnknown {args} {
    variable S
    variable IGNORED
    variable BLOCKED
    set name [string trimleft [lindex $args 0] :]
    if {$name in $IGNORED} { return "" }
    # An unbraced bus index such as data[3] or data[*] reaches Tcl as a command. Timing tools
    # hand the text back, so do the same.
    if {[llength $args] == 1 && [regexp {^(\*|\d+(:\d+)?)$} $name]} { return "\[$name\]" }
    if {$name in $BLOCKED} {
        finding TCL003 [here] "$name is not allowed in an audited constraint file, so it was skipped" \
            "Anything that depends on its result was not audited. Pass values with --define instead."
        return ""
    }
    if {$name ni $S(sawUnknown)} {
        lappend S(sawUnknown) $name
        finding TCL002 [here] "$name is not modelled, every call to it is skipped"
    }
    return ""
}

# Path helpers only. Nothing here touches the disk.
proc ::sdc::cmdFile {sub args} {
    if {$sub in {join dirname tail rootname extension split}} { return [file $sub {*}$args] }
    return [cmdUnknown file]
}

proc ::sdc::cmdSource {args} {
    variable S
    set path ""
    foreach a $args { if {![string match -* $a]} { set path $a } }
    set loc [here]
    set full [file normalize [file join [file dirname [lindex $loc 0]] $path]]
    if {![insideRoot $full]} {
        finding TCL003 $loc "source \"$path\" is outside the constraint directory, so it was skipped" \
            "Use --root to widen the allowed directory."
        set S(incomplete) 1
        return ""
    }
    if {$S(sourceDepth) >= 20} { error "source nested more than 20 levels deep" }
    incr S(sourceDepth)
    try { runFile $full } finally { incr S(sourceDepth) -1 }
    return ""
}

# Resolves links before comparing, so a link inside the root cannot point out of it.
proc ::sdc::realPath {path} { file dirname [file normalize [file join $path __leaf__]] }

proc ::sdc::insideRoot {path} {
    variable S
    set p [file split [realPath $path]]
    foreach r $S(roots) {
        set r [file split $r]
        if {[lrange $p 0 [llength $r]-1] eq $r} { return 1 }
    }
    return 0
}

proc ::sdc::cmdGetName {args} {
    set out {}
    foreach a $args {
        if {[string match -* $a]} continue
        foreach t $a { lappend out [expr {[tokenParts $t] eq "" ? $t : [lindex [tokenParts $t] 2]}] }
    }
    return [expr {[llength $out] == 1 ? [lindex $out 0] : $out}]
}

proc ::sdc::cmdGetProperty {args} {
    set pos {}
    foreach a $args { if {![regexp {^-[a-z]} $a]} { lappend pos $a } }
    set toks [lsearch -all -inline -glob [concat {*}$pos] %*]
    set key [string tolower [lindex [lsearch -all -inline -not -glob $pos %*] 0]]
    set name [cmdGetName $toks]
    if {$key in {name full_name}} { return $name }
    if {$key eq "period" && [clockField $name period] ne ""} { return [rDouble [clockField $name period]] }
    finding TCL002 [here] "property \"$key\" of $name is not known to the audit, an empty value was returned"
    return ""
}

proc ::sdc::buildChild {} {
    variable S
    set c [interp create -safe]
    set S(child) $c
    foreach cmd {vwait after update fileevent interp trace} { catch { interp hide $c $cmd } }
    foreach {name target} {
        create_clock cmdCreateClock
        create_generated_clock cmdCreateGeneratedClock
        get_clocks cmdGetClocks
        get_generated_clocks cmdGetClocks
        all_clocks cmdAllClocks
        all_registers cmdAllRegisters
        set_false_path cmdSetFalsePath
        set_multicycle_path cmdSetMulticyclePath
        reset_path cmdResetPath
        set_clock_groups cmdSetClockGroups
        source cmdSource
        file cmdFile
        unknown cmdUnknown
        get_object_name cmdGetName
        get_full_name cmdGetName
        get_name cmdGetName
        get_property cmdGetProperty
        get_attribute cmdGetProperty
    } { interp alias $c $name {} ::sdc::$target }
    foreach k {port pin cell net} { interp alias $c get_${k}s {} ::sdc::cmdGetObjects $k }
    foreach d {input output} {
        interp alias $c all_${d}s {} ::sdc::cmdAllPorts $d
        interp alias $c set_${d}_delay {} ::sdc::ioDelayCommand $d
    }
    foreach t {max min} { interp alias $c set_${t}_delay {} ::sdc::delayCommand $t }
    interp eval $c {
        proc puts {args} {}
        proc foreach_in_collection {var coll body} { uplevel 1 [list foreach $var $coll $body] }
        proc sizeof_collection {coll} { llength $coll }
        proc add_to_collection {args} {
            set out {}
            foreach a $args { if {$a ne "-unique"} { lappend out {*}$a } }
            return [lsort -unique $out]
        }
        proc append_to_collection {varName args} {
            upvar 1 $varName v
            if {![info exists v]} { set v {} }
            set v [add_to_collection $v {*}$args]
        }
        proc remove_from_collection {coll gone} {
            lmap x $coll { if {$x in $gone} continue; set x }
        }
        proc index_collection {coll i args} { lrange $coll $i [expr {[llength $args] ? [lindex $args 0] : $i}] }
        array set ::env {}
    }
    foreach {k v} $S(defines) {
        interp eval $c [list set ::$k $v]
        interp eval $c [list set ::env($k) $v]
    }
    return $c
}

proc ::sdc::runFile {path} {
    variable S
    if {[catch {
        set fh [open $path r]
        fconfigure $fh -encoding utf-8
        set text [read $fh]
        close $fh
    } msg]} { error "cannot read $path: $msg" }
    if {$path ni $S(files)} {
        lappend S(files) $path
        readWaivers $path $text
    }
    interp invokehidden $S(child) -global source -encoding utf-8 $path
}

proc ::sdc::runTopFile {path} {
    variable S
    interp limit $S(child) time -seconds [expr {[clock seconds] + $S(timeLimit)}] -granularity 1
    if {![catch { runFile $path } msg opts]} return
    set S(incomplete) 1
    set line 1
    # The innermost constraint file named in the trace is where the run stopped.
    foreach {- f l} [regexp -all -inline {\(file "([^"]*)" line (\d+)\)} [dict get $opts -errorinfo]] {
        set path $f
        set line $l
        break
    }
    finding TCL001 [list $path $line] "stopped: $msg" \
        "Everything after this line was not audited. Implementation tools stop here or skip the command. Missing variables can be passed with --define."
}

# ---- inventory -----------------------------------------------------------------------------------------------------------

# One object per line: port NAME ?input|output|inout?, pin|cell NAME ?CLOCK ...?, net NAME,
# clock NAME PERIOD ?RISE FALL? ?MASTER?.
proc ::sdc::loadInventory {path} {
    variable S
    set fh [open $path r]
    fconfigure $fh -encoding utf-8
    set n 0
    try {
        while {[gets $fh line] >= 0} {
            incr n
            set line [string trim $line]
            if {$line eq "" || [string index $line 0] eq "#"} continue
            set w [regexp -all -inline {\S+} $line]
            set rest [lassign $w kind name]
            if {$name eq ""} { error "$path:$n: expected a kind and a name" }
            switch -- $kind {
                port {
                    dict set S(inv) port $name 1
                    set dir [lindex $rest 0]
                    if {$dir ne ""} {
                        if {$dir ni {input output inout}} { error "$path:$n: port direction must be input, output or inout" }
                        dict set S(invDirs) $name $dir
                    }
                }
                pin - cell {
                    dict set S(inv) $kind $name 1
                    if {[llength $rest]} { dict set S(invClocks) $kind $name $rest }
                }
                net { dict set S(inv) net $name 1 }
                clock {
                    if {[catch { parseNumber [lindex $rest 0] } period] || [rSign $period] <= 0} {
                        error "$path:$n: clock needs a period greater than zero"
                    }
                    set rise {0 1}
                    set fall [rDiv $period {2 1}]
                    set master ""
                    if {[llength $rest] >= 3} {
                        set rise [parseNumber [lindex $rest 1]]
                        set fall [parseNumber [lindex $rest 2]]
                        set master [lindex $rest 3]
                    } elseif {[llength $rest] == 2} {
                        set master [lindex $rest 1]
                    }
                    if {![dict exists $S(clocks) $name]} { lappend S(clockOrder) $name }
                    dict set S(clocks) $name [dict create name $name kind external period $period rise $rise \
                        fall $fall sources {} master $master root $name spec "" loc [list $path $n]]
                }
                default { error "$path:$n: unknown kind \"$kind\"" }
            }
        }
    } finally { close $fh }
    set S(invKinds) [dict keys $S(inv)]
}

# ---- output ------------------------------------------------------------------------------------------------------------------

proc ::sdc::sortedFindings {} {
    variable S
    set order [dict create]
    foreach f $S(files) { dict set order $f [dict size $order] }
    set keyed [lmap f $S(findings) {
        set file [dict get $f file]
        list [expr {[dict exists $order $file] ? [dict get $order $file] : 9999}] [dict get $f line] [dict get $f code] $f
    }]
    return [lmap k [lsort -integer -index 0 [lsort -integer -index 1 [lsort -index 2 $keyed]]] { lindex $k 3 }]
}

proc ::sdc::tally {} {
    variable S
    set t [dict create error 0 warn 0 note 0]
    foreach f $S(findings) { dict incr t [dict get $f severity] }
    return $t
}

proc ::sdc::stateText {st side} {
    variable S
    set by [dict get $st by]
    switch -- [dict get $st state] {
        group    { return "cut by set_clock_groups at [locText [dict get $by loc]]" }
        false    { return "cut by [describe $by]" }
        datapath { return "cut by -datapath_only on [describe $by]" }
        max - min { return "[rFmt [dict get $by value]] $S(unit) from [describe $by]" }
    }
    return ""
}

proc ::sdc::matrixRows {} {
    variable S
    set rows {}
    foreach a $S(clockOrder) {
        foreach b $S(clockOrder) {
            set row [dict create launch $a capture $b]
            set req [pairRequirement $a $b]
            foreach side {setup hold} {
                set st [pairState $a $b $side]
                set text [stateText $st $side]
                set value ""
                if {$text eq ""} {
                    if {$req eq ""} {
                        set text "timed, period unknown"
                    } elseif {![dict get $req expandable]} {
                        set text "timed, no usable common period"
                    } else {
                        set value [rFmt [dict get $req ${side}Req]]
                        set text "$value $S(unit)"
                        set by [dict get $req ${side}By]
                        if {$by ne ""} { append text " with [describe $by]" }
                    }
                }
                dict set row $side $text
                dict set row ${side}State [dict get $st state]
                dict set row ${side}Value $value
            }
            lappend rows $row
        }
    }
    return $rows
}

proc ::sdc::printText {channel matrix} {
    variable S
    foreach f [sortedFindings] {
        puts $channel "[relativePath [dict get $f file]]:[dict get $f line]: [dict get $f severity] [dict get $f code] [dict get $f message]"
        if {[dict get $f fix] ne ""} { puts $channel "    [dict get $f fix]" }
    }
    if {$matrix} {
        puts $channel "\nClock pairs (launch to capture)"
        foreach r [matrixRows] {
            puts $channel "  [dict get $r launch] -> [dict get $r capture]"
            puts $channel "      setup  [dict get $r setup]"
            puts $channel "      hold   [dict get $r hold]"
        }
    }
    set t [tally]
    puts $channel "\n[llength $S(clockOrder)] clocks, [llength $S(exceptions)] exceptions, [llength $S(groups)] clock groups.\
        [dict get $t error] errors, [dict get $t warn] warnings, [dict get $t note] notes, [llength $S(waived)] waived."
    if {$S(unchecked) || $S(opaque)} {
        puts $channel "$S(unchecked) object names could not be checked without an inventory entry and $S(opaque) filtered queries were compared as text."
    }
    if {$S(incomplete)} { puts $channel "INCOMPLETE: part of the constraints was not audited." }
}

proc ::sdc::relativePath {path} {
    set here [file split [pwd]]
    set p [file split $path]
    if {[lrange $p 0 [llength $here]-1] eq $here && [llength $p] > [llength $here]} {
        return [file join {*}[lrange $p [llength $here] end]]
    }
    return $path
}

proc ::sdc::jsonString {s} {
    set out ""
    foreach ch [split $s ""] {
        scan $ch %c code
        switch -- $ch {
            \" { append out {\"} }
            \\ { append out {\\} }
            \n { append out {\n} }
            \t { append out {\t} }
            default {
                if {$code < 32 || $code > 126} {
                    if {$code > 0xFFFF} {
                        set v [expr {$code - 0x10000}]
                        append out [format {\u%04x\u%04x} [expr {0xD800 + ($v >> 10)}] [expr {0xDC00 + ($v & 0x3FF)}]]
                    } else {
                        append out [format {\u%04x} $code]
                    }
                } else { append out $ch }
            }
        }
    }
    return "\"$out\""
}

proc ::sdc::jsonFinding {f} {
    set parts {}
    foreach k {code severity file line message fix reason} {
        if {![dict exists $f $k]} continue
        set v [dict get $f $k]
        if {$k eq "file"} { set v [relativePath $v] }
        lappend parts "[jsonString $k]: [expr {$k eq "line" ? $v : [jsonString $v]}]"
    }
    return "{[join $parts {, }]}"
}

proc ::sdc::printJson {channel matrix} {
    variable S
    variable VERSION
    set t [tally]
    set parts {}
    lappend parts "\"version\": [jsonString $VERSION]"
    lappend parts "\"complete\": [expr {$S(incomplete) ? "false" : "true"}]"
    lappend parts "\"summary\": {\"error\": [dict get $t error], \"warn\": [dict get $t warn], \"note\": [dict get $t note], \"waived\": [llength $S(waived)]}"
    foreach {k list} [list findings [sortedFindings] waived $S(waived)] {
        lappend parts "\"$k\": \[[join [lmap f $list { jsonFinding $f }] ",\n    "]\]"
    }
    if {$matrix} {
        set rows [lmap r [matrixRows] {
            set kv {}
            dict for {k v} $r { lappend kv "[jsonString $k]: [jsonString $v]" }
            set _ "{[join $kv {, }]}"
        }]
        lappend parts "\"clockPairs\": \[[join $rows ",\n    "]\]"
    }
    puts $channel "{\n  [join $parts ",\n  "]\n}"
}

# ---- entry points --------------------------------------------------------------------------------------------------------------

# Audits the files in order and leaves the result in ::sdc::S.
proc ::sdc::audit {files {settings {}}} {
    variable S
    reset
    foreach {k v} $settings { if {$k ne "inventory"} { set S($k) $v } }
    set files [lmap f $files { file normalize $f }]
    set S(topFiles) $files
    set S(waived) {}
    set S(dead) [dict create]
    set S(roots) [lmap r [concat $S(roots) [lmap f $files { file dirname $f }]] { realPath $r }]
    if {[dict exists $settings inventory] && [dict get $settings inventory] ne ""} {
        loadInventory [dict get $settings inventory]
    }
    buildChild
    foreach f $files { runTopFile $f }
    foreach c $S(clockOrder) { resolveGenerated $c }
    buildIndex
    checkPendingClocks
    checkClockPairs
    checkDeadExceptions
    checkMulticycles
    checkIoDelays
    checkPortCoverage
    applyWaivers
    interp delete $S(child)
    return [sortedFindings]
}

proc ::sdc::usage {} {
    return {usage: tclsh SdcTimingExceptionAuditor.tcl ?options? file.sdc ?file.xdc ...?

  --inventory FILE     ports, pins, cells and derived clocks of the design
  --define NAME=VALUE  variable to set before the files run, also visible as $env(NAME)
  --root DIR           extra directory that source may read from
  --format text|json   output format, default text
  --matrix             print setup and hold requirement of every clock pair
  --fail-on LEVEL      error, warn, note or none, default error
  --max-cycles N       longest usable common period in clock cycles, default 1000
  --time-limit SECONDS stop a constraint file that runs longer, default 10
  --unit NAME          time unit used in messages, default ns

Exit codes: 0 clean, 1 findings at or above --fail-on, 2 audit incomplete, 64 usage error,
70 internal error}
}

proc ::sdc::main {argv} {
    variable S
    variable RANK
    set settings [dict create defines {} roots {}]
    set format text
    set matrix 0
    set failOn error
    set files {}
    set bad ""
    for {set i 0} {$i < [llength $argv]} {incr i} {
        set a [lindex $argv $i]
        if {$a in {-h --help}} { puts [usage]; return 0 }
        if {$a eq "--matrix"} { set matrix 1; continue }
        if {![string match --* $a]} { lappend files $a; continue }
        if {$a ni {--inventory --define --root --format --fail-on --max-cycles --time-limit --unit}} {
            set bad "unknown option $a"
            break
        }
        if {[incr i] >= [llength $argv]} { set bad "$a needs a value"; break }
        set v [lindex $argv $i]
        switch -- $a {
            --inventory { dict set settings inventory $v }
            --root      { dict lappend settings roots $v }
            --unit      { dict set settings unit $v }
            --define {
                if {![regexp {^([A-Za-z_]\w*)=(.*)$} $v -> name value]} { set bad "--define needs NAME=VALUE"; break }
                dict lappend settings defines $name $value
            }
            --format {
                if {$v ni {text json}} { set bad "--format must be text or json"; break }
                set format $v
            }
            --fail-on {
                if {$v ni {error warn note none}} { set bad "--fail-on must be error, warn, note or none"; break }
                set failOn $v
            }
            --max-cycles - --time-limit {
                if {![string is integer -strict $v] || $v < 1} { set bad "$a needs a positive whole number"; break }
                dict set settings [dict get {--max-cycles maxCycles --time-limit timeLimit} $a] $v
            }
        }
    }
    if {$bad eq "" && ![llength $files]} { set bad "no constraint file given" }
    if {$bad eq ""} {
        foreach f $files { if {![file isfile $f] || ![file readable $f]} { set bad "cannot read $f"; break } }
    }
    if {$bad ne ""} {
        puts stderr "error: $bad\n\n[usage]"
        return 64
    }
    if {[catch { audit $files $settings } msg opts]} {
        if {[dict exists $settings inventory] && [string match "[dict get $settings inventory]:*" $msg]
                || [string match "couldn't open*" $msg]} {
            puts stderr "error: $msg"
            return 64
        }
        puts stderr "internal error: $msg\n[dict get $opts -errorinfo]"
        return 70
    }
    if {$format eq "json"} { printJson stdout $matrix } else { printText stdout $matrix }
    if {$S(incomplete)} { return 2 }
    if {$failOn eq "none"} { return 0 }
    foreach f $S(findings) {
        if {[dict get $RANK [dict get $f severity]] >= [dict get $RANK $failOn]} { return 1 }
    }
    return 0
}

if {[info exists ::argv0] && [file normalize $::argv0] eq [file normalize [info script]]} {
    exit [::sdc::main $::argv]
}
