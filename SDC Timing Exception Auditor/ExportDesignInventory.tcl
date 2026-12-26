# Writes the inventory file read by SdcTimingExceptionAuditor.tcl.
# Source this in OpenSTA or OpenROAD after the design is linked and read_sdc has run.
# Set ::env(SDC_INVENTORY) to choose the output path, the default is inventory.txt.

namespace eval ::sdcInventory {
    proc clockNames {pin} {
        set names {}
        if {[catch { get_property $pin clocks } clocks]} { return "" }
        foreach c $clocks { lappend names [get_full_name $c] }
        return [join [lsort -unique $names]]
    }

    proc export {path} {
        set registerClocks [dict create]
        foreach pin [all_registers -clock_pins] {
            set name [get_full_name $pin]
            dict set registerClocks [string range $name 0 [string last / $name]-1] [clockNames $pin]
        }
        set fh [open $path w]
        set count 0
        foreach p [get_ports *] {
            set dir [get_property $p direction]
            if {$dir eq "bidirect"} { set dir inout }
            if {$dir ni {input output inout}} { set dir "" }
            puts $fh [string trimright "port [get_full_name $p] $dir"]
            incr count
        }
        foreach c [get_cells -hierarchical *] {
            set name [get_full_name $c]
            set clocks [expr {[dict exists $registerClocks $name] ? [dict get $registerClocks $name] : ""}]
            puts $fh [string trimright "cell $name $clocks"]
            incr count
            foreach p [get_pins -of_objects $c] {
                puts $fh "pin [get_full_name $p]"
                incr count
            }
        }
        foreach n [get_nets -hierarchical *] { puts $fh "net [get_full_name $n]"; incr count }
        close $fh
        puts "wrote $count objects to $path"
    }
}

::sdcInventory::export [expr {[info exists ::env(SDC_INVENTORY)] ? $::env(SDC_INVENTORY) : "inventory.txt"}]
