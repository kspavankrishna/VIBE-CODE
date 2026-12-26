# A constraint file that every timing tool loads without an error.
# Run: tclsh SdcTimingExceptionAuditor.tcl --matrix ExampleSoc.sdc

set core_period 8.0

create_clock -name core -period $core_period [get_ports clk_core]
create_clock -name pix  -period 2.667 [get_ports clk_pix]
create_clock -name spi  -period 40.0 [get_ports spi_sck]
create_clock -name jtag -period 100.0 [get_ports tck]
create_generated_clock -name core_div2 -source [get_ports clk_core] -divide_by 2 [get_pins u_div/q_reg/Q]

# Slow register bank, written every third cycle.
set_multicycle_path 3 -setup -from [get_clocks core] -to [get_pins u_cfg/bank*/D]

# Slow to fast crossing. The hold line looks right and is not.
set_multicycle_path 2 -setup -from [get_clocks core_div2] -to [get_clocks core]
set_multicycle_path 1 -hold  -from [get_clocks core_div2] -to [get_clocks core]

# Limit on the gray coded FIFO pointer, then a clock group that removes it.
set_max_delay 8.0 -from [get_clocks spi] -to [get_clocks core]
set_clock_groups -asynchronous -group [get_clocks core] -group [get_clocks spi]

# sdc-audit: allow GRP001 the debug clock is asynchronous to everything by design
set_clock_groups -asynchronous -group [get_clocks jtag]

# DDR output, second line forgets -add_delay.
set_output_delay -clock pix -max 0.4 [get_ports {lane[*]}]
set_output_delay -clock pix -min -0.3 [get_ports {lane[*]}]
set_output_delay -clock pix -clock_fall -max 0.4 [get_ports {lane[*]}]
set_output_delay -clock pix -clock_fall -min -0.3 [get_ports {lane[*]}]
