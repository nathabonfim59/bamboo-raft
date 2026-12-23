# shellcheck shell=sh
# The desktop's display. Setting the variable starts nothing: the desktop runs
# only after the platform's desktop route (or the computer-use server) starts
# bbraft-desktop.service. Upstream examples use DISPLAY=:0.
DISPLAY=${DISPLAY:-:0}
export DISPLAY
