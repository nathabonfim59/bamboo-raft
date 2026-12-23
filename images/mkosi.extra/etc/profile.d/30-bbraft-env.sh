# shellcheck shell=sh
# The sandbox environment (variables set for this sandbox) for login shells.
# The guest agent writes env.sh: one line per variable, its value between
# single quotes, which sets the variable only if it is not set yet. Commands
# and SSH sessions already have them, so a value given with a command stays.
#
# Every command the agent runs is a login shell and pays for this. Measured per
# bash start: nothing without a set, 0.2 ms with 20 small variables, and 30 to
# 40 ms with the largest set allowed (1024 variables, 1 MiB).
#
# `command` matters: a plain `.` that fails ends a POSIX shell, and the file
# can be replaced between the test and the read.
if [ -r /run/bbraft/env/current/env.sh ]; then
	# shellcheck source=/dev/null
	command . /run/bbraft/env/current/env.sh 2>/dev/null || :
fi
