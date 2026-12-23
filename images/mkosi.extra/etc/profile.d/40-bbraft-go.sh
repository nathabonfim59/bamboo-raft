# shellcheck shell=bash
# Go toolchain pinned by images/pins.sh; installed at /usr/local/go.
export PATH="/usr/local/go/bin:$PATH"
# Use the image's toolchain, never download another one at test time. A value
# that is set stays, also an empty one; 30-bbraft-env.sh has to run before, so
# that the sandbox environment's counts as set in every login shell.
export GOTOOLCHAIN="${GOTOOLCHAIN-local}"
