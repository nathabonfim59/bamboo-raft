// Package computeruse is the guest's computer-use MCP server,
// `bbraft-guest mcp computer`: a Model Context Protocol server over stdio
// (JSON-RPC 2.0, one message per line) that lets an agent harness see and
// drive the sandbox's desktop.
//
// It runs as the user who started it (the harness), never as root, and holds
// no credential. It talks to the X display named by DISPLAY (default :0)
// through the desktop's own tools, always as argv and never through a shell:
// ffmpeg (x11grab) for screenshots, xdotool for the pointer and the keyboard,
// wmctrl for windows and xclip for the clipboard. Every child has a timeout
// and is killed with its process group; apps it launches are detached and
// outlive the call.
//
// Coordinates: a screenshot is scaled so that its long side is at most
// [MaxShotSide] pixels, and every coordinate a tool takes or returns is in
// that screenshot's space. The mapping to the screen uses pixel centers, so a
// screenshot coordinate sent to the screen and read back is the same
// coordinate.
//
// Desktop on demand: when a tool needs the display and it is not up, the
// server asks the guest agent to start it (POST /local/desktop on the agent's
// unix socket, answered by the agent itself) and waits for the X socket.
//
// Browser tools speak the Chrome DevTools Protocol to Chromium on guest
// loopback (127.0.0.1:9222). When nothing listens there the server starts the
// desktop's Chromium with that debugging port and a profile under the user's
// home. It connects only to a loopback WebSocket URL that the local /json
// endpoint returned, through a small RFC 6455 client of its own.
package computeruse
