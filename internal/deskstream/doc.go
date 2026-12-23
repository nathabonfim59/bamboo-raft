// Package deskstream streams the guest desktop (display :0) as H.264 over a
// WebSocket and applies the viewer's keyboard and mouse input to it.
//
// It is what `bbraft-guest desktop stream` runs as the sandbox user, started
// and stopped with the desktop unit. It listens on guest loopback only
// (127.0.0.1:6082) and serves exactly two paths: the WebSocket at
// /__bbraft/stream and a JSON health document at /__bbraft/stream/health.
// The platform's edge authenticates the viewer and checks its Origin before
// it forwards anything here; the streamer itself trusts only loopback.
//
// The parts:
//
//   - Encoder: one ffmpeg child (x11grab into libx264, baseline, constant
//     bitrate, FLV on its stdout), started from an argument vector in its own
//     process group and killed with its context. ReadFLV cuts its output into
//     access units by the FLV tag sizes (no timing guess) and turns them into
//     Annex-B with SPS and PPS in front of every keyframe.
//   - Hub: one encode shared by up to MaxViewers viewers. A keyframe request
//     restarts the encoder (at most once a second); the bitrate and frame
//     rate change on the same restart. The encoder stops a grace period
//     after the last viewer leaves.
//   - Viewer: its own queue and the backlog rule: when the time the frames
//     wait (in the streamer and, from the viewer's acks, on the path) passes
//     MaxBacklog, everything queued is dropped, and the viewer resumes at the
//     next keyframe once the path has drained.
//   - Input: JSON text messages, size and rate capped, keys from a fixed
//     allow-list, coordinates clamped, applied through an in-process X11
//     XTEST client (no child process, no shell).
//
// The wire protocol is docs/desktop-stream.md.
package deskstream
