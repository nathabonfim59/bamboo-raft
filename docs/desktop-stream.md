# Desktop stream

The guest streams its desktop (display `:0`) as H.264 over a WebSocket, and
takes keyboard and mouse input back on the same socket. The browser decodes
it with WebCodecs. This page is the wire protocol between the streamer in the
guest and a viewer; the viewer page, its fallback to noVNC and the checks the
edge makes are in [edge.md](edge.md#desktop-stream).

## The streamer

`bbraft-guest desktop stream` (package `internal/deskstream`) runs as the
sandbox user from `bbraft-desktop-stream.service`. The desktop unit
`Wants=` it and it `BindsTo=` the desktop, so it starts and stops with the
desktop ([guest-image.md](guest-image.md)).

| | |
|---|---|
| Address | `127.0.0.1:6082`, guest loopback only (it refuses any address that is not a loopback IP) |
| WebSocket | `GET /__bbraft/stream` |
| Health | `GET /__bbraft/stream/health` (JSON) |
| Anything else | 404 |

The streamer trusts only loopback. It checks no cookie, ticket or `Origin`:
the platform's edge authenticates the viewer and checks its `Origin` before
it forwards anything to this port.

Flags, each with its `BBRAFT_*` variable: `-desktop.stream-addr`
(`BBRAFT_DESKTOP_STREAM_ADDR`, default `127.0.0.1:6082`), `-desktop.display`
(`BBRAFT_DESKTOP_DISPLAY`, default `:0`), `-desktop.ffmpeg`
(`BBRAFT_DESKTOP_FFMPEG`, default `ffmpeg`).

### Encoder

One ffmpeg child encodes for every viewer: `x11grab` of the display at its
native size into libx264 `ultrafast`, `zerolatency`, baseline profile,
constant bitrate (`nal-hrd=cbr`, `-b:v` = `-minrate` = `-maxrate`, a buffer
of half a second), an access unit delimiter in every frame (`aud=1`), a GOP
of 2 seconds, no B-frames, the cursor drawn in the picture. It is started
from an argument vector (never a shell) in its own process group, which is
killed when the encode stops.

ffmpeg writes FLV to its stdout. Every FLV tag is one encoder packet, so the
streamer cuts access units by the tag sizes: no timing guess and no wait for
the next frame. It turns each into Annex-B (4-byte start codes) and puts the
SPS and PPS after the delimiter of every keyframe, so a viewer can start at
any keyframe.

The encoder starts with the first viewer and stops 10 seconds after the last
one leaves (a page reload keeps it).

**Keyframes on demand.** x264 in a pipe cannot be asked for a keyframe or a
new bitrate. A keyframe request restarts the encoder, whose first frame is a
keyframe: at once, or, within 1 second of the last start, when that second
has passed, unless the GOP's own keyframe comes first. Requests from all
viewers coalesce; the bitrate and frame rate change on the same restart. The
time from the request to the first keyframe is reported as `restartMs` in the
stats and the health document; the m6-stream stage records it on a real
desktop.

### Caps

| machine | fps | bitrate |
|---|---|---|
| 2 vCPUs or fewer | 30 | 5000 kbit/s |
| more than 2 vCPUs | 60 | 8000 kbit/s |

The rule comes from the M6 measurements: one 1080p encode costs about a third
of a core at 30 fps and three quarters at 60 fps. The vCPU count is the CPUs
the streamer may run on (`runtime.NumCPU`). The size is always the screen's
(1920x1080 on the image).

A viewer may ask for a lower rate with `?fps=N` (N a positive integer; over
the cap it is the cap). The encode runs at the highest rate any viewer asked
for. A missing `fps` is the cap; `fps=0`, a negative or non-numeric value or
two `fps` parameters are refused with HTTP 400. Other query parameters are
ignored.

### Viewers

Up to **4** viewers share one encode. A fifth is refused with HTTP 503 before
the upgrade, as is a viewer while the display is not up yet (the desktop is
still starting). A new viewer starts at a keyframe: its join asks for one.

## Frames (streamer to viewer, binary)

Every binary message is one access unit with a 16-byte header, big-endian:

| bytes | field | |
|---|---|---|
| 0 | version | `1` |
| 1 | flags | bit 0: keyframe (IDR, with SPS and PPS); bit 1: discontinuity (frames were dropped for this viewer before this one); other bits 0 |
| 2-3 | reserved | `0` |
| 4-7 | seq | frame number, one counter for the encode (a viewer sees gaps where it dropped), wraps at 2^32 |
| 8-15 | ts | microseconds since the Unix epoch, guest clock, when the streamer read the frame from the encoder |

The rest is one Annex-B access unit: an access unit delimiter first, then (on
a keyframe) SPS and PPS, then the slices. It fits WebCodecs
`VideoDecoder.configure({codec, optimizeForLatency: true})` with
`EncodedVideoChunk({type: key ? "key" : "delta", timestamp: ts, data})`: the
Annex-B format, which is the default when the config has no `description`.

## Streamer to viewer, text

Every text message is one JSON object with a `t` member.

```json
{"t":"config","codec":"avc1.42c028","width":1920,"height":1080,"fps":30,"kbps":5000}
```

Comes before the first keyframe a viewer gets, and again before a keyframe
whenever one of these values changed (a new encode). The viewer configures
(or reconfigures) its decoder with `codec`.

```json
{"t":"stats","queueMs":12,"unsentBytes":0,"rttMs":24,"drops":0,"droppedFrames":0,"kbps":5000,"targetKbps":5000,"sentKbps":4950,"fps":30,"viewers":1,"restartMs":180}
```

Once a second. Numbers only:

| field | |
|---|---|
| `queueMs` | the viewer's backlog now (see Backlog), ms |
| `unsentBytes` | bytes in the viewer's socket the kernel has not sent yet |
| `rttMs` | the last round trip from a frame to its ack, ms (0 before an ack) |
| `drops` | how many times the queue was dropped for this viewer |
| `droppedFrames` | frames this viewer did not get |
| `kbps`, `fps` | the running encode |
| `targetKbps` | the bitrate this viewer's path can take, by the backlog rule |
| `sentKbps` | what was written to this viewer over the last 2 s |
| `viewers` | viewers of the encode |
| `restartMs` | the last keyframe request's cost: request to keyframe out, ms |

```json
{"t":"pong","id":7}
```

The answer to a ping.

## Viewer to streamer

Text messages only, each one JSON object of at most **256 bytes**; at most
**200 frames a second** (messages, pings and pongs alike, a burst of 200).
Every member is listed below; an unknown member, a member of another type, a
missing required member, a duplicate member or a value of the wrong JSON type
closes the socket.

| message | members | |
|---|---|---|
| `{"t":"ack","seq":N}` | `seq` (uint32) | cumulative: every frame up to `seq` arrived. Send one at most every 33-40 ms, for the newest frame. An ack for a frame not sent closes the socket. |
| `{"t":"keyframe"}` | | ask for a keyframe (the decoder failed) |
| `{"t":"ping","id":N}` | `id` (uint32) | answered with a pong (after every message sent before it) |
| `{"t":"move","x":X,"y":Y}` | `x`, `y` (integers) | move the pointer; screen pixels, **clamped** to the screen |
| `{"t":"button","button":B,"down":D}` | `button` 1, 2 or 3 (left, middle, right), `down` (bool) | press or release |
| `{"t":"wheel","dx":X,"dy":Y}` | `dx`, `dy` optional, each -10..10 | scroll steps; `dy` > 0 is down, `dx` > 0 is right |
| `{"t":"key","key":"Return","down":true}` | `key` (a name from the allow-list), `down` (bool) | press or release a key |
| `{"t":"text","text":"héllo"}` | `text`, 1-64 bytes | type the characters |

**Keys.** The key names are X keysym names, exactly these:

- letters `a`-`z`, `A`-`Z`, digits `0`-`9`;
- `space`, `exclam`, `quotedbl`, `numbersign`, `dollar`, `percent`,
  `ampersand`, `apostrophe`, `parenleft`, `parenright`, `asterisk`, `plus`,
  `comma`, `minus`, `period`, `slash`, `colon`, `semicolon`, `less`,
  `equal`, `greater`, `question`, `at`, `bracketleft`, `backslash`,
  `bracketright`, `asciicircum`, `underscore`, `grave`, `braceleft`, `bar`,
  `braceright`, `asciitilde`;
- `BackSpace`, `Tab`, `Return`, `Escape`, `Delete`, `Insert`, `Home`, `End`,
  `Page_Up`, `Page_Down`, `Prior`, `Next`, `Left`, `Up`, `Right`, `Down`,
  `Print`, `Pause`, `Scroll_Lock`, `Num_Lock`, `Menu`, `F1`-`F24`;
- `Shift_L`, `Shift_R`, `Control_L`, `Control_R`, `Alt_L`, `Alt_R`,
  `Meta_L`, `Meta_R`, `Super_L`, `Super_R`, `Caps_Lock`.

A viewer holds at most 16 keys down at once. Everything a viewer holds is
released when it leaves.

**Text.** Valid UTF-8 of printable characters and the plain space: no C0 or
C1 control character (so no newline, tab or escape), no DEL, no format or
other non-printable character (such as U+202E). A character outside the
keymap is bound for the moment to a free keycode. There is no clipboard.

Input goes to the display through XTEST, from inside the streamer (an X11
client in Go): no child process and no shell per event.

## Close codes

| code | when |
|---|---|
| 1000 | the viewer closed |
| 1001 | the streamer is stopping, or a write to the viewer failed or stalled 10 s |
| 1002 | protocol error: an unmasked frame, reserved bits, a bad control frame, a continuation without a message (fragmented text messages are accepted within the 256 bytes) |
| 1003 | a binary message from the viewer |
| 1009 | a message over 256 bytes (checked before it is read) |
| 1011 | the encoder failed 3 times in a row |
| 4400 | malformed JSON, an unknown type, or a missing, extra or duplicate member |
| 4403 | a key name with a character outside `A-Z a-z 0-9 _` (or over 16 bytes), or a name not in the allow-list |
| 4404 | text empty, over 64 bytes, not UTF-8, or with a control or non-printable character |
| 4405 | a value out of range: button, wheel steps, more than 16 keys held, an ack ahead of the frames sent |
| 4429 | over 200 frames a second |

The close frame's reason names the check, in English, without the offending
value.

## Backlog

Over a lossy link frames queue behind TCP retransmits; a stream that never
drops them lags by seconds. The streamer bounds the backlog in **time**, per
viewer:

- The viewer's socket has `TCP_NOTSENT_LOWAT` at 16 KiB, so frames the path
  cannot take wait in the streamer's own per-viewer queue, where they are
  measured.
- Between the streamer and the browser are the guest's port forward, the node
  link and the edge, whose buffers can hide seconds of queue. The viewer's
  acks show it: the oldest unacked frame, minus the smallest round trip of
  the last 10 s, is time spent queued on the path.
- **Backlog** = the age of the oldest frame waiting in the streamer (or of the
  write in progress) + that path delay. It is `queueMs` in the stats.
- When the backlog passes **150 ms** (4-5 frames at 30 fps), everything
  queued for the viewer is dropped and the next frames too, until the backlog
  is under **75 ms**. Then the viewer asks for a keyframe and resumes at it;
  that frame has the discontinuity flag.
- A drop sets the viewer's target bitrate to **70%** of its goodput over the
  last 2 s (acked bytes; written bytes for a viewer that does not ack), with
  a floor of **800 kbit/s**. Ten seconds without a drop raise it by a quarter,
  up to the cap. The encode runs at the lowest target of its viewers; a
  change of 15% or more restarts it, at most once in 5 seconds (a drop's
  keyframe request applies it at once).

A viewer that never acks is held by the streamer's own queue only.

## Health

`GET /__bbraft/stream/health` answers numbers and one boolean:

```json
{"viewers":1,"maxViewers":4,"encoding":true,"width":1920,"height":1080,"fps":30,"kbps":5000,"capFps":30,"capKbps":5000,"starts":3,"restartMs":180}
```

`starts` counts encoder starts since the streamer started.
