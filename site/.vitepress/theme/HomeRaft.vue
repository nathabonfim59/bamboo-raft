<script setup lang="ts">
/**
 * The logo laid on its side, as a picture of what a sandbox does. Each stalk is one sandbox and time
 * runs left to right: the first is stopped and resumed on the same disk; the second is set up and
 * saved; the third is a shoot that grows out of that snapshot. Internodes are placed in percent of
 * the content column, `at` on wide screens and `small` on phones; stubs run off both edges.
 */
interface Internode { at: [number, number]; small: [number, number]; cmd?: string; note?: string; kind?: 'stopped' | 'saved' }

const stalks: Internode[][] = [
  [
    { at: [0, 42], small: [0, 37], cmd: 'bbraft new', note: 'boots a VM' },
    { at: [42, 65], small: [37, 63], note: 'stopped, disk kept', kind: 'stopped' },
    { at: [65, 100], small: [63, 104], cmd: 'bbraft resume', note: 'same disk, same files' },
  ],
  [
    { at: [0, 31], small: [0, 37], cmd: './setup.sh', note: 'installs everything' },
    { at: [31, 63], small: [37, 82], cmd: 'bbraft snapshot', note: 'saves the disk', kind: 'saved' },
    { at: [63, 94], small: [82, 104] },
  ],
  [{ at: [40, 97], small: [52, 104], cmd: 'bbraft new --from', note: 'starts ready', kind: 'saved' }],
]
const place = ({ at, small }: Internode) => ({ '--a': at[0], '--b': at[1], '--sa': small[0], '--sb': small[1] })

const summary =
  'Three sandboxes over time. The first is created with bbraft new, stopped, which keeps its disk and ' +
  'frees CPU and memory, and resumed with bbraft resume. The second runs its setup and is saved with ' +
  'bbraft snapshot. The third grows from that snapshot with bbraft new --from.'
</script>

<template>
  <div class="bb-wrap">
    <div class="raft" role="img" :aria-label="summary">
      <!-- The shoot: a slender branch out of the snapshot that thickens into the third stalk. -->
      <svg class="shoot" viewBox="0 0 64 70">
        <path class="deep" d="M7 34C-10 36 -26 50 -32 74C-10 69 6 55 7 34Z" />
        <path class="leaf" d="M7 33C-8 15 -32 13 -54 25C-38 41 -12 45 7 33Z" />
        <path class="face" d="M-3 4C4 7 6 13 6 23C6 54 26 76 64 77V41C36 41 18 36 16 20C16 12 18 7 25 4Z" />
        <path class="shade" d="M-3 4C4 7 6 13 6 23C6 54 26 76 64 77V69C32 68 10.5 50 9.5 23C9.5 13 8 7 3 4Z" />
        <path class="light" d="M64 41C36 41 18 36 16 20C16 12 18 7 25 4H20C14.5 8 13.5 13 13.5 20C15 39 34 47 64 47Z" />
        <path class="line" d="M6.4 31Q12 33 18.4 28M31 69.5Q36 55 37 39.5" />
      </svg>
      <div v-for="(stalk, i) in stalks" :key="i" class="stalk">
        <div v-if="i < 2" class="node stub before" />
        <div v-for="(n, j) in stalk" :key="j" class="node" :class="n.kind" :style="place(n)">
          <b v-if="n.cmd">{{ n.cmd }}</b><span v-if="n.note">{{ n.note }}</span>
        </div>
        <div class="node stub after" :class="stalk.at(-1)!.kind" :style="place(stalk.at(-1)!)" />
      </div>
      <!-- Leaves: at the joint where the first sandbox wakes up, and on the bend of the shoot. -->
      <svg class="sprig s1" viewBox="0 0 120 70">
        <path class="deep" d="M58 68C34 66 14 50 4 24C32 28 54 44 58 68Z" />
        <path d="M58 68C52 42 62 18 84 2C90 30 80 54 58 68Z" />
        <path class="deep" d="M58 68C70 48 92 38 118 40C106 60 84 70 58 68Z" />
      </svg>
    </div>
  </div>
</template>

<style scoped>
.raft {
  --h: clamp(56px, 5.6vw, 80px);
  --gap: 12px;
  --pad: 26px; /* the first labels stand on the content column, the joints just outside it */
  position: relative;
  display: grid;
  gap: var(--gap);
  margin: clamp(64px, 7vw, 100px) 0 0;
  animation: grow 1.3s cubic-bezier(0.3, 0, 0.1, 1) both;
}
@keyframes grow { from { clip-path: inset(-80px 150vw -20px -50vw); } to { clip-path: inset(-80px -50vw -20px); } }
@media (prefers-reduced-motion: reduce) { .raft { animation: none; } }

.stalk { position: relative; height: var(--h); }
.node {
  --light: #38995a;
  --face: #27793e;
  --shade: #1d6131;
  --l: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 36 100' preserveAspectRatio='none'%3E%3Cpath d='M36 9H30C21 9 20 0 10 0H6Q0 0 0 6V91Q0 100 9 100H14C24 100 25 91 34 91H36Z'/%3E%3C/svg%3E");
  --r: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 36 100' preserveAspectRatio='none'%3E%3Cg transform='translate(36 0) scale(-1 1)'%3E%3Cpath d='M36 9H35C26 9 25 0 15 0H9Q0 0 0 9V93Q0 98 5 98H8C18 98 19 91 28 91H36Z'/%3E%3C/g%3E%3C/svg%3E");
  --ring: 9px;
  /* The straight part is drawn like the ends, so all three round to the same pixel. */
  --m: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 36 100' preserveAspectRatio='none'%3E%3Cpath d='M0 9H36V91H0Z'/%3E%3C/svg%3E");
  position: absolute;
  top: 0;
  bottom: 0;
  left: calc(var(--a) * 1% - var(--pad));
  width: calc((var(--b) - var(--a)) * 1% - 4px);
  box-sizing: border-box;
  display: flex;
  align-items: center;
  gap: 14px;
  overflow: hidden;
  padding: 0 var(--pad);
  color: #fff;
  white-space: nowrap;
  /* Flat light along the top, shade along the bottom, and the ring scar beside each joint. */
  background:
    linear-gradient(var(--shade) 0 0) var(--ring) 0 / 2px 100% no-repeat,
    linear-gradient(var(--shade) 0 0) calc(100% - var(--ring) + 2px) 0 / 2px 100% no-repeat,
    linear-gradient(var(--light) 19%, var(--face) 19% 80%, var(--shade) 80%);
  -webkit-mask: var(--l) left / 36px 100% no-repeat, var(--r) right / 36px 100% no-repeat,
    var(--m) center / calc(100% - 70px) 100% no-repeat;
  mask: var(--l) left / 36px 100% no-repeat, var(--r) right / 36px 100% no-repeat,
    var(--m) center / calc(100% - 70px) 100% no-repeat;
}
/* No two neighbouring joints are cut alike. */
.node:nth-child(3n + 2) {
  --l: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 36 100' preserveAspectRatio='none'%3E%3Cpath d='M36 9H35C26 9 25 3 15 3H9Q0 3 0 12V95Q0 100 5 100H7C17 100 18 91 27 91H36Z'/%3E%3C/svg%3E");
  --r: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 36 100' preserveAspectRatio='none'%3E%3Cg transform='translate(36 0) scale(-1 1)'%3E%3Cpath d='M36 9H27C18 9 17 0 7 0H5Q0 0 0 5V92Q0 100 8 100H12C22 100 23 91 32 91H36Z'/%3E%3C/g%3E%3C/svg%3E");
  --ring: 12px;
}
.node:nth-child(3n) {
  --l: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 36 100' preserveAspectRatio='none'%3E%3Cpath d='M36 9H26C17 9 16 0 6 0H5Q0 0 0 5V90Q0 97 7 97H11C21 97 22 91 31 91H36Z'/%3E%3C/svg%3E");
  --r: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 36 100' preserveAspectRatio='none'%3E%3Cg transform='translate(36 0) scale(-1 1)'%3E%3Cpath d='M36 9H32C23 9 22 3 12 3H7Q0 3 0 10V90Q0 100 10 100H15C25 100 26 91 35 91H36Z'/%3E%3C/g%3E%3C/svg%3E");
  --ring: 7px;
}
/* Switched off: unlit inside, but the edges still catch enough light to show the stalk. */
.stopped { --light: #35664a; --face: #0c2815; --shade: #234c31; color: #c0d6c5; }
.saved { --light: #7ddb95; --face: #4cc26a; --shade: #37a455; color: var(--bb-night); }
.stub { width: 60vw; }
.before { right: calc(100% + var(--pad) + 4px); left: auto; }
.after { left: calc(var(--b) * 1% - var(--pad)); }

b { font: 600 clamp(14px, 1.2vw, 17px) / 1 var(--bb-mono); letter-spacing: -0.01em; }
span { font-size: 15px; }

/* The drawing's top edge is the underside of the second stalk and the branch (y = 59) enters the third
   one at mid height; its right edge is that stalk's first joint. */
.shoot {
  position: absolute;
  z-index: 1;
  top: calc(1.9 * var(--h) + var(--gap) - 5px); /* the branch starts 4 units down */
  right: calc(60% + var(--pad) - 1px);
  height: calc((0.6 * var(--h) + var(--gap)) * 70 / 59);
  overflow: visible;
}
.shoot .face { fill: #4cc26a; }
.shoot .light { fill: #7ddb95; }
.shoot .shade { fill: #37a455; }
.shoot .leaf { fill: #6fd187; }
.shoot .deep { fill: #2f8f4a; }
.shoot .line { fill: none; stroke: #2f9149; stroke-width: 1.6; }

.sprig { position: absolute; width: 104px; fill: var(--bb-leaf); overflow: visible; }
.sprig .deep { fill: #2f8f4a; }
.s1 { bottom: calc(100% - 5px); left: calc(65% - var(--pad) - 52px); }

@media (max-width: 1199px) { .node span { display: none; } .stopped span { display: inline; } }
@media (max-width: 719px) {
  .raft { --h: 50px; --gap: 9px; --pad: 13px; margin-top: 60px; }
  .node { left: calc(var(--sa) * 1% - var(--pad)); width: calc((var(--sb) - var(--sa)) * 1% - 3px); }
  .stub { width: 60vw; }
  .before { left: auto; }
  .after { left: calc(var(--sb) * 1% - var(--pad)); }
  b { font-size: 12px; letter-spacing: -0.04em; }
  .stopped { padding: 0 11px; }
  .stopped span { font-size: 12px; line-height: 1.15; white-space: normal; }
  .shoot { right: calc(48% + var(--pad) - 1px); }
  .sprig { width: 72px; }
  .s1 { left: calc(63% - var(--pad) - 36px); }
}
</style>
