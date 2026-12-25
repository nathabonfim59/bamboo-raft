<script setup lang="ts">
/**
 * Home page demo: two sandboxes on one time axis, "time until the tests have run", next to the three
 * commands that make the second run possible. The project and its timings are illustrative, and the
 * page says so.
 *
 * It plays once at 60x when it scrolls into view, then stays finished; Replay runs it again. Without
 * JavaScript or with reduced motion it shows the finished timeline.
 */
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'

const SPEED = 60 // demo seconds per wall-clock second
const AXIS = 600 // seconds the axis spans (10:00)

type Kind = 'boot' | 'setup' | 'test'
interface Seg { label: string; sec: number; kind: Kind }
interface Run { name: string; segs: Seg[] }

const runs: Run[] = [
  {
    name: 'From scratch',
    segs: [
      { label: 'boot', sec: 19, kind: 'boot' },
      { label: 'apt', sec: 95, kind: 'setup' },
      { label: 'go mod', sec: 70, kind: 'setup' },
      { label: 'npm ci', sec: 140, kind: 'setup' },
      { label: 'playwright', sec: 110, kind: 'setup' },
      { label: 'build', sec: 83, kind: 'setup' },
      { label: 'test', sec: 41, kind: 'test' },
    ],
  },
  {
    name: 'From a snapshot',
    segs: [
      { label: 'boot', sec: 7, kind: 'boot' },
      { label: 'test', sec: 41, kind: 'test' },
    ],
  },
]

const totals = runs.map((r) => r.segs.reduce((n, s) => n + s.sec, 0))
const end = Math.max(...totals)

const steps = [
  { title: 'Set it up once', cmd: 'bbraft ssh <id> -- ./setup.sh' },
  { title: 'Save the disk', cmd: 'bbraft snapshot <id> ready-to-test' },
  { title: 'Start from it', cmd: 'bbraft new --from ready-to-test' },
]

const now = ref(end) // server render and reduced motion: finished
const playing = computed(() => now.value < end)
const pct = (sec: number) => `${(sec / AXIS) * 100}%`

function clock(seconds: number): string {
  const s = Math.floor(seconds)
  return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`
}

const chart = ref<HTMLElement | null>(null)
let frame = 0
let observer: IntersectionObserver | undefined

function play() {
  cancelAnimationFrame(frame)
  let last = 0
  now.value = 0
  const tick = (t: number) => {
    const dt = last ? Math.min(t - last, 100) : 0
    last = t
    now.value = Math.min(end, now.value + (dt / 1000) * SPEED)
    if (now.value < end) frame = requestAnimationFrame(tick)
  }
  frame = requestAnimationFrame(tick)
}

onMounted(() => {
  if (window.matchMedia('(prefers-reduced-motion: reduce)').matches || !chart.value) return
  observer = new IntersectionObserver(([e]) => {
    if (!e.isIntersecting) return
    observer?.disconnect()
    play()
  }, { threshold: 0.6 })
  observer.observe(chart.value)
})

onBeforeUnmount(() => {
  cancelAnimationFrame(frame)
  observer?.disconnect()
})

const summary =
  `Time until the tests have run. From scratch: ${clock(totals[0])}, most of it in setup. ` +
  `From a snapshot: ${clock(totals[1])}.`
</script>

<template>
  <section class="bb-wrap demo">
    <div>
      <h2>Skip the setup on every run</h2>
      <ol>
        <li v-for="s in steps" :key="s.title"><strong>{{ s.title }}</strong><code>{{ s.cmd }}</code></li>
      </ol>
    </div>

    <div>
      <div ref="chart" role="img" :aria-label="summary">
        <div v-for="(run, i) in runs" :key="run.name" class="run" :class="{ fast: i === 1 }">
          <p><span>{{ run.name }}</span><b>{{ clock(Math.min(now, totals[i])) }}</b></p>
          <div class="track">
            <div class="bar" :style="{ clipPath: `inset(0 calc(100% - ${pct(now)}) 0 0)` }">
              <span
                v-for="seg in run.segs" :key="seg.label" :class="[seg.kind, { wide: seg.sec / AXIS >= 0.06 }]"
                :style="{ width: `calc(${pct(seg.sec)} - 3px)` }"
              ><template v-if="seg.sec / AXIS >= 0.1">{{ seg.label }}</template></span>
            </div>
          </div>
        </div>
        <div class="axis">
          <span v-for="m in [0, 2, 4, 6, 8, 10]" :key="m" :style="{ left: pct(m * 60) }">{{ m === 10 ? '10 min' : m }}</span>
        </div>
      </div>
      <p class="note">
        Time until the tests have run. Illustrative project and timings.
        <button type="button" :disabled="playing" @click="play">Replay</button>
      </p>
    </div>
  </section>
</template>

<style scoped>
.demo {
  display: grid;
  grid-template-columns: minmax(0, 5fr) minmax(0, 7fr);
  align-items: center;
  gap: 40px 72px;
  padding-top: clamp(56px, 8vw, 112px);
  padding-bottom: clamp(56px, 8vw, 112px);
}
h2 { max-width: 12ch; margin: 0; font-size: clamp(1.8rem, 3.2vw, 2.6rem); font-weight: 620; line-height: 1.08; letter-spacing: -0.032em; text-wrap: balance; }

/* The steps hang on one stalk, a segment each. */
ol { display: grid; gap: 4px; margin: 28px 0 0; padding: 0; list-style: none; }
li { position: relative; display: grid; gap: 3px; padding: 9px 0 9px 26px; }
li::before { content: ''; position: absolute; inset: 0 auto 0 0; width: 8px; border-radius: 3px; background: var(--bb-tint); }
li:last-child::before { background: var(--bb-accent); }
li strong { font-size: 17px; font-weight: 600; }
li code { font: 500 14px/1.5 var(--bb-mono); color: var(--vp-c-text-2); overflow-wrap: anywhere; }

.run { margin-bottom: 22px; }
.run p { display: flex; align-items: baseline; justify-content: space-between; margin: 0 0 6px; font-size: 17px; font-weight: 600; }
.run b { font-size: clamp(2rem, 4vw, 3.2rem); font-weight: 620; line-height: 1; letter-spacing: -0.04em; font-variant-numeric: tabular-nums; }
.fast p { color: var(--bb-accent); }
.track { height: 44px; background: linear-gradient(var(--vp-c-divider), var(--vp-c-divider)) center / 100% 1px no-repeat; }
.bar { display: flex; gap: 3px; height: 100%; }
.bar span {
  flex: none;
  overflow: hidden;
  height: 100%;
  border-radius: 2px;
  background: var(--bb-tint);
  color: var(--vp-c-text-1);
  font-size: 13px;
  font-weight: 550;
  line-height: 44px;
  text-align: center;
  white-space: nowrap;
}
.bar .wide { border-radius: 0; -webkit-mask: var(--bb-seg-a); mask: var(--bb-seg-a); }
.bar .wide:nth-child(even) { -webkit-mask: var(--bb-seg-b); mask: var(--bb-seg-b); }
.bar .boot { background: var(--vp-c-text-3); }
.bar .test { background: var(--bb-accent); }

.axis { position: relative; height: 20px; font-size: 13px; color: var(--vp-c-text-2); font-variant-numeric: tabular-nums; }
.axis span { position: absolute; white-space: nowrap; transform: translateX(-50%); }
.axis span:first-child { transform: none; }
.axis span:last-child { transform: translateX(-100%); }
.note { margin: 14px 0 0; font-size: 14px; line-height: 1.5; color: var(--vp-c-text-2); }
.note button { padding: 6px; font-size: inherit; font-weight: 600; color: var(--bb-accent); text-decoration: underline; text-underline-offset: 3px; }
.note button:disabled { opacity: 0.45; }

@media (max-width: 899px) {
  .demo { grid-template-columns: minmax(0, 1fr); }
  h2 { max-width: none; }
}
@media (max-width: 519px) { .bar span { font-size: 0; } }
</style>
