<script setup lang="ts">
/** The diagram of one home page feature. Each states only what the feature's text says. */
defineProps<{ name: 'vm' | 'jail' | 'agents' | 'desktop' | 'team' | 'api' | 'usage' | 'nodes' }>()

const exec = 'bbraft exec bx_k7m2p9qd -- make check'
const http = 'POST /api/v1/sandboxes/bx_k7m2p9qd/commands\n{"command": "make check"}'
const run = 'bbraft run --push . -- make check'
const summary = 'exit 0 · 4m 12s · xlarge · $0.0140 · bx_f7k2q9hd deleted'
const usage = 'bbraft usage bx_k7m2p9qd'
const used = 'machine time: 1h 2m 3s (3723 billable seconds)\ncost:         $0.1034\nrunning:      yes'
</script>

<template>
  <!-- What a sandbox holds while it runs and while it is stopped. -->
  <div
    v-if="name === 'vm'" class="vm" role="img"
    aria-label="A running sandbox uses CPU, memory and its disk. A stopped one keeps only its disk."
  >
    <div><b>Running</b><i>CPU</i><i>Memory</i><i class="disk">Disk</i></div>
    <div><b>Stopped</b><i class="free">free</i><i class="free">free</i><i class="disk">Disk</i></div>
  </div>

  <!-- The layers around one VM, outermost first. -->
  <div
    v-else-if="name === 'jail'" class="jail" role="img"
    aria-label="Layers around each VM, from the outside: the KVM host, cgroup v2 limits, private namespaces, a read-only chroot, its own uid with seccomp and no capabilities, and the VM."
  >
    <div class="l1">KVM host
      <div class="l2">cgroup v2 limits
        <div class="l3">private namespaces
          <div class="l4">read-only chroot
            <div class="l5">own uid, seccomp, no capabilities
              <div class="l6">the VM</div>
            </div>
          </div>
        </div>
      </div>
    </div>
  </div>

  <!-- Where a provider key is in proxy mode: the request changes keys on the server. -->
  <ol
    v-else-if="name === 'agents'" class="agents" role="img"
    aria-label="The agent in the sandbox sends its request with a placeholder key. The proxy on your server replaces it with your real key and sends the request to the AI provider."
  >
    <li><b>Sandbox</b><span>the agent</span><i>placeholder</i></li>
    <li class="server"><b>Your server</b><span>credentials proxy</span><i>real key</i></li>
    <li><b>AI provider</b><span>sees a normal request</span></li>
  </ol>

  <!-- The sandbox's screen: Chromium over a terminal. -->
  <svg
    v-else-if="name === 'desktop'" viewBox="0 0 400 210" role="img"
    aria-label="A sandbox's desktop with a terminal, a Chromium window in front of it and the agent's pointer."
  >
    <rect class="screen" width="400" height="210" rx="6" />
    <rect class="term" x="22" y="22" width="190" height="128" rx="5" />
    <path class="out" d="M38 48H112M38 66H166M38 84H94" />
    <rect class="win" x="112" y="60" width="264" height="130" rx="5" />
    <path class="bar" d="M112 65a5 5 0 0 1 5-5H371a5 5 0 0 1 5 5V90H112Z" />
    <rect class="win" x="124" y="67" width="240" height="16" rx="3" />
    <path class="page" d="M136 112H262M136 132H346M136 148H322" />
    <rect class="server" x="136" y="162" width="70" height="17" rx="3" />
    <path class="pointer" d="M190 166V190L196 184.5L200.5 194L205 192L200.5 182.5H208.500Z" />
  </svg>

  <!-- Who may use two sandboxes of one organization. -->
  <div
    v-else-if="name === 'team'" class="team" role="img"
    aria-label="An organization with two sandboxes. After bbraft share, every member can use the first. The second is private to its creator."
  >
    <b>Organization</b>
    <div class="shared"><code>bbraft share</code><span>every member</span></div>
    <div><code>bbraft unshare</code><span>its creator</span></div>
  </div>

  <!-- The last line of bbraft run, and the main lines of bbraft usage. -->
  <div v-else-if="name === 'usage'" class="api">
    <div><span>One run</span><pre><code>{{ run }}
<em>{{ summary }}</em></code></pre></div>
    <div><span>One sandbox</span><pre><code>{{ usage }}
<em>{{ used }}</em></code></pre></div>
  </div>

  <!-- One operation, both ways. -->
  <div v-else-if="name === 'api'" class="api">
    <div><span>CLI</span><pre><code>{{ exec }}</code></pre></div>
    <div><span>HTTP</span><pre><code>{{ http }}</code></pre></div>
  </div>

  <!-- The arrows point the way connections are opened. -->
  <svg
    v-else viewBox="0 0 400 190" role="img"
    aria-label="Three KVM nodes each open a connection to the server. The server opens none."
  >
    <g class="wire">
      <path d="M64 138V104Q64 90 78 90H134Q148 90 148 76V64" />
      <path d="M200 138V64" />
      <path d="M336 138V104Q336 90 322 90H266Q252 90 252 76V64" />
      <path d="M142 70L148 63L154 70M194 70L200 63L206 70M246 70L252 63L258 70" />
    </g>
    <rect class="server" x="100" y="6" width="200" height="50" rx="5" />
    <text class="on" x="200" y="36">bbraft-server</text>
    <rect x="4" y="138" width="120" height="46" rx="5" />
    <rect x="140" y="138" width="120" height="46" rx="5" />
    <rect x="276" y="138" width="120" height="46" rx="5" />
    <text x="64" y="166">bbraft-node</text>
    <text x="200" y="166">bbraft-node</text>
    <text x="336" y="166">bbraft-node</text>
  </svg>
</template>

<style scoped>
.vm { display: grid; gap: 8px; }
.vm > div { display: grid; grid-template-columns: 4.8em minmax(0, 1fr) minmax(0, 1.3fr) minmax(0, 1.3fr); gap: 4px; align-items: center; }
.vm b { font-size: 15px; font-weight: 600; }
.vm i {
  height: 68px;
  padding: 0 clamp(8px, 1vw, 12px);
  font-size: 14px;
  font-style: normal;
  font-weight: 550;
  line-height: 68px;
  background: var(--bb-tint);
  color: var(--vp-c-text-1);
  -webkit-mask: var(--bb-seg-a);
  mask: var(--bb-seg-a);
}
.vm .disk { background: var(--bb-accent); color: var(--bb-on-accent); -webkit-mask: var(--bb-seg-b); mask: var(--bb-seg-b); }
.vm .free {
  border: 1px dashed var(--vp-c-text-3);
  border-radius: 4px;
  line-height: 66px;
  background: none;
  color: var(--vp-c-text-2);
  -webkit-mask: none;
  mask: none;
}

.jail { overflow: hidden; border-radius: 6px; font-size: 14px; font-weight: 550; line-height: 1.3; }
.jail div { padding: 9px 0 0 14px; }
.jail div div { margin: 9px 0 0 clamp(0px, 2.2vw, 28px); border-radius: 6px 0 0; }
.l1 { background: color-mix(in srgb, var(--bb-accent) 8%, var(--vp-c-bg-soft)); }
.l2 { background: color-mix(in srgb, var(--bb-accent) 16%, var(--vp-c-bg-soft)); }
.l3 { background: color-mix(in srgb, var(--bb-accent) 24%, var(--vp-c-bg-soft)); }
.l4 { background: color-mix(in srgb, var(--bb-accent) 33%, var(--vp-c-bg-soft)); }
.l5 { background: var(--bb-culm); color: #fff; }
.jail .l6 { padding: 14px; background: var(--bb-leaf); color: var(--bb-night); font-weight: 650; }

.api { display: grid; grid-template-columns: minmax(0, 1fr); gap: 14px; }
.api span { display: block; margin-bottom: 5px; font-size: 14px; font-weight: 600; }
.api pre {
  margin: 0;
  padding: 14px 18px;
  overflow-x: auto;
  border-radius: 6px;
  background: var(--bb-culm);
  color: #eaf5ec;
  font: 500 14px/1.6 var(--bb-mono);
}
.api code { font: inherit; }

.api em { font-style: normal; color: var(--bb-leaf); }

.agents { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 28px; margin: 0; padding: 0; list-style: none; }
.agents li { position: relative; display: flex; flex-direction: column; min-height: 200px; padding: 18px; border-radius: 6px; background: var(--bb-tint); font-size: 14px; line-height: 1.35; }
.agents .server { background: var(--bb-culm); color: #fff; }
.agents b { font-size: 15px; font-weight: 600; }
.agents i { align-self: flex-start; margin-top: auto; padding: 5px 10px; border-radius: 4px; background: var(--vp-c-bg); font: 500 13px/1.4 var(--bb-mono); }
.agents .server i { background: var(--bb-leaf); color: var(--bb-night); }
/* The request, from each step to the next. */
.agents li + li::before {
  content: '';
  position: absolute;
  top: calc(50% - 6px);
  left: -20px;
  width: 12px;
  height: 12px;
  background: var(--bb-accent);
  clip-path: polygon(0 0, 100% 50%, 0 100%);
}
@media (max-width: 639px) {
  .agents { grid-template-columns: minmax(0, 1fr); }
  .agents li { min-height: 0; }
  .agents i { margin-top: 10px; }
  .agents li + li::before { top: -20px; left: 14px; clip-path: polygon(0 0, 100% 0, 50% 100%); }
}

.team { display: grid; gap: 8px; padding: 14px; border: 1px solid var(--vp-c-border); border-radius: 6px; font-size: 14px; }
.team b { font-size: 15px; font-weight: 600; }
.team div { display: flex; flex-wrap: wrap; justify-content: space-between; gap: 4px 12px; padding: 14px; border-radius: 4px; background: var(--bb-tint); font-weight: 550; }
.team .shared { background: var(--bb-accent); color: var(--bb-on-accent); }
.team code { font: 500 14px/1.4 var(--bb-mono); }

.screen { fill: var(--bb-tint); }
.term { fill: var(--bb-culm); }
.win { fill: var(--vp-c-bg); }
.bar { fill: color-mix(in srgb, var(--bb-accent) 45%, var(--vp-c-bg)); }
.out, .page { fill: none; stroke: var(--bb-leaf); stroke-width: 5; stroke-linecap: round; }
.page { stroke: var(--vp-c-divider); }
.pointer { fill: var(--vp-c-text-1); stroke: var(--vp-c-bg); stroke-width: 1.5; stroke-linejoin: round; }

svg { display: block; width: 100%; max-width: 440px; margin: 0 auto; }
rect { fill: var(--bb-tint); }
.server { fill: var(--bb-accent); }
text { fill: var(--vp-c-text-1); font: 550 14px var(--bb-mono); text-anchor: middle; }
.on { fill: var(--bb-on-accent); }
.wire { fill: none; stroke: var(--bb-accent); stroke-width: 2.5; stroke-linecap: round; stroke-linejoin: round; }
</style>
