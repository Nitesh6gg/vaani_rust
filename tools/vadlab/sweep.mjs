// Replays one saved session (WAV + vlab marks) through many lane configs, 6 at a time. Prints JSON lines.
// usage (lab server running): node tools/vadlab/sweep.mjs <saved.wav> <configs.json>
// configs.json: [{"model":"e12","thr":0.65,"min_ms":200,"floor_db":-44}, ...] (any LaneCfg fields)
import { readFileSync } from 'node:fs';
const wav = readFileSync(process.argv[2]);
const cfgs = JSON.parse(readFileSync(process.argv[3], 'utf8'));
let i = 12, pcm = null, lab = null;
while (i + 8 <= wav.length) {
  const id = wav.toString('ascii', i, i + 4), n = wav.readUInt32LE(i + 4), b = i + 8;
  if (id === 'data') pcm = new Int16Array(wav.buffer.slice(wav.byteOffset + b, wav.byteOffset + b + (n & ~1)));
  if (id === 'vlab') lab = wav.subarray(b, b + n);
  i = b + n + (n & 1);
}
const frames = Math.floor(pcm.length / 320);
const body = new Uint8Array(641 * frames);
for (let f = 0; f < frames; f++) { body[f * 641] = lab ? lab[f] : 0; body.set(new Uint8Array(pcm.buffer, f * 640, 640), f * 641 + 1); }
const ws = new WebSocket('ws://127.0.0.1:8790/ws');
let waiter, last;
ws.onmessage = e => { last = JSON.parse(e.data); const w = waiter; waiter = null; w && w(); };
await new Promise(r => (ws.onopen = r));
const ask = m => new Promise(r => { waiter = r; ws.send(m); });
await ask(JSON.stringify({ phone: true }));
for (let g = 0; g < cfgs.length; g += 6) {
  const group = cfgs.slice(g, g + 6);
  while (group.length < 6) group.push(group[0]);
  for (let k = 0; k < 6; k++) await ask(JSON.stringify({ set: k, cfg: { name: '', rnnoise: false, floor_db: null, snr_db: null, ...group[k] } }));
  await ask(JSON.stringify({ reset: true }));
  for (let f = 0; f < frames; f += 250) await ask(body.subarray(f * 641, Math.min(frames, f + 250) * 641));
  for (let k = 0; k < Math.min(6, cfgs.length - g); k++) {
    const s = last.st[k];
    console.log(JSON.stringify({ ...cfgs[g + k], caught: s.caught, presses: s.presses, fals: s.false_pauses, dead: +s.false_dead_air_s.toFixed(1), stuck: s.capped, stt: Math.round(s.gate_pct), min: +s.minutes.toFixed(2) }));
  }
}
ws.close();
