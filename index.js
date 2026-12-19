'use strict';
// homebridge-desk-tv v2: one HomeKit TV that owns both Samsung Smart Monitors.
// Model: Home only changes the DESIRED state; a reconciler drives each monitor
// toward it through a per-monitor state machine. Latest request wins.
const fs = require('fs');
const path = require('path');
const http = require('http');
const dgram = require('dgram');
const WebSocket = require('ws');

const PLUGIN_NAME = 'homebridge-desk-tv';
const PLATFORM_NAME = 'DeskTV';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
class Superseded extends Error {}

function expandKeys(list) {
  const out = [];
  for (const k of list) {
    const m = /^(.+)\*(\d+)$/.exec(k);
    if (m) for (let i = 0; i < Number(m[2]); i++) out.push(m[1]);
    else out.push(k);
  }
  return out;
}

class Monitor {
  constructor(cfg, p) {
    this.id = cfg.id; this.ip = cfg.ip; this.mac = cfg.mac; this.model = cfg.model;
    this.p = p; this.log = p.log;
    this.observed = null;      // true = on, false = standby/unreachable, null = not polled yet
    this.phase = 'unknown';    // off | waking | on | shutting | unknown
    this.input = null;         // input id we know is showing, or null if unknown
    this.ours = 0;             // time of our last power command (to tell our changes from outside ones)
    this.seen = 0;             // last time the monitor answered at all
  }

  token() {
    if (this.p.state.tokens[this.ip]) return this.p.state.tokens[this.ip];
    if ((this.p.config.clientName || 'Homebridge') !== 'Homebridge') return null;
    try {
      const f = path.join(this.p.api.user.storagePath(), 'accessories', 'samsung-tizen.json');
      const hit = Object.values(JSON.parse(fs.readFileSync(f, 'utf8'))).filter((e) => e.model === this.model && e.token);
      if (hit.length) return hit[hit.length - 1].token;
    } catch (e) { /* none */ }
    return null;
  }

  readPower() {
    return new Promise((resolve) => {
      const req = http.get({ host: this.ip, port: 8001, path: '/api/v2/', timeout: 2000 }, (res) => {
        let b = ''; res.on('data', (d) => (b += d));
        res.on('end', () => { this.seen = Date.now(); try { resolve(JSON.parse(b).device.PowerState === 'on'); } catch (e) { resolve(false); } });
      });
      req.on('timeout', () => { req.destroy(); resolve(false); });
      req.on('error', () => resolve(false));
    });
  }

  wake() {
    if (!this.mac) return;
    const mac = Buffer.from(this.mac.replace(/[^0-9a-f]/gi, ''), 'hex');
    const pkt = Buffer.concat([Buffer.alloc(6, 0xff), ...Array(16).fill(mac)]);
    const s = dgram.createSocket('udp4');
    s.once('listening', () => {
      s.setBroadcast(true);
      const t = [this.p.config.broadcast || '255.255.255.255', this.ip];
      let left = t.length * 2;
      for (const h of t) for (const port of [9, 7]) s.send(pkt, port, h, () => { if (--left === 0) s.close(); });
    });
    s.bind();
  }

  connect() {
    return new Promise((resolve, reject) => {
      const name = Buffer.from(this.p.config.clientName || 'Homebridge').toString('base64');
      const tok = this.token();
      const ws = new WebSocket(`wss://${this.ip}:8002/api/v2/channels/samsung.remote.control?name=${name}${tok ? '&token=' + tok : ''}`,
        { rejectUnauthorized: false, handshakeTimeout: 5000 });
      const timer = setTimeout(() => { try { ws.terminate(); } catch (e) {} reject(new Error('connect timeout')); }, 15000);
      ws.on('message', (m) => {
        let msg; try { msg = JSON.parse(m.toString()); } catch (e) { return; }
        if (msg.event === 'ms.channel.connect') {
          clearTimeout(timer);
          if (msg.data && msg.data.token && msg.data.token !== tok) { this.p.state.tokens[this.ip] = msg.data.token; this.p.saveState(); }
          resolve(ws);
        } else if (msg.event === 'ms.channel.unauthorized' || msg.event === 'ms.channel.timeOut') {
          clearTimeout(timer); try { ws.close(); } catch (e) {} reject(new Error(msg.event));
        }
      });
      ws.on('error', (e) => { clearTimeout(timer); reject(e); });
    });
  }

  async keys(list, gen) {
    const seq = expandKeys(list);
    const ws = await this.connect();
    try {
      for (const k of seq) {
        this.p.check(gen);
        ws.send(JSON.stringify({ method: 'ms.remote.control', params: { Cmd: 'Click', DataOfCmd: k, Option: 'false', TypeOfRemote: 'SendRemoteKey' } }));
        await sleep(k === 'KEY_SOURCE' ? (this.p.config.sourceDelay || 1500) : (this.p.config.keyDelay || 350));
      }
    } finally { try { ws.close(); } catch (e) {} }
  }

  async waitFor(on, seconds, gen) {
    for (let i = 0; i < seconds; i++) {
      this.p.check(gen);
      this.observed = await this.readPower();
      if (this.observed === on) return true;
      await sleep(1000);
    }
    return false;
  }

  // Drive this monitor to a target: { power: false } or { power: true, input: id, keys: [...] }
  async reconcile(target, gen) {
    if (!target.power) {
      if (this.phase === 'off') return;
      this.observed = await this.readPower();
      if (this.observed) {
        this.log.info(`[${this.id}] turning off`);
        this.phase = 'shutting'; this.ours = Date.now();
        await this.keys(['KEY_POWER'], gen);
        await this.waitFor(false, 20, gen);
      }
      this.phase = 'off'; this.input = null;
      return;
    }

    if (this.phase === 'shutting') {
      this.log.info(`[${this.id}] still shutting down, waiting`);
      await this.waitFor(false, 20, gen);
      await sleep(2000);
      this.phase = 'off';
    }
    this.observed = await this.readPower();
    if (!this.observed) {
      this.log.info(`[${this.id}] waking`);
      this.phase = 'waking'; this.ours = Date.now(); this.input = null;
      this.wake();
      try { await this.keys(['KEY_POWER'], gen); } catch (e) { if (e instanceof Superseded) throw e; }
      let up = await this.waitFor(true, 10, gen);
      if (!up) { this.wake(); up = await this.waitFor(true, 15, gen); }
      if (!up) { this.phase = 'unknown'; throw new Error('did not wake up'); }
      await sleep(this.p.config.bootDelay || 4000);
      this.p.check(gen);
    }
    this.phase = 'on';
    if (this.input === target.input) { this.log.info(`[${this.id}] already on ${this.p.inputName(target.input)}`); return; }
    this.log.info(`[${this.id}] switching to ${this.p.inputName(target.input)}`);
    this.input = null;
    await this.keys(target.keys, gen);
    this.input = target.input;
    this.log.info(`[${this.id}] on ${this.p.inputName(target.input)}`);
  }
}

class DeskTVPlatform {
  constructor(log, config, api) {
    this.log = log; this.config = config || {}; this.api = api;
    if (!config) return;
    this.stateFile = path.join(api.user.storagePath(), 'desk-tv-state.json');
    try { this.state = JSON.parse(fs.readFileSync(this.stateFile, 'utf8')); } catch (e) { this.state = {}; }
    this.state.tokens = this.state.tokens || {};
    this.state.input = this.state.input || 1;
    this.state.active = this.state.active ? 1 : 0;
    this.monitors = (config.monitors || []).map((m) => new Monitor(m, this));
    this.inputs = config.inputs || [];
    this.gen = 0; this.running = null; this.timer = null;
    api.on('didFinishLaunching', () => this.publish());
  }

  onMonitorNetwork() {
    const net = this.config.subnet || '192.168.40.0/23';
    const [base, bits] = net.split('/');
    const toInt = (ip) => ip.split('.').reduce((a, o) => (a << 8) + Number(o), 0) >>> 0;
    const mask = bits === '0' ? 0 : (~0 << (32 - Number(bits))) >>> 0;
    for (const list of Object.values(require('os').networkInterfaces())) {
      for (const a of list || []) {
        if (a.family === 'IPv4' && !a.internal && ((toInt(a.address) & mask) >>> 0) === ((toInt(base) & mask) >>> 0)) return a.address;
      }
    }
    return null;
  }

  healthCheck() {
    const now = Date.now();
    const lost = this.monitors.filter((m) => now - m.seen > 60000);
    const local = this.onMonitorNetwork();
    let problem = null;
    if (!local) problem = `This Mac isn't on the monitors' network (${this.config.subnet || '192.168.40.0/23'}). Its Wi-Fi probably switched networks. Reconnect it to TheNunez.`;
    else if (lost.length === this.monitors.length) problem = `Can't reach either monitor from ${local}. Are they plugged in?`;
    else if (lost.length) problem = `Can't reach the ${lost.map((m) => m.id).join(' and ')} monitor.`;
    if (problem !== this.problem) {
      if (problem) this.log.warn('PROBLEM: ' + problem);
      else if (this.problem) this.log.info('Monitors reachable again');
      this.problem = problem;
    }
    this.unhealthy = !!problem && (!local || lost.length === this.monitors.length);
  }

  inputName(i) { return (this.inputs[i - 1] || {}).name || `#${i}`; }
  saveState() { try { fs.writeFileSync(this.stateFile, JSON.stringify(this.state, null, 2)); } catch (e) { this.log.warn('state save failed: ' + e.message); } }
  check(gen) { if (gen !== this.gen) throw new Superseded(); }

  // Home changed what it wants. Coalesce quick bursts (power + input), newest wins.
  refresh() {
    if (!this.activeChar) return;
    this.activeChar.updateValue(this.state.active);
    this.identChar.updateValue(this.state.input);
    (this.modeSwitches || []).forEach((sw, i) => sw.getCharacteristic(this.api.hap.Characteristic.On).updateValue(!!this.state.active && this.state.input === i + 1));
  }

  request(why) {
    this.saveState();
    setImmediate(() => this.refresh());
    this.log.info(`Wanted: ${this.state.active ? 'ON, ' + this.inputName(this.state.input) : 'OFF'} (${why})`);
    const gen = ++this.gen;
    clearTimeout(this.timer);
    this.timer = setTimeout(() => this.run(gen), this.config.debounceMs || 400);
  }

  async run(gen) {
    if (this.running) { try { await this.running; } catch (e) {} }
    if (gen !== this.gen) return;
    const input = this.inputs[this.state.input - 1] || {};
    this.running = Promise.all(this.monitors.map(async (m) => {
      let target = { power: false };
      if (this.state.active) {
        const a = (input.actions || {})[m.id];
        if (Array.isArray(a)) target = { power: true, input: this.state.input, keys: a };
        else if (a === 'keep') return;
      }
      try { await m.reconcile(target, gen); }
      catch (e) { if (!(e instanceof Superseded)) this.log.error(`[${m.id}] ${e.message}`); }
    }));
    await this.running; this.running = null;
    if (gen === this.gen) this.log.info('Done');
  }

  // Watch real power. Changes we didn't cause are accepted ("follow"), not corrected.
  async poll() {
    for (const m of this.monitors) {
      const was = m.observed;
      m.observed = await m.readPower();
      const busy = m.phase === 'waking' || m.phase === 'shutting' || Date.now() - m.ours < 30000 || this.running;
      if (was === null || was === m.observed || busy) {
        if (was === null) m.phase = m.observed ? 'on' : 'off';
        continue;
      }
      this.log.info(`[${m.id}] turned ${m.observed ? 'on' : 'off'} outside Desk, following`);
      m.phase = m.observed ? 'on' : 'off';
      m.input = null; // can't know what it shows now
    }
    this.healthCheck();
    const anyOn = this.monitors.some((m) => m.observed);
    if (!this.running && (anyOn ? 1 : 0) !== this.state.active && Date.now() - Math.max(...this.monitors.map((m) => m.ours)) > 30000) {
      this.state.active = anyOn ? 1 : 0; this.saveState();
      this.refresh();
      this.log.info(`Home now shows ${anyOn ? 'ON' : 'OFF'} to match the monitors`);
    }
  }

  async pairIfNeeded() {
    for (const m of this.monitors) {
      if (m.token()) continue;
      if (!m.observed) { this.log.warn(`[${m.id}] not paired yet. Turn it on and Desk will ask for permission.`); continue; }
      this.log.warn(`[${m.id}] pairing: press ALLOW on the ${m.id} monitor now`);
      try { const ws = await m.connect(); ws.close(); this.log.info(`[${m.id}] paired`); }
      catch (e) { this.log.warn(`[${m.id}] pairing not accepted (${e.message}). Restart Homebridge to try again.`); }
    }
  }

  publish() {
    const { Service, Characteristic, Categories, uuid } = this.api.hap;
    const name = this.config.name || 'Desk';
    const acc = new this.api.platformAccessory(name, uuid.generate('desk-tv:' + name), Categories.TELEVISION);
    acc.getService(Service.AccessoryInformation)
      .setCharacteristic(Characteristic.Manufacturer, 'Samsung')
      .setCharacteristic(Characteristic.Model, 'Smart Monitor M8 pair')
      .setCharacteristic(Characteristic.SerialNumber, 'DESK-TV-2');
    const tv = acc.addService(Service.Television, name);
    tv.setCharacteristic(Characteristic.ConfiguredName, name);
    tv.setCharacteristic(Characteristic.SleepDiscoveryMode, Characteristic.SleepDiscoveryMode.ALWAYS_DISCOVERABLE);

    this.activeChar = tv.getCharacteristic(Characteristic.Active);
    const fault = () => { if (this.unhealthy) throw new this.api.hap.HapStatusError(this.api.hap.HAPStatus.SERVICE_COMMUNICATION_FAILURE); };
    this.activeChar.onGet(() => { fault(); return this.state.active; }); // report what we're driving toward, never a half-state
    this.activeChar.onSet((v) => { v = v ? 1 : 0; if (v === this.state.active && !this.running) return; this.state.active = v; this.request('Home power'); });

    const ident = tv.getCharacteristic(Characteristic.ActiveIdentifier);
    this.identChar = ident;
    ident.onGet(() => { fault(); return this.state.input; });
    ident.onSet((v) => { this.state.input = v; if (!this.state.active) { this.state.active = 1; this.activeChar.updateValue(1); } this.request('Home input'); });

    tv.getCharacteristic(Characteristic.RemoteKey).onSet((k) => {
      const map = { 4: 'KEY_UP', 5: 'KEY_DOWN', 6: 'KEY_LEFT', 7: 'KEY_RIGHT', 8: 'KEY_ENTER', 9: 'KEY_RETURN', 11: 'KEY_PLAY', 15: 'KEY_INFO' };
      const m = this.monitors.find((x) => x.id === (this.config.remoteTarget || 'left'));
      if (map[k] && m) { m.input = null; m.keys([map[k]], this.gen).catch(() => {}); }
    });

    this.inputs.forEach((inp, i) => {
      const s = acc.addService(Service.InputSource, inp.name, 'input-' + (i + 1));
      s.setCharacteristic(Characteristic.Identifier, i + 1)
        .setCharacteristic(Characteristic.ConfiguredName, inp.name)
        .setCharacteristic(Characteristic.IsConfigured, Characteristic.IsConfigured.CONFIGURED)
        .setCharacteristic(Characteristic.InputSourceType, Characteristic.InputSourceType.HDMI)
        .setCharacteristic(Characteristic.CurrentVisibilityState, Characteristic.CurrentVisibilityState.SHOWN);
      tv.addLinkedService(s);
    });

    // One-tap mode buttons (Work / Game / Both): act like radio buttons, mirror the TV tile.
    this.modeSwitches = (this.config.modeButtons ? this.inputs : []).map((inp, i) => {
      const sw = acc.addService(Service.Switch, inp.name, 'mode-' + (i + 1));
      sw.addOptionalCharacteristic(Characteristic.ConfiguredName);
      sw.setCharacteristic(Characteristic.ConfiguredName, inp.name);
      sw.getCharacteristic(Characteristic.On)
        .onGet(() => !!this.state.active && this.state.input === i + 1)
        .onSet((v) => {
          if (v) { this.state.input = i + 1; this.state.active = 1; this.request(`${inp.name} button`); }
          else if (this.state.active && this.state.input === i + 1) { this.state.active = 0; this.request(`${inp.name} button off`); }
        });
      return sw;
    });

    this.poll().then(() => this.pairIfNeeded());
    setInterval(() => this.poll().catch((e) => this.log.debug(e.message)), (this.config.pollSeconds || 5) * 1000);
    this.api.publishExternalAccessories(PLUGIN_NAME, [acc]);
    this.log.info(`${name} ready`);
  }
}

module.exports = (api) => api.registerPlatform(PLUGIN_NAME, PLATFORM_NAME, DeskTVPlatform);
