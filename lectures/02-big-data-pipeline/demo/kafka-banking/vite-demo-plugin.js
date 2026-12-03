// Dev-only API that runs this demo from the slide deck (slide "Live demo").
//   GET  /api/kafka-demo/events     Server-Sent Events: {source, text} lines and {status}
//   POST /api/kafka-demo/<action>   start | stop | scenario/burst|travel|big | detector/add | detector/stop | ledger/replay
// Scripts are stopped by writing "stop" to their stdin (see stdin_stop.py), so consumers leave their group at once.
import { spawn } from 'node:child_process'
import { existsSync } from 'node:fs'
import { resolve } from 'node:path'

const dir = import.meta.dirname
const win = process.platform === 'win32'
const python = resolve(dir, win ? '.venv/Scripts/python.exe' : '.venv/bin/python')
const ansi = /\x1b\[[0-9;]*m/g

const clients = new Set()
const backlog = []            // recent lines, replayed to a page that connects later
const procs = new Map()       // name -> child process: detector-1.., ledger, notifier, producer
let state = 'stopped'         // stopped | starting | running | stopping
let busy = false              // one action at a time

function send(data) {
  const msg = `data: ${JSON.stringify(data)}\n\n`
  for (const res of clients) res.write(msg)
}
function line(source, text) {
  const entry = { source, text: text.replace(ansi, '') }
  backlog.push(entry)
  if (backlog.length > 1000) backlog.shift()
  send(entry)
}
const status = () => ({ status: { state, busy, detectors: [...procs.keys()].filter((n) => n.startsWith('detector')) } })
function setState(next) { state = next; send(status()) }

function streamLines(stream, source) {
  let rest = ''
  stream.setEncoding('utf8')
  stream.on('data', (chunk) => {
    const parts = (rest + chunk).split(/\r?\n/)
    rest = parts.pop()
    for (const p of parts) line(source, p)
  })
  stream.on('end', () => rest && line(source, rest))
}

// Run a command to completion, streaming its output under `source`.
function run(cmd, args, source = 'system', timeoutMs = 0) {
  return new Promise((done) => {
    let out = ''
    const child = spawn(cmd, args, { cwd: dir, windowsHide: true })
    const timer = timeoutMs && setTimeout(() => child.kill(), timeoutMs)
    child.stdout.on('data', (d) => { out += d })  // stdout only: librdkafka logs go to stderr
    if (source) { streamLines(child.stdout, source); streamLines(child.stderr, source) }
    child.on('error', (err) => { clearTimeout(timer); done({ code: -1, out: String(err.message) }) })
    child.on('close', (code) => { clearTimeout(timer); done({ code, out }) })
  })
}

// Long-running script: tracked in `procs` until it exits.
function startScript(name, args) {
  const child = spawn(python, ['-u', ...args], { cwd: dir, windowsHide: true })
  procs.set(name, child)
  const source = name === 'producer' ? 'producer' : name
  streamLines(child.stdout, source)
  streamLines(child.stderr, source)
  child.on('close', (code) => {
    if (procs.get(name) === child) procs.delete(name)
    if (state === 'running') line(source, `[${name} exited${code ? `, code ${code}` : ''}]`)
    send(status())
  })
  send(status())
}

function stopScript(name) {
  const child = procs.get(name)
  if (!child) return Promise.resolve()
  procs.delete(name)
  return new Promise((done) => {
    const timer = setTimeout(() => child.kill(), 5000)  // fallback; session.timeout.ms is 6 s
    child.on('close', () => { clearTimeout(timer); done() })
    child.stdin.end('stop\n')
  })
}

const pause = (ms) => new Promise((r) => setTimeout(r, ms))

async function start() {
  backlog.length = 0
  send({ reset: true })  // the page clears its panels
  setState('starting')
  line('system', 'Checking Docker...')
  if ((await run('docker', ['info', '--format', '{{.ServerVersion}}'], null, 20000)).code !== 0)
    throw new Error('Docker is not responding. Start Docker Desktop, wait until it says "running", then click Start again.')
  if (!existsSync(python)) {
    line('system', 'Creating .venv (first run only)...')
    if ((await run(win ? 'python' : 'python3', ['-m', 'venv', '.venv'])).code !== 0) throw new Error('Could not create .venv. Is Python 3.10+ on PATH?')
  }
  if ((await run(python, ['-c', 'import confluent_kafka'], null)).code !== 0) {
    line('system', 'Installing requirements (first run only, about a minute)...')
    if ((await run(python, ['-m', 'pip', 'install', '-r', 'requirements.txt'])).code !== 0) throw new Error('pip install failed, see the lines above.')
  }
  line('system', 'docker compose up -d')
  if ((await run('docker', ['compose', 'up', '-d'])).code !== 0) throw new Error('docker compose up failed, see the lines above.')
  line('system', 'Waiting for Kafka and creating topics...')
  for (let attempt = 1; ; attempt++) {
    const { out } = await run(python, ['-u', 'create_topics.py'], null, 20000)
    if (/card-transactions: 3/.test(out) && /fraud-alerts: 1/.test(out)) { out.trim().split(/\r?\n/).forEach((l) => line('system', l)); break }
    if (attempt === 15) throw new Error('Kafka did not come up. Check `docker logs kafka`.')
    await pause(2000)
  }
  startScript('detector-1', ['fraud_detector.py'])
  startScript('ledger', ['ledger.py'])
  startScript('notifier', ['notifier.py'])
  startScript('producer', ['producer.py'])
  line('system', 'Demo running. Kafka UI: http://localhost:8080')
  setState('running')
}

async function stopAll(withDocker = true) {
  setState('stopping')
  await Promise.all([...procs.keys()].map(stopScript))
  if (withDocker) {
    line('system', 'docker compose down')
    await run('docker', ['compose', 'down'])
  }
  line('system', 'Demo stopped.')
  setState('stopped')
}

const actions = {
  start: () => state === 'stopped' && start(),
  stop: () => stopAll(),
  'scenario/burst': () => scenario('burst'),
  'scenario/travel': () => scenario('travel'),
  'scenario/big': () => scenario('big'),
  'detector/add': () => {
    let n = 1
    while (procs.has(`detector-${n}`)) n++
    line(`detector-${n}`, `[starting detector-${n}]`)
    startScript(`detector-${n}`, ['fraud_detector.py'])
  },
  'detector/stop': () => {
    const last = status().status.detectors.at(-1)
    if (!last) return
    line(last, `[stopping ${last}: it leaves the group cleanly]`)
    return stopScript(last)
  },
  'ledger/replay': async () => {
    line('ledger', '[restarting ledger with --from-beginning]')
    await stopScript('ledger')
    startScript('ledger', ['ledger.py', '--from-beginning'])
  },
}

function scenario(name) {
  line('producer', `--- scenario ${name} ---`)
  return run(python, ['-u', 'producer.py', '--scenario', name], 'producer')
}

export default function kafkaDemo() {
  return {
    name: 'kafka-banking-demo',
    apply: 'serve',
    configureServer(server) {
      server.middlewares.use('/api/kafka-demo', async (req, res) => {
        const path = req.url.split('?')[0].replace(/^\//, '')
        if (req.method === 'GET' && path === 'events') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' })
          for (const entry of backlog) res.write(`data: ${JSON.stringify(entry)}\n\n`)
          res.write(`data: ${JSON.stringify(status())}\n\n`)
          clients.add(res)
          req.on('close', () => clients.delete(res))
          return
        }
        res.setHeader('Content-Type', 'application/json')
        if (req.method === 'GET' && path === 'status') return res.end(JSON.stringify(status().status))
        const action = actions[path]
        if (req.method !== 'POST' || !action) { res.statusCode = 404; return res.end('{"error":"unknown action"}') }
        if (busy) { res.statusCode = 409; return res.end('{"error":"busy"}') }
        if (path !== 'start' && path !== 'stop' && state !== 'running') { res.statusCode = 409; return res.end('{"error":"demo not running"}') }
        res.end('{"ok":true}')
        busy = true
        send(status())
        try { await action() } catch (err) {
          line('system', `ERROR: ${err.message}`)
          await stopAll(false)
        }
        busy = false
        send(status())
      })
      // Vite exiting or restarting: stop the scripts (closing their stdin also stops them). Containers stay up.
      const killAll = () => { for (const child of procs.values()) { child.stdin.end('stop\n') } procs.clear() }
      server.httpServer?.on('close', killAll)
      process.once('exit', killAll)
    },
  }
}
