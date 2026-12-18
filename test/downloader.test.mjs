import test from 'node:test'
import assert from 'node:assert/strict'
import http from 'node:http'
import { createHash, randomBytes } from 'node:crypto'
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { apply, __internals } from '../index.js'

const { splitChunk, planChunks, partPath, loadManifest, saveManifest } = __internals
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const sha256 = (buf) => createHash('sha256').update(buf).digest('hex')

function makeCtx(jobsService) {
  const tools = new Map()
  const ctx = {
    tools: { register(def) { tools.set(def.name, def) } },
    get(name) { return name === 'jobs' ? jobsService : undefined },
  }
  return { ctx, tools }
}

/** Local HTTP server with HEAD + single-range GET (206), enough for curl's range requests. */
async function startRangeServer(payload, { headOk = true } = {}) {
  const server = http.createServer((req, res) => {
    const path = (req.url || '').split('?')[0]
    if (path !== '/file') { res.writeHead(404, { 'content-length': 0 }); res.end(); return }
    const total = payload.length
    if (req.method === 'HEAD') {
      if (!headOk) { res.writeHead(405, { 'content-length': 0 }); res.end(); return }
      res.writeHead(200, { 'Content-Length': total, 'Accept-Ranges': 'bytes', 'Content-Type': 'application/octet-stream' })
      res.end()
      return
    }
    const m = /^bytes=(\d+)-(\d*)$/.exec(req.headers.range || '')
    if (!m) {
      res.writeHead(200, { 'Content-Length': total, 'Accept-Ranges': 'bytes', 'Content-Type': 'application/octet-stream' })
      res.end(payload)
      return
    }
    const s = Number(m[1])
    const e = m[2] ? Math.min(Number(m[2]), total - 1) : total - 1
    if (s > e || s >= total) { res.writeHead(416, { 'Content-Range': `bytes */${total}` }); res.end(); return }
    const slice = payload.subarray(s, e + 1)
    res.writeHead(206, {
      'Content-Range': `bytes ${s}-${e}/${total}`,
      'Content-Length': slice.length,
      'Accept-Ranges': 'bytes',
      'Content-Type': 'application/octet-stream',
    })
    res.end(slice)
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address()
  return { server, url: `http://127.0.0.1:${port}/file`, close: () => new Promise((resolve) => { server.closeAllConnections?.(); server.close(() => resolve()) }) }
}

test('helpers: planChunks covers the whole file contiguously', () => {
  assert.deepEqual(planChunks(10, 3), [{ s: 0, e: 2 }, { s: 3, e: 5 }, { s: 6, e: 8 }, { s: 9, e: 9 }])
  const chunks = planChunks(2_600_000, 1_048_576)
  assert.equal(chunks[0].s, 0)
  assert.equal(chunks.at(-1).e, 2_599_999)
  for (let i = 1; i < chunks.length; i++) assert.equal(chunks[i].s, chunks[i - 1].e + 1)
})

test('helpers: partPath / manifest round trip', () => {
  const dir = mkdtempSync(join(tmpdir(), 'chunkdl-helpers-'))
  try {
    const parts = join(dir, 'file.bin.parts')
    mkdirSync(parts, { recursive: true })
    assert.equal(partPath(parts, 4096), join(parts, 'p4096.bin'))
    const m = { len: 100, chunkSize: 50, chunks: planChunks(100, 50) }
    saveManifest(parts, m)
    assert.deepEqual(loadManifest(parts, 100), m)
    assert.equal(loadManifest(parts, 999), null)
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('splitChunk: keeps downloaded prefix and requeues only the remaining halves', () => {
  const dir = mkdtempSync(join(tmpdir(), 'chunkdl-split-'))
  try {
    const s = 0, e = 4_000_000, cur = 1_000_000
    const ctx = {
      manifest: { len: 5_000_000, chunkSize: 5_000_000, chunks: [{ s, e }] },
      partsDir: dir,
      todo: [],
      job: { status: 'running' },
    }
    const r = splitChunk(ctx, { s, e }, cur)
    assert.equal(r.ok, true)
    assert.equal(ctx.manifest.chunks.length, 3)
    const sorted = [...ctx.manifest.chunks].sort((a, b) => a.s - b.s)
    assert.equal(sorted[0].s, 0)
    assert.equal(sorted[0].e, cur - 1)
    assert.equal(sorted[1].s, cur)
    assert.equal(sorted[2].e, e)
    for (let i = 1; i < sorted.length; i++) assert.equal(sorted[i].s, sorted[i - 1].e + 1)
    // prefix [0, cur-1] is already on disk; only remaining two parts should be queued
    assert.equal(ctx.todo.length, 2)
    assert.deepEqual(ctx.todo.map((c) => c.s), [sorted[1].s, sorted[2].s])
  } finally { rmSync(dir, { recursive: true, force: true }) }
})

test('chunk_download: returns a job immediately, downloads concurrently, verifies sha256 and cleans parts', async () => {
  const payload = randomBytes(2_600_000)
  const expected = sha256(payload)
  const srv = await startRangeServer(payload)
  const dir = mkdtempSync(join(tmpdir(), 'chunkdl-e2e-'))
  try {
    const { ctx, tools } = makeCtx()
    apply(ctx, {})
    assert.deepEqual([...tools.keys()].sort(), ['chunk_download', 'chunk_download_cancel', 'chunk_download_status'])

    const dest = join(dir, 'nested', 'file.bin')
    const t0 = Date.now()
    const start = await tools.get('chunk_download').execute({ url: srv.url, dest, segments: 4, chunk_mb: 1, expected_sha256: expected }, { agent: { id: 'a' } })
    const elapsed = Date.now() - t0
    assert.match(start.job, /^dl-/)
    assert.match(start.message, /后台下载已启动/)
    assert.ok(elapsed < 1500, `start should return immediately, took ${elapsed}ms`)

    let statusText = ''
    for (let i = 0; i < 200; i++) {
      const st = await tools.get('chunk_download_status').execute({ job: start.job })
      statusText = st.message
      if (statusText.includes('完成')) break
      if (statusText.includes('失败')) throw new Error('download failed: ' + statusText)
      await sleep(100)
    }
    assert.match(statusText, /完成/)
    assert.ok(existsSync(dest))
    assert.deepEqual(readFileSync(dest), payload)
    assert.equal(sha256(readFileSync(dest)), expected)
    assert.equal(existsSync(dest + '.parts'), false, '.parts should be removed after success')
    assert.match(statusText, /sha256|file\.bin/)
  } finally {
    await srv.close()
    rmSync(dir, { recursive: true, force: true })
  }
})

test('jobs panel integration: registers kind chunk-download, streams progress and exposes done outcome', async () => {
  const payload = randomBytes(1_500_000)
  const srv = await startRangeServer(payload)
  const dir = mkdtempSync(join(tmpdir(), 'chunkdl-jobs-'))
  try {
    const registered = []
    const progress = []
    const jobsService = {
      start(opts) { registered.push(opts); return 'reg-job-1' },
    }
    const { ctx, tools } = makeCtx(jobsService)
    apply(ctx, {})
    const dest = join(dir, 'file.bin')
    const start = await tools.get('chunk_download').execute({ url: srv.url, dest, segments: 4, chunk_mb: 1 }, { agent: { id: 'owner-1' }, callId: 'call-9' })
    assert.equal(start.job.startsWith('dl-'), true)
    assert.equal(registered.length, 1)
    assert.equal(registered[0].kind, 'chunk-download')
    assert.match(registered[0].label, /^下载 · file\.bin/)
    assert.equal(registered[0].owner, 'owner-1')
    assert.equal(registered[0].toolCall.callId, 'call-9')
    const handle = { updateProgress(line) { progress.push(line) } }
    const ctl = registered[0].run(handle)
    assert.equal(typeof ctl.cancel, 'function')
    const outcome = await Promise.race([ctl.done, sleep(20000).then(() => ({ status: 'timeout' }))])
    assert.equal(outcome.status, 'completed')
    assert.ok(progress.length >= 1)
    assert.match(progress[0], /MB\/s|MB/)
    // the registry id should resolve through chunk_download_status too
    const st = await tools.get('chunk_download_status').execute({ job: 'reg-job-1' })
    assert.match(st.message, /完成|进行中/)
    const list = await tools.get('chunk_download_status').execute({})
    assert.match(list.message, /后台任务：/)
  } finally {
    await srv.close()
    rmSync(dir, { recursive: true, force: true })
  }
})

test('expected_sha256 mismatch: task fails and .parts is retained', async () => {
  const payload = randomBytes(1_200_000)
  const srv = await startRangeServer(payload)
  const dir = mkdtempSync(join(tmpdir(), 'chunkdl-badsha-'))
  try {
    const { ctx, tools } = makeCtx()
    apply(ctx, {})
    const dest = join(dir, 'file.bin')
    const start = await tools.get('chunk_download').execute({ url: srv.url, dest, segments: 2, chunk_mb: 1, expected_sha256: '0'.repeat(64) })
    let statusText = ''
    for (let i = 0; i < 200; i++) {
      statusText = (await tools.get('chunk_download_status').execute({ job: start.job })).message
      if (statusText.includes('失败')) break
      await sleep(100)
    }
    assert.match(statusText, /失败/)
    assert.match(statusText, /sha256/)
    assert.equal(existsSync(dest + '.parts'), true)
  } finally {
    await srv.close()
    rmSync(dir, { recursive: true, force: true })
  }
})

test('cancel: unknown job is reported; failed probe marks job failed', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'chunkdl-err-'))
  const srv = await startRangeServer(randomBytes(10), { headOk: false })
  try {
    const { ctx, tools } = makeCtx()
    apply(ctx, {})
    const cancel = await tools.get('chunk_download_cancel').execute({ job: 'dl-nope' })
    assert.match(cancel.message, /不存在/)
    const start = await tools.get('chunk_download').execute({ url: srv.url, dest: join(dir, 'x.bin') })
    let statusText = ''
    for (let i = 0; i < 100; i++) {
      statusText = (await tools.get('chunk_download_status').execute({ job: start.job })).message
      if (statusText.includes('失败')) break
      await sleep(100)
    }
    assert.match(statusText, /失败/)
  } finally {
    await srv.close()
    rmSync(dir, { recursive: true, force: true })
  }
})
