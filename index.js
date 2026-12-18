/**
 * dsh-chunk-downloader — 多线程 HTTP 分段下载器（DSH Host 插件）。
 *
 * 特性：
 *   - 小分片工作池：默认每片 4MB、16 个并发 worker（可配，上限 32）；
 *   - 慢片/连续失败片自动对半拆开重排，保留已下载前缀；
 *   - 断点续传（.parts/manifest.json + part 文件）、顺序合并、流式 sha256 校验；
 *   - 始终后台执行：启动工具立即返回任务号，用状态/取消工具管理，并接入 DSH 后台任务面板；
 *   - 传输层调用系统 curl（Windows: curl.exe，其他平台: curl；可用环境变量 DSH_CHUNK_DOWNLOADER_CURL 覆盖）；
 *   - 不内置任何第三方镜像，也不主动探测本地网络服务；需要代理时显式传 proxy 参数。
 *
 * 请只下载你有权下载的内容。
 */
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, statSync, createWriteStream, createReadStream, rmSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';

const CURL = process.env.DSH_CHUNK_DOWNLOADER_CURL || (process.platform === 'win32' ? 'curl.exe' : 'curl');
const DEVNULL = process.platform === 'win32' ? 'NUL' : '/dev/null';
const jobs = new Map();

const MB = 1024 * 1024;
const DEFAULT_CHUNK_MB = 4;
const DEFAULT_WORKERS = 16;
const MAX_WORKERS = 32;
const MIN_SPLIT = 512 * 1024;    // 小于 512KB 的分片不再拆
const SLOW_BPS = 32 * 1024;      // 低于 32 KB/s 视为慢片（多 worker 共享带宽时不能把阈值定太高）
const SLOW_AFTER_MS = 20000;     // 慢片判定窗口
const MAX_ATTEMPTS = 4;
const IDLE_MS = 45000;           // 连上了但服务器 45 秒不给字节 → 判挂起

function newJobId() {
  return 'dl-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 6);
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

/** 运行一次 curl 并收集输出（探测用，带超时）。 */
function runArgs(args, timeoutMs = 60000) {
  return new Promise((resolve) => {
    let out = '';
    let err = '';
    let settled = false;
    let p;
    const finish = (code) => {
      if (settled) return;
      settled = true;
      clearTimeout(t);
      resolve({ code, out, err });
    };
    const t = setTimeout(() => {
      try { p && p.kill('SIGKILL'); } catch {}
      setTimeout(() => finish(-2), 500);
    }, timeoutMs);
    try {
      p = spawn(CURL, args, { windowsHide: true });
    } catch (e) {
      clearTimeout(t);
      return resolve({ code: -1, out: '', err: String(e) });
    }
    p.stdout.on('data', (d) => { out += d; });
    p.stderr.on('data', (d) => { err += d; if (err.length > 8000) err = err.slice(-8000); });
    p.on('close', (code) => finish(code));
    p.on('error', (e) => { err += String(e); finish(-1); });
  });
}

function partPath(partsDir, start) {
  return join(partsDir, `p${start}.bin`);
}

function manifestPath(partsDir) {
  return join(partsDir, 'manifest.json');
}

function loadManifest(partsDir, len) {
  try {
    const m = JSON.parse(readFileSync(manifestPath(partsDir), 'utf8'));
    if (m && m.len === len && Array.isArray(m.chunks) && m.chunks.length) return m;
  } catch {}
  return null;
}

function saveManifest(partsDir, m) {
  try { writeFileSync(manifestPath(partsDir), JSON.stringify(m)); } catch {}
}

function planChunks(len, chunkBytes) {
  const chunks = [];
  for (let s = 0; s < len; s += chunkBytes) {
    chunks.push({ s, e: Math.min(len - 1, s + chunkBytes - 1) });
  }
  return chunks;
}

/**
 * 把 curl 的一段 Range 追加进 part 文件，流式、带 stall 检测；可选「慢片检测」。
 * slowAfterMs 到点后若速度低于 slowBps 就 kill 掉（交给上层拆片）。
 */
function streamSegment(url, range, partPathArg, proxy, job, opts = {}) {
  return new Promise((resolve) => {
    const args = [
      '-sS', '-L', '-f',   // -f: HTTP 4xx/5xx 不输出错误页正文（否则 429 HTML 会被当成数据写进分片）
      '--connect-timeout', '20',
      '--speed-limit', '1024',   // 低于 1KB/s
      '--speed-time', '30',      // 持续 30 秒 → 判定断流
      '--max-time', '1800',      // 单片硬顶 30 分钟
      '-A', 'Mozilla/5.0', '-r', range,
    ];
    if (proxy) args.push('-x', proxy);
    args.push(url);

    let p;
    try {
      p = spawn(CURL, args, { windowsHide: true });
    } catch (e) {
      return resolve({ code: -1, size: 0, err: String(e), slow: false });
    }
    if (job) job.children.add(p);

    const ws = createWriteStream(partPathArg, { flags: 'a' });
    let err = '';
    let settled = false;
    let idleTimer = null;
    let lastDataAt = Date.now();
    let slowKilled = false;
    const startedAt = Date.now();
    let startSize = 0;
    try { startSize = existsSync(partPathArg) ? statSync(partPathArg).size : 0; } catch {}

    const finish = (code) => {
      if (settled) return;
      settled = true;
      if (idleTimer) { clearInterval(idleTimer); idleTimer = null; }
      if (job) job.children.delete(p);
      try {
        ws.end(() => {
          let size = 0;
          try { size = existsSync(partPathArg) ? statSync(partPathArg).size : 0; } catch {}
          resolve({ code, size, err, slow: slowKilled });
        });
      } catch {
        let size = 0;
        try { size = existsSync(partPathArg) ? statSync(partPathArg).size : 0; } catch {}
        resolve({ code, size, err, slow: slowKilled });
      }
    };

    // 空闲看门狗 + 慢片检测（每 1 秒看一眼）
    idleTimer = setInterval(() => {
      if (settled) return;
      const now = Date.now();
      if (now - lastDataAt >= IDLE_MS) {
        err += ` [idle-watchdog: ${IDLE_MS / 1000}s 无数据，判定挂起连接]`;
        try { p.kill('SIGKILL'); } catch {}
        return;
      }
      if (opts.slowAfterMs && opts.slowBps && (now - startedAt) >= opts.slowAfterMs) {
        let sizeNow = 0;
        try { sizeNow = existsSync(partPathArg) ? statSync(partPathArg).size : 0; } catch {}
        const speed = (sizeNow - startSize) / ((now - startedAt) / 1000);
        if (speed < opts.slowBps) {
          slowKilled = true;
          err += ` [slow: ${(speed / 1024).toFixed(0)}KB/s < ${(opts.slowBps / 1024).toFixed(0)}KB/s，交给上层拆片]`;
          try { p.kill('SIGKILL'); } catch {}
        }
      }
    }, 1000);
    p.stdout.on('data', () => { lastDataAt = Date.now(); });

    p.stdout.pipe(ws);
    ws.on('error', (e) => {
      err += ' ws:' + e.message;
      try { p.kill('SIGKILL'); } catch {}
      finish(-3);
    });
    p.stderr.on('data', (d) => { err += d; if (err.length > 8000) err = err.slice(-8000); });
    p.on('close', (code) => finish(code));
    p.on('error', (e) => { err += ' spawn:' + e.message; finish(-1); });
  });
}

/** 已下载字节数（下载中算 parts 之和，完成后算目标文件大小）。 */
function progressBytes(dest) {
  try {
    const partsDir = dest + '.parts';
    if (existsSync(partsDir)) {
      let n = 0;
      for (const f of readdirSync(partsDir)) {
        if (f.startsWith('p') && f.endsWith('.bin')) {
          try { n += statSync(join(partsDir, f)).size; } catch {}
        }
      }
      if (n > 0) return n;
    }
    if (existsSync(dest)) return statSync(dest).size;
  } catch {}
  return 0;
}

/** 流式合并 + 计算 sha256：内存占用恒定（8MB 块）。 */
async function mergeParts(ranges, dest) {
  const hash = createHash('sha256');
  const out = createWriteStream(dest);
  let total = 0;
  const write = (chunk) => new Promise((resolve, reject) => out.write(chunk, (e) => (e ? reject(e) : resolve())));
  try {
    for (const r of ranges) {
      const rs = createReadStream(r.path, { highWaterMark: 8 * 1024 * 1024 });
      for await (const chunk of rs) {
        total += chunk.length;
        hash.update(chunk);
        await write(chunk);
      }
    }
    await new Promise((resolve) => out.end(resolve));
    return { total, sha: hash.digest('hex') };
  } catch (e) {
    try { out.destroy(); } catch {}
    throw e;
  }
}

/** 把失败/太慢的分片对半拆开：保留已下好的前缀，拆出两块新的进队列。 */
function splitChunk(ctx, desc, curBytes) {
  const { s, e } = desc;
  if (e - s + 1 <= 2 * MIN_SPLIT) {
    return { ok: false, message: `分片 [${s}-${e}] 太小无法再拆` };
  }
  if (curBytes >= e - s + 1) return { ok: true };
  const nextStart = s + curBytes;
  const mid = Math.floor((nextStart + e) / 2);
  const fresh = [];
  if (curBytes > 0) fresh.push({ s, e: s + curBytes - 1 });
  fresh.push({ s: nextStart, e: mid });
  if (mid + 1 <= e) fresh.push({ s: mid + 1, e });
  const idx = ctx.manifest.chunks.findIndex((c) => c.s === s && c.e === e);
  if (idx >= 0) ctx.manifest.chunks.splice(idx, 1, ...fresh);
  else ctx.manifest.chunks.push(...fresh);
  saveManifest(ctx.partsDir, ctx.manifest);
  for (const c of fresh) {
    if (c.s === s && curBytes > 0) continue; // 已下好的前缀不用再下
    ctx.todo.push(c);
  }
  return { ok: true, split: true };
}

/** 下载一个分片（可续传、慢片/失败片会拆开重排）。 */
async function downloadChunk(ctx, desc) {
  const path = partPath(ctx.partsDir, desc.s);
  const expected = desc.e - desc.s + 1;
  const chunkSize = expected;
  let lastSize = -1;
  let stall = 0;
  let att = 0;
  let throttles = 0;

  while (att < MAX_ATTEMPTS) {
    if (ctx.job.status === 'cancelled') return { ok: false, cancelled: true };
    let cur = existsSync(path) ? statSync(path).size : 0;
    if (cur >= expected) return { ok: true };
    if (cur === lastSize) {
      stall += 1;
      if (stall >= 2) {
        if (chunkSize > 2 * MIN_SPLIT) return splitChunk(ctx, desc, cur);
        return { ok: false, message: `分片 [${desc.s}-${desc.e}] 连续无进展（${cur}/${expected}）` };
      }
    } else {
      stall = 0;
    }
    lastSize = cur;

    att += 1;
        // 重试时按路线列表轮换（默认只有一条直连/显式代理路线，相当于重试同一路线）
    const route = ctx.routes[Math.min(att - 1, ctx.routes.length - 1)];
    const res = await streamSegment(route.url, `${desc.s + cur}-${desc.e}`, path, route.proxy, ctx.job, {
      slowAfterMs: SLOW_AFTER_MS,
      slowBps: SLOW_BPS,
    });
    const now = existsSync(path) ? statSync(path).size : 0;
    if (now >= expected) return { ok: true };

    // 429 限流：不占重试名额、不算无进展，退避等待（最多 60 次，约几分钟）
    if (/429|Too Many/i.test(res.err || '')) {
      throttles += 1;
      if (throttles > 60) return { ok: false, message: `分片 [${desc.s}-${desc.e}] 被限流 429 太久` };
      lastSize = -1;
      stall = 0;
      att -= 1;
      await sleep(5000 + 2000 * Math.min(throttles, 5));
      continue;
    }
    // 太慢或已经失败过 → 拆成两半，交给空闲 worker
    if (chunkSize > 2 * MIN_SPLIT && (res.slow || att >= 2)) {
      return splitChunk(ctx, desc, now);
    }
    await sleep(1000 * att);
  }
  const cur = existsSync(path) ? statSync(path).size : 0;
  return { ok: false, message: `分片 [${desc.s}-${desc.e}] 重试 ${MAX_ATTEMPTS} 次未完成（${cur}/${expected}）` };
}

async function downloadFile(args, job) {
  const url = String(args?.url || '');
  const dest = String(args?.dest || '');
  if (!url || !dest) return { ok: false, message: '参数缺失：url 与 dest 必填' };
  const proxy = args?.proxy ? String(args.proxy) : '';
  const resume = !(args?.resume === false || args?.resume === 'false' || args?.resume === '0');
  const nRaw = Number(args?.segments);
  const workers = Math.min(MAX_WORKERS, Math.max(1, Number.isFinite(nRaw) && nRaw > 0 ? Math.floor(nRaw) : DEFAULT_WORKERS));
  const chunkRaw = Number(args?.chunk_mb);
  const chunkMb = Math.min(64, Math.max(1, Number.isFinite(chunkRaw) && chunkRaw > 0 ? chunkRaw : DEFAULT_CHUNK_MB));
  const chunkBytes = Math.floor(chunkMb * MB);
  const expect = args?.expected_sha256 ? String(args.expected_sha256).toLowerCase() : '';

  const partsDir = dest + '.parts';

  // 0) 路线：默认直连；只有显式传入 proxy 才走代理（不扫描本机端口、不内置第三方镜像）
  const route = { label: proxy ? 'HTTP 代理' : '直连', url, proxy };

  // 1) 探测总长度与 Range 支持：HEAD 拿 Content-Length / Accept-Ranges；没有 Accept-Ranges 再用 Range 0-0 验证
  let len = 0;
  let rangeOk = false;
  let lastErr = '';
  if (job && job.status === 'cancelled') return { ok: false, message: '任务已取消' };
  const hr = await runArgs(['-sS', '-L', '-I', '--connect-timeout', '10', '--max-time', '15', ...(proxy ? ['-x', proxy] : []), url], 20000);
  for (const line of hr.out.split('\n')) {
    const m = line.match(/content-length:\s*(\d+)/i); if (m) len = Number(m[1]);
    if (/accept-ranges:\s*bytes/i.test(line)) rangeOk = true;
  }
  if (len > 0) {
    if (!rangeOk) {
      const probe = await runArgs(['-sS', '-L', '--connect-timeout', '10', '--max-time', '15', ...(proxy ? ['-x', proxy] : []), '-r', '0-0', '-o', DEVNULL, '-w', '%{http_code}', url], 20000);
      if (String(probe.out).trim().includes('206')) rangeOk = true;
    }
  } else {
    lastErr = `curl code=${hr.code} ${hr.err.slice(0, 160)}`;
  }
  if (len <= 0) return { ok: false, message: `探测失败：拿不到 Content-Length（${lastErr}）` };
  if (job) job.total = len;

  // 2) 进入下载阶段（单一路线，不额外测速下载）
  const ranked = [{ ...route, ok: true, speed: 0 }];
  if (job) {
    job.routeLabel = route.label + (proxy ? ` (${proxy})` : '');
    job.phase = 'downloading';
  }

  const effChunk = rangeOk ? chunkBytes : len;

  mkdirSync(dirname(dest), { recursive: true });
  if (!resume) rmSync(partsDir, { recursive: true, force: true });
  mkdirSync(partsDir, { recursive: true });

  let manifest = resume ? loadManifest(partsDir, len) : null;
  if (!manifest) {
    rmSync(partsDir, { recursive: true, force: true });
    mkdirSync(partsDir, { recursive: true });
    manifest = { len, chunkSize: effChunk, chunks: planChunks(len, effChunk) };
    saveManifest(partsDir, manifest);
  }

  const todo = [];
  for (const c of manifest.chunks) {
    const p = partPath(partsDir, c.s);
    let cur = 0;
    try { cur = existsSync(p) ? statSync(p).size : 0; } catch {}
    if (cur < c.e - c.s + 1) todo.push(c);
  }
  if (job) job.chunkCount = manifest.chunks.length;
  if (job) job.workers = workers;

  const ctx = { job, partsDir, manifest, todo, routes: ranked, workers };

  // 3) 工作池：成功/拆片都算工作结束，失败才停
  const t0 = Date.now();
  let active = 0;
  let firstError = null;
  const workerCount = Math.max(1, Math.min(workers, todo.length || 1));
  const runWorker = async () => {
    while (true) {
      if (job.status === 'cancelled') return;
      if (firstError) return;
      const c = todo.shift();
      if (!c) {
        if (active === 0) return;
        await sleep(80);
        continue;
      }
      active += 1;
      try {
        const r = await downloadChunk(ctx, c);
        if (!r.ok && !firstError) firstError = r;
      } catch (e) {
        if (!firstError) firstError = { ok: false, message: String(e?.message || e) };
      } finally {
        active -= 1;
      }
    }
  };
  await Promise.all(Array.from({ length: workerCount }, () => runWorker()));

  if (job.status === 'cancelled') return { ok: false, message: '任务已取消' };
  if (firstError) return { ok: false, message: firstError.message || '下载失败' };

  // 4) 校验分片连续覆盖 + 合并 + 流式 sha256
  if (job) job.phase = 'merging';
  const chunks = [...manifest.chunks].sort((a, b) => a.s - b.s);
  let expectPos = 0;
  for (const c of chunks) {
    if (c.s !== expectPos) return { ok: false, message: `分片不连续：期望 ${expectPos}，实际 ${c.s}` };
    expectPos = c.e + 1;
  }
  if (expectPos !== len) return { ok: false, message: `分片未覆盖全文件（${expectPos}/${len}）` };

  const ranges = chunks.map((c) => ({ path: partPath(partsDir, c.s) }));
  const { total, sha } = await mergeParts(ranges, dest);
  const seconds = (Date.now() - t0) / 1000;
  const mbps = total / 1e6 / Math.max(seconds, 0.001);

  if (expect && sha !== expect) {
    return {
      ok: false, path: dest, bytes: total, seconds: Math.round(seconds), mbps: Number(mbps.toFixed(2)),
      segments: workers, sha256: sha,
      message: `sha256 不符：${sha}（期望 ${expect}）；分片保留在 ${partsDir}`,
    };
  }
  rmSync(partsDir, { recursive: true, force: true });
  const result = {
    ok: true, path: dest, bytes: total, seconds: Math.round(seconds), mbps: Number(mbps.toFixed(2)),
    segments: workers, route: job.routeLabel || '',
    sha256: sha,
    message: `下载完成：${dest}（${(total / 1e6).toFixed(1)} MB，${workers} worker，${mbps.toFixed(2)} MB/s，${seconds.toFixed(1)} s）路线：${job.routeLabel || '-'}，sha256=${sha.slice(0, 16)}…`,
  };
  if (expect) result.sha256_ok = true;
  return result;
}

/** 起一个后台任务，返回任务号。所有工具入口都走这里，保证立即返回。 */
function startJob(args) {
  const id = newJobId();
  let resolveDone;
  const donePromise = new Promise((resolve) => { resolveDone = resolve; });
  const job = {
    id,
    donePromise,
    url: String(args?.url || ''),
    dest: String(args?.dest || ''),
    status: 'running',
    startedAt: Date.now(),
    finishedAt: null,
    error: null,
    result: null,
    total: 0,
    children: new Set(),
    phase: 'queued',
    routeLabel: null,
    chunkCount: 0,
    workers: 0,
  };
  job.resolveDone = resolveDone;
  jobs.set(id, job);

  downloadFile(args, job)
    .then((r) => {
      if (job.status === 'cancelled') { job.finishedAt = Date.now(); resolveDone({ status: 'killed', detail: 'cancelled' }); return; }
      if (!r || r.ok === false || !r.path) {
        job.status = 'failed';
        job.error = (r && r.message) || '未知错误';
        job.phase = 'failed';
        resolveDone({ status: 'failed', detail: job.error });
      } else {
        job.status = 'done';
        job.result = r;
        job.phase = 'done';
        resolveDone({ status: 'completed', detail: `完成 ${(r.bytes / 1e6).toFixed(1)} MB · ${r.mbps.toFixed(2)} MB/s`, result: r.message });
      }
    })
    .catch((e) => {
      if (job.status === 'cancelled') { job.finishedAt = Date.now(); resolveDone({ status: 'killed', detail: 'cancelled' }); return; }
      job.status = 'failed';
      job.error = String(e?.message || e);
      job.phase = 'failed';
      resolveDone({ status: 'failed', detail: job.error });
    })
    .finally(() => {
      if (!job.finishedAt) job.finishedAt = Date.now();
      job.children.clear();
    });

  return job;
}

/** 取消一个下载任务（工具和 DSH 后台面板的停止按钮共用）。 */
function cancelDownloadJob(job, reason) {
  if (!job || job.status !== 'running') return 0;
  job.status = 'cancelled';
  job.finishedAt = Date.now();
  let killed = 0;
  for (const p of job.children) {
    try { p.kill('SIGKILL'); killed += 1; } catch {}
  }
  job.children.clear();
  try { job.resolveDone?.({ status: 'killed', detail: reason ? `cancelled: ${reason}` : 'cancelled' }); } catch {}
  return killed;
}

/** 给 DSH 后台任务面板用的一行实时进度。 */
function progressText(j) {
  const done = progressBytes(j.dest);
  const total = j.total || j.result?.bytes || 0;
  const secs = ((j.finishedAt || Date.now()) - j.startedAt) / 1000;
  const mbps = secs > 0 ? done / 1e6 / secs : 0;
  const pct = total > 0 ? ((done / total) * 100).toFixed(1) : '?';
  const phase = j.phase === 'merging' ? '合并校验' : j.phase === 'queued' ? '准备中' : '';
  return `${pct}% · ${(done / 1e6).toFixed(1)}/${(total / 1e6).toFixed(1)} MB · ${mbps.toFixed(2)} MB/s${j.routeLabel ? ` · ${j.routeLabel}` : ''}${phase ? ` · ${phase}` : ''}`;
}

// 仅供测试使用的内部函数导出（不影响插件接口）
export const __internals = { splitChunk, planChunks, partPath, loadManifest, saveManifest };

export const inject = ['tools'];

export function apply(ctx, config) {
  // DSH 后台任务注册表（可选）：挂到左上角「后台任务」面板，实时显示进度 + 可点停止。
  const jobsReg = (() => { try { return typeof ctx.get === 'function' ? ctx.get('jobs') : undefined; } catch { return undefined; } })();
  ctx.tools.register({
    name: 'chunk_download',
    description:
      'HTTP 多线程分片下载（**始终后台执行，立即返回任务号，绝不阻塞对话**）：用 HTTP Range 把小分片工作池并发下载（默认每片 4MB / 16 worker），' +
      '慢片/失败片自动对半拆开重排，支持断点续传、顺序合并与可选 sha256 校验。' +
      '返回 job 号后请用 chunk_download_status 查进度；请只下载你有权下载的内容。',
    parameters: {
      url: { type: 'string', description: '下载链接（http/https，支持 302 跳转）', required: true },
      dest: { type: 'string', description: '落盘绝对路径（含文件名）', required: true },
      segments: { type: 'number', description: '并发 worker 数，默认 16，上限 32' },
      chunk_mb: { type: 'number', description: '每个分片大小（MB），默认 4，范围 1~64' },
      proxy: { type: 'string', description: '可选：显式指定 HTTP 代理，如 http://127.0.0.1:8080；留空则直连（curl 自身仍会读取 HTTPS_PROXY 等环境变量）' },
      expected_sha256: { type: 'string', description: '可选；合并后校验的 sha256，不符则失败并保留分片' },
      resume: { type: 'boolean', description: '默认 true：复用已有 part 文件续传；false 则清空重下' },
    },
    output: {
      schema: {
        type: 'object',
        properties: {
          job: { type: 'string', description: '后台任务号' },
          message: { type: 'string', description: '说明' },
        },
        required: ['job', 'message'],
        additionalProperties: false,
      },
      render: (args, value) => [{ type: 'text', text: (value && value.message) || JSON.stringify(value) }],
    },
    async execute(args, exec) {
      const job = startJob(args);
      // 注册进 DSH 后台任务面板（失败也不影响下载本身）
      try {
        if (jobsReg) {
          const owner = exec?.agent?.id;
          const label = '下载 · ' + (args?.dest ? basename(String(args.dest)) : String(args?.url || 'download')).slice(0, 90);
          const regId = jobsReg.start({
            kind: 'chunk-download',
            label,
            ...(owner ? { owner } : {}),
            ...(exec?.callId ? { toolCall: { callId: exec.callId, rootCallId: exec.rootCallId ?? exec.callId } } : {}),
            run(handle) {
              let last = '';
              try { handle.updateProgress(progressText(job)); } catch {}
              const timer = setInterval(() => {
                try {
                  const line = progressText(job);
                  if (line !== last) { last = line; handle.updateProgress(line); }
                } catch {}
              }, 1000);
              const done = job.donePromise.then((outcome) => {
                clearInterval(timer);
                try { handle.updateProgress(progressText(job)); } catch {}
                return outcome;
              });
              return {
                cancel(reason) { cancelDownloadJob(job, reason); },
                done,
              };
            },
          });
          job.registryId = regId;
          if (regId) jobs.set(regId, job); // 允许用 DSH 任务号查 chunk_download_status
        }
      } catch (e) {
        // 没有 jobs 服务 / 注册失败：照常下载，只是不在面板显示
      }
      return {
        job: job.id,
        message: `后台下载已启动：${job.id}\n目标：${job.dest}\n立即返回，不阻塞对话；用 chunk_download_status（job=${job.id}）查进度。`,
      };
    },
  });

  ctx.tools.register({
    name: 'chunk_download_status',
    description: '查询 chunk_download 后台任务：状态（running/done/failed/cancelled）、已下载字节、总大小、平均速度、当前路线与阶段。也可查询全部后台任务（省略 job）。',
    parameters: {
      job: { type: 'string', description: '任务号（chunk_download 返回的 job 字段）；省略则列出所有任务' },
    },
    output: {
      schema: {
        type: 'object',
        properties: { message: { type: 'string', description: '任务状态说明' } },
        required: ['message'],
        additionalProperties: false,
      },
      render: (args, value) => [{ type: 'text', text: (value && value.message) || JSON.stringify(value) }],
    },
    async execute(args) {
      const id = args?.job ? String(args.job) : '';
      if (!id) {
        if (jobs.size === 0) return { message: '当前没有后台下载任务。' };
        const lines = [];
        for (const j of jobs.values()) {
          lines.push(`${j.id}  ${j.status}  ${j.url.slice(0, 60)}`);
        }
        return { message: '后台任务：\n' + lines.join('\n') };
      }
      const j = jobs.get(id);
      if (!j) return { message: `任务 ${id} 不存在（可能已完成清理，或 DSH 重启过——后台任务表在内存里，重启即丢）。` };
      const done = progressBytes(j.dest);
      j.doneBytes = done;
      const total = j.total || j.result?.bytes || 0;
      const secs = ((j.finishedAt || Date.now()) - j.startedAt) / 1000;
      const mbps = secs > 0 ? done / 1e6 / secs : 0;
      const routeLine = j.routeLabel ? `\n路线：${j.routeLabel}` : '';
      const phaseLine = j.phase ? `\n阶段：${j.phase}` : '';
      if (j.status === 'done') {
        return { message: `任务 ${id}：完成 ✅\n${j.dest}\n${(done / 1e6).toFixed(1)} MB，${mbps.toFixed(2)} MB/s 平均${routeLine}\n${j.result?.message || ''}` };
      }
      if (j.status === 'failed') {
        return { message: `任务 ${id}：失败 ❌\n${j.error || '未知错误'}${routeLine}` };
      }
      if (j.status === 'cancelled') {
        return { message: `任务 ${id}：已取消（已下载分片保留，可续传）\n${j.dest}` };
      }
      const pct = total > 0 ? (done / total * 100).toFixed(1) : '?';
      const eta = total > 0 && done > 0 ? Math.round((total - done) / (done / Math.max(secs, 1)) / 60) : null;
      return {
        message: `任务 ${id}：进行中 🔄\n已下载 ${(done / 1e6).toFixed(1)} MB / ${(total / 1e6).toFixed(1)} MB（${pct}%）\n平均 ${mbps.toFixed(2)} MB/s${eta !== null ? `，预计剩余 ~${eta} 分钟` : ''}${phaseLine}${routeLine}\n${j.dest}`,
      };
    },
  });

  ctx.tools.register({
    name: 'chunk_download_cancel',
    description: '取消一个后台下载任务：立即 kill 它派生的 curl 子进程，已下载的 part 保留、可续传。',
    parameters: {
      job: { type: 'string', description: '任务号', required: true },
    },
    output: {
      schema: {
        type: 'object',
        properties: { message: { type: 'string', description: '取消结果说明' } },
        required: ['message'],
        additionalProperties: false,
      },
      render: (args, value) => [{ type: 'text', text: (value && value.message) || JSON.stringify(value) }],
    },
    async execute(args) {
      const id = args?.job ? String(args.job) : '';
      const j = jobs.get(id);
      if (!j) return { message: `任务 ${id} 不存在。` };
      if (j.status !== 'running') return { message: `任务 ${id} 已是 ${j.status} 状态。` };
      const killed = cancelDownloadJob(j, 'tool cancel');
      return { message: `任务 ${id} 已取消（kill 了 ${killed} 个 curl）；已下载分片保留，可续传。` };
    },
  });
}
