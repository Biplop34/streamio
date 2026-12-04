const axios = require('axios');
const cheerio = require('cheerio');
const ptt = require('parse-torrent-title');
const fs = require('fs');
const path = require('path');
const http = require('http');
const { execSync } = require('child_process');
const EventEmitter = require('events');

const scraperEvents = new EventEmitter();

const SERVERS = [
  'http://index.circleftp.net',
  'http://index1.circleftp.net',
  'http://index2.circleftp.net',
  'http://ftp2.circleftp.net',
  'http://ftp3.circleftp.net',
  'http://ftp4.circleftp.net',
  'http://ftp5.circleftp.net',
  'http://ftp6.circleftp.net',
  'http://ftp7.circleftp.net',
  'http://ftp8.circleftp.net',
  'http://ftp9.circleftp.net',
  'http://ftp10.circleftp.net',
  'http://ftp11.circleftp.net',
  'http://ftp12.circleftp.net',
  'http://ftp13.circleftp.net',
  'http://ftp14.circleftp.net',
  'http://ftp15.circleftp.net',
  'http://ftp16.circleftp.net',
  'http://ftp17.circleftp.net'
];

const initialStatuses = {};
SERVERS.forEach(s => { initialStatuses[s] = 'pending'; });

const state = {
  isRunning: false,
  isPaused: false,
  currentServer: 'Idle',
  serverCounts: {},
  serverStatuses: initialStatuses, // 'pending' | 'scanning' | 'done' | 'error'
  totalServers: SERVERS.length,
  completedServers: 0,
  foldersScanned: 0,
  foldersPending: 0,
  foldersSkippedUnchanged: 0,
  liveMediaFound: 0,
  lastSync: 'Never',
  lastScanTime: 'Never',
  lastNewFilesCount: 0,
  lastNewFilesList: []
};

function log(message, type = 'info') {
  console.log(message);
  scraperEvents.emit('log', { message, type });
}

function pauseScraper() {
  if (state.isRunning && !state.isPaused) {
    state.isPaused = true;
    log('⏸ স্ক্র্যাপিং সাময়িকভাবে পজ (Pause) করা হয়েছে।', 'warn');
  }
}

function resumeScraper() {
  if (state.isRunning && state.isPaused) {
    state.isPaused = false;
    log('▶ স্ক্র্যাপিং আবার চালু (Resume) করা হয়েছে।', 'ok');
    scraperEvents.emit('resume');
  }
}

async function waitIfPaused() {
  while (state.isPaused && state.isRunning) {
    await new Promise(resolve => {
      const timer = setTimeout(resolve, 400);
      scraperEvents.once('resume', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  }
}

const VIDEO_EXTS = /\.(mp4|mkv|avi|webm|m4v|mov)$/i;
const DATA_DIR = path.join(__dirname, 'data');
const CACHE_FILE = path.join(DATA_DIR, 'folder_cache.json');
const CHUNK_SIZE = 15000;

const FOLDER_CONCURRENCY = 35;
const SERVER_CONCURRENCY = 8;

const httpAgent = new http.Agent({ keepAlive: true, maxSockets: 350 });
const client = axios.create({
  timeout: 10000,
  httpAgent,
  headers: { 'User-Agent': 'Mozilla/5.0' }
});

function loadExistingLibrary() {
  const existingMap = new Map();
  const localIndex = path.join(DATA_DIR, 'index.json');
  if (fs.existsSync(localIndex)) {
    try {
      const idx = JSON.parse(fs.readFileSync(localIndex, 'utf-8'));
      for (const chunkFile of idx.chunks) {
        const chunkPath = path.join(DATA_DIR, chunkFile);
        if (fs.existsSync(chunkPath)) {
          const items = JSON.parse(fs.readFileSync(chunkPath, 'utf-8'));
          for (const item of items) {
            existingMap.set(item.id, item);
          }
        }
      }
    } catch (_) {}
  }
  return existingMap;
}

function loadFolderCache() {
  if (fs.existsSync(CACHE_FILE)) {
    try {
      return JSON.parse(fs.readFileSync(CACHE_FILE, 'utf-8'));
    } catch (_) {}
  }
  return {};
}

function saveFolderCache(cacheObj) {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    fs.writeFileSync(CACHE_FILE, JSON.stringify(cacheObj));
  } catch (_) {}
}

function loadSavedHistory() {
  const historyPath = path.join(DATA_DIR, 'last_scan_report.json');
  if (fs.existsSync(historyPath)) {
    try {
      const saved = JSON.parse(fs.readFileSync(historyPath, 'utf-8'));
      state.lastScanTime = saved.lastScanTime || 'Never';
      state.lastNewFilesCount = saved.lastNewFilesCount || 0;
      state.lastNewFilesList = saved.lastNewFilesList || [];
    } catch (_) {}
  }
}

async function fetchH5aiItems(baseUrl, dirPath) {
  try {
    const apiRes = await client.post(`${baseUrl}/_h5ai/public/index.php`, {
      action: 'get',
      items: { href: dirPath, what: 1 }
    });
    if (apiRes.data && Array.isArray(apiRes.data.items)) {
      return apiRes.data.items.map(item => ({
        href: item.href,
        isDir: item.href.endsWith('/'),
        size: item.size || 0,
        time: item.time || 0
      }));
    }
  } catch (_) {}

  try {
    const htmlRes = await client.get(`${baseUrl}${dirPath}`);
    const $ = cheerio.load(htmlRes.data);
    const items = [];
    $('a').each((_, el) => {
      const href = $(el).attr('href');
      if (!href || href.startsWith('?') || href.startsWith('http') || href === '../' || href === '/') return;
      const fullHref = href.startsWith('/') ? href : `${dirPath}${href}`;
      if (fullHref.length <= dirPath.length) return;
      items.push({
        href: fullHref,
        isDir: fullHref.endsWith('/'),
        size: 0,
        time: 0
      });
    });
    return items;
  } catch (err) {
    return [];
  }
}

function parseMediaItem(baseUrl, href, shortName) {
  const id = `cftp_${Buffer.from(baseUrl + href).toString('base64url').slice(0, 24)}`;
  const rawFileName = decodeURIComponent(href.split('/').pop());
  const parentFolder = decodeURIComponent(href.split('/').slice(-2, -1)[0] || '');
  const parsed = ptt.parse(rawFileName);
  const folderParsed = ptt.parse(parentFolder);

  const title = parsed.title || folderParsed.title || rawFileName.replace(VIDEO_EXTS, '');
  const year = parsed.year || folderParsed.year || null;
  const isSeries = Boolean(parsed.season !== undefined || parsed.episode !== undefined || /S\d+E\d+|Season|Episode/i.test(href));

  return {
    id,
    title: title.trim(),
    year,
    type: isSeries ? 'series' : 'movie',
    season: parsed.season || 1,
    episode: parsed.episode || 1,
    resolution: parsed.resolution || 'HD',
    fileName: rawFileName,
    server: shortName,
    url: `${baseUrl}${href}`
  };
}

async function crawlServer(baseUrl, existingMap, folderCache) {
  const queue = [{ path: '/', mtime: 0 }];
  const visited = new Set(['/']);
  const mediaList = [];
  let activeWorkers = 0;
  const shortName = baseUrl.replace('http://', '');

  state.foldersPending += 1;

  return new Promise((resolve) => {
    async function next() {
      if (state.isPaused) {
        await waitIfPaused();
      }

      while (!state.isPaused && activeWorkers < FOLDER_CONCURRENCY && queue.length > 0) {
        const current = queue.shift();
        const currentPath = current.path;
        const cacheKey = `${baseUrl}${currentPath}`;
        activeWorkers++;

        const cachedEntry = folderCache[cacheKey];
        if (current.mtime > 0 && cachedEntry && cachedEntry.mtime === current.mtime && Array.isArray(cachedEntry.items)) {
          state.foldersScanned += 1;
          state.foldersSkippedUnchanged += 1;
          state.foldersPending = Math.max(0, state.foldersPending - 1);

          for (const subDir of (cachedEntry.subDirs || [])) {
            if (!visited.has(subDir.path)) {
              visited.add(subDir.path);
              queue.push(subDir);
              state.foldersPending += 1;
            }
          }
          for (const item of cachedEntry.items) {
            mediaList.push(item);
            state.liveMediaFound += 1;
          }
          state.serverCounts[baseUrl] = mediaList.length;
          activeWorkers--;
          continue;
        }

        fetchH5aiItems(baseUrl, currentPath)
          .then((items) => {
            state.foldersScanned += 1;
            state.foldersPending = Math.max(0, state.foldersPending - 1);

            const folderMedia = [];
            const subDirs = [];

            for (const item of items) {
              if (item.isDir) {
                if (!visited.has(item.href) && !item.href.includes('_h5ai')) {
                  visited.add(item.href);
                  const dirObj = { path: item.href, mtime: item.time || 0 };
                  subDirs.push(dirObj);
                  queue.push(dirObj);
                  state.foldersPending += 1;
                }
              } else if (VIDEO_EXTS.test(item.href)) {
                const id = `cftp_${Buffer.from(baseUrl + item.href).toString('base64url').slice(0, 24)}`;
                const mediaObj = existingMap.get(id) || parseMediaItem(baseUrl, item.href, shortName);
                folderMedia.push(mediaObj);
                mediaList.push(mediaObj);
                state.liveMediaFound += 1;
              }
            }

            if (current.mtime > 0) {
              folderCache[cacheKey] = {
                mtime: current.mtime,
                subDirs,
                items: folderMedia
              };
            }

            state.serverCounts[baseUrl] = mediaList.length;
            if (state.foldersScanned % 150 === 0) {
              log(`[${shortName}] ${visited.size} ফোল্ডার চেক হয়েছে | ফাইল: ${mediaList.length}`, 'info');
            }
          })
          .catch(() => {
            state.foldersScanned += 1;
            state.foldersPending = Math.max(0, state.foldersPending - 1);
          })
          .finally(() => {
            activeWorkers--;
            if (queue.length === 0 && activeWorkers === 0) {
              resolve(mediaList);
            } else {
              next();
            }
          });
      }

      if (queue.length === 0 && activeWorkers === 0) {
        resolve(mediaList);
      }
    }

    scraperEvents.on('resume', next);
    next();
  });
}

function saveChunkedJson(allMedia, newItems) {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  for (const file of fs.readdirSync(DATA_DIR)) {
    if (file.startsWith('library_part_') && file.endsWith('.json')) {
      fs.unlinkSync(path.join(DATA_DIR, file));
    }
  }

  const chunks = [];
  for (let i = 0; i < allMedia.length; i += CHUNK_SIZE) {
    const partIndex = chunks.length + 1;
    const fileName = `library_part_${partIndex}.json`;
    const slice = allMedia.slice(i, i + CHUNK_SIZE);
    fs.writeFileSync(path.join(DATA_DIR, fileName), JSON.stringify(slice));
    chunks.push(fileName);
  }

  const nowStr = new Date().toLocaleString();
  const reportData = {
    lastScanTime: nowStr,
    lastNewFilesCount: newItems.length,
    lastNewFilesList: newItems.slice(0, 300).map(m => ({
      title: m.title,
      fileName: m.fileName,
      type: m.type,
      server: m.server || ''
    }))
  };

  state.lastScanTime = reportData.lastScanTime;
  state.lastNewFilesCount = reportData.lastNewFilesCount;
  state.lastNewFilesList = reportData.lastNewFilesList;

  fs.writeFileSync(path.join(DATA_DIR, 'last_scan_report.json'), JSON.stringify(reportData, null, 2));

  const indexData = {
    updatedAt: new Date().toISOString(),
    totalItems: allMedia.length,
    newItemsAdded: newItems.length,
    chunks
  };
  fs.writeFileSync(path.join(DATA_DIR, 'index.json'), JSON.stringify(indexData, null, 2));
  log(`ডেটা ${chunks.length} টি ছোট JSON ফাইলে সেভ হয়েছে। নতুন ফাইল: ${newItems.length} টি।`, 'ok');
}

function syncToGitHub(newCount) {
  const token = process.env.GITHUB_TOKEN;
  const repo = process.env.GITHUB_REPO;
  if (!token || !repo) {
    log('GITHUB_TOKEN বা GITHUB_REPO সেট করা নেই, তাই GitHub পুশ স্কিপ করা হলো।', 'err');
    return;
  }

  try {
    log('নতুন ফাইল পাওয়া গেছে! সাথে সাথে GitHub-এ পুশ করা হচ্ছে...', 'info');
    const remoteUrl = `https://x-access-token:${token}@github.com/${repo}.git`;
    const gitOpts = { cwd: __dirname, stdio: 'pipe' };

    if (!fs.existsSync(path.join(__dirname, '.git'))) {
      execSync('git init', gitOpts);
      execSync('git branch -M main', gitOpts);
      execSync(`git remote add origin ${remoteUrl}`, gitOpts);
    } else {
      execSync(`git remote set-url origin ${remoteUrl}`, gitOpts);
    }

    execSync('git config user.name "CircleFTP Bot"', gitOpts);
    execSync('git config user.email "bot@circleftp.local"', gitOpts);
    execSync('git add data/index.json data/last_scan_report.json data/library_part_*.json', gitOpts);

    try {
      execSync('git diff --staged --quiet', gitOpts);
      log('GitHub-এ পাঠানোর মতো কোনো পরিবর্তন পাওয়া যায়নি।', 'info');
      return;
    } catch (_) {}

    execSync(`git commit -m "Added ${newCount} new files (${new Date().toISOString()})"`, gitOpts);
    execSync('git push -u origin main --force', gitOpts);
    state.lastSync = new Date().toLocaleString();
    log(`সফলভাবে ${newCount} টি নতুন ফাইলসহ ডেটা GitHub-এ আপলোড হয়েছে!`, 'ok');
  } catch (err) {
    log(`GitHub পুশ ব্যর্থ হয়েছে: ${err.message}`, 'err');
  }
}

async function runScraper() {
  if (state.isRunning) return;
  state.isRunning = true;
  state.isPaused = false;
  state.totalServers = SERVERS.length;
  state.completedServers = 0;
  state.foldersScanned = 0;
  state.foldersPending = 0;
  state.foldersSkippedUnchanged = 0;
  state.liveMediaFound = 0;
  state.serverCounts = {};

  SERVERS.forEach(s => {
    state.serverStatuses[s] = 'pending';
    state.serverCounts[s] = 0;
  });

  const startTime = Date.now();
  const existingMap = loadExistingLibrary();
  const folderCache = loadFolderCache();

  log(`আল্ট্রা-ফাস্ট ফুল স্ক্যান শুরু (${SERVER_CONCURRENCY}টি সার্ভার × ${FOLDER_CONCURRENCY} ফোল্ডার একসাথে | আগের ফাইল: ${existingMap.size})...`, 'info');

  let allMedia = [];
  const serverQueue = [...SERVERS];
  const activeServers = new Set();

  async function serverWorker() {
    while (serverQueue.length > 0) {
      await waitIfPaused();
      const server = serverQueue.shift();
      if (!server) break;

      const shortName = server.replace('http://', '');
      activeServers.add(shortName);
      state.serverStatuses[server] = 'scanning';
      state.currentServer = Array.from(activeServers).join(', ');

      try {
        const items = await crawlServer(server, existingMap, folderCache);
        state.serverCounts[server] = items.length;
        state.serverStatuses[server] = 'done';
        log(`✓ ${shortName} সম্পন্ন: ${items.length} টি ফাইল`, 'ok');
        allMedia = allMedia.concat(items);
      } catch (e) {
        state.serverCounts[server] = 0;
        state.serverStatuses[server] = 'error';
        log(`✗ ${shortName} স্ক্যান করতে সমস্যা হয়েছে`, 'err');
      } finally {
        activeServers.delete(shortName);
        state.completedServers += 1;
        state.currentServer = activeServers.size > 0 ? Array.from(activeServers).join(', ') : 'Finishing...';
      }
    }
  }

  const workers = Array.from({ length: SERVER_CONCURRENCY }, () => serverWorker());
  await Promise.all(workers);

  saveFolderCache(folderCache);

  const newItems = allMedia.filter(item => !existingMap.has(item.id));
  saveChunkedJson(allMedia, newItems);

  const elapsedSec = ((Date.now() - startTime) / 1000).toFixed(1);

  if (newItems.length > 0 || existingMap.size === 0) {
    log(`${elapsedSec} সেকেন্ডে স্ক্যান শেষ! ${newItems.length} টি নতুন ফাইল পাওয়া গেছে — GitHub-এ পাঠানো হচ্ছে...`, 'ok');
    syncToGitHub(newItems.length);
  } else {
    log(`${elapsedSec} সেকেন্ডে সব ১৯টি সার্ভার চেক শেষ! কোনো নতুন ফাইল পাওয়া যায়নি।`, 'info');
  }

  state.isRunning = false;
  state.isPaused = false;
  state.currentServer = 'Idle';
  state.foldersPending = 0;
  return allMedia;
}

loadSavedHistory();

module.exports = {
  runScraper,
  pauseScraper,
  resumeScraper,
  DATA_DIR,
  scraperEvents,
  state,
  SERVERS
};
