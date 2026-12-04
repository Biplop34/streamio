const express = require('express');
const axios = require('axios');
const fs = require('fs');
const path = require('path');
const cron = require('node-cron');
const {
  runScraper,
  pauseScraper,
  resumeScraper,
  DATA_DIR,
  scraperEvents,
  state,
  SERVERS
} = require('./scraper');

const app = express();
const PORT = process.env.PORT || 3000;
const TMDB_API_KEY = process.env.TMDB_API_KEY || '';
const GITHUB_REPO = process.env.GITHUB_REPO || 'Biplop34/streamio';

app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', '*');
  next();
});

app.use(express.json());
app.use(express.static('public'));

let library = [];
let lastKnownGithubUpdatedAt = '';

async function loadLibrary() {
  const localIndex = path.join(DATA_DIR, 'index.json');
  if (fs.existsSync(localIndex)) {
    try {
      const idx = JSON.parse(fs.readFileSync(localIndex, 'utf-8'));
      let combined = [];
      for (const chunkFile of idx.chunks) {
        const chunkPath = path.join(DATA_DIR, chunkFile);
        if (fs.existsSync(chunkPath)) {
          combined = combined.concat(JSON.parse(fs.readFileSync(chunkPath, 'utf-8')));
        }
      }
      library = combined;
      lastKnownGithubUpdatedAt = idx.updatedAt || '';
      console.log(`[Server] লোকাল ডেটা থেকে ${library.length} টি মিডিয়া লোড হয়েছে।`);
      return;
    } catch (e) {}
  }

  await checkAndLoadFromGitHub(true);
}

async function checkAndLoadFromGitHub(force = false) {
  if (!GITHUB_REPO) return;
  try {
    const baseRaw = `https://raw.githubusercontent.com/${GITHUB_REPO}/main/data`;
    const idxRes = await axios.get(`${baseRaw}/index.json?t=${Date.now()}`);
    const remoteUpdatedAt = idxRes.data.updatedAt || '';

    if (!force && remoteUpdatedAt === lastKnownGithubUpdatedAt) {
      return;
    }

    console.log('[Server] GitHub-এ নতুন ফাইল পাওয়া গেছে! সাথে সাথে প্রসেসিং শুরু হচ্ছে...');
    let combined = [];
    for (const chunkFile of idxRes.data.chunks) {
      const partRes = await axios.get(`${baseRaw}/${chunkFile}?t=${Date.now()}`);
      combined = combined.concat(partRes.data);
    }
    library = combined;
    lastKnownGithubUpdatedAt = remoteUpdatedAt;

    try {
      const reportRes = await axios.get(`${baseRaw}/last_scan_report.json?t=${Date.now()}`);
      state.lastScanTime = reportRes.data.lastScanTime || state.lastScanTime;
      state.lastNewFilesCount = reportRes.data.lastNewFilesCount || 0;
      state.lastNewFilesList = reportRes.data.lastNewFilesList || [];
    } catch (_) {}

    console.log(`[Server] GitHub থেকে নতুন ডেটা প্রসেস সম্পন্ন! মোট মিডিয়া: ${library.length}`);
  } catch (e) {
    if (force) console.log('[Server] GitHub থেকে ডেটা লোড হয়নি (প্রথমবার স্ক্র্যাপ হওয়ার অপেক্ষায়)।');
  }
}

const manifest = {
  id: 'org.circleftp.bd.stremio',
  version: '2.4.0',
  name: 'Circle FTP BD',
  description: 'Circle FTP ISP Media Server (Movies, Series, Anime, Cartoon, Documentary)',
  resources: ['catalog', 'meta', 'stream'],
  types: ['movie', 'series'],
  catalogs: [
    {
      type: 'movie',
      id: 'circleftp_movies',
      name: 'Circle FTP Movies & Docs',
      extra: [{ name: 'search', isRequired: false }, { name: 'skip', isRequired: false }]
    },
    {
      type: 'series',
      id: 'circleftp_series',
      name: 'Circle FTP Series & Anime',
      extra: [{ name: 'search', isRequired: false }, { name: 'skip', isRequired: false }]
    }
  ],
  idPrefixes: ['tt', 'cftp_']
};

app.get('/manifest.json', (req, res) => res.json(manifest));

app.post('/github-webhook', async (req, res) => {
  res.status(200).json({ received: true });
  await checkAndLoadFromGitHub(true);
});

app.get('/api/status', (req, res) => {
  const movies = library.filter(i => i.type === 'movie').length;
  const series = library.filter(i => i.type === 'series').length;
  res.json({
    isRunning: state.isRunning,
    isPaused: state.isPaused,
    currentServer: state.currentServer,
    servers: SERVERS,
    serverCounts: state.serverCounts,
    serverStatuses: state.serverStatuses,
    totalServers: state.totalServers,
    completedServers: state.completedServers,
    foldersScanned: state.foldersScanned,
    foldersPending: state.foldersPending,
    foldersSkippedUnchanged: state.foldersSkippedUnchanged,
    liveMediaFound: state.liveMediaFound,
    lastSync: state.lastSync,
    lastScanTime: state.lastScanTime,
    lastNewFilesCount: state.lastNewFilesCount,
    lastNewFilesList: state.lastNewFilesList,
    totalMedia: state.isRunning ? state.liveMediaFound : library.length,
    movies,
    series
  });
});

app.post('/api/pause', (req, res) => {
  pauseScraper();
  res.json({ isPaused: state.isPaused });
});

app.post('/api/resume', (req, res) => {
  resumeScraper();
  res.json({ isPaused: state.isPaused });
});

app.get('/api/logs', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');

  const onLog = (data) => res.write(`data: ${JSON.stringify(data)}\n\n`);
  scraperEvents.on('log', onLog);
  req.on('close', () => scraperEvents.off('log', onLog));
});

app.get('/catalog/:type/:id/:extra?.json', (req, res) => {
  const { type } = req.params;
  const extraStr = req.params.extra || '';
  const searchMatch = extraStr.match(/search=([^&]+)/);
  const skipMatch = extraStr.match(/skip=(\d+)/);

  const query = searchMatch ? decodeURIComponent(searchMatch[1]).toLowerCase() : '';
  const skip = skipMatch ? parseInt(skipMatch[1], 10) : 0;

  const seenTitles = new Set();
  const filtered = library.filter(item => {
    if (item.type !== type) return false;
    if (query && !item.title.toLowerCase().includes(query) && !item.fileName.toLowerCase().includes(query)) return false;
    const key = `${item.title.toLowerCase()}_${item.year || ''}`;
    if (seenTitles.has(key)) return false;
    seenTitles.add(key);
    return true;
  });

  const metas = filtered.slice(skip, skip + 100).map(item => ({
    id: item.id,
    type: item.type,
    name: item.year ? `${item.title} (${item.year})` : item.title,
    poster: `https://via.placeholder.com/300x450/111827/ffffff?text=${encodeURIComponent(item.title)}`
  }));

  res.json({ metas });
});

app.get('/meta/:type/:id.json', (req, res) => {
  const { type, id } = req.params;
  const target = library.find(m => m.id === id);
  if (!target) return res.json({ meta: null });

  if (type === 'movie') {
    return res.json({
      meta: {
        id: target.id,
        type: 'movie',
        name: target.title,
        releaseInfo: target.year ? String(target.year) : '',
        videos: [{ id: target.id, title: target.fileName, released: new Date().toISOString() }]
      }
    });
  }

  const episodes = library
    .filter(m => m.type === 'series' && m.title.toLowerCase() === target.title.toLowerCase())
    .sort((a, b) => (a.season - b.season) || (a.episode - b.episode))
    .map(ep => ({
      id: ep.id,
      title: ep.fileName,
      season: ep.season,
      episode: ep.episode,
      released: new Date().toISOString()
    }));

  res.json({
    meta: {
      id: target.id,
      type: 'series',
      name: target.title,
      videos: episodes
    }
  });
});

// Helper: চিহ্ন ও স্পেস বাদ দিয়ে শুধু মূল অক্ষর ও সংখ্যা বের করার ফাংশন
function normalizeTitle(str) {
  return (str || '')
    .toLowerCase()
    .replace(/['’]/g, '')           // অ্যাপোস্ট্রফি বাদ দেবে (যেমন: It's -> its)
    .replace(/[^a-z0-9]+/g, ' ')    // হাইফেন, কোলন, ডট সব স্পেস বানাবে (Spider-Man -> spider man)
    .replace(/\s+/g, ' ')           // অতিরিক্ত স্পেস কমাবে
    .trim();
}

app.get('/stream/:type/:id.json', async (req, res) => {
  const { type, id } = req.params;
  let matches = [];

  if (id.startsWith('cftp_')) {
    matches = library.filter(m => m.id === id);
  } else if (id.startsWith('tt') && TMDB_API_KEY) {
    const [imdbId, seasonStr, epStr] = id.split(':');
    try {
      const tmdbRes = await axios.get(`https://api.themoviedb.org/3/find/${imdbId}?api_key=${TMDB_API_KEY}&external_source=imdb_id`);
      const info = (tmdbRes.data.movie_results?.[0]) || (tmdbRes.data.tv_results?.[0]);
      if (info) {
        const cleanTarget = normalizeTitle(info.title || info.name);
        const origTarget = normalizeTitle(info.original_title || info.original_name);
        const releaseDate = info.release_date || info.first_air_date || '';
        const tmdbYear = releaseDate ? parseInt(releaseDate.split('-')[0], 10) : null;

        matches = library.filter(m => {
          if (m.type !== type) return false;
          const itemTitle = normalizeTitle(m.title);
          const itemFile = normalizeTitle(m.fileName);

          // নরমালাইজড টাইটেল বা ফাইলের নামের শুরুতে মূল নাম মিলেছে কি না চেক
          const isExactMatch = (itemTitle === cleanTarget) || (origTarget && itemTitle === origTarget);
          const isFilePrefixMatch = itemFile.startsWith(cleanTarget + ' ') || itemFile === cleanTarget;

          if (!isExactMatch && !isFilePrefixMatch) return false;

          // সাল চেক (২ বছরের পার্থক্য পর্যন্ত অনুমোদিত, যাতে আগাম রিলিজ মিস না হয়)
          if (tmdbYear && m.year && Math.abs(m.year - tmdbYear) > 2) return false;

          if (type === 'series' && seasonStr && epStr) {
            return m.season === parseInt(seasonStr, 10) && m.episode === parseInt(epStr, 10);
          }
          return true;
        });
      }
    } catch (_) {}
  }

  const streams = matches.map(m => ({
    name: `CircleFTP\n${m.resolution}`,
    title: `${m.fileName}\n⚡ Direct ISP Speed`,
    url: m.url
  }));

  res.json({ streams });
});

app.get('/scrape-now', async (req, res) => {
  res.json({ status: 'Scraping started in background...' });
  await runScraper();
  await loadLibrary();
});

cron.schedule('* * * * *', async () => {
  if (!state.isRunning) {
    await checkAndLoadFromGitHub(false);
  }
});

cron.schedule('0 * * * *', async () => {
  await runScraper();
  await loadLibrary();
});

app.listen(PORT, async () => {
  console.log(`[Server] Stremio Addon চলছে পোর্ট ${PORT} এ`);
  await loadLibrary();
  if (library.length === 0) {
    runScraper().then(() => loadLibrary());
  }
});
