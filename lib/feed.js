
// OrderUnlock - Yahoo Finance feed with slower requests and 429 handling
import { yahooSymbol } from './universe.js';

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36';
const BASE = 'https://query1.finance.yahoo.com';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const chunk = (arr, n) =>
  Array.from({ length: Math.ceil(arr.length / n) }, (_, i) =>
    arr.slice(i * n, i * n + n)
  );

async function getJSON(url) {
  const res = await fetch(url, {
    headers: {
      'User-Agent': UA,
      Accept: 'application/json',
    },
  });

  if (!res.ok) {
    const error = new Error(`${res.status} ${url}`);
    error.status = res.status;
    throw error;
  }

  return res.json();
}

export class Feed {
  constructor(symbols) {
    this.symbols = symbols;
    this.quotes = new Map();
    this.candles = new Map();
    this.names = new Map();
    this.dead = new Set();
    this.lastTick = 0;
    this.interval = 60000;
    this.chartCursor = 0;
    this.rateLimited = false;
  }

  live() {
    // Do not permanently remove stocks because of temporary API errors.
    return this.symbols;
  }

  async spark(batch) {
    const ys = batch.map(yahooSymbol);
    const url = `${BASE}/v8/finance/spark?symbols=${ys.map(encodeURIComponent).join(',')}&range=1d&interval=1m`;

    const j = await getJSON(url);
    const now = Date.now();

    for (const sym of batch) {
      const r = j[yahooSymbol(sym)];

      if (!r || !r.close || !r.close.length) continue;

      const times = [];
      const closes = [];

      r.timestamp.forEach((t, i) => {
        if (r.close[i] != null) {
          times.push(t);
          closes.push(r.close[i]);
        }
      });

      if (!closes.length) continue;

      const prev = this.quotes.get(sym);
      const price = closes.at(-1);

      this.quotes.set(sym, {
        price,
        prevClose: r.chartPreviousClose ?? r.previousClose,
        ts: times.at(-1),
        times,
        closes,
        prevPrice: prev ? prev.price : price,
        updated: now,
      });

      this.patchLastCandle(sym, price, times.at(-1));
    }

    this.lastTick = now;
  }

  patchLastCandle(sym, price, ts) {
    const cs = this.candles.get(sym);
    if (!cs || !cs.length) return;

    const last = cs.at(-1);
    const bucket = ts - (ts % 300);

    if (bucket > last.t) {
      cs.push({
        t: bucket,
        o: price,
        h: price,
        l: price,
        c: price,
        v: 0,
      });
    } else {
      last.c = price;
      last.h = Math.max(last.h, price);
      last.l = Math.min(last.l, price);
    }
  }

  async chart(sym) {
    const url = `${BASE}/v8/finance/chart/${encodeURIComponent(yahooSymbol(sym))}?range=5d&interval=5m`;

    const j = await getJSON(url);
    const r = j.chart?.result?.[0];

    if (!r || !r.timestamp || !r.indicators?.quote?.[0]) {
      throw new Error(`No chart data for ${sym}`);
    }

    const q = r.indicators.quote[0];
    const out = [];

    r.timestamp.forEach((t, i) => {
      if (q.close[i] == null || q.open[i] == null) return;

      out.push({
        t,
        o: q.open[i],
        h: q.high[i],
        l: q.low[i],
        c: q.close[i],
        v: q.volume[i] || 0,
      });
    });

    this.candles.set(sym, out);

    if (r.meta?.longName || r.meta?.shortName) {
      this.names.set(sym, r.meta.longName || r.meta.shortName);
    }

    return r.meta;
  }

  async bootstrap() {
    console.log('OrderUnlock: loading NSE universe with slower requests...');

    this.rateLimited = false;

    // Smaller batches and a longer delay between requests.
    for (const batch of chunk(this.symbols, 5)) {
      try {
        await this.spark(batch);
      } catch (e) {
        console.warn('Spark error:', e.message);

        if (e.status === 429) {
          this.rateLimited = true;
          console.warn('Yahoo rate limit reached. Pausing data requests.');
          break;
        }
      }

      await sleep(3000);
    }

    // Load historical candles gradually.
    const chartList = this.symbols.filter((s) => this.quotes.has(s));

    for (const batch of chunk(chartList, 2)) {
      try {
        await Promise.all(batch.map((s) => this.chart(s)));
      } catch (e) {
        console.warn('Chart error:', e.message);

        if (e.status === 429) {
          this.rateLimited = true;
          break;
        }
      }

      await sleep(2000);
    }

    const liveCount = this.quotes.size;

    console.log(`Live symbols: ${liveCount}`);

    return {
      live: liveCount,
      dropped: [],
    };
  }

  async runSpark() {
    for (;;) {
      if (this.rateLimited) {
        console.log('Yahoo rate limit: waiting 60 seconds...');
        await sleep(60000);
        this.rateLimited = false;
      }

      const batches = chunk(this.live(), 5);
      let limited = false;

      for (const batch of batches) {
        try {
          await this.spark(batch);
        } catch (e) {
          console.warn('Spark refresh error:', e.message);

          if (e.status === 429) {
            limited = true;
            break;
          }
        }

        await sleep(3000);
      }

      if (limited) {
        this.rateLimited = true;
        await sleep(60000);
      } else {
        await sleep(30000);
      }
    }
  }

  async runCandles() {
    for (;;) {
      const list = this.live();

      if (!list.length) {
        await sleep(5000);
        continue;
      }

      const sym = list[this.chartCursor % list.length];
      this.chartCursor++;

      try {
        await this.chart(sym);
      } catch (e) {
        console.warn('Chart refresh error:', e.message);

        if (e.status === 429) {
          await sleep(60000);
          continue;
        }
      }

      await sleep(8000);
    }
  }
}
