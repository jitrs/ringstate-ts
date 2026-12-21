// Self-contained performance & bit-exact parity benchmark suite for ringstate-ts.
// 1:1 isomorphic with packages/ringstate-py/tests/bench.py for StreamEngine and LiveEngine.
// Uses zero third-party dependencies beyond apache-arrow and Bun/Node built-ins.
//
// Usage:
//   bun packages/ringstate-ts/tests/bench.mjs
//   bun packages/ringstate-ts/tests/bench.mjs --json
import { createHash } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import {
  Bool,
  Field,
  Float64,
  Int64,
  Schema,
  Table,
  Utf8,
  makeVector,
  tableToIPC,
  vectorFromArray,
} from "apache-arrow";
import { LiveEngine, StreamEngine, compile, init } from "../dist/index.js";

const QNAN_LE = Buffer.alloc(8);
QNAN_LE.writeBigUInt64LE(0x7ff8000000000000n, 0);

const WORKLOADS = [
  {
    name: "momentum_cs",
    kind: "panel",
    entities: 64,
    ticks: 128,
    script: `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"

let ret1 = pct_change($close, 1).over("symbol")
export ma_5 = rolling_mean($close, 5).over("symbol")
export ma_20 = rolling_mean($close, 20).over("symbol")
export mom_10 = rolling_mean(ret1, 10).over("symbol")
export cs_rank = rank(ma_5 / ma_20).over("timestamp")
`,
  },
  {
    name: "multi_window_panel",
    kind: "panel",
    entities: 64,
    ticks: 128,
    script: `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"

let ret1 = pct_change($close, 1).over("symbol")
for w in [5, 10, 20] {
    export ma_{w} = rolling_mean($close, w).over("symbol")
    export std_{w} = rolling_std($close, w).over("symbol")
    export z_{w} = rolling_zscore($close, w).over("symbol")
}
export ema_12 = ewm_mean($close, span=12).over("symbol")
export ema_26 = ewm_mean($close, span=26).over("symbol")
export macd = ema_12 - ema_26
export cs_rank_ret = rank(ret1).over("timestamp")
export cs_mean_macd = mean(macd).over("timestamp")
`,
  },
  {
    name: "rolling_ols_rsrs",
    kind: "panel",
    entities: 64,
    ticks: 128,
    script: `
schema {
    timestamp: Int64
    symbol: String
    high: Float64
    low: Float64
}
key entity = "symbol"
key time = "timestamp"

let beta = rolling_beta($high, $low, 18).over("symbol")
let r2 = rolling_rsquare_xy($high, $low, 18).over("symbol")
let std_beta = rolling_zscore(beta, 60).over("symbol")

export rsrs_beta = beta
export rsrs_r2 = r2
export rsrs_std = std_beta
export rsrs_mod = std_beta * r2
export rsrs_right_skew = std_beta * r2 * beta
`,
  },
  {
    name: "option_bsm_5g",
    kind: "option",
    entities: 64,
    ticks: 32,
    script: `
schema {
    timestamp: Int64
    symbol: String
    spot: Float64
    strike: Float64
    tau: Float64
    rate: Float64
    div_yield: Float64
    vol: Float64
    is_call: Bool
}
key entity = "symbol"
key time = "timestamp"

export price = opt_price($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
export delta = opt_delta($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
export gamma = opt_gamma($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
export vega  = opt_vega($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
export theta = opt_theta($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
export rho   = opt_rho($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
`,
  },
  {
    name: "lob_hft",
    kind: "lob",
    entities: 64,
    ticks: 128,
    script: `
schema {
    symbol: String
    timestamp: Int64
    bid_px1: Float64
    bid_sz1: Float64
    bid_px2: Float64
    bid_sz2: Float64
    bid_px3: Float64
    bid_sz3: Float64
    ask_px1: Float64
    ask_sz1: Float64
    ask_px2: Float64
    ask_sz2: Float64
    ask_px3: Float64
    ask_sz3: Float64
    trade_px: Float64
    trade_vol: Float64
}
key entity = "symbol"
key time = "timestamp"

let mid   = 0.5 * ($bid_px1 + $ask_px1)
let sprd  = $ask_px1 - $bid_px1
let l1_sz = $bid_sz1 + $ask_sz1 + 1e-12
let b_dep = $bid_sz1 + $bid_sz2 + $bid_sz3
let a_dep = $ask_sz1 + $ask_sz2 + $ask_sz3
let l3_sz = b_dep + a_dep + 1e-12
let mp    = $bid_px1 + sprd * ($bid_sz1 / l1_sz)
let o1    = ($bid_sz1 - $ask_sz1) / l1_sz
let o3    = (b_dep - a_dep) / l3_sz

export mid_price      = mid
export spread_bps     = 10000.0 * sprd / (mid + 1e-12)
export micro_price    = mp
export micro_edge_bps = 10000.0 * (mp - mid) / (mid + 1e-12)
export obi_l1         = o1
export obi_l3         = o3
export depth_ratio_l3 = b_dep / (a_dep + 1e-12)
export book_slope_bid = ($bid_sz3 - $bid_sz1) / (($bid_px1 - $bid_px3) + 1e-12)
export book_slope_ask = ($ask_sz3 - $ask_sz1) / (($ask_px3 - $ask_px1) + 1e-12)

let pb1 = lag($bid_px1, 1).over("symbol")
let sb1 = lag($bid_sz1, 1).over("symbol")
let pa1 = lag($ask_px1, 1).over("symbol")
let sa1 = lag($ask_sz1, 1).over("symbol")
let eb1 = if($bid_px1 > pb1, $bid_sz1, if($bid_px1 == pb1, $bid_sz1 - sb1, -sb1))
let ea1 = if($ask_px1 < pa1, $ask_sz1, if($ask_px1 == pa1, $ask_sz1 - sa1, -sa1))
let ofi1 = eb1 - ea1

let pb2 = lag($bid_px2, 1).over("symbol")
let sb2 = lag($bid_sz2, 1).over("symbol")
let pa2 = lag($ask_px2, 1).over("symbol")
let sa2 = lag($ask_sz2, 1).over("symbol")
let eb2 = if($bid_px2 > pb2, $bid_sz2, if($bid_px2 == pb2, $bid_sz2 - sb2, -sb2))
let ea2 = if($ask_px2 < pa2, $ask_sz2, if($ask_px2 == pa2, $ask_sz2 - sa2, -sa2))
let ofi2 = eb2 - ea2

let pb3 = lag($bid_px3, 1).over("symbol")
let sb3 = lag($bid_sz3, 1).over("symbol")
let pa3 = lag($ask_px3, 1).over("symbol")
let sa3 = lag($ask_sz3, 1).over("symbol")
let eb3 = if($bid_px3 > pb3, $bid_sz3, if($bid_px3 == pb3, $bid_sz3 - sb3, -sb3))
let ea3 = if($ask_px3 < pa3, $ask_sz3, if($ask_px3 == pa3, $ask_sz3 - sa3, -sa3))
let ofi3 = eb3 - ea3

let mlofi = 0.5 * ofi1 + 0.3 * ofi2 + 0.2 * ofi3
let ofi_z = rolling_zscore(mlofi, 20).over("symbol")

export ofi_l1         = ofi1
export ofi_l2         = ofi2
export ofi_l3         = ofi3
export mlofi_weighted = mlofi
export ofi_sum_20     = rolling_sum(mlofi, 20).over("symbol")
export ofi_zscore_20  = ofi_z

let d_trade    = delta($trade_px, 1).over("symbol")
let d_mid      = delta(mid, 1).over("symbol")
let mid_ret    = log_return(mid, 1).over("symbol")
let sigma_ewm  = ewm_std(d_trade, span=20).over("symbol")
let z_bvc      = d_trade / (sigma_ewm * 1.4142135623730951 + 1e-12)
let buy_prob   = 0.5 * (1.0 + erf(z_bvc))
let buy_vol    = $trade_vol * buy_prob
let sell_vol   = $trade_vol * (1.0 - buy_prob)
let signed_vol = buy_vol - sell_vol
let vpin       = rolling_sum(abs(buy_vol - sell_vol), 20).over("symbol") / (rolling_sum($trade_vol, 20).over("symbol") + 1e-12)
let roll_cov   = rolling_cov(d_mid, lag(d_mid, 1).over("symbol"), 20).over("symbol")
let rvol       = rolling_std(mid_ret, 20).over("symbol")

export bvc_buy_prob    = buy_prob
export vpin_20         = vpin
export kyle_lambda_20  = rolling_beta(d_mid, signed_vol, 20).over("symbol")
export roll_spread_20  = 2.0 * sqrt(greater(0.0, -roll_cov))
export realized_vol_20 = rvol

let alpha_sig = 0.5 * o1 + 0.3 * o3 + 0.2 * clip(fill_null(ofi_z, 0.0), -3.0, 3.0) / 3.0
let res_px    = mid + 0.5 * sprd * alpha_sig

export alpha_forecast    = alpha_sig
export reservation_price = res_px
export quote_skew_bps    = 10000.0 * (res_px - mid) / (mid + 1e-12)
export toxicity_rank     = rank(vpin).over("timestamp")
`,
  },
  {
    name: "mixed_dtypes",
    kind: "mixed",
    entities: 64,
    ticks: 128,
    script: `
schema {
    timestamp: Int64
    symbol: String
    sector: String
    qty: Int64
    active: Bool
    close: Float64
}
key entity = "symbol"
key time = "timestamp"

let notional = $close * $qty
let ma10 = rolling_mean(notional, 10, min_samples=1).over("symbol")
let sec_mean = mean(notional).over(["timestamp", "sector"])
export gated_notional = if($active and ($close > 0.0), notional - ma10, 0.0)
export sector_rel = notional - sec_mean
export sector_rank = rank(notional).over(["timestamp", "sector"])
`,
  },
];

class Lcg {
  constructor(seed) {
    this.state = seed >>> 0;
  }
  nextF64() {
    this.state = (Math.imul(this.state, 1664525) + 1013904223) >>> 0;
    return this.state / 4294967296.0;
  }
}

function buildPanelData(entities, ticks) {
  const schema = new Schema([
    new Field("timestamp", new Int64(), false),
    new Field("symbol", new Utf8(), false),
    new Field("close", new Float64(), false),
    new Field("high", new Float64(), false),
    new Field("low", new Float64(), false),
  ]);
  const rng = new Lcg(20261219);
  const symbols = Array.from(
    { length: entities },
    (_, i) => `E${String(i).padStart(3, "0")}`,
  );
  const prices = Array.from({ length: entities }, (_, i) => 100.0 + i * 0.5);

  const allTs = [];
  const allSym = [];
  const allClose = [];
  const allHigh = [];
  const allLow = [];
  const tickTables = [];
  const liveRows = [];

  for (let t = 1; t <= ticks; t++) {
    const tBig = BigInt(t);
    const tTs = new BigInt64Array(entities);
    const tSym = new Array(entities);
    const tClose = new Float64Array(entities);
    const tHigh = new Float64Array(entities);
    const tLow = new Float64Array(entities);
    const tRows = new Array(entities);

    for (let i = 0; i < entities; i++) {
      const stepPct = (rng.nextF64() - 0.5) * 0.04;
      prices[i] = Math.max(1.0, prices[i] * (1.0 + stepPct));
      const spread = 0.005 + rng.nextF64() * 0.02;
      const c = prices[i];
      const h = c * (1.0 + spread);
      const lo = c * (1.0 - spread);
      const sym = symbols[i];
      tTs[i] = tBig;
      tSym[i] = sym;
      tClose[i] = c;
      tHigh[i] = h;
      tLow[i] = lo;
      allTs.push(tBig);
      allSym.push(sym);
      allClose.push(c);
      allHigh.push(h);
      allLow.push(lo);
      tRows[i] = new Table({
        timestamp: makeVector(new BigInt64Array([tBig])),
        symbol: vectorFromArray([sym], new Utf8()),
        close: makeVector(new Float64Array([c])),
        high: makeVector(new Float64Array([h])),
        low: makeVector(new Float64Array([lo])),
      });
    }
    tickTables.push(
      new Table({
        timestamp: makeVector(tTs),
        symbol: vectorFromArray(tSym, new Utf8()),
        close: makeVector(tClose),
        high: makeVector(tHigh),
        low: makeVector(tLow),
      }),
    );
    liveRows.push(tRows);
  }

  const makeSliceTable = (startTickIdx, endTickIdx) => {
    const startRow = startTickIdx * entities;
    const endRow = endTickIdx * entities;
    return new Table({
      timestamp: makeVector(BigInt64Array.from(allTs.slice(startRow, endRow))),
      symbol: vectorFromArray(allSym.slice(startRow, endRow), new Utf8()),
      close: makeVector(Float64Array.from(allClose.slice(startRow, endRow))),
      high: makeVector(Float64Array.from(allHigh.slice(startRow, endRow))),
      low: makeVector(Float64Array.from(allLow.slice(startRow, endRow))),
    });
  };

  return { schema, tickTables, liveRows, makeSliceTable };
}

function buildOptionData(entities, ticks) {
  const schema = new Schema([
    new Field("timestamp", new Int64(), false),
    new Field("symbol", new Utf8(), false),
    new Field("spot", new Float64(), false),
    new Field("strike", new Float64(), false),
    new Field("tau", new Float64(), false),
    new Field("rate", new Float64(), false),
    new Field("div_yield", new Float64(), false),
    new Field("vol", new Float64(), false),
    new Field("is_call", new Bool(), false),
  ]);
  const rng = new Lcg(20261220);
  const symbols = Array.from(
    { length: entities },
    (_, i) => `OPT${String(i).padStart(3, "0")}`,
  );
  const all = {
    timestamp: [],
    symbol: [],
    spot: [],
    strike: [],
    tau: [],
    rate: [],
    div_yield: [],
    vol: [],
    is_call: [],
  };
  const tickTables = [];
  const liveRows = [];

  for (let t = 1; t <= ticks; t++) {
    const tBig = BigInt(t);
    const tTs = new BigInt64Array(entities);
    const tSym = new Array(entities);
    const tSpot = new Float64Array(entities);
    const tStrike = new Float64Array(entities);
    const tTau = new Float64Array(entities);
    const tRate = new Float64Array(entities);
    const tDiv = new Float64Array(entities);
    const tVol = new Float64Array(entities);
    const tCall = new Array(entities);
    const tRows = new Array(entities);

    for (let i = 0; i < entities; i++) {
      const spot = 80.0 + rng.nextF64() * 40.0;
      const strike = 85.0 + (i % 7) * 5.0;
      const tau = 0.05 + rng.nextF64() * 1.5;
      const rate = 0.01 + rng.nextF64() * 0.05;
      const divY = rng.nextF64() * 0.02;
      const vol = 0.1 + rng.nextF64() * 0.5;
      const isCall = i % 2 === 0;
      const sym = symbols[i];

      tTs[i] = tBig;
      tSym[i] = sym;
      tSpot[i] = spot;
      tStrike[i] = strike;
      tTau[i] = tau;
      tRate[i] = rate;
      tDiv[i] = divY;
      tVol[i] = vol;
      tCall[i] = isCall;

      all.timestamp.push(tBig);
      all.symbol.push(sym);
      all.spot.push(spot);
      all.strike.push(strike);
      all.tau.push(tau);
      all.rate.push(rate);
      all.div_yield.push(divY);
      all.vol.push(vol);
      all.is_call.push(isCall);

      tRows[i] = new Table({
        timestamp: makeVector(new BigInt64Array([tBig])),
        symbol: vectorFromArray([sym], new Utf8()),
        spot: makeVector(new Float64Array([spot])),
        strike: makeVector(new Float64Array([strike])),
        tau: makeVector(new Float64Array([tau])),
        rate: makeVector(new Float64Array([rate])),
        div_yield: makeVector(new Float64Array([divY])),
        vol: makeVector(new Float64Array([vol])),
        is_call: vectorFromArray([isCall], new Bool()),
      });
    }

    tickTables.push(
      new Table({
        timestamp: makeVector(tTs),
        symbol: vectorFromArray(tSym, new Utf8()),
        spot: makeVector(tSpot),
        strike: makeVector(tStrike),
        tau: makeVector(tTau),
        rate: makeVector(tRate),
        div_yield: makeVector(tDiv),
        vol: makeVector(tVol),
        is_call: vectorFromArray(tCall, new Bool()),
      }),
    );
    liveRows.push(tRows);
  }

  const makeSliceTable = (startTickIdx, endTickIdx) => {
    const s = startTickIdx * entities;
    const e = endTickIdx * entities;
    return new Table({
      timestamp: makeVector(BigInt64Array.from(all.timestamp.slice(s, e))),
      symbol: vectorFromArray(all.symbol.slice(s, e), new Utf8()),
      spot: makeVector(Float64Array.from(all.spot.slice(s, e))),
      strike: makeVector(Float64Array.from(all.strike.slice(s, e))),
      tau: makeVector(Float64Array.from(all.tau.slice(s, e))),
      rate: makeVector(Float64Array.from(all.rate.slice(s, e))),
      div_yield: makeVector(Float64Array.from(all.div_yield.slice(s, e))),
      vol: makeVector(Float64Array.from(all.vol.slice(s, e))),
      is_call: vectorFromArray(all.is_call.slice(s, e), new Bool()),
    });
  };

  return { schema, tickTables, liveRows, makeSliceTable };
}

function hashRows(rows, dumpPath = null) {
  const h = createHash("sha256");
  const chunks = dumpPath ? [] : null;
  if (rows.length === 0) {
    if (dumpPath) writeFileSync(dumpPath, Buffer.alloc(0));
    return h.digest("hex");
  }
  const colNames = Object.keys(rows[0]);
  h.update(`${colNames.join(",")}\n`);
  const nullByte = Buffer.from([0x00]);
  const validByte = Buffer.from([0x01]);
  const f64Buf = Buffer.alloc(8);
  for (const name of colNames) {
    for (const row of rows) {
      const val = row[name];
      if (val === null || val === undefined) {
        h.update(nullByte);
        if (chunks) chunks.push(nullByte);
      } else {
        const f = Number(val);
        h.update(validByte);
        let payload;
        if (Number.isNaN(f)) {
          payload = QNAN_LE;
        } else {
          f64Buf.writeDoubleLE(f, 0);
          payload = chunks ? Buffer.from(f64Buf) : f64Buf;
        }
        h.update(payload);
        if (chunks) {
          chunks.push(validByte, payload);
        }
      }
    }
  }
  if (dumpPath && chunks) {
    writeFileSync(dumpPath, Buffer.concat(chunks));
  }
  return h.digest("hex");
}

function hashTables(tables, dumpPath = null) {
  const h = createHash("sha256");
  const chunks = dumpPath ? [] : null;
  if (tables.length === 0) {
    if (dumpPath) writeFileSync(dumpPath, Buffer.alloc(0));
    return h.digest("hex");
  }
  const colNames = tables[0].schema.fields.map((f) => f.name);
  h.update(`${colNames.join(",")}\n`);
  const nullByte = Buffer.from([0x00]);
  const validByte = Buffer.from([0x01]);
  const f64Buf = Buffer.alloc(8);
  for (const name of colNames) {
    for (const tbl of tables) {
      const col = tbl.getChild(name);
      for (let i = 0; i < col.length; i++) {
        const val = col.get(i);
        if (val === null || val === undefined) {
          h.update(nullByte);
          if (chunks) chunks.push(nullByte);
        } else {
          const f = Number(val);
          h.update(validByte);
          let payload;
          if (Number.isNaN(f)) {
            payload = QNAN_LE;
          } else {
            f64Buf.writeDoubleLE(f, 0);
            payload = chunks ? Buffer.from(f64Buf) : f64Buf;
          }
          h.update(payload);
          if (chunks) {
            chunks.push(validByte, payload);
          }
        }
      }
    }
  }
  if (dumpPath && chunks) {
    writeFileSync(dumpPath, Buffer.concat(chunks));
  }
  return h.digest("hex");
}

function median(arr) {
  const s = [...arr].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return s.length % 2 === 0 ? (s[mid - 1] + s[mid]) / 2 : s[mid];
}

function round(v, d = 3) {
  const f = 10 ** d;
  return Math.round(v * f) / f;
}

function buildLobData(entities, ticks) {
  const floatCols = [
    "bid_px1",
    "bid_sz1",
    "bid_px2",
    "bid_sz2",
    "bid_px3",
    "bid_sz3",
    "ask_px1",
    "ask_sz1",
    "ask_px2",
    "ask_sz2",
    "ask_px3",
    "ask_sz3",
    "trade_px",
    "trade_vol",
  ];
  const schema = new Schema([
    new Field("timestamp", new Int64(), false),
    new Field("symbol", new Utf8(), false),
    ...floatCols.map((c) => new Field(c, new Float64(), false)),
  ]);
  const rng = new Lcg(20261221);
  const symbols = Array.from(
    { length: entities },
    (_, i) => `LOB${String(i).padStart(3, "0")}`,
  );
  const mids = Array.from({ length: entities }, (_, i) => 100.0 + i * 0.25);
  const all = {
    timestamp: [],
    symbol: [],
    ...Object.fromEntries(floatCols.map((c) => [c, []])),
  };
  const tickTables = [];
  const liveRows = [];

  for (let t = 1; t <= ticks; t++) {
    const tBig = BigInt(t);
    const tTs = new BigInt64Array(entities);
    const tSym = new Array(entities);
    const tF = Object.fromEntries(
      floatCols.map((c) => [c, new Float64Array(entities)]),
    );
    const tRows = new Array(entities);

    for (let i = 0; i < entities; i++) {
      mids[i] = Math.max(1.0, mids[i] * (1.0 + (rng.nextF64() - 0.5) * 0.004));
      const m = mids[i];
      const halfSprd = 0.01 + rng.nextF64() * 0.03;
      const bp1 = m - halfSprd;
      const ap1 = m + halfSprd;
      const vals = {
        bid_px1: bp1,
        bid_sz1: 10.0 + rng.nextF64() * 90.0,
        bid_px2: bp1 - 0.02,
        bid_sz2: 20.0 + rng.nextF64() * 120.0,
        bid_px3: bp1 - 0.05,
        bid_sz3: 30.0 + rng.nextF64() * 150.0,
        ask_px1: ap1,
        ask_sz1: 10.0 + rng.nextF64() * 90.0,
        ask_px2: ap1 + 0.02,
        ask_sz2: 20.0 + rng.nextF64() * 120.0,
        ask_px3: ap1 + 0.05,
        ask_sz3: 30.0 + rng.nextF64() * 150.0,
        trade_px: m + (rng.nextF64() - 0.5) * 2.0 * halfSprd,
        trade_vol: 1.0 + rng.nextF64() * 50.0,
      };
      tTs[i] = tBig;
      tSym[i] = symbols[i];
      all.timestamp.push(tBig);
      all.symbol.push(symbols[i]);
      const rowCols = {
        timestamp: makeVector(new BigInt64Array([tBig])),
        symbol: vectorFromArray([symbols[i]], new Utf8()),
      };
      for (const c of floatCols) {
        tF[c][i] = vals[c];
        all[c].push(vals[c]);
        rowCols[c] = makeVector(new Float64Array([vals[c]]));
      }
      tRows[i] = new Table(rowCols);
    }
    const tickCols = {
      timestamp: makeVector(tTs),
      symbol: vectorFromArray(tSym, new Utf8()),
    };
    for (const c of floatCols) {
      tickCols[c] = makeVector(tF[c]);
    }
    tickTables.push(new Table(tickCols));
    liveRows.push(tRows);
  }

  const makeSliceTable = (startTickIdx, endTickIdx) => {
    const startRow = startTickIdx * entities;
    const endRow = endTickIdx * entities;
    const cols = {
      timestamp: makeVector(
        BigInt64Array.from(all.timestamp.slice(startRow, endRow)),
      ),
      symbol: vectorFromArray(all.symbol.slice(startRow, endRow), new Utf8()),
    };
    for (const c of floatCols) {
      cols[c] = makeVector(Float64Array.from(all[c].slice(startRow, endRow)));
    }
    return new Table(cols);
  };

  return { schema, tickTables, liveRows, makeSliceTable };
}

function buildMixedData(entities, ticks) {
  const rng = new Lcg(20261222);
  const symbols = Array.from(
    { length: entities },
    (_, i) => `MIX${String(i).padStart(3, "0")}`,
  );
  const sectors = Array.from({ length: entities }, (_, i) => `SEC${i % 4}`);
  const prices = Array.from({ length: entities }, (_, i) => 50.0 + i * 0.75);
  const allTs = [];
  const allSym = [];
  const allSec = [];
  const allQty = [];
  const allAct = [];
  const allClose = [];
  const tickTables = [];
  const liveRows = [];

  for (let t = 1; t <= ticks; t++) {
    const tBig = BigInt(t);
    const tTs = new BigInt64Array(entities);
    const tSym = new Array(entities);
    const tSec = new Array(entities);
    const tQty = new BigInt64Array(entities);
    const tAct = new Array(entities);
    const tClose = new Float64Array(entities);
    const tRows = new Array(entities);
    for (let i = 0; i < entities; i++) {
      prices[i] = Math.max(
        1.0,
        prices[i] * (1.0 + (rng.nextF64() - 0.5) * 0.03),
      );
      const qty = BigInt(10 + Math.trunc(rng.nextF64() * 500.0));
      const active = (i + t) % 5 !== 0;
      tTs[i] = tBig;
      tSym[i] = symbols[i];
      tSec[i] = sectors[i];
      tQty[i] = qty;
      tAct[i] = active;
      tClose[i] = prices[i];
      allTs.push(tBig);
      allSym.push(symbols[i]);
      allSec.push(sectors[i]);
      allQty.push(qty);
      allAct.push(active);
      allClose.push(prices[i]);
      tRows[i] = new Table({
        timestamp: makeVector(new BigInt64Array([tBig])),
        symbol: vectorFromArray([symbols[i]], new Utf8()),
        sector: vectorFromArray([sectors[i]], new Utf8()),
        qty: makeVector(new BigInt64Array([qty])),
        active: vectorFromArray([active], new Bool()),
        close: makeVector(new Float64Array([prices[i]])),
      });
    }
    tickTables.push(
      new Table({
        timestamp: makeVector(tTs),
        symbol: vectorFromArray(tSym, new Utf8()),
        sector: vectorFromArray(tSec, new Utf8()),
        qty: makeVector(tQty),
        active: vectorFromArray(tAct, new Bool()),
        close: makeVector(tClose),
      }),
    );
    liveRows.push(tRows);
  }

  const makeSliceTable = (startTickIdx, endTickIdx) => {
    const startRow = startTickIdx * entities;
    const endRow = endTickIdx * entities;
    return new Table({
      timestamp: makeVector(BigInt64Array.from(allTs.slice(startRow, endRow))),
      symbol: vectorFromArray(allSym.slice(startRow, endRow), new Utf8()),
      sector: vectorFromArray(allSec.slice(startRow, endRow), new Utf8()),
      qty: makeVector(BigInt64Array.from(allQty.slice(startRow, endRow))),
      active: vectorFromArray(allAct.slice(startRow, endRow), new Bool()),
      close: makeVector(Float64Array.from(allClose.slice(startRow, endRow))),
    });
  };

  return { tickTables, liveRows, makeSliceTable };
}

function tableToRowObj(rowTbl) {
  const obj = {};
  for (const field of rowTbl.schema.fields) {
    obj[field.name] = rowTbl.getChild(field.name).get(0);
  }
  return obj;
}

function percentile(samples, q) {
  if (samples.length === 0) return 0.0;
  const s = [...samples].sort((a, b) => a - b);
  const idx = Math.min(Math.max(Math.ceil(s.length * q) - 1, 0), s.length - 1);
  return s[idx];
}

function benchWorkload(w, runs, dumpDir) {
  const { entities, ticks } = w;
  const rows = entities * ticks;
  const { tickTables, liveRows, makeSliceTable } =
    w.kind === "panel"
      ? buildPanelData(entities, ticks)
      : w.kind === "lob"
        ? buildLobData(entities, ticks)
        : w.kind === "mixed"
          ? buildMixedData(entities, ticks)
          : buildOptionData(entities, ticks);

  const plan = compile(w.script);
  const outColNames = plan.outputSchema.fields.map((f) => f.name);
  const outputs = outColNames.length - 2;
  const results = [];
  const dumpFile = (mode) =>
    dumpDir ? path.join(dumpDir, `${w.name}_${mode}.bin`) : null;

  // 1. StreamEngine.step (tick-by-tick; build/free excluded to match LiveEngine)
  const commitTicks = Math.min(32, Math.max(1, Math.floor(ticks / 2)));
  let streamOuts = [];
  {
    const warmEng = StreamEngine.build(plan);
    streamOuts = tickTables.map((t) => warmEng.step(t));
    warmEng.free();
  }
  const streamTimes = [];
  for (let r = 0; r < runs; r++) {
    const eng = StreamEngine.build(plan);
    const t0 = performance.now();
    streamOuts = tickTables.map((t) => eng.step(t));
    streamTimes.push(performance.now() - t0);
    eng.free();
  }
  const sMed = median(streamTimes);
  results.push({
    workload: w.name,
    mode: "stream_step",
    entities,
    ticks,
    rows,
    outputs,
    median_ms: round(sMed, 3),
    rows_per_sec: Math.round(rows / (sMed / 1000.0)),
    us_per_op: round((sMed * 1000.0) / ticks, 2),
    sha256: hashTables(streamOuts, dumpFile("stream_step")),
    tail_sha256: hashTables(streamOuts.slice(ticks - commitTicks), null),
  });

  // 2. LiveEngine.put (pre-built 1-row Arrow Table after full warmup)
  const warmupTable = makeSliceTable(0, ticks - 1);
  const finalRows = liveRows[ticks - 1];
  const finalObjs = finalRows.map((row) => tableToRowObj(row));
  {
    const warmEng = LiveEngine.build(plan);
    warmEng.step(warmupTable);
    finalRows.forEach((row) => warmEng.put(row));
    warmEng.free();
  }
  let putOuts = [];
  const putTimes = [];
  for (let r = 0; r < runs; r++) {
    const eng = LiveEngine.build(plan);
    eng.step(warmupTable);
    const t0 = performance.now();
    putOuts = finalRows.map((row) => eng.put(row));
    putTimes.push(performance.now() - t0);
    eng.free();
  }
  const pMed = median(putTimes);
  const putCallUs = [];
  for (let r = 0; r < runs; r++) {
    const latEng = LiveEngine.build(plan);
    latEng.step(warmupTable);
    for (const row of finalRows) {
      const tc = performance.now();
      latEng.put(row);
      putCallUs.push((performance.now() - tc) * 1000.0);
    }
    latEng.free();
  }
  results.push({
    workload: w.name,
    mode: "live_put",
    entities,
    ticks: 1,
    rows: entities,
    outputs,
    median_ms: round(pMed, 3),
    rows_per_sec: Math.round(entities / (pMed / 1000.0)),
    us_per_op: round((pMed * 1000.0) / entities, 2),
    p50_us: round(percentile(putCallUs, 0.5), 1),
    p99_us: round(percentile(putCallUs, 0.99), 1),
    sha256: hashRows(putOuts, dumpFile("live_put")),
  });

  // 2b. LiveEngine.put_obj (JS plain object -> compact binary row wire -> native JS object output)
  {
    const warmEng = LiveEngine.build(plan);
    warmEng.step(warmupTable);
    finalObjs.forEach((obj) => warmEng.put(obj));
    warmEng.free();
  }
  let putObjOuts = [];
  const putObjTimes = [];
  for (let r = 0; r < runs; r++) {
    const eng = LiveEngine.build(plan);
    eng.step(warmupTable);
    const t0 = performance.now();
    putObjOuts = finalObjs.map((obj) => eng.put(obj));
    putObjTimes.push(performance.now() - t0);
    eng.free();
  }
  const poMed = median(putObjTimes);
  const putObjCallUs = [];
  for (let r = 0; r < runs; r++) {
    const latEng = LiveEngine.build(plan);
    latEng.step(warmupTable);
    for (const obj of finalObjs) {
      const tc = performance.now();
      latEng.put(obj);
      putObjCallUs.push((performance.now() - tc) * 1000.0);
    }
    latEng.free();
  }
  results.push({
    workload: w.name,
    mode: "live_put_obj",
    entities,
    ticks: 1,
    rows: entities,
    outputs,
    median_ms: round(poMed, 3),
    rows_per_sec: Math.round(entities / (poMed / 1000.0)),
    us_per_op: round((poMed * 1000.0) / entities, 2),
    p50_us: round(percentile(putObjCallUs, 0.5), 1),
    p99_us: round(percentile(putObjCallUs, 0.99), 1),
    sha256: hashRows(putObjOuts, dumpFile("live_put_obj")),
  });

  // 3. LiveEngine cycle (N puts + commit) and isolated commit_only latency
  const prefixTable =
    ticks > commitTicks ? makeSliceTable(0, ticks - commitTicks) : null;
  const suffixRows = liveRows.slice(ticks - commitTicks);
  {
    const warmEng = LiveEngine.build(plan);
    if (prefixTable) warmEng.step(prefixTable);
    for (const tRows of suffixRows) {
      for (const row of tRows) warmEng.put(row);
      warmEng.commit();
    }
    warmEng.free();
  }
  let commitOuts = [];
  const cycleTimes = [];
  for (let r = 0; r < runs; r++) {
    const eng = LiveEngine.build(plan);
    if (prefixTable) eng.step(prefixTable);
    const t0 = performance.now();
    commitOuts = [];
    for (const tRows of suffixRows) {
      for (const row of tRows) eng.put(row);
      commitOuts.push(eng.commit());
    }
    cycleTimes.push(performance.now() - t0);
    eng.free();
  }
  const cMed = median(cycleTimes);
  const cRows = entities * commitTicks;
  const cycleSha = hashTables(commitOuts, dumpFile("live_cycle"));
  results.push({
    workload: w.name,
    mode: "live_cycle",
    entities,
    ticks: commitTicks,
    rows: cRows,
    outputs,
    median_ms: round(cMed, 3),
    rows_per_sec: Math.round(cRows / (cMed / 1000.0)),
    us_per_op: round((cMed * 1000.0) / commitTicks, 2),
    sha256: cycleSha,
  });

  // Isolated commit() latency aggregated across `runs` x `commitTicks`
  const commitCallUs = [];
  const commitOnlyTotalsMs = [];
  for (let r = 0; r < runs; r++) {
    const clatEng = LiveEngine.build(plan);
    if (prefixTable) clatEng.step(prefixTable);
    let runCommitUs = 0.0;
    for (const tRows of suffixRows) {
      for (const row of tRows) clatEng.put(row);
      const tc = performance.now();
      clatEng.commit();
      const dtUs = (performance.now() - tc) * 1000.0;
      commitCallUs.push(dtUs);
      runCommitUs += dtUs;
    }
    commitOnlyTotalsMs.push(runCommitUs / 1000.0);
    clatEng.free();
  }
  const coMed = median(commitOnlyTotalsMs);
  results.push({
    workload: w.name,
    mode: "commit_only",
    entities,
    ticks: commitTicks,
    rows: cRows,
    outputs,
    median_ms: round(coMed, 3),
    rows_per_sec: Math.round(cRows / (coMed / 1000.0)),
    us_per_op: round((coMed * 1000.0) / commitTicks, 2),
    p50_us: round(percentile(commitCallUs, 0.5), 1),
    p99_us: round(percentile(commitCallUs, 0.99), 1),
    sha256: cycleSha,
  });

  plan.free();
  return results;
}

async function main() {
  const args = process.argv.slice(2);
  const jsonMode = args.includes("--json");
  let runs = 3;
  const runsIdx = args.indexOf("--runs");
  if (runsIdx !== -1 && args[runsIdx + 1]) {
    runs = Number.parseInt(args[runsIdx + 1], 10);
  }
  if (!Number.isInteger(runs) || runs <= 0) {
    throw new RangeError("--runs must be a positive integer");
  }
  let dumpDir = null;
  const dumpIdx = args.indexOf("--dump-dir");
  if (dumpIdx !== -1 && args[dumpIdx + 1]) {
    dumpDir = args[dumpIdx + 1];
    mkdirSync(dumpDir, { recursive: true });
  }

  await init();

  const allResults = [];
  for (const w of WORKLOADS) {
    allResults.push(...benchWorkload(w, runs, dumpDir));
  }

  const runtime =
    typeof globalThis.Bun !== "undefined"
      ? `bun v${globalThis.Bun.version}`
      : `node ${process.version}`;
  const payload = {
    runtime,
    platform: `${os.platform()} ${os.arch()}`,
    results: allResults,
  };

  if (jsonMode) {
    console.log(JSON.stringify(payload, null, 2));
    return;
  }

  console.log(
    `RingState TypeScript/WASM Benchmark (${payload.runtime} / ${payload.platform})`,
  );
  console.log(
    `${"Workload".padEnd(20)} | ${"Mode".padEnd(12)} | ${"Rows".padStart(6)} | ${"Median(ms)".padStart(10)} | ${"Rows/s".padStart(12)} | ${"us/op".padStart(9)} | SHA256[:12]`,
  );
  console.log("-".repeat(98));
  for (const r of allResults) {
    console.log(
      `${r.workload.padEnd(20)} | ${r.mode.padEnd(12)} | ${String(r.rows).padStart(6)} | ${r.median_ms.toFixed(3).padStart(10)} | ${r.rows_per_sec.toLocaleString("en-US").padStart(12)} | ${r.us_per_op.toFixed(2).padStart(9)} | ${r.sha256.slice(0, 12)}`,
    );
  }
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
