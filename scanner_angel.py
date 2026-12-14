import csv
import html
import io
import os
import queue
import threading
import time
import zipfile
from datetime import datetime, time as dtime, timedelta
from zoneinfo import ZoneInfo

import requests
import urllib3.util.connection as urllib3_cn
from dotenv import load_dotenv
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

from angel_auth import get_angel_session
from scrip_master import get_nse_eq_universe

try:
    import winsound
except ImportError:
    winsound = None

load_dotenv()

IST = ZoneInfo("Asia/Kolkata")
TODAY = datetime.now(IST).strftime("%Y-%m-%d")
ALERTS_CSV = f"angel_alerts_{TODAY}.csv"
TRADES_CSV = f"angel_paper_trades_{TODAY}.csv"

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

ANGEL_CANDLE_URL = "https://apiconnect.angelone.in/rest/secure/angelbroking/historical/v1/getCandleData"

# Strategy Constants
MAX_WS_SYMBOLS = 1000
MIN_PRICE = 20.0
MAX_SPREAD_PCT = 0.15
TURNOVER_PRE_10 = 2_00_00_000   # ₹2 Cr
TURNOVER_POST_10 = 5_00_00_000  # ₹5 Cr
OPEN_LOW_BUFFER = 0.0025        # 0.25%
MAX_RANGE_PCT = 1.5             # 0% to 1.5%
RISK_PER_TRADE = 1000.0         # ₹1,000 fixed risk
EOD_SQUAREOFF_TIME = dtime(15, 15)
EOD_SUMMARY_TIME = dtime(15, 20)


# ==========================================
# RESILIENT TELEGRAM DNS-OVER-HTTPS FALLBACK
# ==========================================
_orig_create_connection = urllib3_cn.create_connection
_cached_tg_ip = None


def _resolve_telegram_via_doh() -> str:
    """Resolves api.telegram.org over HTTPS (port 443) if ISP/Office DNS blocks it."""
    global _cached_tg_ip
    if _cached_tg_ip:
        return _cached_tg_ip

    for doh_url in (
        "https://1.1.1.1/dns-query?name=api.telegram.org&type=A",
        "https://8.8.8.8/resolve?name=api.telegram.org&type=A",
    ):
        try:
            r = requests.get(doh_url, headers={"Accept": "application/dns-json"}, timeout=3)
            for ans in r.json().get("Answer", []):
                if ans.get("type") == 1 and ans.get("data"):
                    _cached_tg_ip = ans["data"]
                    return _cached_tg_ip
        except Exception:
            continue

    return "149.154.167.220"


def _resilient_create_connection(address, *args, **kwargs):
    host, port = address
    if host == "api.telegram.org":
        try:
            return _orig_create_connection((host, port), *args, **kwargs)
        except OSError:
            ip = _resolve_telegram_via_doh()
            return _orig_create_connection((ip, port), *args, **kwargs)
    return _orig_create_connection(address, *args, **kwargs)


urllib3_cn.create_connection = _resilient_create_connection


def now_ist() -> datetime:
    return datetime.now(IST)


def send_telegram(msg: str, parse_mode: str = None, reply_markup: dict = None):
    if winsound and "COND-1 SHORT ALERT" in msg:
        try:
            winsound.MessageBeep(winsound.MB_ICONEXCLAMATION)
        except Exception:
            pass

    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return

    def _worker():
        global _cached_tg_ip
        try:
            url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
            payload = {"chat_id": TELEGRAM_CHAT_ID, "text": msg}
            if parse_mode:
                payload["parse_mode"] = parse_mode
            if reply_markup:
                payload["reply_markup"] = reply_markup
            requests.post(url, json=payload, timeout=5)
        except Exception as e:
            _cached_tg_ip = None
            print(f"[Telegram Warning] {type(e).__name__}: {e}")

    threading.Thread(target=_worker, daemon=True).start()


def send_telegram_document(filepath: str, caption: str = ""):
    """Attaches a CSV/Excel-ready report file directly to the Telegram chat."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID or not os.path.exists(filepath):
        return

    def _worker():
        global _cached_tg_ip
        try:
            url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument"
            with open(filepath, "rb") as doc:
                requests.post(
                    url,
                    data={"chat_id": TELEGRAM_CHAT_ID, "caption": caption},
                    files={"document": (os.path.basename(filepath), doc, "text/csv")},
                    timeout=15,
                )
        except Exception as e:
            _cached_tg_ip = None
            print(f"[Telegram Doc Warning] {type(e).__name__}: {e}")

    threading.Thread(target=_worker, daemon=True).start()


def append_csv(filepath: str, headers: list, row: dict):
    file_exists = os.path.exists(filepath)
    with open(filepath, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


class PaperTradeEngine:
    """Alert + Telegram Yes/No confirmation + paper-tracking engine for COND-1 short setups."""

    TRADE_HEADERS = [
        "Symbol", "Status", "Signal_Time", "Entry_Time", "Exit_Time",
        "Entry", "SL1", "SL2", "TP1", "TP2", "Setup_Range_Pct",
        "Total_Qty", "Half_Qty", "Exit1_Price", "Exit1_Reason",
        "Exit2_Price", "Exit2_Reason", "Realized_PnL"
    ]

    def __init__(self, on_sell_confirmed=None):
        self.lock = threading.Lock()
        self.pending = {}
        self.active = {}
        self.closed = []
        self.alerts_count = 0
        self.on_sell_confirmed = on_sell_confirmed

    def start_telegram_listener(self):
        if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
            return

        def _poll():
            global _cached_tg_ip
            base_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"
            offset = None

            try:
                init = requests.get(f"{base_url}/getUpdates", params={"timeout": 1}, timeout=5).json()
                if init.get("result"):
                    offset = init["result"][-1]["update_id"] + 1
            except Exception:
                pass

            while True:
                try:
                    params = {"timeout": 20, "allowed_updates": '["callback_query"]'}
                    if offset is not None:
                        params["offset"] = offset

                    resp = requests.get(f"{base_url}/getUpdates", params=params, timeout=25).json()
                    for update in resp.get("result", []):
                        offset = update["update_id"] + 1
                        cb = update.get("callback_query")
                        if not cb:
                            continue

                        msg = cb.get("message", {})
                        if str(msg.get("chat", {}).get("id")) != TELEGRAM_CHAT_ID:
                            continue

                        requests.post(
                            f"{base_url}/answerCallbackQuery",
                            json={"callback_query_id": cb["id"]},
                            timeout=5,
                        )

                        data = cb.get("data", "")
                        if ":" not in data:
                            continue

                        action, token = data.split(":", 1)
                        confirmed_setup = None

                        with self.lock:
                            setup = self.pending.get(token) or self.active.get(token)
                            if not setup:
                                status_line = "\n\n<b>Status: ⚠️ Setup already closed or expired</b>"
                                base_text = msg.get("text", "")
                            elif action == "SELL_YES":
                                setup["confirmed"] = True
                                confirmed_setup = dict(setup)
                                base_text = setup["tg_msg"]
                                status_line = "\n\n<b>Status: ✅ Confirmed — Sell triggered</b>"
                            else:
                                self.pending.pop(token, None)
                                base_text = setup["tg_msg"]
                                status_line = "\n\n<b>Status: ❌ Cancelled</b>"

                        requests.post(
                            f"{base_url}/editMessageText",
                            json={
                                "chat_id": TELEGRAM_CHAT_ID,
                                "message_id": msg["message_id"],
                                "text": base_text + status_line,
                                "parse_mode": "HTML",
                                "reply_markup": {"inline_keyboard": []},
                            },
                            timeout=8,
                        )

                        if confirmed_setup:
                            print(
                                f"[CONFIRMED SELL] {confirmed_setup['symbol']} | "
                                f"Entry: {confirmed_setup['entry']:.2f} | "
                                f"SL1: {confirmed_setup['sl1']:.2f} ({confirmed_setup['sl1_gap_pct']:.2f}%) | "
                                f"Qty: {confirmed_setup['total_qty']}"
                            )
                            if self.on_sell_confirmed:
                                try:
                                    self.on_sell_confirmed(confirmed_setup)
                                except Exception as e:
                                    print(f"[Execution Hook Error] {confirmed_setup['symbol']}: {e}")

                except Exception as e:
                    _cached_tg_ip = None
                    print(f"[Telegram Listener Warning] {type(e).__name__}: {e}")
                    time.sleep(3)

        threading.Thread(target=_poll, daemon=True).start()

    def register_setup(self, token: str, symbol: str, peak_high: float,
                       day_high: float, lowest_low: float,
                       sl_swing_high: float, live_ltp: float):
        with self.lock:
            if token in self.pending or token in self.active:
                return

            entry = round(lowest_low - 0.05, 2)
            sl1 = round(sl_swing_high + 0.05, 2)
            sl2 = round(day_high + 0.05, 2)

            if live_ltp <= entry:
                print(f"[SKIP NO-CHASE] {symbol} LTP {live_ltp:.2f} <= Entry {entry:.2f}")
                return

            risk_r = sl2 - entry
            if risk_r <= 0 or (sl1 - entry) <= 0:
                return

            range_pct = (risk_r / entry) * 100.0
            if range_pct <= 0.0 or range_pct > MAX_RANGE_PCT:
                print(f"[SKIP RANGE] {symbol} Range {range_pct:.2f}% > {MAX_RANGE_PCT}%")
                return

            sl1_gap_pct = ((sl1 - entry) / entry) * 100.0

            half_qty = int(RISK_PER_TRADE // ((sl1 - entry) + (sl2 - entry)))
            if half_qty <= 0:
                return
            total_qty = half_qty * 2
            est_risk = round(((sl1 - entry) + (sl2 - entry)) * half_qty, 2)

            tp1 = round(entry - risk_r, 2)
            tp2 = round(entry - (2.0 * risk_r), 2)
            sig_time = now_ist().strftime("%H:%M:%S")

            clean_sym = html.escape(symbol.replace("-EQ", "").strip())
            tg_msg = (
                f"🔴 <b>COND-1 SHORT ALERT:</b> <code>{clean_sym}</code>\n"
                f"Time: {sig_time} | Live LTP: ₹{live_ltp:.2f}\n\n"
                f"📉 <b>Sell Price (Entry):</b> <code>{entry:.2f}</code>\n"
                f"📦 <b>Qty to Sell:</b> <code>{total_qty}</code> "
                f"(Leg 1: <code>{half_qty}</code> | Leg 2: <code>{half_qty}</code>)\n\n"
                f"🛑 <b>SL1 ({half_qty} qty):</b> <code>{sl1:.2f}</code> "
                f"(Gap: <b>{sl1_gap_pct:.2f}%</b>)\n"
                f"🛑 <b>SL2 ({half_qty} qty):</b> <code>{sl2:.2f}</code>\n\n"
                f"🎯 <b>TP1 ({half_qty} qty):</b> <code>{tp1:.2f}</code> "
                f"(Trail SL2 → <code>{entry:.2f}</code>)\n"
                f"🎯 <b>TP2 ({half_qty} qty):</b> <code>{tp2:.2f}</code>\n\n"
                f"📏 Full Range: {range_pct:.2f}% | Est. Risk: ₹{est_risk:.2f}\n"
                f"Confirm sell order?"
            )

            reply_markup = {
                "inline_keyboard": [
                    [
                        {"text": "✅ Yes", "callback_data": f"SELL_YES:{token}"},
                        {"text": "❌ No", "callback_data": f"SELL_NO:{token}"},
                    ]
                ]
            }

            setup = {
                "token": token,
                "symbol": symbol,
                "clean_symbol": symbol.replace("-EQ", "").strip(),
                "signal_time": sig_time,
                "peak_high": peak_high,
                "entry": entry,
                "sl1": sl1,
                "sl2": sl2,
                "tp1": tp1,
                "tp2": tp2,
                "sl1_gap_pct": round(sl1_gap_pct, 3),
                "range_pct": round(range_pct, 3),
                "half_qty": half_qty,
                "total_qty": total_qty,
                "confirmed": False,
                "tg_msg": tg_msg,
            }
            self.pending[token] = setup
            self.alerts_count += 1

            console_msg = (
                f"\n[COND-1 SHORT ALERT] {symbol} @ {sig_time} (LTP: {live_ltp:.2f})\n"
                f"  Sell Price : {entry:.2f} | Qty: {total_qty} ({half_qty} + {half_qty})\n"
                f"  SL1 / SL2  : {sl1:.2f} (Gap: {sl1_gap_pct:.2f}%) / {sl2:.2f}\n"
                f"  TP1 / TP2  : {tp1:.2f} / {tp2:.2f} | Range: {range_pct:.2f}% | Risk: ₹{est_risk:.2f}\n"
            )
            print(console_msg)
            send_telegram(tg_msg, parse_mode="HTML", reply_markup=reply_markup)

            append_csv(
                ALERTS_CSV,
                ["Time", "Symbol", "Entry", "SL1", "SL1_Gap_Pct", "SL2", "TP1", "TP2", "Range_Pct", "Total_Qty", "Half_Qty"],
                {
                    "Time": sig_time,
                    "Symbol": symbol,
                    "Entry": f"{entry:.2f}",
                    "SL1": f"{sl1:.2f}",
                    "SL1_Gap_Pct": setup["sl1_gap_pct"],
                    "SL2": f"{sl2:.2f}",
                    "TP1": f"{tp1:.2f}",
                    "TP2": f"{tp2:.2f}",
                    "Range_Pct": setup["range_pct"],
                    "Total_Qty": total_qty,
                    "Half_Qty": half_qty,
                },
            )

    def on_candle_close(self, token: str, candle_close: float):
        with self.lock:
            setup = self.pending.get(token)
            if setup and candle_close > setup["peak_high"]:
                del self.pending[token]
                msg = (
                    f"⚠️ INVALIDATED: {setup['symbol']} closed @ {candle_close:.2f} "
                    f"> Peak {setup['peak_high']:.2f} — Skip/cancel pending sell."
                )
                print(msg)
                send_telegram(msg)

    def on_tick(self, token: str, ltp: float):
        with self.lock:
            if token in self.pending:
                setup = self.pending[token]
                if ltp <= setup["entry"]:
                    del self.pending[token]
                    trade = {
                        **setup,
                        "entry_time": now_ist().strftime("%H:%M:%S"),
                        "leg1_open": True,
                        "leg2_open": True,
                        "exit1_price": None,
                        "exit1_reason": "",
                        "exit2_price": None,
                        "exit2_reason": "",
                        "sl2_current": setup["sl2"],
                    }
                    self.active[token] = trade
                    msg = (
                        f"▶️ TRIGGERED (PAPER): {trade['symbol']} hit Sell Price "
                        f"{trade['entry']:.2f} | Qty: {trade['total_qty']}"
                    )
                    print(msg)
                    send_telegram(msg)
                return

            trade = self.active.get(token)
            if not trade:
                return

            if trade["leg1_open"]:
                if ltp >= trade["sl1"]:
                    trade["leg1_open"] = False
                    trade["exit1_price"] = trade["sl1"]
                    trade["exit1_reason"] = "SL1"
                elif ltp <= trade["tp1"]:
                    trade["leg1_open"] = False
                    trade["exit1_price"] = trade["tp1"]
                    trade["exit1_reason"] = "TP1"
                    trade["sl2_current"] = trade["entry"]
                    send_telegram(
                        f"🎯 TP1 HIT: {trade['symbol']} @ {trade['tp1']:.2f} "
                        f"({trade['half_qty']} qty) | Trail SL2 to BE ({trade['entry']:.2f})"
                    )

            if trade["leg2_open"]:
                if ltp >= trade["sl2_current"]:
                    trade["leg2_open"] = False
                    trade["exit2_price"] = trade["sl2_current"]
                    trade["exit2_reason"] = "BE" if trade["sl2_current"] == trade["entry"] else "SL2"
                elif ltp <= trade["tp2"]:
                    trade["leg2_open"] = False
                    trade["exit2_price"] = trade["tp2"]
                    trade["exit2_reason"] = "TP2"

            if not trade["leg1_open"] and not trade["leg2_open"]:
                self._finalize_trade(token)

    def square_off_all(self, last_ltp_map: dict):
        with self.lock:
            self.pending.clear()
            for token in list(self.active.keys()):
                trade = self.active[token]
                ltp = last_ltp_map.get(token, trade["entry"])
                if trade["leg1_open"]:
                    trade["leg1_open"] = False
                    trade["exit1_price"] = ltp
                    trade["exit1_reason"] = "EOD"
                if trade["leg2_open"]:
                    trade["leg2_open"] = False
                    trade["exit2_price"] = ltp
                    trade["exit2_reason"] = "EOD"
                self._finalize_trade(token)

    def send_eod_summary(self):
        """Posts daily paper PnL summary and attaches Excel-ready CSV files to Telegram."""
        with self.lock:
            closed = list(self.closed)
            alerts_count = self.alerts_count

        total_trades = len(closed)
        total_pnl = round(sum(float(r["Realized_PnL"]) for r in closed), 2)
        wins = sum(1 for r in closed if float(r["Realized_PnL"]) > 0)
        losses = sum(1 for r in closed if float(r["Realized_PnL"]) < 0)
        breakeven = total_trades - wins - losses
        pnl_sign = "+" if total_pnl > 0 else ""

        lines = [
            f"📊 <b>EOD PAPER SUMMARY ({TODAY})</b>",
            f"Alerts Sent: <b>{alerts_count}</b> | Closed Trades: <b>{total_trades}</b>",
            f"Win / Loss / BE: <b>{wins}W / {losses}L / {breakeven}BE</b>",
            f"Net Paper PnL: <b>₹{pnl_sign}{total_pnl:.2f}</b>",
        ]
        if closed:
            lines.append("")
            for r in closed:
                sym = html.escape(r["Symbol"].replace("-EQ", ""))
                rpnl = float(r["Realized_PnL"])
                s = "+" if rpnl > 0 else ""
                lines.append(
                    f"• <code>{sym}</code>: ₹{s}{rpnl:.2f} ({r['Exit1_Reason']}/{r['Exit2_Reason']})"
                )

        summary_msg = "\n".join(lines)
        print(f"\n[EOD SUMMARY {TODAY}] Alerts: {alerts_count} | Trades: {total_trades} | Net PnL: ₹{pnl_sign}{total_pnl:.2f}")
        send_telegram(summary_msg, parse_mode="HTML")

        if os.path.exists(ALERTS_CSV):
            send_telegram_document(ALERTS_CSV, caption=f"COND-1 Alerts ({TODAY})")
        if os.path.exists(TRADES_CSV):
            send_telegram_document(TRADES_CSV, caption=f"COND-1 Paper Trades ({TODAY})")

    def _finalize_trade(self, token: str):
        trade = self.active.pop(token)
        pnl1 = (trade["entry"] - trade["exit1_price"]) * trade["half_qty"]
        pnl2 = (trade["entry"] - trade["exit2_price"]) * trade["half_qty"]
        total_pnl = round(pnl1 + pnl2, 2)

        row = {
            "Symbol": trade["symbol"],
            "Status": "CLOSED",
            "Signal_Time": trade["signal_time"],
            "Entry_Time": trade["entry_time"],
            "Exit_Time": now_ist().strftime("%H:%M:%S"),
            "Entry": f"{trade['entry']:.2f}",
            "SL1": f"{trade['sl1']:.2f}",
            "SL2": f"{trade['sl2']:.2f}",
            "TP1": f"{trade['tp1']:.2f}",
            "TP2": f"{trade['tp2']:.2f}",
            "Setup_Range_Pct": trade["range_pct"],
            "Total_Qty": trade["total_qty"],
            "Half_Qty": trade["half_qty"],
            "Exit1_Price": f"{trade['exit1_price']:.2f}",
            "Exit1_Reason": trade["exit1_reason"],
            "Exit2_Price": f"{trade['exit2_price']:.2f}",
            "Exit2_Reason": trade["exit2_reason"],
            "Realized_PnL": total_pnl,
        }
        append_csv(TRADES_CSV, self.TRADE_HEADERS, row)
        self.closed.append(row)
        msg = (
            f"🏁 CLOSED (PAPER): {trade['symbol']} | "
            f"{trade['exit1_reason']}/{trade['exit2_reason']} | PnL: ₹{total_pnl:.2f}"
        )
        print(msg)
        send_telegram(msg)


class SymbolState:
    """Tracks 1-minute candles, opening 5m low, and COND-1 state per stock."""

    def __init__(self, token: str, symbol: str):
        self.token = token
        self.symbol = symbol
        self.ltp = 0.0
        self.prev_close = 0.0
        self.day_high = 0.0
        self.day_vol = 0
        self.best_bid = 0.0
        self.best_ask = 0.0

        self.open_5m_low = float("inf")
        self.broken_5m_low = False
        self.current_min = None
        self.cur_candle = None
        self.prev_day_vol = 0

        self.max_1m_high = 0.0
        self.max_1m_vol = 0
        self.peak_candle = None
        self.window_lowest_low = None
        self.sl_swing_high = 0.0


def handle_confirmed_sell(setup: dict):
    """Hook triggered when you tap 'Yes' in Telegram. Wire Flattrade execution here."""
    print(f"[EXECUTION HOOK] Ready to route {setup['clean_symbol']} | Entry: {setup['entry']} | Qty: {setup['total_qty']}")


class AngelCond1Scanner:
    def __init__(self):
        self.universe = get_nse_eq_universe()
        self.tokens = self._filter_tokens_via_bhavcopy()
        self.states = {
            tok: SymbolState(tok, self.universe[tok]["symbol"])
            for tok in self.tokens
        }
        self.engine = PaperTradeEngine(on_sell_confirmed=handle_confirmed_sell)
        self.squared_off = False
        self.summary_sent = False
        self.sockets = []
        self.chunks = []
        self.session = None
        self.verifying = set()
        self.verify_lock = threading.Lock()
        self.last_tick_ts = time.time()
        self.hist_queue = queue.Queue()
        self.hist_session = requests.Session()
        threading.Thread(target=self._history_worker, daemon=True).start()

    def _history_worker(self):
        """Runs getCandleData strictly one at a time so requests never collide."""
        while True:
            st = self.hist_queue.get()
            try:
                self._verify_and_register(st)
            except Exception as e:
                print(f"[Verify Error] {st.symbol}: {e}")
            finally:
                self.hist_queue.task_done()

    def _filter_tokens_via_bhavcopy(self) -> list:
        """Trims universe via prior NSE Bhavcopy (price >= ₹18, turnover >= ₹50L, max 2000 tokens)."""
        sym_to_tok = {
            info["symbol"].replace("-EQ", "").strip().upper(): tok
            for tok, info in self.universe.items()
        }
        now = now_ist()
        for back_days in range(1, 6):
            dt = now - timedelta(days=back_days)
            if dt.weekday() >= 5:
                continue
            ymd = dt.strftime("%Y%m%d")
            url = f"https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_{ymd}_F_0000.csv.zip"
            try:
                resp = requests.get(
                    url,
                    headers={"User-Agent": "Mozilla/5.0", "Referer": "https://www.nseindia.com/"},
                    timeout=10,
                )
                if resp.status_code != 200:
                    continue
                with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                    csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
                    lines = zf.read(csv_name).decode("utf-8").splitlines()

                ranked = []
                for row in csv.DictReader(lines):
                    if row.get("SctySrs") != "EQ":
                        continue
                    tok = sym_to_tok.get(row["TckrSymb"].strip().upper())
                    if not tok:
                        continue
                    cls_p = float(row.get("ClsPric") or 0)
                    trf_val = float(row.get("TtlTrfVal") or 0)
                    if cls_p >= 18.0 and trf_val >= 50_00_000:
                        ranked.append((trf_val, tok))

                if len(ranked) >= 100:
                    ranked.sort(reverse=True)
                    filtered = [tok for _, tok in ranked[: MAX_WS_SYMBOLS * 2]]
                    print(
                        f"[Bhavcopy] Filtered {len(self.universe)} -> {len(filtered)} "
                        f"active NSE -EQ stocks ({dt.strftime('%Y-%m-%d')})."
                    )
                    return filtered
            except Exception:
                continue

        print("[Bhavcopy] Fallback: capping to first 2000 tokens.")
        return list(self.universe.keys())[: MAX_WS_SYMBOLS * 2]

    def _fetch_today_1m_candles(self, token: str) -> list:
        """Fetches 1m candles at <=1.5 req/s and retries plain-text 403/rate-limit replies."""
        if not self.session:
            return []

        auth = self.session["auth_token"]
        auth_header = auth if auth.startswith("Bearer ") else f"Bearer {auth}"
        headers = {
            "Authorization": auth_header,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-UserType": "USER",
            "X-SourceID": "WEB",
            "X-ClientLocalIP": "127.0.0.1",
            "X-ClientPublicIP": "127.0.0.1",
            "X-MACAddress": "00:00:00:00:00:00",
            "X-PrivateKey": self.session["api_key"],
        }

        backoffs = (1.5, 3.0, 6.0, 10.0, 15.0)
        for attempt, delay in enumerate(backoffs, start=1):
            time.sleep(0.65)
            now = now_ist()
            payload = {
                "exchange": "NSE",
                "symboltoken": token,
                "interval": "ONE_MINUTE",
                "fromdate": f"{now.strftime('%Y-%m-%d')} 09:15",
                "todate": now.strftime("%Y-%m-%d %H:%M"),
            }
            try:
                resp = self.hist_session.post(
                    ANGEL_CANDLE_URL, json=payload, headers=headers, timeout=8
                )
                body = resp.text.strip()

                if resp.status_code in (403, 429, 500, 502, 503, 504) or not body.startswith("{"):
                    if attempt == len(backoffs):
                        sym = self.states[token].symbol if token in self.states else token
                        print(f"[History HTTP {resp.status_code}] {sym} ({token}): {body[:80]!r}")
                        return []
                    time.sleep(delay)
                    continue

                data = resp.json()
                if data.get("status") and data.get("data"):
                    return data["data"]

                msg = str(data.get("message", "")).lower()
                if any(k in msg for k in ("rate", "limit", "exceed", "many", "denied")):
                    if attempt < len(backoffs):
                        time.sleep(delay)
                        continue
                return []
            except Exception as e:
                if attempt == len(backoffs):
                    sym = self.states[token].symbol if token in self.states else token
                    print(f"[History Error] {sym} ({token}): {e}")
                    return []
                time.sleep(delay)

        return []

    def _verify_and_register(self, st: SymbolState):
        """Verifies COND-1 against full 09:15-now 1m history before registering setup."""
        try:
            candles = self._fetch_today_1m_candles(st.token)
            if len(candles) < 3:
                return

            cur_min_prefix = now_ist().strftime("%Y-%m-%dT%H:%M")
            closed = [c for c in candles if not str(c[0]).startswith(cur_min_prefix)]
            if len(closed) < 2:
                return

            day_high = max(float(c[2]) for c in closed)
            max_vol = max(int(c[5]) for c in closed)
            st.max_1m_high = max(st.max_1m_high, day_high)
            st.max_1m_vol = max(st.max_1m_vol, max_vol)

            first_5 = closed[:5]
            open_5m_low = min(float(c[3]) for c in first_5)
            st.open_5m_low = min(st.open_5m_low, open_5m_low)
            if len(closed) > 5:
                min_low = min(float(c[3]) for c in closed)
                if min_low < open_5m_low * (1.0 - OPEN_LOW_BUFFER):
                    st.broken_5m_low = True
                    print(f"[SKIP HIST 5M-LOW] {st.symbol} broke 5m low {open_5m_low}")
                    return

            vol_idxs = [i for i, c in enumerate(closed) if int(c[5]) == max_vol]
            if len(vol_idxs) != 1:
                print(f"[SKIP HIST] {st.symbol} tied max volume")
                return
            peak_idx = vol_idxs[0]
            if peak_idx == 0:
                print(f"[SKIP HIST] {st.symbol} 09:15 candle has highest volume ({max_vol})")
                return
            peak = closed[peak_idx]
            peak_high = float(peak[2])
            if peak_high < day_high:
                print(f"[SKIP HIST] {st.symbol} highest vol candle not at day high ({peak_high} < {day_high})")
                return

            after_peak = closed[peak_idx + 1:]
            if not after_peak:
                return

            trigger_idx = None
            for offset, c in enumerate(after_peak, start=1):
                c_open, c_close = float(c[1]), float(c[4])
                if c_close > peak_high:
                    print(f"[SKIP HIST] {st.symbol} candle closed above peak high {peak_high}")
                    return
                if c_close > c_open:
                    trigger_idx = peak_idx + offset
                    break

            if trigger_idx != len(closed) - 1:
                print(f"[SKIP HIST] {st.symbol} green candle already occurred earlier")
                return

            window = closed[peak_idx : trigger_idx + 1]
            bounce = closed[peak_idx + 1 : trigger_idx + 1]
            lowest_low = min(float(c[3]) for c in window)
            sl_swing_high = max(float(c[2]) for c in bounce)

            self.engine.register_setup(
                token=st.token,
                symbol=st.symbol,
                peak_high=peak_high,
                day_high=day_high,
                lowest_low=lowest_low,
                sl_swing_high=sl_swing_high,
                live_ltp=st.ltp,
            )
        finally:
            with self.verify_lock:
                self.verifying.discard(st.token)

    def _passes_filters(self, st: SymbolState, ts: datetime) -> bool:
        if st.broken_5m_low:
            return False
        if st.ltp <= MIN_PRICE:
            return False
        if st.prev_close <= 0 or st.ltp <= st.prev_close:
            return False
        if st.best_bid > 0 and st.best_ask > 0:
            spread_pct = ((st.best_ask - st.best_bid) / st.ltp) * 100.0
            if spread_pct > MAX_SPREAD_PCT:
                return False
        turnover = st.day_vol * st.ltp
        min_turnover = TURNOVER_PRE_10 if ts.time() < dtime(10, 0) else TURNOVER_POST_10
        if turnover < min_turnover:
            return False
        if ts.time() >= dtime(9, 20) and st.open_5m_low < float("inf"):
            if st.ltp < st.open_5m_low * (1.0 - OPEN_LOW_BUFFER):
                st.broken_5m_low = True
                return False
        return True

    def _process_closed_candle(self, st: SymbolState, candle: dict, ts: datetime):
        self.engine.on_candle_close(st.token, candle["close"])

        if st.current_min.time() < dtime(9, 16):
            st.max_1m_high = max(st.max_1m_high, candle["high"])
            st.max_1m_vol = max(st.max_1m_vol, candle["volume"])
            return

        if ts.time() >= dtime(9, 20) and st.open_5m_low < float("inf"):
            if candle["low"] < st.open_5m_low * (1.0 - OPEN_LOW_BUFFER):
                st.broken_5m_low = True
                st.peak_candle = None

        is_at_day_high = candle["high"] >= st.max_1m_high
        is_new_max_vol = candle["volume"] > st.max_1m_vol

        if candle["high"] > st.max_1m_high:
            st.max_1m_high = candle["high"]
        if is_new_max_vol:
            st.max_1m_vol = candle["volume"]

        if st.peak_candle is not None:
            if candle["close"] > st.peak_candle["high"]:
                st.peak_candle = None
            else:
                st.window_lowest_low = min(st.window_lowest_low, candle["low"])
                st.sl_swing_high = max(st.sl_swing_high, candle["high"])

                is_green = candle["close"] > candle["open"]
                if is_green:
                    st.peak_candle = None
                    with self.verify_lock:
                        if st.token in self.verifying:
                            return
                        self.verifying.add(st.token)
                    self.hist_queue.put(st)
                    return

        if is_at_day_high and is_new_max_vol:
            if self._passes_filters(st, ts):
                st.peak_candle = candle
                st.window_lowest_low = candle["low"]
                st.sl_swing_high = 0.0

    def handle_tick(self, msg: dict):
        token = str(msg.get("token", "")).strip()
        st = self.states.get(token)
        if not st:
            return

        self.last_tick_ts = time.time()
        ts = now_ist()
        if ts.time() < dtime(9, 15):
            return

        if dtime(15, 15) <= ts.time() < dtime(15, 30) and not self.squared_off:
            self.squared_off = True
            ltp_map = {t: s.ltp for t, s in self.states.items()}
            self.engine.square_off_all(ltp_map)
            return

        ltp = msg.get("last_traded_price", 0) / 100.0
        if ltp <= 0:
            return

        st.ltp = ltp
        st.prev_close = msg.get("closed_price", 0) / 100.0
        day_high = msg.get("high_price_of_the_day", 0) / 100.0
        st.day_high = max(st.day_high, day_high, ltp)
        st.day_vol = int(msg.get("volume_trade_for_the_day", 0))

        buy_book = msg.get("best_5_buy_data") or []
        sell_book = msg.get("best_5_sell_data") or []
        if buy_book:
            st.best_bid = buy_book[0].get("price", 0) / 100.0
        if sell_book:
            st.best_ask = sell_book[0].get("price", 0) / 100.0

        if dtime(9, 15) <= ts.time() < dtime(9, 20):
            st.open_5m_low = min(st.open_5m_low, ltp)

        self.engine.on_tick(token, ltp)

        minute_key = ts.replace(second=0, microsecond=0)
        if st.current_min is None:
            st.current_min = minute_key
            st.prev_day_vol = 0 if minute_key.time() == dtime(9, 15) else st.day_vol
            if day_high > 0:
                st.max_1m_high = max(st.max_1m_high, day_high)
            st.cur_candle = {
                "open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": 0
            }
        elif minute_key > st.current_min:
            st.cur_candle["volume"] = max(0, st.day_vol - st.prev_day_vol)
            self._process_closed_candle(st, st.cur_candle, ts)

            st.current_min = minute_key
            st.prev_day_vol = st.day_vol
            st.cur_candle = {
                "open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": 0
            }
        else:
            st.cur_candle["high"] = max(st.cur_candle["high"], ltp)
            st.cur_candle["low"] = min(st.cur_candle["low"], ltp)
            st.cur_candle["close"] = ltp

    def _start_socket_chunk(self, session: dict, chunk_idx: int, chunk_tokens: list):
        sws = SmartWebSocketV2(
            session["auth_token"],
            session["api_key"],
            session["client_id"],
            session["feed_token"],
        )
        corr_id = f"cond1_ws_{chunk_idx}"

        def on_open(wsapp):
            print(f"[WS-{chunk_idx}] Connected. Subscribing to {len(chunk_tokens)} tokens...")
            for i in range(0, len(chunk_tokens), 200):
                batch = chunk_tokens[i : i + 200]
                sws.subscribe(corr_id, 3, [{"exchangeType": 1, "tokens": batch}])
                time.sleep(0.2)

        def on_data(wsapp, message):
            self.handle_tick(message)

        def on_error(wsapp, error):
            print(f"[WS-{chunk_idx} Error] {error}")

        def on_close(wsapp):
            print(f"[WS-{chunk_idx}] Closed")

        sws.on_open = on_open
        sws.on_data = on_data
        sws.on_error = on_error
        sws.on_close = on_close

        self.sockets.append(sws)
        sws.connect()

    def _launch_all_sockets(self):
        for old_ws in self.sockets:
            try:
                old_ws.close_connection()
            except Exception:
                pass
        self.sockets.clear()
        self.last_tick_ts = time.time()

        for idx, chunk in enumerate(self.chunks, start=1):
            threading.Thread(
                target=self._start_socket_chunk,
                args=(self.session, idx, chunk),
                daemon=True,
            ).start()
            time.sleep(1.0)

    def start(self):
        self.session = get_angel_session()
        self.engine.start_telegram_listener()

        self.chunks = [
            self.tokens[i : i + MAX_WS_SYMBOLS]
            for i in range(0, len(self.tokens), MAX_WS_SYMBOLS)
        ][:2]

        self._launch_all_sockets()

        total_sub = sum(len(c) for c in self.chunks)
        msg = f"[ANGEL] Alert Scanner live across {len(self.chunks)} WebSockets covering {total_sub} filtered NSE -EQ stocks."
        print(msg)
        send_telegram(msg)

        try:
            while True:
                time.sleep(5)
                ts = now_ist()
                if dtime(15, 15) <= ts.time() < dtime(15, 30) and not self.squared_off:
                    self.squared_off = True
                    ltp_map = {t: s.ltp for t, s in self.states.items()}
                    self.engine.square_off_all(ltp_map)
                if dtime(15, 20) <= ts.time() < dtime(15, 35) and not self.summary_sent:
                    self.summary_sent = True
                    self.engine.send_eod_summary()
                if dtime(9, 15) <= ts.time() < dtime(15, 30):
                    if time.time() - self.last_tick_ts > 15.0:
                        print("[Watchdog] Tick stall >15s detected. Reconnecting WebSockets...")
                        self._launch_all_sockets()
        except KeyboardInterrupt:
            print("Shutting down AngelScanner...")


if __name__ == "__main__":
    scanner = AngelCond1Scanner()
    scanner.start()
