# AiTradeRadar (formerly SignalDesk)

A multi-user web dashboard that scans about 225 NSE stocks and indices on 5-minute, 15-minute and daily candles, shows buy and sell signals with a stop-loss and four targets, and can place paper or live orders through Dhan or Angel One.

One Python file (FastAPI), deployed on Render, with Dhan as the single source of candles and live prices.
Documentation for build **2026-11-11o**.

> The indicator's inner workings are deliberately **not** described in this file. Keep them in a private owner-only document, and never name the indicator's parts in any text that users can see (say "trend line" and "stop").
> Never paste keys, tokens, PINs or passwords into chat, issues or this repository. Enter them only in Render, Environment, or on the Account page.

## What it does

- Scans every stock on 5 min, 15 min and daily candles; lists fresh and open signals with grade A, B or C.
- Futures and option chains with option prices, open interest and an option chart.
- Six autopilots in paper or live mode, each in its own tab: options on F&O stocks, options on NIFTY, options on SENSEX, futures swing, intraday stocks, and NIFTY option spreads. Live mode must be armed with the order PIN each day.
- Replay of the options autopilots over past days with a capital simulation, and a backtest for the stock, NIFTY and futures swing strategies.
- Paper and live positions with live profit and loss.
- Admin tools: users, limits, data source, Dhan token status.

## What it does not do

- It does not guarantee profit. Every historical result is a simulation.
- Replay option profit is a Black-Scholes **estimate**, not real option premiums.
- It is not investment advice. Start in paper mode.

## Files

| File | Purpose |
| --- | --- |
| `signal_dashboard.py` | Server, indicator, scanner, Autopilot, orders, Replay and the web page (HTML/CSS/JS in one raw string) |
| `Dockerfile` | Python 3.12 image, data under `/data`; live-trading packages are installed by default; build with `--build-arg WITH_LIVE=0` to leave them out |
| `requirements.txt` | Dashboard packages |
| `requirements-live.txt` | Extra packages for live broker orders |
| `nifty_backtest.py` | Stand-alone NIFTY backtest script |

### Main parts (all in one process)

- **Scanner:** `refresh(tf)` downloads candles and computes signals. Runs at startup for the default timeframe, 5m and 15m, and again when someone views a stale timeframe (`ensure_fresh`).
- **Live feed:** a Dhan WebSocket thread streams prices and builds the running candle; a feed thread keeps last prices and previous close.
- **Autopilot loop:** a thread every 10 s (`AUTOPILOT_SECONDS`) managing entries and exits per user.
- **Orders:** `make_order` checks all limits, then paper or broker placement; every order is saved to the database and to a JSON-lines log.
- **Storage:** SQLite (`DB_PATH`) by default, Postgres when `DATABASE_URL` is set.
- **Copy trading (admin to users):** a user opts in under Account › Copy the admin's trades (Off, Paper or Live, and a size as a percentage of the admin's lots; Live needs live trading enabled on the account and the order PIN, either each day or once with "Keep live copying on every day, without entering my PIN daily", which only the follower can switch on from their own login and can switch off at any time; investors who do not log in daily should use that). The admin copies an order from the order ticket (tick "Also copy this order to my followers") or from the Orders list; Admin › Copy trading lists the followers and what each copy did. Each follower's order goes through that follower's own limits, broker and kill switch. A Paper order by the admin is only ever copied as Paper, a live follower who has not armed today (and has no standing every-day setting) is skipped, a close is copied as a close of what that follower copied (never as a new opposite position), and followers are notified. Closing orders are not blocked by size or option-selling limits so nobody is trapped in a position. Stop-losses and autopilot orders are not copied; copying is per order.
- **Alerts:** Telegram and ntfy. Account › Alerts has three parts: where to send (Telegram or an ntfy topic), a table with one row per autopilot (F&O stock options, NIFTY options, SENSEX options, futures swing, intraday stocks, NIFTY spreads) and two boxes each, and the market-wide signal alerts. **Trades it takes** (on by default) sends a message when that autopilot opens or closes a trade, with quantity, price, stop, targets and the result. **Signals for manual trades** (off by default) sends a message when a new signal that fits that autopilot's rules appears, with levels and a suggested size or spread, whether or not the autopilot is running; a signal the autopilot already took is not repeated, and each signal is announced once. Problems (a failed order, a missing stop-loss, a PIN needed, a loss limit reached) are always sent. The last 30 messages are listed in the same card (since the server last started), so alerts can be read there even with no Telegram or ntfy set up. Trade and problem messages are not held back by the hourly limit. Autopilot › Alerts (the last tab) lists every autopilot alert in one place for 14 days: trades opened and closed, signals for manual trades, problems and copied trades. Filter by autopilot (all six, copy trading, general), type, delivery (sent, shown here only, problem) and period, and search by symbol or text. The same tab has the switches for which alerts each autopilot sends you.

## Run locally

```bash
pip install -r requirements.txt            # live trading also: pip install -r requirements-live.txt
ADMIN_USER=admin ADMIN_PASSWORD='choose-a-long-one' python signal_dashboard.py
# open http://127.0.0.1:8000
```

First sign-in: set `ADMIN_USER` and `ADMIN_PASSWORD`, or read the one-time password printed in the console.
Locked out: set `ADMIN_RESET=1` with `ADMIN_PASSWORD`, restart once, sign in, then remove `ADMIN_RESET`.

## Deploy on Render

The production setup is a Render Web Service (Starter plan) built from the `Dockerfile`.

1. Push these files to a Git repository and create a Render Web Service from it (Docker).
2. In Render, Environment, set at least: `ADMIN_USER`, `ADMIN_PASSWORD`, `DATA_BROKER=dhan`, `DHAN_CLIENT_ID`, `DHAN_ACCESS_TOKEN`, `COOKIE_SECURE=1`.
3. For storage that survives deploys, add a Postgres database and set `DATABASE_URL` and `SECRETS_KEY`, or attach a disk mounted at `/data`.
4. Open the site and sign in as admin.

### Updating

1. Replace `signal_dashboard.py` (and other files if changed) and push. Render rebuilds and restarts.
2. Check the **build 13ftamp** next to your user name at the top of the page; it must match the build you shipped.

### After every restart

- The Autopilot is **off** and its settings are back to defaults. Open the Autopilot tab, set the options, press Play.
- Scans for the default timeframe, 5m and 15m start on their own; the first full scan takes a few minutes.
- Without Postgres or a disk, users and saved broker details are lost on redeploy.

## Data source: Dhan

With `DATA_BROKER=dhan`, live prices stream over Dhan's WebSocket and candles come from Dhan's historical data. Yahoo is only an optional fallback (`YAHOO_FALLBACK=1`). Admins can switch under Admin, Data source.

- **Candles:** requested one symbol at a time, at most 5 requests a second shared by the whole app, so a full scan of 225 symbols takes a few minutes. Intraday history is about 30 days.
- **Live candle:** built from streamed prices, replaced by Dhan's candle when it closes.
- **Daily % change:** uses the exchange's previous close sent by the stream.
- **Instrument list:** a large Dhan file downloaded once a day by one thread. A list that arrives without option contracts is rejected and fetched again (at most once a minute).

### Access token

- The server uses `DHAN_ACCESS_TOKEN` (valid about 24 hours). Replace it daily in Render, unless auto-renew is on.
- Auto-renew is **off** by default. To use it set `DHAN_AUTO_RENEW=1`, `DHAN_PIN`, `DHAN_TOTP_SECRET`; the server then signs in at `DHAN_REFRESH_AT` (default 06:00 IST).
- A person's own token under Account is separate from the server token. It is used for that person's orders and positions; prices fall back to the server token when the personal one is refused.
- Live orders at Dhan need the server's public IP registered with Dhan (static IP).
- Fixed IP for orders: Dhan takes two addresses. Sign up for a fixed-IP proxy (QuotaGuard Static gives a pair), save both addresses in Dhan's Static IP Setting, and set `QUOTAGUARDSTATIC_URL` (or `ORDER_PROXY`) on the server to the proxy's HTTP/HTTPS URL. Orders that place, change or cancel go through the proxy; prices, candles and reads go straight out, so they do not use the proxy's request allowance. Admin tab, Order IP, shows the address Dhan will see.

## Features by tab

| Tab | What it shows |
| --- | --- |
| SWING | All scanned F&O stocks plus about 400 cash stocks that are not in F&O (a Cash tag marks them; pick All, F&O or Cash stocks next to the search box; the cash stocks are scanned on Daily and Weekly only when SWING is opened, with live prices from the broker feed, and are not used by the Autopilot, Trade Desk, futures or options; they can be bought and sold as shares). Each name is checked against the broker's instrument list at run time and dropped if it has futures or is not listed. To use your own list run make_cash_list.py on a PC that can reach NSE (it writes cash_symbols.txt: Nifty 500 minus the F&O list), place the file next to signal_dashboard.py and redeploy, or set CASH_EXTRA=ABC,XYZ to add names. The line under the title shows whether prices are live: a green "Live prices · Ns ago", "Market closed", or an amber "Prices NOT live" with the reason (when it is amber, rows show the last candle close, which is a day old). The chart popup now moves the forming candle with the live price every 3 seconds during market hours (a "● live" label shows the time and price; Weekly is not ticked). The SWING, Trade Desk and Autopilot tabs have their own colours (blue, orange, green). Click a stock to open its chart, then move through the list like TradingView: ↑ ↓ (or K and J, or the ▲ ▼ buttons) go to the previous or next stock in the list you are viewing (its filters and sort are kept), ← → change the timeframe, Esc closes; the next three charts are loaded ahead so each step is nearly instant. Sectors are filter buttons with a stock count and signal counts and no % change. For swing trading: all scanned stocks and indices: live price, % change, signal, stop, T1 to T4, grade; timeframe switch Daily / Weekly (Weekly candles are built from the daily ones and scanned when first opened; a weekly signal is confirmed at Friday's close) |
| Trade Desk (the former Charts and Options tabs; the Intraday Scanner tab was removed) | Tall watchlist with filters (grade badges, sector list ranked by its average move today, green or red by sign, a signals or flashing filter, sort buttons for A–Z, grade and % change) (rows flash green when the 5 min and 15 min signals are both buy, red when both are sell) plus one big chart for a stock, its nearest futures contract or an option (expiry, strike, CE or PE), with the underlying stock chart under the futures and option charts; the open chart updates by itself (the live price moves the forming candle every 3 seconds, the full chart reloads every 20 seconds, zoom kept); the Daily charts include today's still-forming candle during the session (option Daily candles are built from hourly prices); every buy and sell signal on the shown candles is marked with an arrow; a Delta tick box (on the Trade Desk chart and in the full-screen chart opened from the signal lists, one setting for both) adds a bar under the candles of the stock chart: the volume bought minus the volume sold in each candle, with a score from -100 to +100 in the legend. It is built from the live Dhan feed (each trade is counted as a buy or a sell by the tick rule: above the previous price a buy, below it a sell, at the same price the last side), kept in 5 minute pieces in the database for 10 days so a restart keeps it, and shown on the 5 min, 15 min, 1 hour and Daily charts. When the chart is zoomed in enough to read them (roughly 30 candles or fewer on a normal screen), each candle also shows its delta value above it (+40K, -4K, +1.2L), green for net buying and red for net selling. If a chart has no delta, the line under the chart title says why (not using the Dhan feed, cash-only stock, feed not sending, nothing collected yet). It only exists for the time the server has been watching the stock; candles the server did not see from their start are drawn paler and marked partial, and older candles have no delta. It is not exchange bid and ask data; on an option chart the stock's signals read as option trades (BUY CE or BUY PE, then EXIT), zoom-synced. A market mood strip under the page header (on every tab) starts with NIFTY, SENSEX and BANKNIFTY (price, day change, green or red, live when the feed is up) and a one-word market sentiment (Bullish when at least two of the three are up and none is down, Bearish the other way, Mixed otherwise; moves under 0.1% count as flat), then shows advances and declines across the stocks tracked, a breadth label (Bullish at 65% or more advancing, Bearish at 35% or less), India VIX (from Yahoo, refreshed every minute; rising VIX is shown red) and the strongest and weakest sector today by average move; it refreshes every 5 seconds. Star any stock (on its row or beside the chart title) to keep a personal watchlist, saved on the server for your login, and pick My watchlist in the Show list. A ⚠ on a row, a bar above the chart and a line in the order ticket warn when the stock has results, a board meeting or an ex-date (dividend, split, bonus, rights) today or on the next trading day; the calendar comes from NSE's public site and is checked every 6 hours (if NSE blocks the server, set EVENTS_EXTRA, for example RELIANCE,2026-11-20,Results;TCS,2026-11-21,Ex-dividend). ↑ ↓ move through the list, ← → change the timeframe. Under the chart: a recommendation for the stock, futures and an option on every timeframe, then the full option chain (OI, change in OI, volume, IV, PCR, OI graph, buy and sell buttons). OI and volume come from NSE in contracts; the "OI and volume in" switch above the table shows them as quantity (contracts × lot size) like most broker apps, and the note under the table gives NSE's data time (NSE data is cached up to 2 minutes). Futures and option charts need Dhan as the data source |
| BTST (a tab inside Scanner) | F&O stocks that may suit buy-today, sell-tomorrow, best checked 3:00 to 3:25 pm. A stock with an event today or the next trading day is greyed out with the event named. Buy places a delivery order ticket; sell in your broker app the next morning (this dashboard cannot sell delivery shares). Below the list, a backtest on about two years of daily candles shows win rate, average result and worst loss, with charges taken off |
| Scanner | Four tabs. Breakouts: stocks trading beyond the previous day's, previous week's or previous month's high (PDH, PWH, PMH) or the 52 week high (52WH), or the matching lows (PDL, PWL, PML, 52WL), from completed daily candles; tick Daily, Weekly, Monthly or 52 week to filter, and choose how far past the level (1, 2, 3% or any). Near a breakout: the same levels for stocks that have not broken yet but are within 1, 2 or 3% of one (your choice), with the same filters. In both, a stock whose 5 or 15 minute signal in the same direction came today is listed first with its entry, stop and T1 to T4; the rest show "No signal yet" and can be filtered out. Signal + level: a daily BUY or SELL up to 5 candles old and still running, with a 52 week or monthly level behind it. BTST (buy today, sell tomorrow), with its backtest underneath. They cover the F&O stocks plus the cash stocks once SWING has been opened |
| Performance › Journal | Kill switch and trade journal. A trade whose sale price was never recorded shows a dash and "price not recorded" instead of a result, and is left out of the totals. **Kill switch:** a daily loss limit you set (₹, 0 = off) stops new orders for the rest of the day once today's result falls that far (checked every 30 seconds, so a fast loss can pass it slightly); the stop cannot be undone the same day. "Stop trading for today" does the same by hand and can be lifted with your order PIN. A stop pauses your autopilots, can also sell their open positions, and still lets you close a position you opened today. A red bar shows on every tab while it is on. The admin has "Stop all trading" in the Admin tab. It ends by itself tomorrow. **Journal:** every closed trade (autopilot trades, and buys matched against sells from the order ticket), kept without the 14 day limit of the order log, with result, win rate, profit factor, average per trade, drawdown, a running-result chart, breakdowns by source, tag and weekday, and a note and tag on each trade. "Add a trade made elsewhere" records trades this dashboard cannot see, such as shares sold in the broker app. Charges are not included |
| Sector charts | On the SWING tab, click a sector then "Chart" for an equal-weight index of its stocks, with direction, breadth, leaders and laggards |
| Commodities | Nearest MCX futures (gold, silver, crude oil, natural gas, copper, zinc, aluminium, lead, nickel and the mini contracts) with the same signals, stop and targets, live price and a chart. View-only: no orders. Needs Dhan as the data source |
| Autopilot | Six autopilots, one tab each (F&O stock options, NIFTY options, SENSEX options, futures swing, intraday stocks, NIFTY spreads): settings, Play/Pause/Stop, positions and trades, and a table of today's signals for manual trades. The futures swing autopilot also has Close all positions and a Backtest it button |
| Performance › History | Past signals and results per stock, side, sector, hour; plus the trades of all six autopilots (stock options, NIFTY, SENSEX, futures swing, intraday, spreads) by autopilot, by day and one by one, with an autopilot filter |
| Performance › Backtest | Autopilot Replay with capital simulation, plus backtests for the NIFTY, stock and futures swing strategies and for signals |
| Portfolio | Open positions with live P&L, today's orders, broker funds |
| Account | Personal broker details, order PIN, alerts |
| Admin | Users and limits, data source, special sessions, Dhan token status |

**Order ticket:** side, quantity, order type (Limit or Market, for stocks, futures and options), price, product (Intraday or Carry forward), optional automatic stop-loss and trailing. A review screen with warnings comes first; nothing is sent until you confirm, and live orders also need the order PIN.

## Autopilots

Six autopilots per user, shown as tabs on the Autopilot page and each with its own settings, state and limits: **F&O stocks** (options), **NIFTY** (options), **SENSEX** (options on the Sensex index, BSE option chains from your broker; it trades the same way as the NIFTY autopilot, on the Sensex candles, with the same limits and no trades on expiry day) **Futures swing** (futures on daily or 15 minute signals), **Intraday stocks** (shares on 5 or 15 minute signals) and **NIFTY spreads** (credit spreads, below). The three options autopilots can size by money: set "Fund per trade" (for example ₹16,000) and each trade buys the most lots whose cost, at the order price, fits in that amount, using the broker's lot size; if one lot costs more than the fund the trade is skipped. Leave it at 0 to use "Lots each" as before.

**Options autopilots:** buy one at-the-money option, manage it on the stock or index price, and sell everything by 15:15. Settings: trade grade, trades a day, lots each, stop for the day at a rupee loss.

**Futures swing autopilot:** buys or sells the nearest-month future of an F&O stock (optionally the indices) on daily or 15 minute signals (your choice; it can only be changed while the autopilot is stopped, and each position keeps the timeframe it was opened on) and holds it from day to day. A 15 minute signal is only traded on the day it appears. Each position gets an exchange stop-loss that is trailed, is closed on a reverse signal of the same timeframe, and is rolled into the next month before the contract expires. Settings: timeframe, lots each, most open positions, stop for the day at a rupee loss, include sells, include index futures. **Buy a far counter option first** (on by default, swing only): before each futures entry it buys the cheapest far out-of-the-money option on the other side in the same expiry (a put for a bought future, a call for a sold one; priced at least ₹1, change with FUT_HEDGE_MIN) for the same lots, so the exchange margins the future as hedged. A live option must fill (about 25 seconds, FUT_HEDGE_WAIT) before the future is sent; if it does not, it is cancelled and no future is entered. The option is sold when the future closes (stop, reverse signal or roll) and shows in History and the Journal as a separate 'counter option' trade. The margin saving depends on your broker and is not verified here. Buttons: Play, Pause, Stop (no new trades; open positions keep their stop-loss), Close all positions, Backtest it. A live one needs the order PIN each day before it takes new trades; open positions keep their stop-loss without it. Orders are market orders with the Carry forward product, and your account limits (lots, order value, orders a day) and the kill switch apply.

**Intraday stocks autopilot:** buys or sells the shares themselves (not futures) as intraday trades with your broker's margin, on 5 or 15 minute signals (your choice; change it only while stopped). It picks stocks the same way as the F&O stocks autopilot: the biggest gainers and losers in the leading and lagging sectors. Settings: timeframe, funds per trade (your own money), leverage (default 5x; shares bought = funds x leverage, within your account's quantity and order-value limits), most open positions, stop for the day at a rupee loss, include sells. Every position gets an exchange stop-loss that is trailed, is closed on a reverse signal of the same timeframe, and is always closed at 15:15, even if the autopilot was stopped. A live one needs the order PIN each day. Index futures are not traded. Its Replay button (and the Intraday stocks autopilot option on the Backtest tab) runs it on past 5 or 15 minute candles, about the last 2 months at most, sized with your funds per trade and leverage.

**NIFTY spreads autopilot:** on a NIFTY 15 minute swing signal (the same signals as the futures swing autopilot on 15 minutes; it does not use the NIFTY options autopilot's entries) it sells the at-the-money option on the signal's side (a put on a buy signal, a call on a sell signal) and buys a protective option a set distance further out (default 400 points), so the most one spread can lose is fixed: (distance - credit) x quantity. The protective option is bought first and the sale is placed only after it has filled; on exit the sold option is bought back first and the protection is sold after. It earns the premium as time passes and faster when NIFTY moves in the signal's direction; the profit is capped at the credit received. A spread is closed when NIFTY reaches the signal's stop, when the 15 minute signal turns the other way, when the chosen share of the credit (default 80%) has been earned, or at 15:15 on expiry day. It uses the nearest expiry that is at least "min days to expiry" away, and spreads are carried from day to day (Carry forward product, limit orders). Settings: lots each, protection distance, profit target, open spreads at most, min days to expiry, stop for the day at a rupee loss, sell puts / sell calls. A live one needs the order PIN each day. **Account limits:** selling options must be allowed for the user (Admin, Users, Limits), and the lots and order-value limits must cover the short leg (one NIFTY lot sold is worth about 16 lakh, so the default order-value limit is too low). Its Replay button (and the NIFTY option spreads autopilot option on the Backtest tab) runs it over the last 10 to 30 trading days of NIFTY 15 minute signals (priced on 5 minute candles) with your settings and lists every spread with a capital simulation. Past option prices are not available, so every leg is priced with a model at the volatility you enter on the Backtest tab (default 15%), with 0.5 point lost on each fill; spot, signals, stops and expiry dates are real. Treat it as a guide, not a promise.

**Signals for manual trades:** the Futures swing and Intraday stocks tabs list the signals that are still alive on their timeframe (the Intraday list only has the stocks that autopilot would trade) with entry, stop, T1 to T4, live price, a suggested size (lot size, or shares from your funds and leverage) and a Chart button; the ones still worth taking are marked Take. The NIFTY spreads tab shows the latest NIFTY 15 minute signal with the spread it would open at today's prices (strikes, expiry, credit, most it can lose, and the price to buy back for the profit target).

**Operation:** Play / Pause / Stop; each autopilot's state is saved and restored after a restart; live mode must be armed with the order PIN each day; orders are never retried automatically; the log shows what was done.

## Orders, brokers and safety limits

- **Modes:** orders are paper (simulated) unless `LIVE_TRADING=1` on the server **and** an admin enabled live for that person.
- **Brokers:** Dhan and Angel One; each person stores their own details under Account, encrypted with `SECRETS_KEY`.

| Limit (per person) | Default | Setting |
| --- | --- | --- |
| Order value | ₹50,000 | `MAX_ORDER_VALUE` |
| Quantity per order | 500 | `MAX_QTY` |
| Orders per day (entries and exits) | 10 | `MAX_ORDERS_PER_DAY` |
| Futures lots | 1 | `MAX_FUT_LOTS` |
| Futures value | ₹25,00,000 | `MAX_FUT_VALUE` |
| Selling options | allowed | `ALLOW_OPTION_SELLING` |

Admins can change them per user under Admin, Users, Limits. The Autopilot's "Trades a day" box is separate; each autopilot trade uses at least two orders, so keep the order limit well above trades a day × 2.

- **Checks before accepting an order:** limits, contract found in the broker list (exact expiry day only), price within a band of the last price (limit orders), signal warnings (against it, old, stop hit), duplicate guard (identical order within a minute is refused).
- **Market orders on options:** allowed since build 2026-11-11f; the review screen warns they can fill far from the last price on thin contracts.
- **Paper positions** are priced from the broker (own account, then server token, then Dhan's option chain call, then NSE's chain). The Portfolio answers at once and fills prices in within seconds.
- **Order log:** every order is saved to the database and to `ORDER_LOG`, so a restart keeps managing open positions.

## Replay and backtest

Every options autopilot has a Replay past days panel (the SENSEX one replays Sensex candles). The Futures swing tab has its own Replay button: pick a period (3 months to 3 years, or about 2 months on 15 min; extra earlier candles are loaded automatically so the signals are ready when your period starts) and it runs the futures strategy on past candles with your funds and lists every trade. The Replay (Backtest tab) shows what the options autopilots would have done on past days and what a starting capital would have become. The backtest also covers the futures swing strategy on daily or 15 minute candles (15 minute: about the last 2 months): it uses the stock's own prices (not the futures contract), enters at the next candle's open, and applies your costs and margin; contract premiums, monthly rolls and past lot sizes are not modelled.
- **Autopilot keeps running:** each autopilot's state (mode, paused, limits, armed today) is saved to the database whenever it changes and restored after a server restart, the same day only. A live autopilot comes back only if it was armed with your PIN today and your account may still trade live; signing in again no longer switches an armed live autopilot off. It is NOT restarted after you press Stop, after the daily loss limit, the kill switch, or an order whose result was unsure, and a new day always needs a fresh Play (and PIN for Live). A watchdog restarts any background loop (autopilot, feeds, quotes) that has died, and the emergency memory drop never touches the autopilot's state or the option chains it buys from.
- **Memory and speed:** the caches (backtest candles, option history, charts, replay sets, option chains) expire by themselves, and when memory passes 95% of the instance limit (`MEM_EMERGENCY`, default 0.95) every cache is dropped, Python's freed memory is handed back to the system (`malloc_trim`) and a note is printed in the log. `MALLOC_ARENA_MAX=2` is set in the Dockerfile (many threads otherwise leave memory fragmented). Backtests and replays run `HEAVY_JOBS` at a time (default 2) and the rest wait. Big JSON answers are compressed (the live stream is not). Admin > Server health shows memory, the limit, the peak and what each cache holds, with a 24-hour chart (one point a minute since the server started) of memory against the limit and the emergency line, and the number of cached items.
- **Live option charts and market depth:** the Trade Desk option, futures and share charts show the best 5 bids and offers (orders, quantity, price), buyers vs sellers, spread, volume, open interest, day high/low and circuit limits, pushed live from Dhan's exchange feed (a server-sent stream, /api/stream; the page falls back to polling once a second and a half if the stream is silent); the same table is in the order ticket. The option, futures and share candles tick with that live price, and the option history reloads every 12 seconds. The latest signal's entry, stop and T1 to T4 are drawn on the stock chart, and on the option chart as estimated premiums (the option price plus delta times the stock's move; marked "est."; only when the signal matches the option side, a BUY for a CE, a SELL for a PE). Depth needs Dhan as the data source. The server subscribes the contracts people are viewing on its existing Dhan connection (full packets, 5 levels) and drops them 2 minutes after the last viewer; the fallback uses one batched /marketfeed/quote call a second. It is only live during market hours. Dhan's 20-level depth feed is not used.

- **Capital:** a starting amount; trades open at the same time share the account (the whole account when only one is open); no risk-per-trade input; stop and targets are the system's own.
- **Charges:** one percentage per trade.
- **Option profit:** each at-the-money option is priced with Black-Scholes from the stock price, a volatility estimate and days to the monthly expiry — an estimate, not real premiums.

Limits: expiry-day behaviour and holiday-shifted expiries are not modelled; the grade filter is not applied; history is about 30 days; fills and slippage are not modelled. Forward-test in paper mode for several weeks before trusting any number.

## Users, admin and security

- **Adding people:** an admin adds users, or people sign up when `ALLOW_SIGNUP=1` (optionally `SIGNUP_CODE`). New users cannot trade live until an admin enables it.
- **Roles:** admin and user.
- **Sessions:** `SESSION_HOURS` (default 12); CSRF token on every change request; repeated failed sign-ins are slowed down.
- **HTTPS:** `COOKIE_SECURE=1` behind https (always on Render).
- **Secrets:** broker details are encrypted with `SECRETS_KEY`. Back up the database and the key together; without the key saved broker details cannot be read.
- **Order PIN:** a personal PIN confirms live orders.
- **Special sessions:** `SPECIAL_SESSIONS` or the Admin page opens a trading window outside normal hours.
- **Alerts:** Telegram (`TELEGRAM_BOT_TOKEN`) and ntfy (`NTFY_SERVER`).

## Environment variables

Defaults are the values in the code. Optional file `symbols.txt` (one NSE symbol per line) replaces the default stock list.

| Variable | Default | Meaning |
| --- | --- | --- |
| `ADMIN_USER`, `ADMIN_PASSWORD` | admin, none | First admin account |
| `ALLOW_SIGNUP`, `SIGNUP_CODE` | 1, none | Self sign-up and its code |
| `SESSION_HOURS` | 12 | Sign-in length |
| `COOKIE_SECURE` | 0 | Set 1 behind https |
| `DATABASE_URL` | none | Postgres address; keeps users across deploys |
| `DB_PATH`, `ORDER_LOG` | dashboard.db, orders_log.jsonl | SQLite file and order log (`/data/...` in Docker) |
| `SECRETS_KEY` | none | Encrypts broker details; keep a backup |
| `DATA_BROKER` | none | `dhan` for one Dhan source |
| `CANDLE_SOURCE`, `YAHOO_FALLBACK` | none, 0 | Candle source; optional Yahoo fallback |
| `DHAN_CLIENT_ID`, `DHAN_ACCESS_TOKEN` | none | Server's Dhan credentials |
| `BTST_POS`, `BTST_CHG_MIN`, `BTST_CHG_MAX`, `BTST_VOL`, `BTST_COST` | see the private owner document | BTST tuning and costs |
| `KILL_SECONDS` | 30 | How often the daily loss limit is checked |
| `SCAN_SIG_BARS` | 5 | Scanner: how many daily candles old a signal may be for Signal + level |
| `QUOTAGUARDSTATIC_URL` or `ORDER_PROXY` | none | Fixed-IP proxy URL; order calls only go through it (keep it secret, it holds a password) |
| `DHAN_AUTO_RENEW`, `DHAN_PIN`, `DHAN_TOTP_SECRET` | 0, none, none | Optional daily token renewal |
| `DHAN_REFRESH_AT`, `DHAN_RENEW_EVERY_H` | 06:00, 12 | When and how often renewal runs |
| `INTERVAL` | 15m | Default timeframe (5m, 15m, 1d) |
| `REFRESH_SECONDS`, `LIVE_RESYNC_SECONDS` | 300, 1800 | Rescan frequency |
| `FEED_SECONDS`, `LIVE_CANDLES` | 5, 1 | Live price refresh; build candles from the feed |
| `YF_BATCH` | 30 | Symbols per scan batch |
| `LIVE_TRADING` | 0 | 1 allows live orders on the server |
| `MAX_ORDER_VALUE`, `MAX_QTY`, `MAX_ORDERS_PER_DAY`, `MAX_FUT_LOTS`, `MAX_FUT_VALUE`, `ALLOW_OPTION_SELLING` | see limits table | Default per-person limits |
| `AUTOPILOT_SECONDS` | 10 | Autopilot check interval |
| `OPTBOT_LAST_ENTRY`, `OPTBOT_SQUAREOFF` | 14:30, 15:15 | Last entry, forced exit |
| `AUTO_*`, `OPTBOT_FRESH_BARS`, `OPTBOT_NEAR_ATR`, `OPTBOT_MAX_CHG`, `OPTBOT_MAX_LOSS_PCT` | see the private owner document | Autopilot tuning |
| `CONF_A`, `CONF_B` | 75, 55 | Grade thresholds |
| `SCANNER_TOP`, `SCANNER_MIN_PRICE`, `SCANNER_RANK`, `SCANNER_INCLUDE`, `SCANNER_EXCLUDE`, `SCANNER_INDICES` | 15, 150, value, none, none, NIFTY,SENSEX | Intraday Scanner list |
| `STRIKES_EACH_SIDE`, `OPTION_TTL` | 25, 120 | Option chain size and cache seconds |
| `PAST_BOT_DAYS` | 30 | Days of past Autopilot trades shown |
| `TELEGRAM_BOT_TOKEN`, `NTFY_SERVER` | none, https://ntfy.sh | Alerts |
| `SPECIAL_SESSIONS` | none | Extra trading windows |
| `HOST`, `PORT` | 127.0.0.1, 8000 | Bind address (the Dockerfile sets `HOST=0.0.0.0`) |

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| Data source says "Live stream: error" | A bug in an earlier build 13fverwrote the live-candle store | Fixed in 2026-11-11n; deploy it |
| Scan stuck at "0 of 225" | Several threads each downloaded Dhan's large instrument list | One download now; the History tab shows what the scan is doing |
| Nothing scanned after a restart | Only the default timeframe was scanned at startup | Startup now scans default, 5m and 15m |
| Portfolio shows "No live price" | Saved orders did not store expiry, strike and type | Fixed in 2026-11-11m |
| Portfolio blank or very slow | Price lookups queued behind the candle scan's Dhan requests | Prices now load in the background |
| "Access token expired" or a refusal | Dhan token is valid about 24 hours | Paste a new token in Render (server) or under Account (personal) |
| Wrong % change | Missing previous close or stale daily candle | Uses the exchange previous close from the stream |
| "Daily limit of 10 orders reached" | Account limit on entries and exits | Raise it under Admin, Users, Limits or set `MAX_ORDERS_PER_DAY` |
| Autopilot stopped after 3 trades | "Trades a day" box on the Autopilot tab | Change it, press Save settings |
| Autopilot off after a deploy | Settings are kept in memory | Set again and press Play |
| Live order rejected at Dhan | Server IP not registered with Dhan | Register the static IP in Dhan's API settings |
| Option not found for an order | Contract not in the broker's list for that exact expiry | Reload the option chain, choose the contract again |
| Users or brokers missing after a deploy | No Postgres or disk | Set `DATABASE_URL` and `SECRETS_KEY`, or mount `/data` |

General approach: check the build 13ftamp, then the Admin page's Data source and token lines, then the red line on the Portfolio page, which names the failing step.

## Known limits and ideas

**Limits**

- Replay option profit is modelled; expiry-day trades and holiday-shifted expiries are not modelled.
- The grade filter is not applied in the Replay; intraday history is about 30 days.
- Autopilot settings are in memory and reset on restart.
- Dhan data requests are limited to 5 a second.
- Live Dhan orders need a registered static IP.
- Results so far come from simulated data and paper trading, not a long live record.

**Not yet built**

- Cap on capital per trade in the Replay; real option premiums in the Replay; expiry-day handling.
- Replay option for 5 min only / 15 min only.
- Stacked call and put candle panels in the option chart.
- Sort control on the main SWING table.
- Login attempt lockout.
- Saving Autopilot settings to the database.

## Maintenance notes

- **Build stamp:** change the constant `BUILD_ID` in `signal_dashboard.py` on every release. Do not name it `BUILD`: that name is the live-candle store (reusing it caused the live-stream error fixed in 2026-11-11n).
- **Before shipping:** `python3 -m pyflakes signal_dashboard.py`, run your regression scripts, then rebuild 13fhe zip:
  `zip signal_dashboard_bundle.zip signal_dashboard.py Dockerfile requirements.txt requirements-live.txt nifty_backtest.py`
- **Tests** use fake data (the build environment cannot reach Yahoo, NSE or Dhan). The real Dhan connection is verified only on the live server.
- **Page text:** the page is a raw Python string; keep quoting consistent when editing it.
- **Time:** use `ist_now()` for India time; `datetime.now()` on the server is UTC.
- **First checks on a new deploy:** build 13ftamp, scan progress on the History tab, Data source panel (stream connected, instruments count), Portfolio price line.
- **Backups:** back up Postgres (or `/data`) together with `SECRETS_KEY`.

**Delta column:** every table that lists stocks (the SWING list, Scanner, Levels lists, Strength, the autopilot signal and open-position tables, Portfolio) has a Delta column after the price or day-% column. It is today's delta score of the stock: buying minus selling volume as a share of the traded volume, from -100 to +100, the same score the charts show. It comes from the Dhan live feed and is refreshed every 20 seconds; after the market it shows the last day collected. A dash means nothing was collected for that stock (the server was not running, or the live feed sent no volume for it yet). Hover a score to see the delta in shares. The autopilot signal and open-position tables show the delta of the latest candle of the timeframe they trade instead of the day: 5 minute for the three options autopilots, 15 minute for Futures swing, and the chosen 5 or 15 minute for Intraday stocks (the heading says which; hover for the candle time). Click the Delta heading to sort by it on the SWING list, Scanner and the autopilot signal tables (click again to flip the order; stocks without a score stay at the bottom).

**Sorting the SWING list by several columns:** click a heading to sort by it alone (click again to flip). Shift-click (or tick "Add columns by clicking", for a phone) to add more columns as the next levels: the numbers beside the arrows show the order, click an added column again to flip it and a third time to drop it. The line above the table lists the levels and has a Reset button. Signal candle sorts newest first, Delta and Day % highest first. Your choice is remembered in this browser. The default is Signal, then Signal candle.

**Backtest symbols:** the Symbols box is now a dropdown. Click it, type to search, tick the stocks and indices to test (up to 10, up to 30 for the swing strategy) and press Done; each pick shows as a chip with a × to remove it. Strategies that use the whole F&O list show that instead.

**Take profit at (options autopilots and the Backtest):** each options autopilot has a Take profit at setting: T1 (the default), T2, T3, T4, or Trail the stop. With a target chosen, the position is sold as soon as that target is reached instead of trailing the stop; open positions keep the setting they were entered with. The Backtest has the same choice for the NIFTY autopilot, Stock autopilot and Intraday stocks strategies, so a test can be run both ways. Futures autopilots are not affected.

**Delta filter on the autopilots:** each options autopilot has *Only when delta agrees (5 min, ±15)*: a call is bought only when the last finished 5 minute candle shows a delta score of +15 or more, a put only at -15 or less. Futures swing has *Only when delta agrees (15 min, ±10)*: a bought future needs +10 or more on the last finished 15 minute candle, a sold one -10 or less. Both are on by default and can be switched off. A trade that fails the check is not entered and the autopilot log says why; if no delta was collected for the stock, it is not entered either. NIFTY and SENSEX have no volume of their own, so their delta comes from the nearest future, which the live feed now also follows. The signals list for manual trading and its alerts follow the same rule: a signal that fails it shows as Passed with the delta in the reason. Intraday stocks and the spread autopilot do not use delta, and the Backtest cannot test it (delta is only kept for candles the server watched). The Delta column on the autopilot tables shows the same last finished candle. On the SWING list, a BUY with Delta +15 or more and a SELL with -15 or less is highlighted in green with a tick.

## Event guard and news (build 2026-12-03a)
- **Skip stocks with results or a board meeting today or tomorrow**: one tick box at the top of Autopilot, on by default, applies to all autopilots (F&O stocks, NIFTY, SENSEX, Futures swing, Intraday). A stock in that window gets no new entry, the log says "Not entered, event: ...", and in the manual signal lists it shows as passed with the reason. Open trades are not touched. The company calendar comes from NSE's public calendar; if it has not loaded, nothing is blocked.
- **Market-wide days**: set `MACRO_EVENTS` on the server, for example `2026-12-05,RBI rate decision;2026-12-10,US inflation`. On those dates no autopilot enters anything new while the tick box is on.
- **News and events in the chart**: the chart window shows upcoming company events and recent headlines for the stock (public news search, kept for 15 minutes). Headlines are for reading only and do not change any signal. If the news source cannot be reached the chart says so.

## Journal covers futures autopilot trades and open positions (build 2026-12-03b)
- Futures swing and Intraday trades are now counted once, on the day they close, even when they were entered on an earlier day. Before, they were only matched when bought and sold on the same day, so many were missing and the net result looked too low.
- Trades still open are listed in a "Still open" card with their profit or loss so far, and the finished total and the combined total are shown next to it. Open positions are not in the main totals, win rate or curve.

## Square-off for every autopilot trade (build 2026-12-03c)
- All autopilot trades now close at 15:15 (OPTBOT_SQUAREOFF): F&O stocks, NIFTY, SENSEX, Intraday and Futures swing. Futures swing positions are no longer carried overnight, and one left over from an earlier day is closed at the next check. The counter option of a futures trade is sold with it.
- Order ticket trades are not touched.

## Clear journal (build 2026-12-03d)
- Performance, Journal: a **Clear journal** button next to the trade count removes every trade, note and tag after a confirmation. The cleared trades do not come back from the order log. Orders and Portfolio are not touched. Trades closed after the clearing appear as usual.

## Delta check line (build 2026-12-03e)
- Autopilot shows a line under the tick boxes with what the delta rule can see right now: how many stocks have a finished 5-minute candle and a finished 15-minute candle, and how many are at or above the entry level on the buy side or at or below it on the sell side. It refreshes every 30 seconds. The same numbers are at /api/delta/summary.

## Stability fix (build 2026-12-03f)
- The delta scores are now worked out about 80 times faster and in one place at a time (before, several page requests could each do the full calculation at once). Only the last 4 days of delta candles are held in memory (DELTA_MEM_DAYS, the database keeps 10), and they are read from the database in small slices at start. This stops the server from becoming unresponsive and being restarted by the host.

## Start-up memory (build 2026-12-03g)
- The big start-up scans now begin 45 seconds after the server starts, one at a time, and are skipped when memory is above 75%. The log prints `[start] memory ...` lines every 30 seconds for the first six minutes, and the emergency cache clearing now starts at 85% of the instance memory (MEM_EMERGENCY). If the host restarts the server, those lines show how much memory it had reached.

## Small servers: CASH_MAX (build 2026-12-03h)
- `CASH_MAX` (Render, Environment) keeps only the first N cash stocks that are not in F&O, for example `CASH_MAX=100`, or `0` for none. They are scanned, followed on the live feed and given delta, which is most of the memory use on a 512 MB server. Leave it unset on a larger plan.

## Market guard: NIFTY gap and reversal (build 2026-12-03i)
Two tick boxes at the top of Autopilot, both off until you switch them on, for every autopilot of your account (Paper and Live).
- **Big NIFTY gap, wait for the opening range** (default 200 points, first 30 minutes; you can change both): on a day NIFTY opens that many points away from yesterday's close, no autopilot enters until the opening range is over. After that a buy is allowed only while NIFTY is above the range high and a sell only while it is below the range low. On other days nothing changes. The log says "Not entered, market: ...".
- **NIFTY reversal** (default 0.4%): an open autopilot buy is closed when NIFTY falls that share below its day high, and a sell when NIFTY rises that share above its day low (the log says why). New entries on that side wait while the condition lasts. NIFTY is the yardstick for every autopilot, SENSEX and stock ones included.
- The line next to the boxes shows NIFTY's gap, day high and low as the server sees them. If NIFTY cannot be read, neither rule acts.

## Portfolio matches the futures autopilot (build 2026-12-03j)
- In Paper mode, a futures autopilot trade that is closed is now always netted off in Portfolio, even if its closing order is missing from today's order list. Before, the autopilot could show a trade as closed while Portfolio still listed it as open.

## Daily portfolio history (2026-12-04a)
- The Journal screen is removed. The Kill switch stays, under Performance > Kill switch.
- Portfolio has a new Daily history section: one row per trading day with Realised (closed), Unrealised (open) and P&L, trades and a per-instrument breakdown, plus a CSV download.
- Paper and Live are saved separately (pick the account in the section). Each day is saved every 5 minutes while the server runs between 9:10 and 15:50 on weekdays, and whenever the Portfolio page is open. Rows are kept 400 days.
- Days before this build are not backfilled. Live days are saved only while the account is in Live mode and the broker can be read.

## Plans and billing (2026-12-04c)
- The admin chooses what each person can use, in Billing (admin): Swing, Commodity, Autopilot. Trade Desk and Scanner come with Swing at no extra charge. Performance, Portfolio, Billing and Account are always there.
- Prices per month (default Swing 2000, Commodity 1000, Autopilot 2000) are editable in Billing (admin) and apply to every plan.
- People see only the views in their plan. The server also refuses Autopilot and Commodity calls (and the Scanner pages) for a person without them. Turning Autopilot off pauses that person's autopilots.
- Accounts that existed before this build keep every view until the admin saves a plan for them. New accounts, sign-ups or admin-made, start with no paid views until the admin turns them on.
- Billing (person): their views, the monthly total, what is paid for this month, the balance and the payment list.
- Billing (admin): expected, collected and outstanding for the month, a table of people with tick boxes for each view, and Record a payment (person, amount, month, note), with a list of recent payments you can remove.
- No online payment: payments are recorded by hand by the admin. Swing, Trade Desk and Scanner data endpoints shared with other views are hidden in the page but not blocked on the server.

## Free trial (2026-12-04d)
- Everyone gets a free trial of every view: 14 days from sign-up (`TRIAL_DAYS` changes the length). Accounts that already existed start their trial the first time this version runs (14 days counting that day).
- During the trial nothing is due. When it ends, a person keeps only the views the admin saved for them in Billing (admin); with none saved they have Performance, Portfolio, Billing and Account only. Set each person's plan before their trial ends.
- Billing (admin) has a Trial column: enter a number of days from today and press Set (0 ends the trial today). "Expected" leaves out people still on trial. Billing (person) shows the trial end date and the monthly price after it.
- The trial is not tied to a broker or device. Changing a person's trial days only affects that person.

## Angel One through the proxy: orders only (2026-12-04e)
- With a proxy set, Angel One login and order calls (place, change, cancel) go through it. Reading calls (positions, funds, order status, prices) now go straight out, so they no longer use up proxy requests. Dhan already worked this way.
- If Angel One refuses a direct read because of the address, the server logs "angel: a direct read was refused over the address", then sends reads through the proxy again until it restarts. Nothing is lost; those reads just count against the proxy.
- `ANGEL_READS_VIA_PROXY=1` in Render → Environment puts everything back through the proxy, as before.

## Early movers until 10:30, then two manual lists (2026-12-04f)
- The F&O stock autopilot's early-mover entries now stop at 10:30 (`AUTO_MOM_END`, was 10:00).
- Two lists for trading by hand are added to the F&O stocks signal list on the Autopilot page. The autopilot never enters them; use the Trade button.
  - Trend trade, 10:30 to 2:00 pm (`AUTO_MOM_END` to `MS_A_END`): NIFTY negative lists the 5 minute SELL signals on stocks down between 1.8% and 3.5% today (`MS_A_MOVE`, `MS_A_MAX`); NIFTY positive lists the BUY signals on stocks up between 1.8% and 3.5%. NIFTY flat lists nothing.
  - Reversal, 2:00 to 3:15 pm (`MS_A_END` to `MS_B_END`): with NIFTY reversing, the 5 minute BUY signals on stocks up between 1% and 3% (`MS_B_MIN`, `MS_B_MAX`), or the SELL signals on stocks down between 1% and 3%. NIFTY reversing is judged from today's own candles only, with no comparison to yesterday: its day low came after its day high and it is now at least 0.4% up from that low (BUY side), or its day high came after its day low and it is now at least 0.4% down from that high (SELL side) (`MS_REV_PCT`). Only that side is listed; `MS_REV_BOTH=1` lists both sides whenever NIFTY is reversing.
  - Only signals formed today are listed. A signal whose stop was hit, or whose price is already past T1, shows as passed.
  - These two lists are not held back by the market guard or the delta rule.

## Smart Money Flow (2026-12-04i)
- New Money Flow tab, next to Scanner (it comes with the Scanner view in the plan, so Swing includes it).
- A live board that refreshes every 15 seconds: flow gauges for NIFTY, BANKNIFTY and FINNIFTY, how many stocks see money coming in or going out, a sector heat strip, and cards for the strongest stocks on each side. Each card shows the day's move, a flow score ring (0 to 100), the 5 and 15 minute signals and grade when there is one, a bar chart of net buying and selling through the day, and traded value. Tap a card to open its chart.
- The flow score is built here from price move, buying against selling volume, the 5 and 15 minute signals and traded value. It is not exchange-reported institutional data, and the page says so.
- After the close, or on a day with no live data, it shows the last session the server has.

## Neon theme (2026-12-04j)
- The whole app, including the sign-in and sign-up pages, now uses the dark neon look of the Money Flow tab: glass panels with glowing edges, a faint grid backdrop, green and pink for gains and losses, and blue-to-teal buttons and tabs.
- Dark is the default for everyone. The theme button now switches between Dark and Light (Auto is gone); anyone who had picked Light keeps it.

## Money Flow first, with sector filter (2026-12-04k)
- Money Flow is now the first tab and the screen the app opens on at sign-in. A person without the Scanner view opens on their first available tab instead.
- Tap a sector tile to filter the cards, the in/out count and the gauges row stays for the whole market. Tap the tile again, or Show all sectors, to clear it.

## Price line and next chart everywhere (2026-12-04l)
- Every chart now shows a line under its title: current price, the change on the day in rupees and percent, day high and low, and the previous close. It covers the chart popup (from Swing, Money Flow, Scanner, Autopilot, Commodities and the rest) and the Trade Desk chart, for stocks, futures and options. It follows the live price while the chart is open. On Daily it shows that day; on Weekly, that week.
- ▼ or ↓ (and J) opens the next chart and ▲ or ↑ (and K) the previous one, in every tab, going down the list you opened the chart from (for example Money Flow's cards, the Scanner table, an autopilot's list, Commodities). Sector charts have no next chart.

## Money Flow: flash news, results and events (build 2026-12-04m)
- Flash ticker across the top of Money Flow: headlines from the last 6 hours for the market and for the stocks with the strongest money moving in or out. Hover to pause, click a headline to open it.
- Results and events strip: results, board meetings, dividend and other ex-dates in the next 10 days (exchange calendar), grouped Today / Tomorrow / date, with each stock's move today. Tap a chip to open its chart. Follows the sector filter.
- In the news: latest headlines for the top eight stocks on the board. Market-wide event days from `MACRO_EVENTS` show as a banner.
- Endpoint `/api/flow/news` is cached for 2 minutes and headlines for 15 minutes, so it adds few outside requests. If the exchange calendar is blocked from the server, set `EVENTS_EXTRA` as before.

## Money Flow: top gainers and losers on heavy volume (build 2026-12-04n)
- New Top gainers and Top losers lists at the top of Money Flow. Only stocks in the busiest part of the list by traded value appear (marked Heavy volume, or Very heavy volume for the top 10%), so thinly traded stocks do not show. Each row shows the move, traded value, the latest 5 and 15 minute signal and price.
- The leading gainers and losers also run in the flash ticker with the news.
- Money flowing in and out boards now leave out the least traded stocks.
- Optional env: `FLOW_HEAVY_PCT` (default 70, how busy a gainer or loser must be), `FLOW_MIN_PCT` (default 25, floor for the in and out boards).

## Exchange calendar reason shown (build 2026-12-04o)
- When the results and events strip cannot read the exchange calendar, it now says why (for example "NSE answered HTTP 403 (blocked)" or "Could not connect"). The same reason is in `/api/events` as `err`.
- If NSE blocks the server, enter the dates you care about in `EVENTS_EXTRA` (format in the Environment section).

## Exchange calendar through the fixed-IP proxy (build 2026-12-04p)
- If NSE refuses the server's own address, the results and events calendar is asked again through the fixed-IP proxy (`ORDER_PROXY`). It is about 4 small requests every 6 hours, so it adds almost nothing to the proxy request count.
- If both fail, the strip shows both reasons. Use `EVENTS_EXTRA` as the fallback.

## Commodity trading and 15 minute manual signals (build 2026-12-05a)
- Commodities tab: a Manual signals strip at the top lists every active 15 minute signal on the MCX futures (not stopped out), newest first, with price, entry, stop and T1 to T3, and a Buy or Sell futures button. Older signals are dimmed and marked old. The table below has a Trade button for each commodity, and the chart popup has Buy and Sell futures.
- Orders open the usual ticket to review. Paper orders show in Portfolio. Live orders go to Dhan only (MCX_COMM), need the Commodity module, the order PIN and Live mode, and are accepted 09:00 to 23:30 IST, Monday to Friday (`MCX_OPEN`, `MCX_CLOSE`).
- Lot limit (`MAX_FUT_LOTS`) applies. The rupee value limit is not applied to commodities because prices are quoted per 10 g, kg or barrel.
- The stop-loss is not automatic for commodities: place it from the Portfolio tab once the entry fills.
- Paper profit for Gold and Gold Mini is scaled for their price units (`COM_UNIT_MULT`, JSON, to correct a contract). Live profit is whatever Dhan reports.
- Untested on a live Dhan account: quantity and lot size come from Dhan's instrument list, so place the first live order with 1 lot of a mini contract and check it in the Dhan app.

## Commodity autopilot (build 2026-12-05b)
- New Commodity tab under Autopilot (Autopilot 7). Tick the commodities it may trade (default: Gold Mini, Silver Mini, Crude Oil Mini), set lots, open positions at most and a daily loss limit, then press Play in Paper or Live.
- It takes a 15 minute signal while it is at most 2 candles old and the price is still between the stop and T1, then places the stop-loss once the entry fills. It closes at the stop, at T4, when a newer 15 minute signal turns the other way, at the end of the session (23:15), or when you press Close all positions. Nothing is carried overnight.
- Live needs Live mode, your order PIN each day, the Commodity module and Dhan details. The daily loss limit, kill switch and Pause work as on the other autopilots. Entries are between 09:30 and 22:30 (`COMB_FIRST_ENTRY`, `COMB_LAST_ENTRY`, `COMB_SQUAREOFF`, `COMB_MAX_AGE`).
- The Alerts tab has a new Commodity futures line for trade alerts.
- Untested on a live Dhan account. Run it in Paper first, then Live with 1 lot of a mini contract.

## Day's move band on the futures autopilots (build 2026-12-05c)
- Futures swing and Intraday autopilots (entries and the manual signal list) now take or list a buy only when the stock is up between 1.5% and 3% today, and a sell only when it is down between 1.5% and 3%. A signal on a stock that moved less, or more, is left out. Stocks already held stay in the list.
- Change the two numbers or switch it off with "Only stocks moved ... to ... % today" on each autopilot tab, then Save settings. When the day's move is not known the signal is not taken.
- Intraday still also needs the stock to be a gainer or loser of a leading or lagging sector, as before.

## Backtest: day's move band (build 2026-12-05d)
- The Signal and Futures swing backtests now have "Only stocks moved ... to ... % that day" (default on, 1.5 to 3). A buy counts only when the stock was up that much on the day of the signal candle, a sell only when it was down by that much. The result notes say how many signals were left out. Switch it off to see every signal.
- The Replay and Backtest buttons on the Futures swing tab copy that tab's setting into the backtest.
- On daily candles the day's move is the signal day's own change, because the move at the next day's open cannot be known from daily data. The 15 minute backtest uses the move since the previous day's close at the signal candle, which matches live.
- The Intraday and Early movers replays still use the stock autopilot's sector and move rules (1.8 to 3.6%); the 1.5 to 3% band is not applied there.

## Mode switch stops autopilots, and autopilot copy to followers (build 2026-12-06b)
- Switching the main toggle from Paper to Live, or Live to Paper, stops every autopilot of that person (stock options, NIFTY, SENSEX, futures swing, intraday, NIFTY spreads, commodity). Open positions keep their stop-loss. Each autopilot's mode box is set to the new mode, and the person presses Play on the ones they want. An alert lists how many were stopped.
- Admin only: every autopilot tab (except NIFTY spreads) has "Copy this autopilot's trades to followers". Trades the autopilot takes from that moment are copied to the followers who opted in under Account, in their own mode and scale, with their own limits, plan and PIN rules. When the admin's autopilot closes a trade for any reason (stop-loss, target, signal, end of day) the followers' copies are closed within one cycle (`AUTOPILOT_SECONDS`). Entries older than 5 minutes are not copied (`APCOPY_MAX_AGE`). The copy log is in the Copy section.
- Copied stock and futures positions get their own stop-loss on the same level as the admin's autopilot stop, and it moves when the admin's stop moves (a live follower gets a real stop order; a paper follower's stop is checked by the server). If a follower's stop is hit first, their copy is closed and they are alerted. The follower's stop is cancelled before their copy is closed with the admin's trade. Copied option positions have no broker stop (the option autopilots close on the stock's level); they close when the admin's trade closes.

## Chart look, volume and delta, indicators, Heikin-Ashi (build 2026-12-06c)
- Chart lines are thinner and lighter (stop line, trend line, entry, stop and targets, grid), so the candles stand out.
- A volume strip runs along the bottom of the charts. With Delta ticked, the delta score (-100 to +100) is printed just above each volume bar once you zoom in enough to read it. Hover for the delta and score in the legend. Where a chart has no volume, the strip shows the size of the delta instead.
- New chart toolbar on the chart popup and the Trade Desk chart: Candles or Heikin-Ashi, and an Indicators menu (Volume, moving average 20 / 50 / 200, VWAP on intraday charts, Bollinger Bands 20, 2). The choice is remembered in this browser. Indicators are drawn on the stock, futures and option charts.
- Live ticks keep updating the forming candle in Heikin-Ashi too. Signals, entry, stop and targets always use the normal candles' prices.
- Tested on mock data only. Volume on the Futures and Option charts depends on what Dhan returns for that contract.

## Chart toolbar: Candles / Heikin-Ashi only (build 2026-12-06e)
- The Indicators menu is gone from both charts. The toolbar keeps the Candles / Heikin-Ashi switch only. The strategy stop line, trend line, entry, stop and targets are always drawn, and the volume strip with the delta score stays.

## Delta scores visible by default (build 2026-12-06g)
- Delta is now ticked by default (untick it once and the browser remembers). With Delta on, charts open zoomed in far enough to read the score printed above each volume bar; the bars are coloured by buyers or sellers. Zoom out and the numbers hide, the colours stay.

## NIFTY autopilot: pivot-level strategy (build 2026-12-06h)
- The NIFTY options autopilot (Autopilot 2) now trades the pivot-level strategy you described, in place of the earlier NIFTY strategy. SENSEX and the other autopilots are unchanged.
- Levels are the classic pivots from yesterday's high, low and close (S3, S2, S1, pivot, R1, R2, R3), recalculated every morning. It uses 5 minute closes and buys the at-the-money CE (long) or PE (short).
- A close back through the pivot a trade came from exits it, and the opposite trade is taken on the same candle. T1 is the next pivot level, T2 to T4 the levels after it. The stop sits a little beyond the entry pivot (`NIFTY_PIVOT_BUFFER_PCT`, default 0.12%), moves to the entry at T1 and then up behind each target.
- Defaults for a new NIFTY autopilot: up to 6 trades a day and no profit-booking target (trails to T4); change both on the tab. The market guard and delta checks are not applied to it.
- Replay and the "NIFTY autopilot strategy" backtest use the same rules. In them a reversal is judged on the 5 minute close and the stop on the candle's high or low, so results are an approximation of live fills.
- Tested on synthetic candles only, not on live Dhan data. Run it in Paper first.

## NIFTY pivot strategy: two sideways-market filters (build 2026-12-06i)
- New settings on the NIFTY autopilot tab (both on by default, saved with the autopilot):
  - "Close must clear the pivot by 0.06 %": a candle that closes only just beyond a level does not count. The entry waits for a later close that clears it, as long as price has not closed back.
  - "Leave a pivot alone for the day when it flips back within 30 min": a pivot is crossed back and forth; the first reversal and its counter trade are allowed, but a third cross within 30 minutes of the previous one is skipped and that pivot is left alone for the rest of the day. A trade already open still exits on a close back through its pivot.
- The log's "No trade" line says how many crosses were skipped for the lockout. Replay and backtest use the same defaults. The "Only when delta agrees" box is hidden on this tab because the strategy does not use it.
- Defaults can be set on the server with `NIFTY_PIVOT_CLEAR_PCT` and `NIFTY_PIVOT_LOCK_MIN`. Tested on synthetic candles only.

## NIFTY pivot trades run through every level (build 2026-12-06j)
- A NIFTY pivot trade no longer ends at T1, or at T4. It keeps going level after level (up to 10 levels, extended past R3 or S3 by the same gap), and the stop trails: to the entry at T1, then to the level just passed at each next one. It leaves when the stop is hit, a candle closes back through the pivot before T1, or at the square-off time.
- The "Take profit at" choice is hidden on the NIFTY tab and ignored for these trades. Replay and backtest follow the same rule.
- Tested on synthetic prices only.

## Replay and backtest money fixes (build 2026-12-06k)
- Replay "Starting with ₹ … → ₹ …": every trade used the whole account, so a run of stop-outs compounded into a huge fall even when the trade list looked profitable. Each trade is now sized by risk: a new "Risk per trade (%)" box (default 2) buys only as much option as loses that share of the funds if the stop is hit (never more than the account share it had before). The charge box works as before.
- The NIFTY pivot backtest now respects the entry cut-off time (entries after it, up to the square-off, were being taken).
- The Backtest tab's own money sizing (risk per trade from the funds) was checked and is unchanged.

## Referrals (build 2026-12-06l)
- Every person gets a referral code and a sign-up link (Billing tab, "Refer and earn"). The sign-up page also has an optional "Referral code" box, filled in automatically from `?ref=CODE`. A wrong code is rejected; a person has one referrer, and nobody can refer themselves.
- Each payment the administrator records for a referred person earns the referrer 10% (see the later rate change; set `REFERRAL_PCT` on the server to change it; the percentage in force is kept on each earning). Removing the payment removes its commission. This repeats for every monthly payment.
- Payouts are manual, like payments: the administrator records what was paid on the Admin Billing tab (cannot exceed what is waiting). The user sees people referred (names partly hidden), earned, paid and waiting amounts, with history.
- Admin Billing tab: new Referrals card (per referrer totals, record payout, link or clear a person's referrer, recent earnings and payouts); the people table shows who referred whom. Deleting a person stops their referral links.

## Employees (build 2026-12-06m)
- Admin Billing, Referrals card: "Make employee" on a person (or from the referrers table). Employees earn 25% (`REFERRAL_PCT_EMPLOYEE`, default 25; see the later rate change for what it applies to). Earnings already made keep the share they were made at.
- Employees keep an ordinary account and see an extra "All payments" list on their Billing tab (read-only, every person's payments). They cannot record payments or payouts, or see other admin screens; the administrator records both.

## Referral rates changed (build 2026-12-07a)
- A person who refers others earns 10% of each of their referred people's monthly payments, every month they pay (`REFERRAL_PCT`, default 10).
- An employee earns 25% of every payment from every other person, every month (`REFERRAL_PCT_EMPLOYEE`, default 25), not only from people they referred. Their own payments earn them nothing, and an employee who referred someone gets the 25% only (no extra 10%).
- Earnings already recorded keep the share they were made at. Removing a payment removes the commissions on it.

## Payslips on the 28th (build 2026-12-07c)
- A payslip is issued on the 28th of every month. A pay cycle runs from the 29th of the month before to the 28th, counted by the date each payment or payout was recorded, and a payment recorded on the 29th or later goes to the next payslip.
- Every person and employee picks a cycle on their Billing tab ("Payslip") and opens a print-ready slip (balance brought forward, earned, paid out, balance due, every earning and payout; names of referred people partly hidden). The running cycle can be opened too and is marked as not issued yet. Use the browser's print to save a PDF.
- Admin Billing, Referrals card, Payslips: pick a cycle and download one CSV covering everyone, or open any person's payslip with full names.
- Nothing is scheduled: slips are built from the recorded payments and payouts when opened, so removing a payment afterwards changes the slip.

## Referral sharing (build 2026-12-07d)
- The sign-up page's "Referral coupon code" box (also filled from `?ref=CODE`) links the new person to the referrer straight away; the administrator can still link or change it by hand on the Referrals card.
- The Billing tab's "Refer now on WhatsApp" button opens WhatsApp with a ready message holding the person's code and link, so they can send it to any contact.

## Email check at sign-up (build 2026-12-07e)
- Set `SMTP_HOST` (and `SMTP_PORT`, default 587, or 465 for SSL; `SMTP_USER`, `SMTP_PASS`, `SMTP_FROM`) in Render Environment with the details from your email provider (Brevo, Amazon SES, Resend and similar all give SMTP details). Enter them there only. With `SMTP_HOST` set, the sign-up page asks for an email address and sends a 6 digit code (valid 15 minutes, 5 wrong tries, 3 codes per email per hour). The account is created only after the code is entered. Without `SMTP_HOST`, sign-up works as before.
- One account per email address (dots and the part after + are ignored, so a.b+1@gmail.com is the same as ab@gmail.com). A referral code entered at sign-up is kept through the email step.
- Accounts made before this are not touched and do not need an email. `EMAIL_VERIFY=0` switches the check off even when `SMTP_HOST` is set.

## Password reset by email (build 2026-12-07f)
- When the email check is switched on (`SMTP_HOST` set), the "Forgot password" page also offers "Or reset by email": the person enters the email they signed up with, gets a 6 digit code (15 minutes, 5 wrong tries, 3 codes per email per hour), then sets a new password. The page says the same thing whether or not the address belongs to an account, and no email is sent for unknown addresses.
- A reset signs the person out everywhere. The code works once, and a too-weak password does not use it up.
- Only people who signed up with an email can use it. Older accounts and admin accounts keep using the recovery key or the admin's reset.

## Emails visible to the admin (build 2026-12-07g)
- Admin, Users tab: new Email column. Admin Billing, people table: the email under each name. The referral CSV has a referrer_email column. Only the administrator sees emails; they are not shown to other users or on payslips. People who signed up before the email check show a dash.

## Diagnostics download (build 2026-12-07h)
- Admin tab, under Add user: "Download diagnostics" (last 1, 2 or 5 days). It gives one JSON file with recent trades (entry, stop, targets, option prices, exit reasons), the autopilot logs, the autopilot settings in force, a few server settings and the feed status. Keys, tokens, PINs, broker order ids and emails are left out. Admins only.

## Early-mover start time (build 2026-12-07i)
- The F&O stock options autopilot's early-mover entries now start at 09:25 (new server setting `AUTO_MOM_START`, default 09:25; they end at `AUTO_MOM_END`, default 10:30). The Replay and Backtest of that autopilot use the same start. Other autopilots keep their own start times.

## Stock options autopilot: chart stops (build 2026-12-07j)
- The F&O stock options autopilot's early-mover entries now use the stop and targets T1 to T4 that the stock's 5 minute chart shows for its latest signal. A stock is traded only if that chart has an open signal in the trade's direction (not stopped out, no target reached yet) and the price is not already a full stop-distance past its entry or next to its stop. Otherwise it is skipped and the reason is logged.
- The setting `AUTO_MOM_ATR` is no longer used. Replay and Backtest of this autopilot use the same rule.

## Order PIN once per login (build 2026-12-07k)
- In the order window, the first live order of a login asks for the order PIN; later live orders in the same login place straight after the review. Signing out, signing in again (including on another device), changing the password or PIN, or a server restart asks for the PIN again. Cancelling an order, placing a stop-loss, arming an autopilot and the other PIN-protected actions still ask for the PIN every time.

## Sign-up page fix (build 2026-12-07l)
- The email code box on the sign-up page (and the code and new-password boxes on the reset-by-email form) showed from the start instead of after the code was sent. They are now hidden until needed. The Account page's Order PIN text now says the PIN is asked for the first live order of each login.

## Build 2026-12-07m: Dhan token renews itself for every user
- Account > Dhan now has two optional boxes: Dhan login PIN and TOTP secret. Save them with your Client ID and a first access token and the server signs in for you each morning (DHAN_REFRESH_AT, default 06:00 IST), saves the new token (encrypted) and shows "Auto-renew is on" with the last renewal time.
- Works for the admin and every user. Leave both boxes empty to keep pasting the token yourself. Saving again with them empty keeps the saved values; Remove clears everything.
- If a renewal fails you get one alert a day (secrets are stripped from the message) and the next try is 20 minutes later.
- If a person saves both Angel One and Dhan, the order ticket shows a broker drop-down; the default is BROKER_PREF if set, otherwise Angel One. Autopilot uses the default broker.

## Build 2026-12-08a: early movers, entry as before
- Early movers enter at the live price again, with no chart signal needed.
- The stop and targets are the ones on the stock's 5-minute chart signal when a signal in the same direction still fits the price (stop on the right side, price before T1). Otherwise they come from the stock's usual candle range (AUTO_MOM_ATR, default 1.5, kept between 1 and 3), with targets at 1 to 4 times that distance.
- The "No trade" note no longer lists "no open signal" for early movers. A stock is skipped only if it has neither a usable chart stop nor a candle range yet.

## Build 2026-12-08b: early movers, nothing checked on the chart
- Before an early-mover entry nothing on the chart is checked: no signal needed, no distance-from-entry test, no grade test. The entry is the live price when the sector and stock moves qualify.
- Only the stop and targets come from the chart, using the stock's 5-minute chart signal in the same direction. If there is none, or its stop would sit on the wrong side of the price or its targets behind it, the stock's usual candle range sets them (a 0.6% stop if even that is missing). Nothing is skipped for lack of a chart.

## Build 2026-12-08c: Signals tab
- New Signals tab for people on Swing and Trade Desk who do not have the Autopilot (the admin sees it too; accounts on the free trial have every view, so they do not get it). Three separate sections, each with a LIVE count:
  - Stock options: 5 minute signals on stocks up or down more than 1.5% and less than 3.5% today (SG_MOVE_MIN, SG_MOVE_MAX), CE on a buy and PE on a sell, with the at-the-money strike, expiry, estimated price, stop and T1/T2 for the option.
  - Futures: the same signals the swing futures autopilot lists for manual trading, with its move band.
  - NIFTY: the same setups the NIFTY autopilot lists.
- Delta rule: stock options need the 5 minute delta score to agree with the trade (DELTA_NEED_OPT, default 15) and futures the 15 minute score (DELTA_NEED_FUT, default 10). A signal that does not pass yet sits under "Waiting for confirmation" and moves up to Live when delta agrees. NIFTY has no delta rule, as on the autopilot.
- A trade that becomes live is flagged NEW for 10 minutes (SG_NEW_SECS): the card glows and blinks, the tab shows "Signals · n new" and a toast appears, with an optional sound. Opening (clicking) a card stops its flashing. Signals already there when the server starts are not flagged.
- Stock signals stay live for 2 five-minute candles (SG_FRESH_BARS); older, finished or past-T1 signals go under "Earlier today". No new option entries after OPTBOT_LAST_ENTRY (14:30) and no futures entries after 15:00.

## Build 2026-12-08d: charts and the day's trades on the Signals tab
- Every live and waiting card has a small chart of the stock (last 48 five-minute candles, or 40 daily candles for the futures) with lines for entry, stop, T1 and T2, and an "Open full chart" button. Candles come from the normal chart service and are reused for a minute.
- Older trades sit below the live cards as a table for the rest of the day: time, symbol, trade, entry, stop, T1, move, what happened (stop hit, reached T1, older signal, past T1, or no longer meets the rules), and a Chart button. A trade that disappears from the feed stays on the list. The list is saved in the database, so a restart keeps it, and it starts empty each morning.

## Build 2026-12-08e: separate tabs inside Signals, and Swing Daily
- The Signals page now has four tabs with live counts: Stock Options, Futures, NIFTY and Swing Daily. Only the chosen tab is shown, and the choice is remembered. A tab pulses when it holds a new trade.
- Swing Daily: daily signals from the last 4 daily candles (SG_SWING_BARS) whose own day's delta score is at +20 or more for a buy, or -20 or less for a sell (SG_SWING_DELTA). Delta is only kept for the last few days, so older signals cannot be checked and are left out. A signal from today whose day is not over yet and is below the line waits under "Waiting for confirmation". A finished day below the line is not listed. Cards show a daily chart, the daily signal date and the delta bar; older and finished ones go in the table below.

## Build 2026-12-08f: the signal is highlighted in yellow
- On every Signals chart the candle where the signal fired gets a yellow band, a yellow outline, an arrow and a "Signal" label. The chart window moves back to include it, even when the signal is hours old. The card also shows a yellow "Signal 10:05 · 5m" chip.
- The candle is found by the signal time (daily signals by their date). Futures cards show only the chip, as their signal is daily while the chart is 15 minute.

## Build 2026-12-08g: Swing Daily uses the same delta as the SWING list
- Swing Daily now reads today's delta score, the number in the SWING list's Delta column, not the delta of the day the signal fired. A buy needs +20 or more and a sell -20 or less (SG_SWING_DELTA), for signals from the last 4 daily candles (SG_SWING_BARS).
- Signals that do not reach the line yet are no longer hidden: they are listed under "Waiting for delta" as compact rows with their current delta, and they move up to Live cards when it reaches the line. Signals that already hit T1 or the stop go to "Earlier today".
- Note: the SWING list tints a row at +15 or more (-15 for sells). Swing Daily uses 20 as asked, so a stock at +16 shows there but waits here.

## Build 2026-12-08h: Swing Daily includes the cash stocks
- Swing Daily was only reading the F&O stocks. It now also reads the cash stocks (the ones tagged Cash in the SWING list), using the same daily signals and the same delta score. Cash cards carry a "Cash" chip. They have no futures or options: a buy is a plain buy, and a sell is for stocks you already hold.
- Stock Options and Futures stay F&O only, as those stocks have no options or futures.

## Build 2026-12-08i — Potential Swing Daily signals before the close
- Swing Daily now also shows **Potential today** cards from 2:00 pm until 3:30 pm (change with `SG_POT_FROM`, default `14:00`), so an order can be placed on the signal day.
- A potential is a daily signal that would form if today's candle closed at the current price. It must pass the same delta rule as Swing Daily (today's delta +20 or more for buy, −20 or less for sell).
- Cards carry a blue POTENTIAL badge and flash/sound/nav-badge like live ones. Check again close to 3:15 pm: if the price moves away, the card drops to "Earlier today".
- Covers F&O stocks (today's open/high/low come from the live feed). Cash-only stocks are not included. The daily history is read once a day from 1:00 pm.

## Build 2026-12-08j — Signals tab layout
- Swing Daily has separate **Buy** and **Sell** tabs (with counts); your choice is remembered.
- Cards are smaller (smaller chart, entry/now/stop/T1/T2 only) and only live and potential trades are cards. Everything waiting (for delta or confirmation) and the earlier-today list are compact rows with a Chart button, in every Signals tab.
- Mini charts now mark the signal candle with a BUY (green, up) or SELL (red, down) arrow, as on the other charts.

## Build 2026-12-08k — Charts in rows
- Waiting and Earlier-today rows now carry a short chart (signal candle with BUY/SELL arrow, entry, stop and targets) and the table is wider.

## Build 2026-12-08l — Earlier today list
- A row that was only "waiting" (for delta or confirmation) and then drops off is removed quietly. It no longer lands in Earlier today, which is now only for trades that were live or potential.
- Reason text for a live trade that drops off now reads "the price or delta moved away after it appeared".

## Build 2026-12-08m — Futures tab, wording, arrows
- Futures tab now lists both the daily (swing) futures signals and the 5 minute (intraday) futures signals. A signal whose day move is outside 1.5%–3%, or whose delta is below the need, waits in the rows with the reason, instead of being hidden.
- Futures charts follow the signal's own timeframe (daily or 5 minute) and mark the signal candle.
- Wording is positive: "Closed earlier today" / "did not hold to the close" replace the old "no longer meets the rules".
- BUY / SELL arrows on the mini charts are larger, with room reserved for them.

## Build 2026-12-08n — Futures on the 15 minute chart
- The Futures tab now works from 15 minute signals only (as the futures autopilot does), with the day-move band and the 15 minute delta rule. Ones that miss the move or delta wait in the rows. The daily and 5 minute futures lists from build 08m are removed.

## Build 2026-12-08o — Futures tab shows only fully qualified trades
- Futures lists a stock only when every futures-autopilot condition is met: fresh 15 minute signal from today, day's move 1.5%–3% the right way, 15 minute delta, price still between stop and T1, entry time 9:30–15:00, no indices. Nothing waits in rows here any more.
- A trade that was listed and then stops qualifying moves to Earlier today.

## Build 2026-12-08p — What each plan opens
- Swing members get every tab except Autopilot and Commodity: Swing (stocks, futures), Trade Desk, Scanner, Levels, Flow and Signals.
- Autopilot adds the Autopilot tab and Commodity adds the Commodity tab. Members with either (or both) still keep everything Swing gives, including Signals.
- Autopilot-only or Commodity-only accounts (no Swing) open just that tab, as before. Trial accounts see all tabs.

## Build 2026-12-08q — Open in Trade Desk
- Every Signals card has an "Open in Trade Desk ↗" button and every row a "Trade Desk ↗" button. It opens that script in Trade Desk: Option view (CE/PE as the signal) for Stock Options and NIFTY, Futures view for Futures and Swing Daily (Stock view for cash-only stocks), on the same timeframe as the signal (Swing Daily opens on 15 min).

## Build 2026-12-08r — Trade Desk opens the signal's script
- Fix: the Trade Desk list filters (search text, sector, "With a signal", watchlist) could hide the script from a Signals link, so it fell back to NIFTY. A requested script now clears those filters and is selected. The same applies to the Scanner links.

## Build 2026-12-08s — Visual polish
- A shared polish layer across the whole app (no behaviour change): softer cards with hairline edges and depth, a boxed header toolbar, a sticky frosted-glass tab bar, zebra rows with an accent bar on hover, rounded inputs with a focus glow, thin scrollbars, a fade-in on every tab, smoother buttons, better small-screen spacing, print-friendly output. Reduced-motion is respected. Dark and light themes both covered.

## Build 2026-12-08t — Sector fills, short charts, bigger signal arrows
- SWING sector tiles are filled green or red by the sector's average move (stronger fill for bigger moves) and show the % move.
- Short charts (last ~36 candles of the page's timeframe) now sit beside symbols in the lists across the app: SWING, Trade Desk list, Scanner, Levels, Money Flow. Not on the Autopilot tab. They come from the scans already running (new `/api/spark`), so there is no extra data load.
- Signals mini charts: the BUY (green up) / SELL (red down) arrow is larger. If the exact signal candle cannot be found it is placed by the signal's age, and a potential daily signal shows today's still-forming candle with its arrow.

## Build 2026-12-08u — Chart up/down through the signals, Dhan feed token renewal
- Open full chart from Signals now has the ↑ ↓ buttons (and arrow keys) to step through the signals of the tab you are on (for Swing Daily, the Buy or Sell list you are looking at).
- The data feed's Dhan token renews by itself by default (DHAN_AUTO_RENEW is on unless set to 0). For the daily sign-in it uses DHAN_PIN and DHAN_TOTP_SECRET from Render, or, when those are not set, the Dhan PIN and TOTP secret an admin saved under Account. Without either, it can only extend a token that is still valid, so once a token has expired it needs a new one pasted or the PIN and TOTP saved.

## Build 2026-12-09a — Live-market flicker
- The short charts beside symbols were being added a moment after each live table redraw, so on every tick the sparklines vanished, the columns jumped sideways and they came back. They are now added in the same frame as the redraw, so nothing moves.
- The new-trade pop-up now appears at the bottom of the screen instead of over the tab bar.

## Build 2026-12-09b — Paper portfolio and sector colours
- Paper portfolio: a paper trade with no recorded price was counted as a price of zero, so a futures round trip showed profit or loss of roughly quantity x price (lakhs). Paper autopilot orders are no longer recorded without a last price (the exit falls back to the entry price instead), and the Portfolio tab leaves any such existing order out of the profit and loss and says so.
- SWING sector tiles are always coloured: by the day move, else the sector's own move, else its direction or buy/sell balance.

## Build 2026-12-09c — Stop-loss check
- New Admin card "Stop-loss check" (and `/api/slaudit`, CSV with `csv=1`): goes through every closed autopilot trade (stock options, Nifty, Sensex, futures, commodity) from the order log and lists anything that does not match the stop it was given: no stop, stop on the wrong side or very wide, sold before the stop was reached, sold well past it, a loss larger than the planned stop distance, an option sold well below its safety stop, an exit never confirmed.
- From this build the options and Nifty autopilots also keep the underlying price and the stop in force at the moment they sell, so the check is exact for new trades. Older trades are checked on what was kept and say so.

## Build 2026-12-09d — Paper order numbers and stop-loss check fixes
- Paper order numbers are now never reused. They used to be counted from the orders held in memory, so after a restart the numbers could repeat and a stop-loss could pick up another order's price (futures exits at prices like 1.19).
- A futures stop-loss exit more than 30% away from the entry is replaced by the stop level.
- Stop-loss check: orders that were never filled are no longer listed; an exit price far from the entry is reported as a record error.

## Build 2026-12-09e — Portfolio and profit figures ignore impossible exit prices
- A futures or commodity exit price more than 30% away from its entry is replaced by the stop level in Portfolio, the autopilot profit/loss and the closed-trade lists. This corrects records already saved with a wrong price.

## Build 2026-12-09g — Probable swing status line
- Signals, Swing: from 13:00 to 15:30 the tab shows a line with how the probable-signal check went: stocks checked, how many had live data, how many would form a signal today, how many of those were below the delta need, and how many are shown. It also says when the daily history is still loading or could not be read.
- The daily history load is retried every two minutes (was ten) until it succeeds.

## Build 2026-12-09h — Probable swing no longer waits on a second download
- The probable swing check now reuses the daily candles the daily scan already holds, instead of downloading them again (that second download was the part that stayed on "still loading"). If the scan has not run yet it falls back to downloading, and a download that hangs for more than four minutes is dropped so the next try can start.

## Build 2026-12-09i — Swing Daily lists only stocks that meet the delta
- Signals, Swing Daily: a stock is listed only when its daily signal came in the last 5 daily candles (today included) and today's delta already meets the need (+20 for buys, -20 for sells). Stocks still short of the delta are no longer listed as waiting. Trades that were live and later stopped qualifying still move to Earlier today.

## Build 2026-12-09j — Signals, Stock options use the stock autopilot's manual trade list
- Signals → Stock options now shows exactly the stock autopilot's list of trades for trading by hand (same entries, stops, targets, sector and NIFTY checks, delta and market checks). Trades that are open now are under Live now; ones that stopped qualifying or were passed move to Earlier today with the reason.

## Build 2026-12-09k — Old stock rows cleared
- Stock option rows saved earlier in the day by an older build are no longer brought back when the server starts, so only the autopilot-list trades show.

## Build 2026-12-09l — Signals, Stock options start from the admin's list for the day
- When the shared Signals feed has nothing yet for today, the Stock options tab starts from the stock trades already on the admin's autopilot manual list for the same day, so earlier trades show under Earlier today.

## Build 2026-12-09m — Signals, Stock options need the delta
- Every stock option trade under Live now must also pass the delta rule (the same one the stock autopilot uses for its entries). A trade that was live and loses the delta moves to Earlier today.

## Build 2026-12-09n — Signals mini charts mark the right candle
- Each 5 and 15 minute row now carries the time of its entry candle, and the short chart marks that candle. Before, a row whose time did not match a candle was drawn on the last signal on the chart, which could be a different candle. If the time is not on the chart, no arrow is drawn instead of a wrong one.

## Build 2026-12-09o — Swing sells only from F&O
- Signals → Swing Daily: sell signals are listed only for stocks that have futures, since only futures can be shorted. Stocks outside F&O are listed for buying only. Sell rows for such stocks saved earlier in the day are dropped when the server starts.

## Build 2026-12-09p — Sign-up details and an All orders tab
- Sign-up now asks for first name, surname, email, mobile number (10 digit Indian number, one account per number), username, password and an optional Referral ID. The email is verified with a code when the mail server is set up; if it is not, the address is saved and shown as "not verified".
- Admin → Users now shows each person's name, email (with a tick when verified), mobile number, the Referral ID they used (and who it belongs to) and the join date. The details are stored in the database and are removed when the user is deleted.
- Everyone's orders today moved from the Admin tab to a new admin-only tab, All orders.
- People who already have accounts have no profile details; the Admin list shows a dash for them.

## Build 2026-12-09q — The email address is the sign-in name
- Sign-up no longer asks for a username: the email address is the username. Sign-in accepts the email address (any capital letters) or, for older accounts, the old username. The recovery-key page does the same.
- The default app name is now AITradeRadar (set APP_NAME on the server to change it).
- Email verification sends a 6 digit code and is switched on by setting the mail server on Render: SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASS and SMTP_FROM. Until SMTP_HOST is set, sign-up still works and the address is shown as not verified.

## Build 2026-12-09r — Fewer Dhan rate-limit errors (DH-904)
- Every thread now shares one spacing for Dhan data requests, including charts someone opens. Before, charts opened together each waited on their own and could go out in a burst.
- Option chain requests are spaced about 3.5 seconds apart, as Dhan allows one about every 3 seconds.
- The short charts in the Signals lists load three at a time as background work, are kept for longer, and no longer jump the queue ahead of the scan.

## Build 2026-12-09s — Email check status and test email
- Admin → Email check at sign-up: shows whether sending the 6 digit code is on, and if not, which setting is missing (SMTP_HOST or EMAIL_VERIFY). A "Send test email" button sends a message to an address you type and shows the mail server's error if it refuses.
- The sign-up page, when the check is on, says that a 6 digit code will be emailed after Create account. The code box itself appears after that button is pressed.

## Build 2026-12-10t: "Invalid Token" now triggers a renewal
Dhan sometimes refuses a data request with the plain message "Invalid Token" and an error code the dashboard did not know. That was not treated as a sign-in problem, so no renewal or retry happened and every chart stayed empty even though the token looked valid in Admin. Any Dhan reply that mentions the token, authentication or client ID (or HTTP 401/403) now counts as a sign-in problem: the server signs in again, retries the request, and shows Dhan's error code in the message.
If it still says Invalid Token after pressing Renew now, the token Dhan holds for this client is a different one (for example a token generated on the Dhan website or by another copy of the app replaces the server's token). Use one place only to generate tokens.

## Build 2026-12-10u: fewer, better signals, the same rules everywhere
One set of rules now feeds the autopilot's manual list, the alerts and the Signals page, so they always agree.
- **Stock options** (autopilot manual list, Signals page, alerts): 5 minute chart only, a signal made by 10:15, a stop within 1.5% of the entry, one signal per stock per day (the first that qualifies), and the delta rule (+15 / -15 on the 5 minute candle) while the trade is open. A trade the autopilot took always stays on the list.
- **Futures** (autopilot manual list, Signals page, alerts) on the 5 and 15 minute charts: fresh signal from today, inside the entry window, price still between the stop and T1, the day's move band, and the delta rule (+10 / -10). The daily futures list is unchanged.
- **NIFTY**: the delta rule is applied to the manual list and the Signals page, and the delta is shown on the row.
- **Swing Daily**: unchanged (last 5 days, delta +20 / -20, F&O only for sells).
- **Best 5**: the live stock option and futures trades are scored together (delta 40, day move in the band 25, stop 1 to 1.5% away 20, how new 10, grade 5) and the top 5 are starred on the Signals page; the rest sit under "More that qualify". Only the Best trades flash as NEW.
- **Alerts** for stock options and 15 minute futures go out only for Best trades. A trade that moves into the Best list later is alerted then.
- Settings (Render environment, all optional): QUAL_ON=0 switches all of this off; QUAL_TF (5m), QUAL_LAST (10:15), QUAL_MAX_STOP (1.5), QUAL_BEST_N (5), QUAL_ALERT_BEST=0 to alert for every trade that passes.
- The autopilot's own trading rules are not changed. Only what is listed and alerted is.
- Check on the 20 days of replay (13 Oct to 9 Nov): 48 signals a day became about 4; the 53 of those that had results averaged +0.49 R against +0.15 R for all 96. The sample is small and the weighting of the Best score is an estimate, not a fitted result.

## Build 2026-12-10w: older rows are cleaned up too
The Signals page keeps the day's earlier trades so they survive a restart. Rows saved before the quality rules (15 minute ones, ones after the cutoff, ones with a stop wider than 1.5%, and a second signal for the same stock) are now dropped when the server starts, so "Earlier today" shrinks as well as the live list. The entry cutoff is 10:15 (QUAL_LAST).

## Build 2026-12-10x: follow NIFTY's direction on manual signals
Stock option and futures manual signals (the autopilot lists, the Signals page and the alerts) now only show buys while NIFTY is up on the day and only sells while it is down. While NIFTY is flat (inside AUTO_SENT_MIN, 0.1% by default) or its change is unknown, both sides are shown. Trades the autopilot already took stay. Set QUAL_NIFTY=0 to switch this off. The autopilot's own trading rules are unchanged (AUTO_SENT is still off).

## Build 2026-12-10y: futures follow NIFTY's direction too
The Swing and Intraday futures autopilots now enter a buy only while NIFTY is up on the day and a sell only while it is down, the same as the manual lists. While NIFTY is flat (inside AUTO_SENT_MIN, 0.1%) or its change is unknown, both sides are allowed. This applies on every chart, including the daily one, and to the futures lists, the Signals page and the alerts. Positions already held, and rolls of them, are not affected. Set FUT_NIFTY=0 to switch it off for futures. QUAL_NIFTY still controls stock options only.

## Build 2026-12-10z: the older-rules stock list follows NIFTY too
The stock options "older rules" view of the manual list now follows NIFTY's direction as well. Every place that shows manual stock option or futures signals now applies the same direction rule: the autopilot lists (both views), the Signals page and the alerts. The NIFTY, SENSEX, commodity and spread lists have their own strategies and are not gated by NIFTY's direction.

## Build 2026-12-10aa: futures use the stock options autopilot's sector rule
The Swing futures autopilot, its manual list, the Signals page and the alerts now trade the same stocks as the stock options autopilot (the Intraday autopilot already did):
- NIFTY up (at least +0.1%): the best 2 sectors give buys and the worst 1 gives sells.
- NIFTY down (at least -0.1%): the worst 2 sectors give sells and the best 1 gives buys.
- NIFTY flat: the best 1 sector gives buys and the worst 1 gives sells.
- The stock must have moved 1.8% to 3.6% the same way as its sector (AUTO_MOM_PCT, AUTO_MOM_MAX), on top of the futures day-move band (1.5% to 3.0%).
- This applies on every chart, including the daily one. Index futures, open positions and rolls are not held back. When no stock qualifies, no new entry is taken and the reason shows in the panel.
- The sector rule replaces the strict "buys only while NIFTY is up" rule added in build y. That rule is now off by default (FUT_NIFTY=1 brings it back). FUT_SECTORS=0 switches the sector rule off.

## Build 2026-12-10ab: today's saved rows follow the new rules after a restart
When the server starts, the Signals page now also clears the day's saved rows that the newer rules would not list: stock option rows against NIFTY's direction, and futures rows that are not movers of the leading or lagging sectors (skipped if no mover can be read, so a data gap does not wipe the list). The autopilot manual lists were already filtered each time they are shown. Trades the autopilot actually took are never removed. NIFTY's direction and the sector movers are judged by their values at the time of the restart, not when each signal fired.

## Build 2026-12-10ac: runner score and day-close log
- Stocks that moved 1% or more are scored 0 to 100 on how likely they are to run 5%+ today: volume pace against normal for the time (30), gap held (10), at the day's extreme (15), delta persistence over the last 6 five-minute candles (15), past the 20-day high/low (10), narrow prior day (5), sector agrees (10), move speed (5). The weights are estimates until the log can fit them.
- The scores start at 09:25 and are written to table `runner_log` at 09:25, 09:35, 09:45, 10:00, 10:15, 11:00, 12:00 and 13:30 (build 2026-12-10ad). After the close (15:35 on) each row gets the closing move and the furthest move (from the previous close).
- Admin page: new "Runner watch" card (today's top scores, and once there is data, the share that ended 5%+ and 3%+ by score band and by condition). Endpoint `/api/admin/runners`.
- No trading rule changes. `RUNNER_LIFT=1` (off by default) lets a stock with score >= `RUNNER_MIN` (70) go past the stock autopilot's move cap and the futures band, up to `RUNNER_CAP` (8%).
- Settings: `RUNNER_ON` (1), `RUNNER_LIFT` (0), `RUNNER_MIN`, `RUNNER_CAP`, `RUNNER_MIN_MOVE` (1.0).
- Daily stats now also carry the 20-day low and the prior-day / average range.

## Build 2026-12-11a: premium redesign
- New look for the whole app, sign-in pages included. Colours, type, spacing and controls only. No logic, element IDs or settings changed.
- Dark theme: graphite with a brass accent, emerald for buys and coral for sells. Light theme: pearl grey with a deeper brass. Both have the same layout.
- Type: Instrument Sans for the interface and Instrument Serif for the wordmark and page titles (loaded from Google Fonts, with system fonts as fallback).
- Navigation is now a tab rail with a brass underline (scrolls sideways on phones). Cards, tables, buttons, pills and banners are flat with hairline borders. The neon glows, grid background, gradient headings and per-tab colours are gone.
- The Signals section headers and cards, Money Flow, admin tiles and the autopilot tabs were restyled to match. Animations are softer and switched off for people who ask for reduced motion.
- All of it lives in two constants (`PREMIUM_CSS` for the app, `AUTH_PREM` for sign-in pages), added after the old styles, so the previous look can be restored by removing the `<style id="premium">` line in `index()` and `AUTH_PREM` in the auth page.

## Build 2026-12-11b
- The tab rail stays solid when you scroll (it was see-through after the redesign, so page content showed behind it).

## Build 2026-12-11c
- Tab rail: the tab under the mouse lifts a little, gets a soft brass tint and a brass line that grows underneath, while the other tabs fade back. The tabs also slide in once when the page opens. Reduced-motion users get none of it.

## Build 2026-12-11d: Monthly chart option
- A "Monthly" button now sits beside 5 min / 15 min / Daily on the chart window and the chart popup (the Left/Right arrow keys include it). Monthly candles are joined from 10 years of daily candles, dated by each month's first trading day, and the month still running is drawn. The chandelier, EMA and signal markers are drawn on them as on the other timeframes.
- Monthly is for charts only. No list is scanned on it, so signals, alerts and autopilots are unchanged. It needs 36 months of history (about 3 years). Sector charts and the commodity list do not offer it.

## Build 2026-12-12a: support email on the site
- "Need help? support@aitraderadar.in" (a mail link) is on the sign-in, admin sign-in, create-account and reset-password pages and in a footer at the bottom of the app.
- Set `SUPPORT_EMAIL` on Render to change the address; set it empty to hide it. Default: support@aitraderadar.in.

## Build 2026-12-12b: light theme readability
- Money Flow (flash bar, sector tiles, mover rows, cards) used pale text and dark tiles made for the dark theme. In the light theme they now use dark text, flat light tiles and darker green and red.
- Light theme in general: secondary text and borders are darker.

## Build 2026-12-12c: logo (Market eye)
- The new eye logo is in the header, on the sign-in pages, as the browser-tab icon (`/favicon.svg`, simplified for small sizes), as the phone home-screen icon (`/apple-touch-icon.png`) and in the install manifest (`/icon-192.png`, `/icon-512.png`, `/icon-maskable.png`).
- New public paths: `/logo.svg`, `/favicon.svg`, `/favicon.ico`. The old green and red bar beside the name is gone.
- Browsers and phones cache icons for a long time. Reload the page with Ctrl+F5 for the tab icon. People who installed the app need to remove it and add it again to get the new home-screen icon.

## Build 2026-12-12d: the name is AiTradeRadar everywhere
- The default name is now "AiTradeRadar" (capital A, small i). It shows in the page header, tab title, sign-in pages, install name on phones, emails and monthly slips. Monthly slips previously still said SignalDesk and now use the app name.
- If `APP_NAME` is set in the Render environment settings it overrides this default. Set it to `AiTradeRadar` or delete it.

## Build 2026-12-12e: extend or stop a free trial
- Admin, Billing table, Trial column: each person now shows "N days left" (or "no trial running") with three buttons: **Extend** adds the typed number of days (7 if empty) to a running trial, or restarts an ended one from today; **Set** starts it for that many days from today (as before); **Stop** ends it today, after a confirmation, so the person keeps only the modules saved for them.
- Above the table, "Extend all running trials" adds days to every trial that is running now (people whose trial already ended are left alone).
- Endpoints: `POST /api/admin/billing/trial` takes `action` = `extend`, `set` (the default) or `stop`; `POST /api/admin/billing/trial/all` takes `days`. The length of a new sign-up's trial is still `TRIAL_DAYS` (14).

## Build 2026-12-12f: "not SEBI registered" disclaimers
- New public page `/disclaimer` (full risk warning: not SEBI registered, information only, own decision and risk, no promise of returns, orders go through your own broker, data may be delayed, no liability). Text lives in `DISCLAIMER_SHORT` / `DISCLAIMER_ITEMS` in the code, so wording can be edited in one place.
- A short notice with a link sits under the sign-in, sign-up, forgot-password and admin forms, and in the footer of the app.
- Sign-up now has a required tick box ("I have read the disclaimer…"); the server refuses sign-up without it. People who already have accounts are not asked again.
- Remove or reword this once SEBI registration is in place.

## Build 2026-12-12g: disclaimer wording made plain and confident
- The disclaimer now opens with what the product is (a rule-based scanner whose signals come from fixed rules, with no analyst review and no AI price-prediction model), then registration status, "information, not advice", "you make the decisions", risk, no promised results, broker and data, responsibility, agreement. Same protection, firmer tone.
- Removed the "AI-Powered Trade Scanner" header text and the "AI powered" app description; both now say "Live ... scanner".
- Sign-up tick box reworded to match.
- Keep these statements true: if an AI model is ever added to the signals, update the "What it is" paragraph and say so plainly.

## Build 2026-12-12h: AI disclosure
- The disclaimer now says the strategies and rules were developed with the help of AI (the origin of the name), that they run as fixed rules, and that no AI model makes live price predictions. Header shows "Live Trade Scanner · AI-developed strategies"; app description updated the same way.

## Build 2026-12-12i: old name removed from the code
- Every remaining "SignalDesk" in the code (built-in name, page titles, sign-in header, referral message, app title) is now "AiTradeRadar". Setting `APP_NAME` on the server still overrides the shown name. If Render has `APP_NAME` set to an old name, clear it.

## Build 2026-12-12j: Live trading add-on in Billing
- Billing has a fourth line, **Live trading**, default ₹2,000 a month (editable under "Save prices" like the others). It opens no tab; it allows real orders. It is charged on top of the other modules.
- Admin ticks it per person in the Billing table. Real orders need all of: the admin's "Live" switch for the person, the Live trading add-on (free during the free trial, like every module), the order PIN and broker details. Without the add-on the person sees "Live trading is an add-on to your plan (₹2,000 a month). Ask the admin to add it."
- Un-ticking it sends that person back to paper at once.
- After a trial ends, people who already trade live need this box ticked or they fall back to paper.

## Build 2026-12-12k: stocks added automatically from Dhan's instrument list
- The built-in F&O list and cash list stay exactly as they are. Each day, when Dhan's instrument list is read:
  - any stock that has futures there and is not in the F&O list is **added to the F&O list** (with its futures and option contracts);
  - a built-in cash name that has gained futures **moves to the F&O list**;
  - up to `CASH_DYN_MAX` (default 250) other NSE shares are **added to the cash list**: only shares on Dhan's margin-trading list (highest margin level first, a rough stand-in for liquid names), not under ASM/GSM, not ETFs or funds, EQ series only.
- Nothing built in is ever removed. Added cash names that later drop off Dhan's list leave the cash list the next day. If the download fails, nothing changes. New names show sector "Others".
- Switches: `FNO_DYNAMIC=0`, `CASH_DYNAMIC=0`, `CASH_DYN_MAX=n`. A `symbols.txt` file (your own F&O list) turns the F&O addition off, and `CASH_MAX` turns the cash addition off.
- Admin: the broker "check connection" message now says how many stocks were added from Dhan's list.
- The cash scan fetches more stocks, so a full cash refresh takes proportionally longer (250 extra on top of about 537).

## Build 2026-12-12l: cash list limited to large, mid and small caps; price floor for small and mid caps
- The cash list (built-in names and the ones added from Dhan) now keeps only shares that are in **Nifty 100 (large), Nifty Midcap 150 (mid) or Nifty Smallcap 250 (small)**. Micro caps and unlisted-in-those-indices names are dropped.
- **Small and mid caps must trade above ₹500** (`CASH_MIN_PRICE`); large caps can be any price. It uses the latest price at each scan. A small or mid cap found at or under ₹500 is not fetched again until the next day, which also shortens the scan.
- The three index lists are downloaded once a day (niftyindices.com, with nsearchives.nseindia.com as a second try) and the last good copy is saved in `cap_cache.json` (you can place that file by hand: `{"cls": {"SYMBOL": "large"|"mid"|"small", ...}}`). If the lists cannot be loaded and no saved copy exists, the rule is skipped and the cash list works as before; it is never half-applied.
- The stocks added from Dhan are now chosen by this rule (large first, then mid, then small, up to `CASH_DYN_MAX`), replacing the margin-trading-list filter from build 12k. ASM/GSM shares and ETFs are still left out.
- F&O stocks are not touched by this rule. `CASH_CAPS=0` switches the whole rule off.
- The broker connection check shows whether the cap lists loaded.

## Build 2026-12-12m: tab rail colour, "Swing" label
- The main tab rail now has its own tinted surface (slightly lighter than the page in dark mode, a cool grey in light mode), warm sand-coloured tab text, and the open tab sits in a brass-tinted pill with the brass line. Colours are the `--rail`, `--tab`, `--tab-on`, `--tab-bg` values in the premium theme, for both themes.
- "SWING" is now "Swing" on the tab and in the messages that mention it.

## Build 2026-12-12n: billing plans reworked
- **Swing** (basic, ₹2,000): every tab except Autopilot; the Trade buttons are switched off everywhere (clicking one explains why, buttons are dimmed, and the server refuses the order, paper or live). Trade Desk, Scanner and **Commodity** are included free.
- **Live trading** (optional, ₹2,000): everything in Swing, and the Trade buttons work everywhere. Real orders still need the admin's Live switch for the person, an order PIN and broker details.
- **Autopilot** (₹2,000): needs Live trading (and Swing), and adds the Autopilot tab. Ticking it in the Billing table also ticks Live trading and Swing; unticking Live or Swing unticks Autopilot (with a confirmation, since it pauses their autopilots). A plan saved with Autopilot but without Live is read as Autopilot + Live + Swing, so those people's monthly total rises by the Live price.
- **Commodity** is no longer a billing line: the Commodities tab is open with Swing, and the commodity autopilot needs Autopilot.
- During the free trial every module is open, as before. Orders that close a copied follower position are not blocked by the plan check.
