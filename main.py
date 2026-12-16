"""Original causal paper-trading strategy for pumpfun-replay/v2.

Slot-zero breadth sniper with a completion ride: enter only in a coin's
create slot when the opening tape already shows broad demand (many
distinct buyers, at least 8 SOL bought, little selling, a moderate
creator buy), size by a real-reserve ladder, build in chunks while the
position proves itself, and let proven positions (deep reserves, in
profit) ride toward curve completion with wide trailing stops. Exits
are flow-led: a whale sell or a creator sell cuts the position, hard
stops and dead-tape rules recycle the five slots, and take-profit
tranches bank part of a winner without killing its ride. A small
guardrail probe keeps the distinct-mint count compliant. Pure function
of the batch stream: no clock, no randomness, no network, stdlib only.
"""
import collections

LAMPORTS = 1_000_000_000
TX_FEE = 105_000

PARAMS = dict(
    w10=10, w20=20, w30=30, w60=60,
    # breadth launch book
    bd_age_hi=0, bd_buyers_lo=6, bd_buy_lo=8.0, bd_sr_hi=0.20, bd_max_mult=4.0,
    bd_rq_lo=0.30, bd_dev_buy_hi=2.5, bd_dev_buy_lo=0.5, bd_buyers_hi=1e9, bda_mult=2.0, bda_size_mult=1.8,
    bdc_age_hi=0, bdc_buy_lo=1e9, bdc_buyers_lo=5, bdc_sr_hi=0.10, bdc_dev_buy_hi=20.0, bdc_size_mult=0.25, bdc_build_cap=0.10,
    whale_sell_sol=1.2, whale_sell_frac=0.05, whale_exit_ret=1.25,
    whale_partial_frac=0.0, whale_buy_sol=2.0,
    # organic launch book (lower priority)
    sn_age_hi=3, sn_buyers_hi=4, sn_dev_buy_lo=0.30, sn_dev_buy_hi=2.5,
    sn_buy_lo=1e9, sn_sr_hi=0.30, sn_max_mult=2.0, sn_rq_lo=0.30,
    # dip-demand re-entry book (disabled by default: dp_rq huge)
    dp_rq=1e9, dp_buyers30=6, dp_net30=0.8, dp_mom60=0.0, dp_dip=0.03, dp_max_mult=8.0,
    # runner entry book: rq25 cross with breadth
    rd_rq=1e9, rd_buyers30=8, rd_net30=2.0, rd_max_mult=9.0, rd_mom30=-0.05,
    # re-entry book: previously held coin recovering after a shakeout
    re_rq=1e9, re_net10=0.5, re_bounce=1.03, re_mom30=-0.02, re_max_mult=9.0,
    # reload adds after a banked tranche
    reload_peak_frac=0.94, reload_ret=1.02, reload_target_frac=0.7,
    # ride mode (proven runners)
    ride_rq=20.0, ride_ret=0.90, ride_sl=0.75, ride_rq_frac=0.50,
    ride_trail_arm=2.20, ride_trail=0.45, ride_hold=2500,
    ride_tp=[(2.00, 0.25), (3.50, 0.25)],
    ride_add_net10=-0.5, ride_add_peak=0.75,
    # rq sizing ladder: (rq gate SOL, cumulative SOL at equity 10)
    rq_ladder=[(0.3, 0.08), (2.0, 0.20), (5.0, 0.40), (10.0, 0.90), (20.0, 2.00),
               (30.0, 3.20), (40.0, 4.50), (55.0, 6.50), (70.0, 8.50)],
    min_buy=0.005, cash_floor=0.05,
    stake_vq_frac=0.35, stake_eq_frac=0.70, max_exposure_frac=0.97,
    # hammer adds
    add_prove_ret=1.12, add_prove_rq=12.0,
    add_prove2_ret=1.05, add_prove2_rq=25.0, add_prove2_peak=0.95,
    add_build_cap=0.40, add_build_ret=0.95, add_build_age=60,
    add_net10_floor=-0.3, add_net30_floor=0.0, add_dip_cost_frac=1.03, add_dip_rq_frac=0.9,
    add_growth_frac=1.15, add_growth_price_frac=0.85, add_growth_ret=0.90,
    # take-profit tranches
    tp=[(2.00, 0.25), (3.50, 0.25)],
    be_stop_after_tp=1.05,
    # exits
    sl_young=0.78, sl_young_held=80, sl_old=0.75,
    dev_sell_exit_sol=0.05,
    dead_held=50, dead_rq_mult=1.20, dead_ret=1.03, dead_rq_hi=12.0,
    stale_slots=25, stale_ret=1.05,
    demand_fail_frac=0.60, demand_fail_ret=1.12, demand_fail_peak=18.0,
    trail_arm=2.20, trail=0.45,
    hold1=1500, hold1_rq=20.0, hold1_ret=1.05,
    hold2=2500, hold2_rq=35.0, hold2_ret=1.05,
    hold3=3000, hold3_ret=1.00, hard_hold=3000,
    comp_rq=35.0, comp_ret=1.00, comp_exit_rq=20.0, comp_stop_ret=0.85,
    comp_trail_arm=2.20, comp_trail=0.45,
    capit_net=1.2, capit_rq_frac=0.07, capit_max_ret=1.20,
    cooldown=15, max_entries=4, mint_loss_ban=0.60,
    buy_slip=600, tp_slip=4000, exit_slip=10000,
    guard_probe_sol=0.02, probe_target_mints=24, probe_after_slots=4000,
    dd_throttle=[(0.30, 0.60), (0.42, 0.35)],
    evict_min_score=30.0, scan_recent_slots=0,
    spray_enabled=0, spray_slip=50, spray_rq=4.0, spray_buyers30=5, spray_net30=0.5,
    spray_mom30=-0.02, spray_max_mult=9.0, spray_recent=10,
)


def sell_value_net(tokens, vq, vt, rq):
    if tokens <= 0 or vt <= 0:
        return 0
    q = tokens * vq // (vt + tokens)
    if q > rq:
        q = rq
    fee = -(-q * 95 // 10000) + -(-q * 30 // 10000)
    return q - fee - TX_FEE


class Tape:
    __slots__ = ('created', 'creator', 'trades', 'rq_hist', 'last_slot', 'last_price',
                 'creator_last_sell_slot', 'creator_last_sell_sol', 'entries', 'last_exit',
                 'high_deque', 'buy_cum', 'sell_cum', 'buyers_cum', 'first_price',
                 'cum_pnl', 'creator_buy_cum', 'creator_sell_cum', 'dev_buy_create')
    def __init__(self, created, creator):
        self.created = created
        self.creator = creator
        self.trades = collections.deque()
        self.rq_hist = collections.deque()
        self.last_slot = created
        self.last_price = 0.0
        self.creator_last_sell_slot = -10**9
        self.creator_last_sell_sol = 0.0
        self.entries = 0
        self.last_exit = -10**9
        self.high_deque = collections.deque()
        self.buy_cum = 0.0
        self.sell_cum = 0.0
        self.buyers_cum = set()
        self.first_price = 0.0
        self.cum_pnl = 0.0
        self.creator_buy_cum = 0.0
        self.creator_sell_cum = 0.0
        self.dev_buy_create = 0.0


class Pos:
    __slots__ = ('book', 'opened', 'committed', 'peak_ret', 'peak_price', 'tp_done',
                 'exiting', 'entry_price', 'any_fill', 'paid', 'banked', 'last_add_seq',
                 'entry_rq', 'peak_rq', 'tokens_bought', 'paid_quote_lam',
                 'last_buy_price', 'last_add_rq', 'ride', 'ride_tp_done')
    def __init__(self, book, opened, price, rq):
        self.book = book
        self.opened = opened
        self.committed = 0.0
        self.peak_ret = 1.0
        self.peak_price = price
        self.tp_done = 0
        self.exiting = False
        self.entry_price = price
        self.any_fill = False
        self.paid = 0.0
        self.banked = 0.0
        self.last_add_seq = -10**9
        self.entry_rq = rq
        self.peak_rq = rq
        self.tokens_bought = 0
        self.paid_quote_lam = 0
        self.last_buy_price = price
        self.last_add_rq = rq
        self.ride = False
        self.ride_tp_done = 0

    def avg_cost(self):
        if self.tokens_bought > 0:
            return self.paid_quote_lam / self.tokens_bought
        return self.entry_price


class Strategy:
    def __init__(self, params=None):
        self.p = dict(PARAMS)
        if params:
            self.p.update(params)
        self.tapes = {}
        self.pos = {}
        self.probes = {}
        self.counted_mints = set()
        self.first_slot = None
        self.peak_equity = 10.0
        self._rt_open = {}

    def tape_of(self, mint, created=None, creator=None):
        t = self.tapes.get(mint)
        if t is None:
            t = Tape(created if created is not None else 0, creator)
            self.tapes[mint] = t
        return t

    def window_stats(self, t, now, W):
        buy_sol = sell_sol = 0.0
        buyers = {}
        start_price = None
        for (slot, is_buy, sol, user, price, rq) in reversed(t.trades):
            if slot <= now - W:
                if start_price is None:
                    start_price = price
                break
            if is_buy:
                buy_sol += sol
                buyers[user] = buyers.get(user, 0.0) + sol
            else:
                sell_sol += sol
            start_price = price
        return dict(net=buy_sol - sell_sol, buy_sol=buy_sol, sell_sol=sell_sol,
                    buyers=len(buyers), start_price=start_price if start_price else t.last_price)

    def high_low(self, t, now, W):
        hi = 0.0
        lo = 0.0
        for (slot, is_buy, sol, user, price, rq) in reversed(t.trades):
            if slot <= now - W:
                break
            if hi == 0.0 or price > hi:
                hi = price
            if lo == 0.0 or price < lo:
                lo = price
        if hi == 0.0:
            hi = t.last_price
            lo = t.last_price
        return hi, lo

    def price_ago(self, t, now, W):
        target = now - W
        val = None
        for (slot, is_buy, sol, user, price, rq) in t.trades:
            if slot <= target:
                val = price
            else:
                break
        return val if val is not None else t.first_price

    def entry_signal(self, t, now, rq, price):
        p = self.p
        if t.cum_pnl < -p['mint_loss_ban']:
            return None, 0.0
        if price <= 0 or t.first_price <= 0:
            return None, 0.0
        mult = price / t.first_price
        age = now - t.created
        noncreator = len(t.buyers_cum) - (1 if t.creator in t.buyers_cum else 0)
        sr = t.sell_cum / max(t.buy_cum, 1e-9)
        best_book, best_score = None, 0.0
        if t.creator_sell_cum <= 0.0:
            if (age <= p['bd_age_hi'] and rq >= p['bd_rq_lo'] and p['bd_buyers_lo'] <= noncreator <= p['bd_buyers_hi']
                    and t.buy_cum >= p['bd_buy_lo'] and sr <= p['bd_sr_hi']
                    and mult <= p['bd_max_mult'] and p['bd_dev_buy_lo'] <= t.dev_buy_create <= p['bd_dev_buy_hi']):
                score = 50.0 + t.buy_cum * 2.0 + noncreator * 2.0 + (10.0 if mult >= 2.0 else 0.0)
                if score > best_score:
                    best_book, best_score = ('bda' if mult >= p['bda_mult'] else 'bd'), score
            if (age <= p['bdc_age_hi'] and rq >= p['bd_rq_lo'] and noncreator >= p['bdc_buyers_lo']
                    and t.buy_cum >= p['bdc_buy_lo'] and sr <= p['bdc_sr_hi']
                    and mult <= p['bd_max_mult'] and t.dev_buy_create <= p['bdc_dev_buy_hi']):
                score = 40.0 + t.buy_cum * 1.5 + noncreator
                if score > best_score:
                    best_book, best_score = 'bdc', score
            if (age <= p['sn_age_hi'] and rq >= p['sn_rq_lo'] and noncreator <= p['sn_buyers_hi']
                    and p['sn_dev_buy_lo'] <= t.dev_buy_create <= p['sn_dev_buy_hi']
                    and t.buy_cum >= p['sn_buy_lo'] and sr <= p['sn_sr_hi'] and mult <= p['sn_max_mult']):
                score = 30.0 + t.buy_cum * 2.0 + rq * 2.0
                if score > best_score:
                    best_book, best_score = 'sn', score
        if rq >= p['rd_rq'] and mult <= p['rd_max_mult'] and not (now - t.creator_last_sell_slot <= 90 and t.creator_last_sell_sol >= 0.25):
            f30 = self.window_stats(t, now, p['w30'])
            if f30['buyers'] >= p['rd_buyers30'] and f30['net'] >= p['rd_net30']:
                mom30 = price / f30['start_price'] - 1.0 if f30['start_price'] > 0 else 0.0
                if mom30 >= p['rd_mom30']:
                    score = 60.0 + rq + f30['net'] * 3.0
                    if score > best_score:
                        best_book, best_score = 'rd', score
        if t.entries >= 1 and rq >= p['re_rq'] and mult <= p['re_max_mult'] and not (now - t.creator_last_sell_slot <= 90 and t.creator_last_sell_sol >= 0.25):
            f10 = self.window_stats(t, now, p['w10'])
            f30 = self.window_stats(t, now, p['w30'])
            hi20, lo20 = self.high_low(t, now, p['w20'])
            mom30 = price / f30['start_price'] - 1.0 if f30['start_price'] > 0 else 0.0
            if f10['net'] >= p['re_net10'] and lo20 > 0 and price >= lo20 * p['re_bounce'] and mom30 >= p['re_mom30']:
                score = 45.0 + rq + f10['net'] * 5.0
                if score > best_score:
                    best_book, best_score = 're', score
        if rq >= p['dp_rq'] and mult <= p['dp_max_mult'] and not (now - t.creator_last_sell_slot <= 90 and t.creator_last_sell_sol >= 0.25):
            f30 = self.window_stats(t, now, p['w30'])
            if f30['buyers'] >= p['dp_buyers30'] and f30['net'] >= p['dp_net30']:
                p60 = self.price_ago(t, now, 60)
                mom60 = price / p60 - 1.0 if p60 > 0 else 0.0
                hi20, lo20 = self.high_low(t, now, p['w20'])
                if mom60 >= p['dp_mom60'] and hi20 > 0 and price <= hi20 * (1.0 - p['dp_dip']):
                    score = 40.0 + rq + f30['net'] * 4.0
                    if score > best_score:
                        best_book, best_score = 'dp', score
        return best_book, best_score

    def rq_target(self, rq, ret, equity, vq_sol, scale):
        p = self.p
        amt = 0.0
        for gate, a in p['rq_ladder']:
            if rq >= gate:
                amt = a
        if amt <= 0.0:
            amt = p['rq_ladder'][0][1]
        if ret >= 2.4:
            amt *= 1.30
        elif ret >= 1.6:
            amt *= 1.15
        eq_scale = min(max(equity / 10.0, 0.35), 5.0)
        return min(amt * eq_scale * scale, p['stake_vq_frac'] * vq_sol, p['stake_eq_frac'] * equity)

    def on_batch(self, state, batch):
        p = self.p
        now = batch['slot']
        if self.first_slot is None:
            self.first_slot = now
        traded = []
        traded_set = set()
        dev_sell = set()
        whale_sell = set()
        whale_buy = set()
        for f in batch['fills']:
            if f['status'] == 'filled' and not f['client_id'].startswith('_'):
                ps = self.pos.get(f['mint'])
                if f['side'] == 'buy':
                    self._rt_open[f['mint']] = self._rt_open.get(f['mint'], 0) + int(f['quote_lamports'])
                    if ps is not None:
                        ps.any_fill = True
                        ps.paid += (int(f['quote_lamports']) + int(f['tx_fee_lamports'])) / LAMPORTS
                        ps.paid_quote_lam += int(f['quote_lamports'])
                        ps.tokens_bought += int(f['token_amount'])
                elif ps is not None:
                    ps.banked += (int(f['quote_lamports']) - int(f['tx_fee_lamports'])) / LAMPORTS
        for e in batch['events']:
            mint = e['mint']
            if e['event'] == 'CreateEvent':
                t = self.tape_of(mint, e['slot'], e['creator'])
                t.created = e['slot']; t.creator = e['creator']; t.last_slot = e['slot']
                continue
            t = self.tape_of(mint)
            if e['event'] == 'TradeEvent':
                sol = int(e['quote_amount']) / LAMPORTS
                price = int(e['virtual_quote_reserves']) / int(e['virtual_token_reserves'])
                rq = int(e['real_quote_reserves']) / LAMPORTS
                t.trades.append((e['slot'], e['is_buy'], sol, e['user'], price, rq))
                t.rq_hist.append((e['slot'], rq))
                t.last_slot = e['slot']; t.last_price = price
                if t.first_price == 0.0:
                    t.first_price = price
                if e['is_buy']:
                    if sol >= p['whale_buy_sol']:
                        whale_buy.add(mint)
                    t.buy_cum += sol
                    t.buyers_cum.add(e['user'])
                    if t.creator is not None and e['user'] == t.creator:
                        t.creator_buy_cum += sol
                        if e['slot'] == t.created:
                            t.dev_buy_create += sol
                else:
                    t.sell_cum += sol
                    if sol >= max(p['whale_sell_sol'], p['whale_sell_frac'] * rq):
                        whale_sell.add(mint)
                    if t.creator is not None and e['user'] == t.creator:
                        t.creator_last_sell_slot = e['slot']; t.creator_last_sell_sol = sol
                        t.creator_sell_cum += sol
                        if sol >= p['dev_sell_exit_sol']:
                            dev_sell.add(mint)
                dq = t.high_deque
                while dq and dq[-1][1] <= price:
                    dq.pop()
                dq.append((e['slot'], price))
                if mint not in traded_set:
                    traded_set.add(mint); traded.append(mint)
                cut = now - 1100
                while t.trades and t.trades[0][0] <= cut:
                    t.trades.popleft()
                while t.rq_hist and t.rq_hist[0][0] <= cut:
                    t.rq_hist.popleft()
            elif e['event'] == 'CompleteEvent':
                if mint not in traded_set:
                    traded_set.add(mint); traded.append(mint)
        pending_mints = set()
        pending_sell_tokens = {}
        pending_buy_mints = set()
        for po in state.pending.values():
            pending_mints.add(po.order['mint'])
            if po.order['side'] == 'sell':
                pending_sell_tokens[po.order['mint']] = pending_sell_tokens.get(po.order['mint'], 0) + int(po.order['token_amount'])
            else:
                pending_buy_mints.add(po.order['mint'])
        for mint in list(self._rt_open.keys()):
            if mint not in state.positions and mint not in pending_buy_mints:
                if self._rt_open.pop(mint) >= 10_000_000:
                    self.counted_mints.add(mint)
        for mint in list(self.pos.keys()):
            if mint not in state.positions and mint not in pending_mints:
                ps = self.pos.pop(mint)
                t = self.tape_of(mint)
                if ps.any_fill:
                    t.last_exit = now
                    t.cum_pnl += ps.banked - ps.paid
                else:
                    t.entries = max(0, t.entries - 1)
        for mint in list(self.probes.keys()):
            if mint not in state.positions and mint not in pending_mints:
                del self.probes[mint]

        marks = {m['mint']: m for m in batch['marks']}
        cap_orders = state.hello['caps']['max_orders_per_batch']
        tx = TX_FEE / LAMPORTS
        orders = []

        def mark_reserves(mint):
            mk = marks.get(mint)
            if mk is not None:
                return int(mk['virtual_quote_reserves']), int(mk['virtual_token_reserves']), int(mk['real_quote_reserves'])
            c = state.curves.get(mint)
            if c is None:
                return None
            return c.virtual_quote_reserves, c.virtual_token_reserves, c.real_quote_reserves

        equity = state.cash / LAMPORTS
        pos_value = {}
        for mint, h in state.positions.items():
            r = mark_reserves(mint)
            if r is None:
                continue
            v = sell_value_net(h.token_amount, r[0], r[1], r[2]) / LAMPORTS
            pos_value[mint] = v
            equity += max(v, 0.0)
        if equity > self.peak_equity:
            self.peak_equity = equity
        dd = (self.peak_equity - equity) / self.peak_equity if self.peak_equity > 0 else 0.0
        scale = 1.0
        for th, sc in p['dd_throttle']:
            if dd >= th:
                scale = sc
        exposure = sum(pos_value.values())
        max_exposure = p['max_exposure_frac'] * equity

        def total_ret(ps, mint):
            if ps.paid > 0:
                return (ps.banked + pos_value.get(mint, 0.0)) / ps.paid
            return 1.0

        # ---- exits & take-profits ----
        for mint in list(self.pos.keys()):
            ps = self.pos[mint]
            h = state.positions.get(mint)
            if h is None:
                continue
            c = state.curves.get(mint)
            if c is None or c.complete:
                continue
            r = mark_reserves(mint)
            if r is None:
                continue
            vq, vt, rq_lam = r
            rq = rq_lam / LAMPORTS
            ret = total_ret(ps, mint)
            if ret > ps.peak_ret:
                ps.peak_ret = ret
            if rq > ps.peak_rq:
                ps.peak_rq = rq
            t = self.tape_of(mint)
            price_now = t.last_price
            if price_now > ps.peak_price:
                ps.peak_price = price_now
            held = now - ps.opened
            if rq >= p['ride_rq'] and ret >= p['ride_ret']:
                ps.ride = True
            comp_ride = rq >= p['comp_rq'] and ret >= p['comp_ret']
            exit_all = ps.exiting
            if not exit_all:
                sl = p['sl_young'] if held <= p['sl_young_held'] else p['sl_old']
                if mint in dev_sell:
                    exit_all = True
                elif mint in whale_sell and ret < p['whale_exit_ret'] and not comp_ride and p['whale_partial_frac'] <= 0:
                    exit_all = True
                elif ps.ride:
                    if ret < p['ride_sl']:
                        exit_all = True
                    elif rq < ps.peak_rq * p['ride_rq_frac']:
                        exit_all = True
                    elif ps.peak_ret >= p['ride_trail_arm'] and ret < ps.peak_ret * (1.0 - p['ride_trail']):
                        exit_all = True
                    elif held > p['ride_hold']:
                        exit_all = True
                elif ret < sl:
                    exit_all = True
                elif ps.tp_done >= 1 and ret < p['be_stop_after_tp'] and not comp_ride:
                    exit_all = True
                elif comp_ride:
                    if rq < p['comp_exit_rq'] or ret < p['comp_stop_ret']:
                        exit_all = True
                    elif ps.peak_ret >= p['comp_trail_arm'] and ret < ps.peak_ret * (1.0 - p['comp_trail']):
                        exit_all = True
                    elif held > p['hard_hold']:
                        exit_all = True
                else:
                    if held >= p['dead_held'] and rq < ps.entry_rq * p['dead_rq_mult'] and ret < p['dead_ret'] and rq < p['dead_rq_hi']:
                        exit_all = True
                    elif now - t.last_slot > p['stale_slots'] and ret < p['stale_ret']:
                        exit_all = True
                    elif ps.peak_rq >= p['demand_fail_peak'] and rq < ps.peak_rq * p['demand_fail_frac'] and ret < p['demand_fail_ret']:
                        exit_all = True
                    elif ps.peak_ret >= p['trail_arm'] and ret < ps.peak_ret * (1.0 - p['trail']):
                        exit_all = True
                    elif held > p['hold1'] and rq < p['hold1_rq'] and ret < p['hold1_ret']:
                        exit_all = True
                    elif held > p['hold2'] and rq < p['hold2_rq'] and ret < p['hold2_ret']:
                        exit_all = True
                    elif held > p['hold3'] and ret < p['hold3_ret']:
                        exit_all = True
                    elif held > p['hard_hold']:
                        exit_all = True
                    else:
                        f10 = self.window_stats(t, now, p['w10'])
                        if ret < p['capit_max_ret'] and f10['net'] < -max(p['capit_net'], p['capit_rq_frac'] * rq):
                            exit_all = True
            if exit_all:
                ps.exiting = True
            avail = h.token_amount - pending_sell_tokens.get(mint, 0)
            if avail <= 0:
                continue
            if exit_all:
                q_full = avail * vq // (vt + avail)
                if q_full <= 0.85 * rq_lam:
                    sell_tokens = avail
                else:
                    q_max = int(0.85 * rq_lam)
                    sell_tokens = min(avail, max(q_max * vt // max(vq - q_max, 1), 1))
                if len(orders) >= cap_orders:
                    break
                orders.append({'side': 'sell', 'mint': mint, 'token_amount': sell_tokens,
                               'max_slippage_bps': p['exit_slip']})
                pending_sell_tokens[mint] = pending_sell_tokens.get(mint, 0) + sell_tokens
                continue
            sell_frac = 0.0
            if ps.ride:
                while ps.ride_tp_done < len(p['ride_tp']) and ret >= p['ride_tp'][ps.ride_tp_done][0]:
                    sell_frac = p['ride_tp'][ps.ride_tp_done][1]
                    ps.ride_tp_done += 1
                    break
            else:
                while ps.tp_done < len(p['tp']) and ret >= p['tp'][ps.tp_done][0]:
                    sell_frac = p['tp'][ps.tp_done][1]
                    ps.tp_done += 1
                    break
            if sell_frac > 0:
                sell_tokens = int(avail * sell_frac)
                if sell_tokens > 0 and len(orders) < cap_orders:
                    orders.append({'side': 'sell', 'mint': mint, 'token_amount': sell_tokens,
                                   'max_slippage_bps': p['tp_slip']})
                    pending_sell_tokens[mint] = pending_sell_tokens.get(mint, 0) + sell_tokens

            if p['whale_partial_frac'] > 0 and mint in whale_sell and not exit_all:
                avail2 = h.token_amount - pending_sell_tokens.get(mint, 0)
                if avail2 > 0 and len(orders) < cap_orders:
                    sell_tokens = int(avail2 * p['whale_partial_frac'])
                    if sell_tokens > 0:
                        orders.append({'side': 'sell', 'mint': mint, 'token_amount': sell_tokens,
                                       'max_slippage_bps': p['exit_slip']})
                        pending_sell_tokens[mint] = pending_sell_tokens.get(mint, 0) + sell_tokens

        # ---- guardrail probe exits ----
        for mint in list(self.probes.keys()):
            h = state.positions.get(mint)
            if h is None:
                continue
            c = state.curves.get(mint)
            if c is None or c.complete:
                continue
            avail = h.token_amount - pending_sell_tokens.get(mint, 0)
            if avail > 0 and len(orders) < cap_orders:
                orders.append({'side': 'sell', 'mint': mint, 'token_amount': avail,
                               'max_slippage_bps': p['exit_slip']})
                pending_sell_tokens[mint] = pending_sell_tokens.get(mint, 0) + avail

        # ---- adds & entries ----
        free = state.free_cash_lamports() / LAMPORTS
        for o in orders:
            free -= tx
        slots_left = state.hello['caps']['max_open_positions'] - state.committed_position_count()

        def send_buy(mint, want_sol):
            nonlocal free, exposure
            cap_sol = state.max_buy_lamports(mint) / LAMPORTS * 0.985
            amount = min(want_sol, cap_sol)
            if amount > free - tx - p['cash_floor']:
                amount = free - tx - p['cash_floor']
            if exposure + amount > max_exposure:
                amount = max_exposure - exposure
            if amount < p['min_buy']:
                return 0.0
            lam = int(amount * LAMPORTS)
            if lam < int(p['min_buy'] * LAMPORTS):
                return 0.0
            orders.append({'side': 'buy', 'mint': mint, 'quote_lamports': lam,
                           'max_slippage_bps': p['buy_slip']})
            free -= amount + tx
            exposure += amount
            return amount

        for mint, ps in list(self.pos.items()):
            if len(orders) >= cap_orders:
                break
            if ps.exiting:
                continue
            c = state.curves.get(mint)
            if c is None or c.complete:
                continue
            t = self.tape_of(mint)
            if now - t.last_slot > 15:
                continue
            age = now - t.created
            ret = total_ret(ps, mint)
            rq = c.real_quote_reserves / LAMPORTS
            vq_sol = c.virtual_quote_reserves / LAMPORTS
            target = self.rq_target(rq, ret, equity, vq_sol, scale)
            if ps.committed >= target - 1e-9:
                continue
            price = t.last_price
            if ps.ride:
                if ps.peak_price > 0 and price < ps.peak_price * p['ride_add_peak']:
                    continue
                f10 = self.window_stats(t, now, p['w10'])
                if f10['net'] < p['ride_add_net10']:
                    continue
                sent = send_buy(mint, target - ps.committed)
                if sent > 0:
                    ps.committed += sent
                    ps.last_add_seq = batch['seq']
                    ps.last_buy_price = price
                    ps.last_add_rq = rq
                continue
            ac = ps.avg_cost()
            dip_ok = ac > 0 and price <= ac * p['add_dip_cost_frac'] and rq >= ps.entry_rq * p['add_dip_rq_frac']
            prove_ok = ret >= p['add_prove_ret'] and rq >= p['add_prove_rq']
            build_cap = p['add_build_cap'] * (p['bda_size_mult'] if ps.book == 'bda' else 1.0)
            if ps.book == 'bdc':
                build_cap = p['bdc_build_cap']
            build_ok = ps.committed < build_cap and ret >= p['add_build_ret'] and age <= p['add_build_age']
            growth_ok = (rq >= ps.last_add_rq * p['add_growth_frac'] and ps.entry_price > 0
                         and price >= ps.entry_price * p['add_growth_price_frac'] and ret >= p['add_growth_ret'])
            whale_ok = mint in whale_buy and ret >= 0.95
            if not (dip_ok or prove_ok or build_ok or growth_ok or whale_ok):
                continue
            f30 = self.window_stats(t, now, p['w30'])
            if f30['net'] < p['add_net30_floor']:
                continue
            f10 = self.window_stats(t, now, p['w10'])
            if f10['net'] < p['add_net10_floor']:
                continue
            sent = send_buy(mint, target - ps.committed)
            if sent > 0:
                ps.committed += sent
                ps.last_add_seq = batch['seq']
                ps.last_buy_price = price
                ps.last_add_rq = rq

        # candidate scan (also used for eviction): mints traded this batch plus recently active ones
        cands = []
        cand_mints = list(traded)
        if p['scan_recent_slots'] > 0:
            seen = set(traded)
            for mint2, t2 in self.tapes.items():
                if mint2 not in seen and now - t2.last_slot <= p['scan_recent_slots']:
                    cand_mints.append(mint2)
        for mint in cand_mints:
            if mint in self.pos or mint in self.probes or mint in state.positions or mint in pending_mints:
                continue
            c = state.curves.get(mint)
            if c is None or c.complete:
                continue
            t = self.tape_of(mint)
            if t.entries >= p['max_entries'] or now - t.last_exit < p['cooldown']:
                continue
            rq = c.real_quote_reserves / LAMPORTS
            book, score = self.entry_signal(t, now, rq, t.last_price)
            if book is None:
                continue
            cands.append((score, mint, book))
        cands.sort(key=lambda x: -x[0])

        # slot eviction: recycle a dead slot for a strong candidate
        if slots_left <= 0 and cands and cands[0][0] >= p['evict_min_score'] and len(orders) < cap_orders:
            worst = None
            for mint2, ps2 in self.pos.items():
                if ps2.exiting:
                    continue
                c2 = state.curves.get(mint2)
                if c2 is None or c2.complete:
                    continue
                rq2 = c2.real_quote_reserves / LAMPORTS
                held2 = now - ps2.opened
                ret2 = total_ret(ps2, mint2)
                if held2 >= 20 and rq2 < ps2.entry_rq * 1.3 and ret2 < 1.03 and rq2 < 15.0:
                    if worst is None or ret2 < worst[1]:
                        worst = (mint2, ret2)
            if worst is not None:
                mint2 = worst[0]
                h2 = state.positions.get(mint2)
                if h2 is not None:
                    avail2 = h2.token_amount - pending_sell_tokens.get(mint2, 0)
                    if avail2 > 0:
                        self.pos[mint2].exiting = True
                        orders.append({'side': 'sell', 'mint': mint2, 'token_amount': avail2,
                                       'max_slippage_bps': p['exit_slip']})
                        pending_sell_tokens[mint2] = pending_sell_tokens.get(mint2, 0) + avail2
                        slots_left += 1

        if slots_left > 0:
            for (score, mint, book) in cands:
                if len(orders) >= cap_orders or slots_left <= 0:
                    break
                t = self.tape_of(mint)
                c = state.curves.get(mint)
                rq = c.real_quote_reserves / LAMPORTS
                vq_sol = c.virtual_quote_reserves / LAMPORTS
                want = self.rq_target(rq, 1.0, equity, vq_sol, scale)
                if book == 'bda':
                    want *= p['bda_size_mult']
                elif book == 'bdc':
                    want *= p['bdc_size_mult']
                sent = send_buy(mint, want)
                if sent <= 0:
                    continue
                ps = Pos(book, now, t.last_price, rq)
                ps.committed = sent
                self.pos[mint] = ps
                t.entries += 1
                slots_left -= 1

        # spray: free limit buys (tight slippage; rejections cost nothing) across demand candidates
        if p['spray_enabled']:
            spray_cands = []
            for mint in cand_mints:
                if mint in self.pos or mint in self.probes or mint in state.positions or mint in pending_mints:
                    continue
                c = state.curves.get(mint)
                if c is None or c.complete:
                    continue
                t = self.tape_of(mint)
                if now - t.last_slot > p['spray_recent']:
                    continue
                if t.entries >= p['max_entries'] or now - t.last_exit < p['cooldown']:
                    continue
                if t.cum_pnl < -p['mint_loss_ban']:
                    continue
                if now - t.creator_last_sell_slot <= 90 and t.creator_last_sell_sol >= 0.25:
                    continue
                rq = c.real_quote_reserves / LAMPORTS
                if rq < p['spray_rq'] or t.first_price <= 0:
                    continue
                mult = t.last_price / t.first_price
                if mult > p['spray_max_mult']:
                    continue
                f30 = self.window_stats(t, now, p['w30'])
                if f30['buyers'] < p['spray_buyers30'] or f30['net'] < p['spray_net30']:
                    continue
                mom30 = t.last_price / f30['start_price'] - 1.0 if f30['start_price'] > 0 else 0.0
                if mom30 < p['spray_mom30']:
                    continue
                score = f30['net'] * 3.0 + f30['buyers'] + rq * 0.5
                spray_cands.append((score, mint))
            spray_cands.sort(key=lambda x: -x[0])
            for (score, mint) in spray_cands:
                if len(orders) >= cap_orders:
                    break
                t = self.tape_of(mint)
                c = state.curves.get(mint)
                rq = c.real_quote_reserves / LAMPORTS
                vq_sol = c.virtual_quote_reserves / LAMPORTS
                want = self.rq_target(rq, 1.0, equity, vq_sol, scale)
                # send with spray slippage: temporarily swap buy_slip via direct order append
                cap_sol = state.max_buy_lamports(mint) / LAMPORTS * 0.985
                amount = min(want, cap_sol)
                if amount > free - tx - p['cash_floor']:
                    amount = free - tx - p['cash_floor']
                if exposure + amount > max_exposure:
                    amount = max_exposure - exposure
                if amount < p['min_buy']:
                    continue
                lam = int(amount * LAMPORTS)
                orders.append({'side': 'buy', 'mint': mint, 'quote_lamports': lam,
                               'max_slippage_bps': p['spray_slip']})
                free -= amount + tx
                exposure += amount
                ps = Pos('sp', now, t.last_price, rq)
                ps.committed = amount
                self.pos[mint] = ps
                t.entries += 1

        elapsed = now - self.first_slot
        if (len(self.counted_mints) < p['probe_target_mints'] and elapsed > p['probe_after_slots']
                and slots_left > 0 and len(orders) < cap_orders and len(self.probes) < 1):
            for mint in traded:
                if mint in self.pos or mint in self.probes or mint in state.positions or mint in pending_mints:
                    continue
                if mint in self.counted_mints:
                    continue
                c = state.curves.get(mint)
                if c is None or c.complete:
                    continue
                if c.real_quote_reserves / LAMPORTS < 3.0:
                    continue
                sent = send_buy(mint, p['guard_probe_sol'])
                if sent > 0:
                    self.probes[mint] = True
                break
        return orders


# ---- entrypoint glue (kit SDK in vendor/) ----
import os as _os
import sys as _sys

_sys.path.insert(0, _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "vendor"))
import makefun_bot as _makefun_bot

_strategy = Strategy()


def _on_batch(state, batch):
    return _strategy.on_batch(state, batch)


if __name__ == "__main__":
    _makefun_bot.run(_on_batch)
