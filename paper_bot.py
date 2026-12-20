import argparse, math, random
from dataclasses import dataclass

def ncdf(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))

@dataclass
class Cfg:
    vol: float = 0.45
    window: int = 900
    half_spread: float = 0.03
    size: int = 5
    max_inv: int = 30
    skew: float = 0.002
    informed: float = 0.25
    lookahead: int = 15
    taker_rate: float = 0.04
    hedge_thr: float = 1000.0
    slip: float = 1e-4
    pull: int = 20
    s0: float = 46000.0

def fair(s, k, tl, vol):
    if tl <= 0:
        return 1.0 if s > k else 0.0
    sd = vol * math.sqrt(tl / 31536000)
    return ncdf((math.log(s / k) - 0.5 * sd * sd) / sd)

def delta(s, k, tl, vol, h=0.001):
    return (fair(s * (1 + h), k, tl, vol) - fair(s * (1 - h), k, tl, vol)) / (2 * h * s)

def run_window(c, rng, s0, hedge):
    T = c.window
    sig = c.vol * math.sqrt(1 / 31536000)
    path = [s0]
    for _ in range(T):
        path.append(path[-1] * math.exp(sig * rng.gauss(0, 1) - 0.5 * sig * sig))
    k = s0
    inv = 0
    cash = 0.0
    perp = 0.0
    perp_cash = 0.0
    for t in range(T - c.pull):
        s = path[t]
        tl = T - t
        f = fair(s, k, tl, c.vol) - c.skew * inv
        bid = max(0.01, min(0.99, round(f - c.half_spread, 2)))
        ask = max(0.01, min(0.99, round(f + c.half_spread, 2)))
        if rng.random() < c.taker_rate:
            if rng.random() < c.informed:
                fut = path[min(T, t + c.lookahead)]
                up = fut > s
            else:
                est = fair(s * (1 + rng.gauss(0, 0.0002)), k, tl, c.vol)
                up = est > fair(s, k, tl, c.vol)
            if up and inv > -c.max_inv:
                cash += ask * c.size
                inv -= c.size
            elif not up and inv < c.max_inv:
                cash -= bid * c.size
                inv += c.size
        if hedge and tl > 60:
            target = -inv * delta(s, k, tl, c.vol) * s
            if abs(target - perp) > c.hedge_thr:
                d = target - perp
                perp_cash -= d + abs(d) * c.slip
                perp = target
    sT = path[-1]
    pay = inv * (1.0 if sT > k else 0.0)
    sh = perp / path[T - c.pull] if perp else 0.0
    pnl = cash + pay
    if hedge and perp:
        pnl += perp_cash + sh * sT
    return pnl, sT

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--windows", type=int, default=96)
    ap.add_argument("--seeds", type=int, default=20)
    a = ap.parse_args()
    c = Cfg()
    for hedge in (False, True):
        fin = []
        for sd in range(a.seeds):
            rng = random.Random(sd)
            s = c.s0
            tot = 0.0
            for _ in range(a.windows):
                p, s = run_window(c, rng, s, hedge)
                tot += p
            fin.append(tot)
        m = sum(fin) / len(fin)
        print("hedge" if hedge else "no hedge", "mean %.2f min %.2f" % (m, min(fin)))

if __name__ == "__main__":
    main()
