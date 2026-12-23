#!/usr/bin/env python3
"""Results of the paper grid: python check_grid_results.py [logs/grid] [--delay 8] [--top 10]

net      = move + rest - fees + funding (USD since the account was opened)
move     = what the price did in the 60 s after the fills; negative means we were picked off
rest     = spread at the fill plus gains and losses on positions held longer than 60 s
blocked  = share of time the sender waited for the rate limit or the volume quota
"""
import argparse, collections, csv, glob, gzip, json, math, operator, random, statistics, time


def ranks(xs):
    order = sorted(range(len(xs)), key=xs.__getitem__)
    out = [0.0] * len(xs)
    i = 0
    while i < len(order):  # ties share their mean rank
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        for k in order[i : j + 1]:
            out[k] = (i + j) / 2
        i = j + 1
    return out


def correlation(a, b):
    if min(statistics.pstdev(a), statistics.pstdev(b)) == 0:
        return float("nan")
    return statistics.correlation(ranks(a), ranks(b))


def equity_by_hour(folder, symbol, keys):
    """The last equity of every hour, per account."""
    curves = collections.defaultdict(dict)
    for path in sorted(glob.glob(f"{folder}/equity_{symbol}_*.csv*"), key=lambda p: p.rsplit("_", 1)[1]):
        with (gzip.open if path.endswith(".gz") else open)(path, "rt") as f:
            for row in csv.DictReader(f):
                if row["account"] in keys:
                    curves[row["account"]][int(row["time_ms"]) // 3_600_000] = float(row["equity"])
    return curves


def t_value(total, squares, n):
    """Mean over its own noise, from the sum and the sum of squares of n steps."""
    spread = squares - total * total / n
    return total / math.sqrt(n * spread / (n - 1)) if spread > 0 else 0.0


def luck_bar(steps, tries=200):
    """The best t-value that luck alone reaches in 1 of 20 cases: the same hourly results with random
    signs. All settings share the sign of an hour, because they share the market."""
    rng, n, best = random.Random(1), len(steps[0]), []
    squares = [sum(x * x for x in row) for row in steps]
    for _ in range(tries):
        signs = rng.choices((-1, 1), k=n)
        best.append(max(t_value(sum(map(operator.mul, signs, row)), q, n) for row, q in zip(steps, squares)))
    return sorted(best)[int(0.95 * tries)]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("folder", nargs="?", default="logs/grid")
    parser.add_argument("--symbol", default="BTC")
    parser.add_argument("--delay", type=float, help="order delay in ms to rank (default: the shortest)")
    parser.add_argument("--top", type=int, default=10)
    args = parser.parse_args()
    state = json.load(open(f"{args.folder}/state_{args.symbol}.json"))
    accounts = [a for a in state["accounts"] if a["active"]]
    days = statistics.median(a["ledger"]["active_s"] for a in accounts) / 86400
    run = state["since_restart"]
    print(f"{args.symbol}: {len(accounts)} accounts, {days:.2f} days of trading, saved {time.time() - state['saved_at_us'] / 1e6:.0f} s ago; "
          f"since the restart {run['outages']} data gaps ({run['outage_s']:.0f} s), {run['late']} late messages")
    for a in accounts:
        l = a["ledger"]
        a["net"] = a["equity"] - state["capital"]
        a["move"] = l["markout_60s"]
        a["rest"] = a["net"] - a["move"] + l["fees"] - l["funding"]
        a["blocked"] = 100 * l["throttled_s"] / max(l["active_s"], 1)

    head = f"{'account':<24}{'net $':>9}{'move':>9}{'rest':>9}{'fees':>8}{'funding':>9}{'fills/day':>11}{'net bps':>9}{'blocked':>9}"

    def show(name, group):
        mean = lambda f: statistics.mean(f(a) for a in group)
        volume = sum(a["ledger"]["volume_usd"] for a in group)
        bps = 1e4 * sum(a["net"] for a in group) / volume if volume else 0.0
        print(f"{name:<24}{mean(lambda a: a['net']):>9.2f}{mean(lambda a: a['move']):>9.2f}{mean(lambda a: a['rest']):>9.2f}"
              f"{mean(lambda a: a['ledger']['fees']):>8.2f}{mean(lambda a: a['ledger']['funding']):>9.2f}"
              f"{mean(lambda a: 86400 * a['ledger']['fills'] / max(a['ledger']['active_s'], 1)):>11.1f}{bps:>9.2f}{mean(lambda a: a['blocked']):>8.1f}%")

    grid = [a for a in accounts if not a["spec"]["reference"]]
    print(f"\nThe live config (w = share of cancelled size assumed ahead of us)\n{head}")
    for a in accounts:
        if a["spec"]["reference"]:
            show(a["spec"]["key"], [a])
    delays = sorted({a["spec"]["latency_ms"] for a in grid})
    print(f"\nMean of all settings, by order delay\n{head}")
    for d in delays:
        show(f"{d:g} ms", [a for a in grid if a["spec"]["latency_ms"] == d])

    delay = args.delay if args.delay is not None else delays[0]
    ranked = sorted((a for a in grid if a["spec"]["latency_ms"] == delay), key=lambda a: -a["net"])
    if not ranked:
        parser.error(f"no accounts with a delay of {delay:g} ms; there are {delays}")
    print(f"\nBest {args.top} of {len(ranked)} settings at {delay:g} ms\n{head}")
    for a in ranked[: args.top]:
        show(a["spec"]["key"], [a])
    print(f"worst: {ranked[-1]['spec']['key']} {ranked[-1]['net']:.2f} $")

    curves = equity_by_hour(args.folder, args.symbol, {a["spec"]["key"] for a in ranked})
    hours = sorted(set.intersection(*(set(curves[a["spec"]["key"]]) for a in ranked)))
    print("\nSkill or luck?")
    if len(hours) < 25:
        print(f"  too early: {len(hours)} of 25 hours")
        return
    steps = [[curves[a["spec"]["key"]][y] - curves[a["spec"]["key"]][x] for x, y in zip(hours, hours[1:])] for a in ranked]
    half = len(steps[0]) // 2
    first, second = [sum(row[:half]) for row in steps], [sum(row[half:]) for row in steps]
    picks = sorted(range(len(steps)), key=lambda i: -first[i])[: args.top]
    print(f"  the {len(picks)} best of the first half made {statistics.mean(second[i] for i in picks):+.2f} $ each in the second half "
          f"(all settings: {statistics.mean(second):+.2f} $)")
    print(f"  rank correlation of the two halves: {correlation(first, second):+.2f} (0 = the ranking is noise; positive also when all lose alike)")
    scores = [t_value(sum(row), sum(x * x for x in row), len(row)) for row in steps]
    best = max(range(len(scores)), key=scores.__getitem__)
    print(f"  best t-value {scores[best]:.1f} ({ranked[best]['spec']['key']}); luck alone reaches {luck_bar(steps):.1f} in 1 of 20 cases")


if __name__ == "__main__":
    noise = random.Random(2)
    # 50 unrelated settings over 48 h: Student's t puts the bar at 3.3.
    bar = luck_bar([[noise.gauss(0, 1) for _ in range(48)] for _ in range(50)])
    assert ranks([3, 1, 1]) == [2, 0.5, 0.5] and 2.9 < bar < 3.8, bar
    main()
