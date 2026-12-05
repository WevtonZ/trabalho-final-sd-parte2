#!/usr/bin/env python3
"""Extrai métricas de `coordinator.out` e gera uma tabela Markdown para o README.

Uso:
    python3 aws/parse_results.py results/<execucao>/coordinator.out
"""

import re
import sys

ROUND_RE = re.compile(
    r"Round\s+(?P<id>\d+)\s+\((?P<desc>[^)]+)\),\s+branches\s+\[(?P<branches>[^\]]*)\]"
)
AUTO_RE = re.compile(
    r"automatic,\s+(?P<n_ops>\d+)\s+operations per branch,\s+seed\s+(?P<seed>\d+)"
)
FINISHED_RE = re.compile(r"Round\s+(?P<id>\d+)\s+finished in\s+(?P<secs>[0-9.]+)\s+s")
FAILED_RE = re.compile(r"Round\s+(?P<id>\d+)\s+failed:\s+(?P<reason>.+)")
TOTALS_RE = re.compile(
    r"Expected\s+(?P<expected>\d+)\s+operations per replica\.\s+Totals:\s+"
    r"(?P<missing>\d+)\s+missing,\s+(?P<duplicates>\d+)\s+duplicates,\s+"
    r"(?P<fifo>\d+)\s+FIFO violations"
)
CONSISTENT_RE = re.compile(
    r"Replica states:\s+CONSISTENT\s+\(all\s+(?P<total>\d+)\s+replicas"
)
DIVERGENT_RE = re.compile(
    r"Replica states:\s+DIVERGENT\s+\((?P<distinct>\d+)\s+distinct states among\s+(?P<total>\d+)\s+replicas\)"
)
ACCOUNTS_RE = re.compile(
    r"Divergent accounts:\s+(?P<div_acc>\d+)\s+of\s+(?P<total_acc>\d+)"
)
SAME_ORDER_RE = re.compile(r"^\s+branch\s+(?P<branch>\d+):\s+same order")
DIFF_ORDER_RE = re.compile(
    r"^\s+branch\s+(?P<branch>\d+):\s+first difference at position\s+(?P<first>\d+);\s+"
    r"(?P<inv>\d+)\s+of\s+(?P<pairs>\d+)\s+pairs inverted\s+\((?P<pct>[0-9.]+)%\);\s+"
    r"(?P<outcome>\d+)\s+operations accepted in one replica and rejected in the other"
)
UDP_RE = re.compile(
    r"UDP totals:\s+(?P<kv>.+?)\s+\|\s+held in FIFO queue:\s+(?P<held>\d+)"
)


def parse_coordinator_output(text):
    rounds = []
    current = None

    for raw_line in text.splitlines():
        line = re.sub(r"^Operations per branch.*=>\s*", "", raw_line)

        m = ROUND_RE.search(line)
        if m:
            branches = [int(x.strip()) for x in m.group("branches").split(",") if x.strip()]
            desc = m.group("desc")
            auto = AUTO_RE.search(desc)
            current = {
                "round": int(m.group("id")),
                "mode": "automatic" if auto else "interactive",
                "n_ops": int(auto.group("n_ops")) if auto else None,
                "seed": int(auto.group("seed")) if auto else None,
                "branches": branches,
                "elapsed_s": None,
                "failed": None,
                "expected": None,
                "missing": None,
                "duplicates": None,
                "fifo": None,
                "distinct_states": None,
                "total_replicas": len(branches),
                "div_accounts": 0,
                "total_accounts": None,
                "orders": [],  # list of dicts per compared branch
                "udp": {},
                "held": None,
            }
            rounds.append(current)
            continue

        if current is None:
            continue

        m = FAILED_RE.search(line)
        if m and int(m.group("id")) == current["round"]:
            current["failed"] = m.group("reason").strip()
            continue

        m = FINISHED_RE.search(line)
        if m and int(m.group("id")) == current["round"]:
            current["elapsed_s"] = float(m.group("secs"))
            continue

        m = TOTALS_RE.search(line)
        if m:
            current["expected"] = int(m.group("expected"))
            current["missing"] = int(m.group("missing"))
            current["duplicates"] = int(m.group("duplicates"))
            current["fifo"] = int(m.group("fifo"))
            continue

        m = CONSISTENT_RE.search(line)
        if m:
            current["distinct_states"] = 1
            current["total_replicas"] = int(m.group("total"))
            current["div_accounts"] = 0
            continue

        m = DIVERGENT_RE.search(line)
        if m:
            current["distinct_states"] = int(m.group("distinct"))
            current["total_replicas"] = int(m.group("total"))
            continue

        m = ACCOUNTS_RE.search(line)
        if m:
            current["div_accounts"] = int(m.group("div_acc"))
            current["total_accounts"] = int(m.group("total_acc"))
            continue

        m = SAME_ORDER_RE.match(line)
        if m:
            current["orders"].append({
                "branch": int(m.group("branch")),
                "first": None,
                "inverted": 0,
                "pairs": None,
                "pct": 0.0,
                "outcome": 0,
            })
            continue

        m = DIFF_ORDER_RE.match(line)
        if m:
            current["orders"].append({
                "branch": int(m.group("branch")),
                "first": int(m.group("first")),
                "inverted": int(m.group("inv")),
                "pairs": int(m.group("pairs")),
                "pct": float(m.group("pct")),
                "outcome": int(m.group("outcome")),
            })
            continue

        m = UDP_RE.search(line)
        if m:
            for item in m.group("kv").split(","):
                k, _, v = item.strip().partition("=")
                if k and v.isdigit():
                    current["udp"][k] = int(v)
            current["held"] = int(m.group("held"))
            continue

    return rounds


def _fmt_inversions(orders):
    if not orders:
        return "–"
    pairs = next((o["pairs"] for o in orders if o["pairs"] is not None), None)
    invs = [o["inverted"] for o in orders]
    if len(invs) <= 2:
        joined = " e ".join(str(x) for x in invs)
        return f"{joined} de {pairs}" if pairs is not None else joined
    lo, hi = min(invs), max(invs)
    pct_hi = (100.0 * hi / pairs) if pairs else 0.0
    if lo == hi:
        return f"{lo} de {pairs} ({pct_hi:.1f}%)" if pairs else str(lo)
    pct_lo = (100.0 * lo / pairs) if pairs else 0.0
    return f"{lo}–{hi} de {pairs} ({pct_lo:.1f}%–{pct_hi:.1f}%)" if pairs else f"{lo}–{hi}"


def _fmt_outcomes(orders):
    if not orders:
        return "–"
    vals = [o["outcome"] for o in orders]
    if len(vals) <= 2:
        return " e ".join(str(x) for x in vals)
    lo, hi = min(vals), max(vals)
    return str(lo) if lo == hi else f"{lo}–{hi}"


def format_markdown(rounds):
    if not rounds:
        return "Nenhuma rodada encontrada no arquivo informado.\n"

    lines = []
    lines.append("### Resumo para o README (AWS)\n")
    lines.append(
        "| Rodada | Operações por agência | Faltando / dup. / FIFO | Estados distintos "
        "| Contas divergentes | Pares invertidos (vs. agência 0) | Aceita × rejeitada | Tempo |"
    )
    lines.append("|---:|---:|---|---:|---:|---|---|---:|")

    for r in rounds:
        ops_label = str(r["n_ops"]) if r["n_ops"] is not None else "interativa"
        if r["failed"]:
            lines.append(
                f"| {r['round']} | {ops_label} | FALHOU: {r['failed']} | – | – | – | – | – |"
            )
            continue

        delivery = f"{r['missing']} / {r['duplicates']} / {r['fifo']}"
        states = (
            f"{r['distinct_states']} de {r['total_replicas']}"
            if r["distinct_states"] is not None
            else "–"
        )
        accounts = (
            f"{r['div_accounts']} de {r['total_accounts']}"
            if r["total_accounts"] is not None
            else str(r["div_accounts"])
        )
        inversions = _fmt_inversions(r["orders"])
        outcomes = _fmt_outcomes(r["orders"])
        elapsed = f"{r['elapsed_s']:.1f} s" if r["elapsed_s"] is not None else "–"

        lines.append(
            f"| {r['round']} | {ops_label} | {delivery} | {states} "
            f"| {accounts} | {inversions} | {outcomes} | {elapsed} |"
        )

    lines.append("\n### Detalhes UDP e ordem por agência\n")
    for r in rounds:
        ops_label = (
            f"{r['n_ops']} ops/agência (seed {r['seed']})"
            if r["n_ops"] is not None
            else "interativa"
        )
        lines.append(f"- **Rodada {r['round']}** — {ops_label}, agências `{r['branches']}`:")
        if r["failed"]:
            lines.append(f"  - Falhou: `{r['failed']}`")
            continue
        if r["udp"]:
            retrans = r["udp"].get("retransmissions", 0)
            dups = r["udp"].get("duplicates", 0)
            gave_up = r["udp"].get("gave_up", 0)
            lines.append(
                f"  - UDP: `retransmissions={retrans}`, `duplicates={dups}`, "
                f"`gave_up={gave_up}`, `held_fifo={r['held']}`"
            )
        for o in r["orders"]:
            if o["first"] is None:
                lines.append(f"  - agência {o['branch']}: mesma ordem que a referência")
            else:
                lines.append(
                    f"  - agência {o['branch']}: 1ª diferença pos {o['first']}, "
                    f"{o['inverted']}/{o['pairs']} invertidos ({o['pct']:.1f}%), "
                    f"{o['outcome']} aceita×rejeitada"
                )

    return "\n".join(lines) + "\n"


def main(argv):
    if len(argv) != 2:
        sys.exit(f"Uso: {argv[0]} <caminho/para/coordinator.out>")
    with open(argv[1], "r", encoding="utf-8") as fh:
        rounds = parse_coordinator_output(fh.read())
    print(format_markdown(rounds), end="")


if __name__ == "__main__":
    main(sys.argv)
