"""Read indexed input slices and schedule the next logical tick/zero-delay rank."""

from collections import defaultdict

from .jsonio import loads


def next_inputs(db, run_id, workflow, ranks):
    topology = workflow["topology"]
    limit = min(workflow["max_ticks"], topology.get("max_ticks", workflow["max_ticks"]))
    routes = defaultdict(set)
    candidates = []
    last_ticks = {}
    for link in topology["routes"]:
        node = link["to"].split(".", 1)[0]
        source, delay = link["from"], link.get("delay", 0)
        key = (source, delay)
        if key in routes[node]:
            continue
        routes[node].add(key)
        if node not in last_ticks:
            last_ticks[node] = db.execute(
                "SELECT coalesce(max(tick),-1) FROM stages WHERE run_id=? AND node=?",
                (run_id, node),
            ).fetchone()[0]
        row = db.execute(
            """
            SELECT json_extract(data,'$.tick') + ? AS tick FROM emissions
            WHERE run_id=? AND json_extract(data,'$.source')=?
            AND json_extract(data,'$.tick')<=?
            AND json_extract(data,'$.tick')>?
            ORDER BY json_extract(data,'$.tick') LIMIT 1""",
            (delay, run_id, source, limit - delay, last_ticks[node] - delay),
        ).fetchone()
        if row:
            candidates.append((row["tick"], ranks[node], node))
    if not candidates:
        return {}
    tick, first_rank, _ = min(candidates)
    result = {}
    for node in sorted({n for t, r, n in candidates if (t, r) == (tick, first_rank)}):
        messages = {}
        for source, delay in sorted(routes[node]):
            for row in db.execute(
                """
               SELECT id,data FROM emissions WHERE run_id=?
               AND json_extract(data,'$.source')=? AND json_extract(data,'$.tick')=?""",
                (run_id, source, tick - delay),
            ):
                messages[row["id"]] = loads(row["data"])
        result[tick, node] = [messages[id_] for id_ in sorted(messages)]
    return result
