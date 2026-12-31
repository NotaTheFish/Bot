"""
Финал новогоднего ивента: «Спасти или сорвать Новый год».

Запуск (start) — один раз, при первом старте бота с этим кодом:
  • чинит стрики адвента: дни, когда бот лежал, пропуском не считаются;
  • каждому оставляет только СВОЮ валюту: у Гринчей подарки сгорают в угли, у Сант угли
    превращаются в подарки (1 уголь = 3 единицы, как стоил уголь в магазине);
  • слабой фракции даёт фору, чтобы финал начался ровно 50/50.
Дальше — вылазки раз в час, и 1 января в 00:00 МСК finish() подводит итог.

Все движения идут через db.apply (леджер + ключи идемпотентности), start и finish — каждый
одной транзакцией под advisory-локом: падение посередине откатывает всё, повтор не задваивает.
"""
import json
import logging
import os
import secrets
from datetime import date, datetime, timedelta, timezone

import db
from services import newyear as ny

log = logging.getLogger("refbot")

FINAL_AT = datetime(2027, 1, 1, 0, 0, tzinfo=ny.MSK)

PRIZE_WIN = int(os.getenv("NY_PRIZE_WIN", "2000000"))     # 🍄 на победившую фракцию
PRIZE_LOSE = int(os.getenv("NY_PRIZE_LOSE", "500000"))    # 🍄 утешительные
# Если праздник сорван, Гринч забирает главный приз себе: своим бросает столько же,
# сколько получают Санты. Игрокам про это только намекаем.
PRIZE_TRICK = int(os.getenv("NY_PRIZE_TRICK", "500000"))
MIN_SCORE = int(os.getenv("NY_MIN_SCORE", "50"))          # «нормальный вклад»: своей валюты
MIN_RAIDS = int(os.getenv("NY_MIN_RAIDS", "2"))           # и вылазок в финале
MAX_SHARE_PCT = 20                                        # один игрок — не больше 20% пула

TITLES = {(ny.SANTA, True): "Спаситель Нового года", (ny.GRINCH, True): "Похититель Нового года",
          (ny.SANTA, False): "Ветеран снежной войны", (ny.GRINCH, False): "Ветеран снежной войны"}

OUTAGE_FROM = date(2026, 12, 27)     # бот упал 27.12 в 23:40 МСК
RAID_COOLDOWN = 60                   # минут между вылазками
RAID_COOLDOWN_HOT = 10               # в последний час года
_LOCK = 20270101


# ---------------- состояние ----------------
async def _flag(key: str, conn=None) -> str | None:
    # мимо кэша settings: при сбое он отдаёт дефолт, а тут от флага зависят выплаты
    return await (conn or db.pool()).fetchval("SELECT value FROM rb_settings WHERE key=$1", key)


async def _set_flag(conn, key: str, value: str) -> None:
    await conn.execute("INSERT INTO rb_settings (key, value) VALUES ($1,$2) "
                       "ON CONFLICT (key) DO UPDATE SET value=$2, updated_at=now()", key, value)


async def started() -> bool:
    return (await _flag("ny.final_started")) is not None


async def finished() -> bool:
    return (await _flag("ny.final_done")) is not None


def closed() -> str:
    """После полуночи очки больше не набрать. Пустая строка — ещё можно."""
    if ny._now_msk() >= FINAL_AT:
        return "Новый год наступил, битва окончена! Остатки можно потратить в магазинах ивента."
    return ""


async def frozen() -> str:
    """Траты закрыты только на миг подсчёта: после полуночи и до итогов."""
    if ny._now_msk() >= FINAL_AT and not await finished():
        return "Подводим итоги, магазин откроется через минуту."
    return ""


def hot_hour() -> bool:
    """Последний час года: вылазки раз в 10 минут."""
    return FINAL_AT - timedelta(hours=1) <= ny._now_msk() < FINAL_AT


def double_now() -> bool:
    """Полярный час: 20:00–21:00 МСК каждый день и последний час года — добыча x2."""
    return hot_hour() or ny._now_msk().hour == 20


# ---------------- стрик адвента ----------------
async def forgiven_days() -> set[date]:
    """Дни простоя: со дня падения и по день, когда бот вернулся, включительно."""
    end = await _flag("ny.outage_end")
    if not end:
        return set()
    last = date.fromisoformat(end)
    return {OUTAGE_FROM + timedelta(days=i) for i in range((last - OUTAGE_FROM).days + 1)}


def no_gap(last: date, today: date, forgiven: set[date]) -> bool:
    d = last + timedelta(days=1)
    while d < today:
        if d not in forgiven:
            return False
        d += timedelta(days=1)
    return True


async def _repair_streaks(conn, forgiven: set[date]) -> int:
    """Если после простоя кто-то успел открыть окошко на старом коде и слететь на 1 —
    пересчитать стрик по леджеру. Только повышает, никогда не понижает."""
    rows = await conn.fetch("SELECT tg_id, last_day, streak FROM rb_ny_advent WHERE last_day>$1",
                            OUTAGE_FROM)
    n = 0
    for r in rows:
        keys = await conn.fetch("SELECT idempotency_key k FROM rb_ledger "
                                "WHERE tg_id=$1 AND reason='ny_advent'", r["tg_id"])
        days = sorted({date.fromisoformat(x["k"].split(":")[2]) for x in keys}, reverse=True)
        real = 1 if days else 0
        for newer, older in zip(days, days[1:]):
            if not no_gap(older, newer, forgiven):
                break
            real += 1
        if real > r["streak"]:
            await conn.execute("UPDATE rb_ny_advent SET streak=$2 WHERE tg_id=$1", r["tg_id"], real)
            n += 1
    return n


# ---------------- зачёт ----------------
def _excluded() -> list[int]:
    """Админы и те, у кого безлимит: в счёт фракции идут, но приз не получают."""
    from config import SUPER_ADMINS, UNLIMITED_SPIN_IDS
    return list(SUPER_ADMINS | UNLIMITED_SPIN_IDS)


async def standings(conn=None) -> list[dict]:
    """Все участники зачёта: tg_id, side, score (только своя валюта), raids, admin. По убыванию.
    Санты — только вступившие до начала войны, Гринчи — все, включая перебежчиков."""
    rows = await (conn or db.pool()).fetch(
        "SELECT f.tg_id, f.side, GREATEST(COALESCE(b.amount,0),0) AS score, "
        "       COALESCE(r.cnt,0) AS raids, f.tg_id = ANY($2::bigint[]) AS admin "
        "FROM rb_ny_faction f JOIN rb_users u ON u.tg_id=f.tg_id AND NOT u.banned "
        "LEFT JOIN rb_balances b ON b.tg_id=f.tg_id AND b.currency = "
        "  (CASE WHEN f.side='grinch' THEN 'coals' ELSE 'gifts' END)::rb_currency "
        "LEFT JOIN rb_ny_raid r ON r.tg_id=f.tg_id "
        "WHERE f.joined_at < $1 OR f.side='grinch' "
        "ORDER BY score DESC, f.tg_id", ny.WAR_START, _excluded())
    return [dict(r) for r in rows]


async def bonus(conn=None) -> dict:
    v = await _flag("ny.final_bonus", conn)
    return json.loads(v) if v else {ny.SANTA: 0, ny.GRINCH: 0}


def totals(st: list[dict], bon: dict) -> dict:
    """Счёт фракций. Угли админов только поджимают Санту: сами по себе обогнать его не могут,
    сорвать праздник способны лишь настоящие игроки (угли, грабежи, побеги к Гринчу)."""
    t = {s: sum(r["score"] for r in st if r["side"] == s
                and not (s == ny.GRINCH and r.get("admin"))) + int(bon.get(s, 0))
         for s in (ny.SANTA, ny.GRINCH)}
    push = sum(r["score"] for r in st if r["side"] == ny.GRINCH and r.get("admin"))
    t[ny.GRINCH] = max(t[ny.GRINCH], min(t[ny.GRINCH] + push, t[ny.SANTA] - 1))
    return t


def qualified(st: list[dict], side: str) -> list[dict]:
    """Кто заработал долю. Если вылазок не набрал никто — хватит вклада."""
    base = [r for r in st if r["side"] == side and r["score"] >= MIN_SCORE and not r.get("admin")]
    return [r for r in base if r["raids"] >= MIN_RAIDS] or base


def split(pool: int, scores: dict[int, int]) -> dict[int, int]:
    """Поделить пул пропорционально вкладу, один — не больше MAX_SHARE_PCT.
    Срезанное расходится остальным. Сумма всегда ровно pool."""
    if not scores or pool <= 0:
        return {}
    cap = max(pool * MAX_SHARE_PCT // 100, -(-2 * pool // len(scores)))   # мало людей — потолок выше
    out, left, rest = {}, pool, dict(scores)
    while rest:
        total = sum(rest.values())
        over = [u for u, sc in rest.items() if left * sc > cap * total]
        if not over:
            for u, sc in rest.items():
                out[u] = left * sc // total
            break
        for u in over:
            out[u] = min(cap, left)
            left -= out[u]
            del rest[u]
    rem = pool - sum(out.values())                 # крошки от округления — по одному грибу
    order = sorted(out, key=lambda u: (-scores[u], u))
    while rem > 0:
        for u in order[:rem]:
            out[u] += 1
        rem = pool - sum(out.values())
    return out


def outcome(st: list[dict], bon: dict) -> dict:
    """Итог по текущему раскладу — и для превью, и для настоящей выплаты."""
    tot = totals(st, bon)
    win = ny.GRINCH if tot[ny.GRINCH] > tot[ny.SANTA] else ny.SANTA   # ничья — праздник спасён
    lose = ny.SANTA if win == ny.GRINCH else ny.GRINCH
    pw = split(PRIZE_TRICK if win == ny.GRINCH else PRIZE_WIN, {r["tg_id"]: r["score"] for r in qualified(st, win)})
    pl = split(PRIZE_LOSE, {r["tg_id"]: r["score"] for r in qualified(st, lose)})
    return {"totals": tot, "win": win, "lose": lose, "prizes": {**pw, **pl},
            "winners": len(pw), "losers": len(pl)}


# ---------------- запуск финала ----------------
async def start() -> dict | None:
    """Один раз: простой -> стрики -> обмен валют -> фора. None — уже запущен."""
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", _LOCK)
            if await _flag("ny.final_started", conn):
                return None
            # копия «как было» — в той же транзакции
            for t in ("rb_balances", "rb_ny_faction", "rb_ny_advent"):
                await conn.execute(f"CREATE TABLE IF NOT EXISTS rb_nybak_{t[3:]} AS TABLE {t}")
            await _set_flag(conn, "ny.outage_end", ny._today().isoformat())
            fixed = await _repair_streaks(conn, await _forgiven_in(conn))
            rows = await conn.fetch(
                "SELECT f.tg_id, f.side, COALESCE(g.amount,0) g, COALESCE(c.amount,0) c "
                "FROM rb_ny_faction f "
                "LEFT JOIN rb_balances g ON g.tg_id=f.tg_id AND g.currency='gifts' "
                "LEFT JOIN rb_balances c ON c.tg_id=f.tg_id AND c.currency='coals'")
            for r in rows:
                uid, g, c = r["tg_id"], max(0, r["g"]), max(0, r["c"])
                if r["side"] == ny.GRINCH:
                    if g:
                        await db.apply(conn, uid, ny.GIFT, -g, "ny_convert", f"ny_conv_out:{uid}")
                    if g + 2 * c:                  # свои угли тоже x3, чтобы не обесценились
                        await db.apply(conn, uid, ny.COAL, g + 2 * c, "ny_convert",
                                       f"ny_conv_in:{uid}")
                elif c:
                    await db.apply(conn, uid, ny.COAL, -c, "ny_convert", f"ny_conv_out:{uid}")
                    await db.apply(conn, uid, ny.GIFT, 3 * c, "ny_convert", f"ny_conv_in:{uid}")
            t = totals(await standings(conn), {})
            top = max(t.values())
            bon = {s: top - v for s, v in t.items()}
            await _set_flag(conn, "ny.final_bonus", json.dumps(bon))
            await _set_flag(conn, "ny.final_started", ny._now_msk().isoformat())
            info = {"fixed": fixed, "raw": t, "bonus": bon, "players": len(rows)}
            await _set_flag(conn, "ny.final_info", json.dumps(info))
            await conn.execute(
                "INSERT INTO rb_ny_chats (chat_id) SELECT DISTINCT chat_id FROM rb_ny_heist "
                "WHERE chat_id < 0 UNION SELECT chat_id FROM rb_roulette_chats WHERE active "
                "ON CONFLICT DO NOTHING")
    log.info("ny final: старт, стриков починено %s, было %s, фора %s", fixed, t, bon)
    return info


async def start_info() -> dict | None:
    v = await _flag("ny.final_info")
    return json.loads(v) if v else None


async def _forgiven_in(conn) -> set[date]:
    last = date.fromisoformat(await _flag("ny.outage_end", conn))
    return {OUTAGE_FROM + timedelta(days=i) for i in range((last - OUTAGE_FROM).days + 1)}


# ---------------- вылазки ----------------
def underdog(st: list[dict], side: str) -> float:
    """Чьих активных бойцов меньше — тому больше добычи, максимум x2."""
    a = {s: sum(1 for r in st if r["side"] == s and r["raids"] > 0) for s in (ny.SANTA, ny.GRINCH)}
    other = a[ny.SANTA if side == ny.GRINCH else ny.GRINCH]
    return min(2.0, max(1.0, (other + 3) / (a[side] + 3)))


async def raid(uid: int) -> tuple[dict | None, str]:
    """Вылазка: Санта спасает праздник (🧦), Гринч срывает (🩶). Шансы одинаковые."""
    if err := closed():
        return None, err
    side = await ny.get_side(uid)
    if not side:
        return None, "Ты без фракции. Набор открыт только к Гринчу: <code>!гринч</code>"
    cd = RAID_COOLDOWN_HOT if hot_hour() else RAID_COOLDOWN
    now = datetime.now(timezone.utc)
    ok = await db.pool().fetchval(
        "INSERT INTO rb_ny_raid (tg_id, cnt, last_at) VALUES ($1,1,$2) "
        "ON CONFLICT (tg_id) DO UPDATE SET cnt=rb_ny_raid.cnt+1, last_at=$2 "
        "WHERE rb_ny_raid.last_at <= $3 RETURNING 1", uid, now, now - timedelta(minutes=cd))
    if not ok:
        last = await db.pool().fetchval("SELECT last_at FROM rb_ny_raid WHERE tg_id=$1", uid)
        left = max(1, int((last + timedelta(minutes=cd) - now).total_seconds() // 60) + 1)
        return None, f"Переведи дух. Следующая вылазка через <b>{left} мин</b>."
    r = secrets.randbelow(100)
    if r < 15:
        kind, amt = "fail", 2 + secrets.randbelow(4)
    elif r < 75:
        kind, amt = "ok", 10 + secrets.randbelow(11)
    elif r < 95:
        kind, amt = "good", 25 + secrets.randbelow(21)
    else:
        kind, amt = "epic", 80 + secrets.randbelow(41)
    m = underdog(await standings(), side)
    dbl = double_now()
    amt = round(amt * m) * (2 if dbl else 1)
    cur = ny.own_currency(side)
    await ny._grant(uid, cur, amt, "ny_raid", f"ny_raid:{uid}:{int(now.timestamp() * 1000)}")
    if cur == ny.COAL:
        await ny._bump_coal_total(uid)
    return {"side": side, "kind": kind, "amount": amt, "double": dbl, "under": m > 1.05,
            "cd": cd}, ""


# ---------------- итог ----------------
async def finish() -> dict | None:
    """Подвести итог и выплатить. None — рано, не запущен или уже подведён."""
    if ny._now_msk() < FINAL_AT or await finished() or not await started():
        return None
    await ny.expire_heists()
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock($1)", _LOCK)
            if await _flag("ny.final_done", conn):
                return None
            await conn.execute("UPDATE rb_ny_heist SET status='cancelled', finished_at=now() "
                               "WHERE status='active'")
            st = await standings(conn)
            res = outcome(st, await bonus(conn))
            by_id = {r["tg_id"]: r for r in st}
            for uid, prize in res["prizes"].items():
                r = by_id[uid]
                await conn.execute(
                    "INSERT INTO rb_ny_final (tg_id, side, score, won, prize) "
                    "VALUES ($1,$2,$3,$4,$5)", uid, r["side"], r["score"],
                    r["side"] == res["win"], prize)
                await db.apply(conn, uid, "mushrooms", prize, "ny_final_prize",
                               f"ny_final_prize:{uid}")
            await _set_flag(conn, "ny.final_done", json.dumps(
                {k: res[k] for k in ("totals", "win", "lose", "winners", "losers")}))
    log.info("ny final: итог %s, победителей %s, утешительных %s",
             res["totals"], res["winners"], res["losers"])
    return res


async def results() -> tuple[dict, list[dict]] | None:
    v = await _flag("ny.final_done")
    if not v:
        return None
    rows = await db.pool().fetch("SELECT * FROM rb_ny_final ORDER BY won DESC, prize DESC, tg_id")
    return json.loads(v), [dict(r) for r in rows]


# ---------------- чаты и рассылка ----------------
async def remember_chat(chat_id: int) -> None:
    try:
        await db.pool().execute("INSERT INTO rb_ny_chats (chat_id) VALUES ($1) "
                                "ON CONFLICT DO NOTHING", chat_id)
    except Exception as e:
        log.warning("ny remember_chat: %s", e)


async def chats() -> list[int]:
    return [r["chat_id"] for r in await db.pool().fetch("SELECT chat_id FROM rb_ny_chats")]


async def forget_chat(chat_id: int) -> None:
    await db.pool().execute("DELETE FROM rb_ny_chats WHERE chat_id=$1", chat_id)


async def claim(key: str) -> bool:
    """Занять право отправить сообщение key. Второй раз (после рестарта) — False."""
    return bool(await db.pool().fetchval(
        "INSERT INTO rb_ny_sent (key) VALUES ($1) ON CONFLICT DO NOTHING RETURNING 1", key))


async def log_state() -> None:
    """Сводка по фракциям в лог (только чтение): без доступа к базе видно расклад сил."""
    rows = await db.pool().fetch(
        "SELECT f.side, f.joined_at < $1 AS in_time, f.tg_id = ANY($2::bigint[]) AS excl, u.banned, "
        "count(*) n, COALESCE(sum(g.amount),0) g, COALESCE(sum(c.amount),0) c, "
        "count(r.tg_id) raiders, min(f.joined_at) a, max(f.joined_at) b "
        "FROM rb_ny_faction f LEFT JOIN rb_users u ON u.tg_id=f.tg_id "
        "LEFT JOIN rb_balances g ON g.tg_id=f.tg_id AND g.currency='gifts' "
        "LEFT JOIN rb_balances c ON c.tg_id=f.tg_id AND c.currency='coals' "
        "LEFT JOIN rb_ny_raid r ON r.tg_id=f.tg_id "
        "GROUP BY 1,2,3,4 ORDER BY 1,2", ny.WAR_START, _excluded())
    for r in rows:
        log.info("ny state: %s вовремя=%s исключён=%s бан=%s: %s чел., gifts=%s coals=%s, "
                 "с вылазками %s, вступали %s..%s", r["side"], r["in_time"], r["excl"], r["banned"],
                 r["n"], r["g"], r["c"], r["raiders"], r["a"].date(), r["b"].date())
    top = await standings()
    o = outcome(top, await bonus())
    log.info("ny state: счёт %s, ведёт %s, призы %s/%s/%s, получат %s и %s чел.", o["totals"], o["win"],
             PRIZE_WIN, PRIZE_TRICK, PRIZE_LOSE, o["winners"], o["losers"])
    log.info("ny state: вклады %s", [(r["side"][0], r["score"], r["raids"]) for r in top][:40])
    noside = await db.pool().fetchrow(
        "SELECT count(DISTINCT b.tg_id) n, COALESCE(sum(b.amount) FILTER (WHERE b.currency='gifts'),0) g, "
        "COALESCE(sum(b.amount) FILTER (WHERE b.currency='coals'),0) c FROM rb_balances b "
        "WHERE b.currency IN ('gifts','coals') AND b.amount>0 "
        "AND NOT EXISTS (SELECT 1 FROM rb_ny_faction f WHERE f.tg_id=b.tg_id)")
    log.info("ny state: без фракции %s чел., gifts=%s coals=%s", noside["n"], noside["g"], noside["c"])
    sent = await db.pool().fetch("SELECT key FROM rb_ny_sent ORDER BY at")
    log.info("ny state: отправлено %s, чатов %s", [r["key"] for r in sent][:20], len(await chats()))
