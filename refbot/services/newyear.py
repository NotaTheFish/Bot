"""
Новогодний ивент «Санта против Гринча».

Валюты ивента живут в rb_balances как обычные currency:
  • 🧦 gifts  — подарки (добрая сторона, копишь за активность, тратишь у Санты)
  • 🩶 coals  — угли (сторона Гринча, трофей; тратишь в магазине Гринча)

Механики:
  • Адвент-календарь — раз в сутки, стрик; Санте капают подарки, Гринчу угли.
  • !подарок — мешок раз в сутки: своя валюта 60%, чужая 40%, суммы одинаковые.
  • Фракции Санта / Гринч — в зачёт идёт только СВОЯ валюта.
  • Налёт Гринча — 🧦 жертвы сгорают в 🩶; отбился — в плюсе Санта.
  • ФИНАЛ (services/ny_final.py) — вылазки, шкала, итог 1 января 00:00 МСК.
  • Мешок Санты — кейсы за подарки/угли, крутишь — лут.
  • Магазины Санты (за 🧦) и Гринча (за 🩶) — фиксированные каталоги.
  • Голос Санты/Гринча (ElevenLabs) — отправляет хендлер в ключевые моменты.

Выключается флагом config.NY_EVENT_ENABLED (как хэллоуинский BOO_EVENT_ENABLED).
"""
import logging
import secrets
import time as _time
from datetime import datetime, timedelta, timezone

import asyncpg

import db

log = logging.getLogger("refbot")

MSK = timezone(timedelta(hours=3))

GIFT = "gifts"
COAL = "coals"
E_GIFT = "🧦"
E_COAL = "🩶"
E_TREE = "⛄"
SANTA = "santa"
GRINCH = "grinch"

HEIST_WINDOW_MIN = 3        # окно на защиту от грабежа
HEIST_PCT = 10             # сколько % подарков жертвы уводит грабёж
HEIST_CAP = 30             # но не больше стольких 🧦 за раз
HEIST_PER_VICTIM = 5       # одного Санту — не чаще стольких раз в сутки
HEIST_MIN_VICTIM = 5       # у кого меньше — не трогаем
HEIST_PER_DAY = 5          # грабить можно несколько раз в день


def _now_msk() -> datetime:
    return datetime.now(MSK)


def _today() -> "datetime.date":
    return _now_msk().date()


def next_midnight_msk() -> datetime:
    now = _now_msk()
    t = (now + timedelta(days=1)).date()
    return datetime(t.year, t.month, t.day, 0, 0, 0, tzinfo=MSK).astimezone(timezone.utc)


def fmt(n: int) -> str:
    return f"{int(n):,}".replace(",", " ")


# ---------------- баланс валют ивента ----------------
async def gifts(uid: int) -> int:
    return await db.balance(uid, GIFT)


async def coals(uid: int) -> int:
    return await db.balance(uid, COAL)


async def voice_enabled() -> bool:
    """Голос Санты/Гринча включён? Тумблер в админке (rb_settings: ny.voice)."""
    from services import settings
    return (await settings.get("ny.voice", "1")) == "1"


async def set_voice(on: bool) -> bool:
    from services import settings
    return await settings.set("ny.voice", "1" if on else "0")


async def _grant(uid: int, currency: str, amount: int, reason: str, idem: str) -> None:
    if amount == 0:
        return
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            await db.apply(conn, uid, currency, amount, reason, idem)


async def _spend(uid: int, currency: str, amount: int, reason: str, idem: str) -> bool:
    """Списать валюту. False — не хватило."""
    try:
        async with db.pool().acquire() as conn:
            async with conn.transaction():
                # блокируем строку баланса: два быстрых клика не потратят одно и то же
                await conn.fetchval("SELECT amount FROM rb_balances WHERE tg_id=$1 "
                                    "AND currency=$2 FOR UPDATE", uid, currency)
                await db.apply(conn, uid, currency, -amount, reason, idem)
        return True
    except asyncpg.CheckViolationError:
        return False


async def _bump(uid: int, counter: str, delta: int = 1) -> None:
    try:
        from services import counters as _c
        await _c.bump(uid, counter, delta)
    except Exception:
        pass


async def _bump_max(uid: int, counter: str, value: int) -> None:
    try:
        from services import counters as _c
        await _c.bump_max(uid, counter, value)
    except Exception:
        pass


async def _claim_day(table: str, uid: int) -> bool:
    """Атомарно занять дневной лимит. False — сегодня уже использован.
    Одним запросом, чтобы двойной клик не дал две награды."""
    return bool(await db.pool().fetchval(
        f"INSERT INTO {table} (tg_id, last_day) VALUES ($1,$2) "
        f"ON CONFLICT (tg_id) DO UPDATE SET last_day=$2 WHERE {table}.last_day < $2 "
        f"RETURNING 1", uid, _today()))


# ---------------- фракции ----------------
def own_currency(side: str | None) -> str:
    """Валюта, которая идёт в зачёт фракции."""
    return COAL if side == GRINCH else GIFT


async def get_side(uid: int) -> str | None:
    return await db.pool().fetchval("SELECT side FROM rb_ny_faction WHERE tg_id=$1", uid)


async def join_side(uid: int, side: str) -> str:
    """Вступить. Пустая строка — ок, иначе текст отказа.
    В финале дорога одна: к Гринчу. Набор к Санте закрыт, назад хода нет."""
    from services import ny_final as fin
    if err := fin.closed():
        return err
    cur = await get_side(uid)
    if cur == side:
        return "Ты уже в этой фракции."
    if side == SANTA and await fin.started():
        return ("От Гринча к Санте дороги нет. Бейся за своих!" if cur
                else "Набор к Санте закрыт. Зато Гринч берёт всех: <code>!гринч</code>")
    await db.pool().execute(
        "INSERT INTO rb_ny_faction (tg_id, side) VALUES ($1,$2) "
        "ON CONFLICT (tg_id) DO UPDATE SET side=$2", uid, side)
    return ""


import os as _os
# Начало войны / дедлайн фракций: кто вступил ДО этого момента — в новогоднем розыгрыше.
# Кто не выбрал фракцию к этому времени — играть может, но в розыгрыше не участвует.
WAR_START = datetime.fromisoformat(
    _os.getenv("NY_WAR_START", "2026-12-20")).replace(tzinfo=MSK)


async def is_eligible(uid: int) -> bool:
    """Участвует ли игрок в новогоднем розыгрыше (выбрал фракцию до начала войны)."""
    j = await db.pool().fetchval("SELECT joined_at FROM rb_ny_faction WHERE tg_id=$1", uid)
    return bool(j) and j < WAR_START


async def faction_counts() -> tuple[int, int]:
    s = await db.pool().fetchval("SELECT count(*) FROM rb_ny_faction WHERE side='santa'") or 0
    g = await db.pool().fetchval("SELECT count(*) FROM rb_ny_faction WHERE side='grinch'") or 0
    return s, g



# ---------------- адвент-календарь ----------------
def _advent_reward(day: int, streak: int, side: str | None) -> tuple[dict, bool]:
    """Награда за день адвента. day 1..31, streak>=1. Возвращает (награды, джекпот)."""
    jackpot = day in (24, 31)
    base = 2 + day // 4 + min(streak, 7)          # растёт к концу месяца и со стриком
    if side:
        base = int(base * 1.1) + 1                 # за выбранную сторону: +10%
    own = own_currency(side)
    out = {own: base}
    if jackpot:
        out[own] = base + 25
        out["coins"] = 15_000                      # праздничный дроп валюты (скромный)
    elif secrets.randbelow(100) < 12:
        other = GIFT if own == COAL else COAL
        out[other] = 1 + secrets.randbelow(3)      # иногда падает чуть-чуть чужой валюты
    return out, jackpot


async def advent_open(uid: int) -> tuple[dict | None, str]:
    """Открыть день адвент-календаря. Раз в сутки (00:00 МСК). Возвращает (инфо, ошибка)."""
    from services import ny_final as fin
    if err := fin.closed():
        return None, err
    today = _today()
    row = await db.pool().fetchrow("SELECT * FROM rb_ny_advent WHERE tg_id=$1", uid)
    if row and row["last_day"] == today:
        return None, "Сегодня ты уже открыл окошко адвента. Возвращайся после 00:00 по МСК ⛄"
    # стрик: пропусков нет (дни, когда бот лежал, пропуском не считаются) — +1, иначе сброс
    if row and fin.no_gap(row["last_day"], today, await fin.forgiven_days()):
        streak = int(row["streak"]) + 1
    else:
        streak = 1
    total = (int(row["total_opened"]) if row else 0) + 1
    day = _now_msk().day
    reward, jackpot = _advent_reward(day, streak, await get_side(uid))
    for cur, amt in reward.items():
        await _grant(uid, cur, amt, "ny_advent", f"ny_advent:{uid}:{today}:{cur}")
    await db.pool().execute(
        "INSERT INTO rb_ny_advent (tg_id, last_day, streak, total_opened) VALUES ($1,$2,$3,$4) "
        "ON CONFLICT (tg_id) DO UPDATE SET last_day=$2, streak=$3, total_opened=$4",
        uid, today, streak, total)
    await _bump_max(uid, "ny_advent_days", total)
    if reward.get(COAL):
        await _bump_coal_total(uid)
    return {"reward": reward, "streak": streak, "day": day, "total": total,
            "jackpot": jackpot}, ""


# ---------------- !подарок (мешок Санты раз в сутки) ----------------
async def gift_open(uid: int) -> tuple[dict | None, str]:
    """!подарок: суммы одинаковые для обеих валют, своя выпадает чаще (60/40)."""
    from config import UNLIMITED_SPIN_IDS
    from services import ny_final as fin
    if err := fin.closed():
        return None, err
    if not await _claim_day("rb_ny_gift_cd", uid) and uid not in UNLIMITED_SPIN_IDS:
        return None, "Мешок на сегодня пуст. Загляни к Санте после 00:00 по МСК 🧝"
    side = await get_side(uid)
    own = own_currency(side)
    other = GIFT if own == COAL else COAL
    cur = own if secrets.randbelow(100) < (60 if side else 50) else other
    r = secrets.randbelow(100)
    if r < 65:
        amt = 5 + secrets.randbelow(10)
    elif r < 88:
        amt = 15 + secrets.randbelow(20)
    elif r < 98:
        amt = 40 + secrets.randbelow(40)
    else:
        amt = 150 + secrets.randbelow(150)       # джекпот
    await _grant(uid, cur, amt, "ny_gift", f"ny_gift:{uid}:{_today()}:{secrets.token_hex(6)}")
    if cur == COAL:
        await _bump_coal_total(uid)
    await _bump(uid, "ny_gifts_opened")
    return {"kind": cur, "amount": amt, "jackpot": r >= 98}, ""


# ---------------- !подарок кому-то (отдельный лимит от открытия своего) ----------------
GIVE_MIN, GIVE_MAX = 30, 50      # сколько 🧦 даёт подарок другому


async def give_gift(giver: int, recipient: int) -> tuple[dict | None, str]:
    """Санта дарит игроку 🧦 и сам получает столько же. Если одарен Гринч — его сердце
    тает: сгорает столько же его углей. Отбить подарок нельзя. Лимит раз в сутки."""
    from config import UNLIMITED_SPIN_IDS
    from services import ny_final as fin
    if err := fin.closed():
        return None, err
    if giver == recipient:
        return None, "Себе так не подаришь — для этого просто !подарок без адресата."
    if (await get_side(giver)) != SANTA:
        return None, "Дарить подарки может только фракция Санты."
    rside = await get_side(recipient)
    if not rside:
        return None, "Этому игроку подарить нельзя — он ещё не выбрал фракцию."
    if not await _claim_day("rb_ny_give_cd", giver) and giver not in UNLIMITED_SPIN_IDS:
        return None, "Подарок другу на сегодня уже вручён. Новый — после 00:00 по МСК 🧝"
    key = f"{giver}:{recipient}:{_today()}:{secrets.token_hex(6)}"
    amt = GIVE_MIN + secrets.randbelow(GIVE_MAX - GIVE_MIN + 1)
    burned = 0
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            await db.apply(conn, recipient, GIFT, amt, "ny_give_in", f"ny_give_in:{key}")
            await db.apply(conn, giver, GIFT, amt, "ny_give_back", f"ny_give_back:{key}")
            if rside == GRINCH:
                have = await conn.fetchval(
                    "SELECT amount FROM rb_balances WHERE tg_id=$1 AND currency='coals' "
                    "FOR UPDATE", recipient) or 0
                burned = max(0, min(amt, int(have)))
                if burned:
                    await db.apply(conn, recipient, COAL, -burned, "ny_give_melt",
                                   f"ny_give_melt:{key}")
    return {"amount": amt, "recipient": recipient, "burned": burned}, ""


async def _bump_coal_total(uid: int) -> None:
    """Обновить пик накопленных углей для достижения «Король Углей»."""
    await _bump_max(uid, "ny_coals_total", await coals(uid))


# ---------------- мешок Санты (кейсы) ----------------
# tier: (название, валюта_цены, цена, таблица_наград[(вес, валюта, мин, макс)])
SACKS = {
    # Мешки — сток: в среднем отдают МЕНЬШЕ подарков, чем стоят (азарт, не ферма).
    # Реальная валюта (грибы/коины/шим) — редкий и скромный приз, не принтер.
    "small": ("🧦 Маленький мешок", GIFT, 20, [
        (55, GIFT, 5, 15), (25, GIFT, 15, 25), (12, "mushrooms", 1_500, 5_000),
        (8, COAL, 1, 3)]),
    "big": ("🧦 Большой мешок", GIFT, 60, [
        (55, GIFT, 20, 50), (25, GIFT, 50, 90), (12, "coins", 8_000, 25_000),
        (8, COAL, 2, 6)]),
    "legendary": ("🎇 Легендарный мешок", GIFT, 150, [
        (55, GIFT, 60, 160), (25, "mushrooms", 5_000, 15_000),
        (15, "coins", 15_000, 40_000), (5, "shimcoins", 1, 2)]),
}


def _roll_sack(table: list) -> tuple[str, int]:
    total = sum(w for w, *_ in table)
    r = secrets.randbelow(total) + 1
    acc = 0
    for w, cur, lo, hi in table:
        acc += w
        if r <= acc:
            return cur, lo + secrets.randbelow(max(1, hi - lo + 1))
    w, cur, lo, hi = table[-1]
    return cur, lo


async def sack_open(uid: int, tier: str) -> tuple[dict | None, str]:
    s = SACKS.get(tier)
    if not s:
        return None, "Нет такого мешка."
    from services import ny_final as fin
    if err := await fin.frozen():
        return None, err
    name, pay_cur, price, table = s
    if (await get_side(uid)) == GRINCH:          # Гринч платит углями и вытряхивает угли
        swap = {GIFT: COAL, COAL: GIFT}
        pay_cur = COAL
        table = [(w, swap.get(c, c), lo, hi) for w, c, lo, hi in table]
    ts = int(_time.time())
    if not await _spend(uid, pay_cur, price, "ny_sack_buy", f"ny_sack:{uid}:{tier}:{ts}:{secrets.randbelow(10**6)}"):
        need = E_GIFT if pay_cur == GIFT else E_COAL
        return None, f"Не хватает {need} на «{name}» (цена {fmt(price)})."
    cur, amt = _roll_sack(table)
    await _grant(uid, cur, amt, "ny_sack_win",
                 f"ny_sackw:{uid}:{tier}:{ts}:{secrets.randbelow(10**6)}")
    if cur == COAL:
        await _bump_coal_total(uid)
    return {"name": name, "cur": cur, "amount": amt}, ""


# ---------------- магазины Санты и Гринча ----------------
# item: (эмодзи+название, валюта, цена, тип, значение)
#   тип 'cur'   -> value=(currency, amount) выдать валюту
#   тип 'title' -> value=название титула
SHOP_SANTA = {
    "coins_pack": ("🪙 Мешок коинов", GIFT, 40, "cur", ("coins", 12_000)),
    "mush_pack":  ("🍄 Мешок грибов", GIFT, 40, "cur", ("mushrooms", 3_000)),
    "shim":       ("💠 Шимкоин", GIFT, 120, "cur", ("shimcoins", 1)),
    "title":      ("🧝 Титул «Любимчик Санты»", GIFT, 200, "title", "Любимчик Санты"),
}
SHOP_GRINCH = {
    # цены как у Санты: углей теперь столько же, сколько подарков
    "coal2mush":  ("🍄 Обмен углей на грибы", COAL, 40, "cur", ("mushrooms", 3_000)),
    "coal2coins": ("🪙 Обмен углей на коины", COAL, 40, "cur", ("coins", 12_000)),
    "shim":       ("💠 Шимкоин", COAL, 120, "cur", ("shimcoins", 1)),
    "title":      ("🥀 Титул «Приспешник Гринча»", COAL, 200, "title", "Приспешник Гринча"),
    "king":       ("👑 Титул «Король Углей»", COAL, 400, "title", "Король Углей"),
}


SHOP_CUR_PER_DAY = 3     # обменов на грибы/коины/шим в сутки на игрока (оба магазина вместе)


async def shop_buy(uid: int, shop: str, key: str) -> tuple[dict | None, str]:
    cat = SHOP_SANTA if shop == "santa" else SHOP_GRINCH
    item = cat.get(key)
    if not item:
        return None, "Нет такого товара."
    from services import ny_final as fin
    if err := await fin.frozen():
        return None, err
    name, pay_cur, price, kind, value = item
    if kind == "cur":
        day0 = datetime.combine(_today(), datetime.min.time(), tzinfo=MSK)
        used = await db.pool().fetchval(
            "SELECT count(*) FROM rb_ledger WHERE tg_id=$1 AND created_at>=$2 "
            "AND reason IN ('ny_shop_santa_win','ny_shop_grinch_win')", uid, day0) or 0
        if used >= SHOP_CUR_PER_DAY:
            return None, f"Обменов на сегодня хватит ({SHOP_CUR_PER_DAY}/день)."
    ts = int(_time.time())
    if not await _spend(uid, pay_cur, price, f"ny_shop_{shop}",
                        f"ny_shop:{uid}:{shop}:{key}:{ts}:{secrets.randbelow(10**6)}"):
        need = E_GIFT if pay_cur == GIFT else E_COAL
        return None, f"Не хватает {need} (цена {fmt(price)})."
    if kind == "cur":
        cur, amt = value
        await _grant(uid, cur, amt, f"ny_shop_{shop}_win",
                     f"ny_shopw:{uid}:{shop}:{key}:{ts}:{secrets.randbelow(10**6)}")
        return {"name": name, "cur": cur, "amount": amt}, ""
    # title
    try:
        from services import titles
        await titles.grant_title_by_name(uid, value, None)
    except Exception as e:
        log.warning("ny shop title %s: %s", value, e)
    return {"name": name, "title": value}, ""


# ---------------- грабёж Гринча ----------------
async def active_heist_on(uid: int) -> dict | None:
    r = await db.pool().fetchrow(
        "SELECT * FROM rb_ny_heist WHERE victim=$1 AND status='active' AND deadline>now() LIMIT 1",
        uid)
    return dict(r) if r else None


async def start_heist(thief: int, victim: int, chat_id: int) -> tuple[dict | None, str]:
    from config import UNLIMITED_SPIN_IDS
    from services import ny_final as fin
    if err := fin.closed():
        return None, err
    if thief == victim:
        return None, "Сам себя не ограбишь 🙂"
    if await db.is_banned(thief):
        return None, "Аккаунт заблокирован."
    if (await get_side(thief)) != GRINCH:
        return None, "Грабить может только фракция Гринча."
    if (await get_side(victim)) != SANTA:
        return None, "Грабить можно только тех, кто за Санту."
    day0 = datetime.combine(_today(), datetime.min.time(), tzinfo=MSK)
    if (await db.pool().fetchval("SELECT count(*) FROM rb_ny_heist WHERE victim=$1 "
                                 "AND created_at>=$2", victim, day0) or 0) >= HEIST_PER_VICTIM:
        return None, "Этого Санту сегодня уже обчистили сполна. Найди другого."
    if await active_heist_on(victim):
        return None, "На эту жертву уже идёт налёт — подожди."
    vg = await gifts(victim)
    if vg < HEIST_MIN_VICTIM:
        return None, "У жертвы почти нет подарков — грабить нечего."
    amount = min(max(1, vg * HEIST_PCT // 100), HEIST_CAP)
    dl = datetime.now(timezone.utc) + timedelta(minutes=HEIST_WINDOW_MIN)
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            ok = await conn.fetchval(
                "INSERT INTO rb_ny_heist_cd (tg_id, last_day, cnt) VALUES ($1,$2,1) "
                "ON CONFLICT (tg_id) DO UPDATE SET "
                "cnt = CASE WHEN rb_ny_heist_cd.last_day < $2 THEN 1 "
                "           ELSE rb_ny_heist_cd.cnt + 1 END, "
                "last_day = $2 "
                "WHERE rb_ny_heist_cd.last_day < $2 OR rb_ny_heist_cd.cnt < $3 "
                "RETURNING 1", thief, _today(),
                10**6 if thief in UNLIMITED_SPIN_IDS else HEIST_PER_DAY)
            if not ok:
                return None, (f"На сегодня налёты кончились ({HEIST_PER_DAY}/день). "
                              f"Ещё — после 00:00 по МСК.")
            hid = await conn.fetchval(
                "INSERT INTO rb_ny_heist (thief, victim, amount, chat_id, deadline) "
                "VALUES ($1,$2,$3,$4,$5) RETURNING id", thief, victim, amount, chat_id, dl)
            m = await conn.fetchrow("SELECT * FROM rb_ny_heist WHERE id=$1", hid)
    return dict(m), ""


async def defend_heist(victim: int) -> tuple[dict | None, str]:
    """Санта отбивает налёт: вручает Гринчу подарки и получает столько же сам."""
    from services import ny_final as fin
    if err := fin.closed():
        return None, err
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            r = await conn.fetchrow(
                "SELECT * FROM rb_ny_heist WHERE victim=$1 AND status='active' AND deadline>now() "
                "FOR UPDATE", victim)
            if not r:
                return None, "Тебя сейчас никто не грабит."
            await conn.execute(
                "UPDATE rb_ny_heist SET status='defended', finished_at=now() WHERE id=$1", r["id"])
            await db.apply(conn, victim, GIFT, int(r["amount"]), "ny_heist_defend",
                           f"ny_hd:{r['id']}")
            await db.apply(conn, r["thief"], GIFT, int(r["amount"]), "ny_heist_shame",
                           f"ny_hs:{r['id']}")
    return dict(r), ""


async def expire_heists() -> list[dict]:
    """Истёкшие налёты -> успех: 🧦 жертвы сгорают, вор и жертва получают столько же 🩶.
    Налёты, чьё окно кончается уже после полуночи финала, сюда не попадают."""
    from services import ny_final as fin
    out = []
    try:
        rows = await db.pool().fetch(
            "SELECT * FROM rb_ny_heist WHERE status='active' AND deadline<now() "
            "AND deadline<=$1", fin.FINAL_AT)
    except asyncpg.UndefinedTableError:
        return out
    for r in rows:
        try:
            async with db.pool().acquire() as conn:
                async with conn.transaction():
                    lock = await conn.fetchrow(
                        "SELECT * FROM rb_ny_heist WHERE id=$1 AND status='active' FOR UPDATE",
                        r["id"])
                    if not lock:
                        continue
                    vg = await conn.fetchval(
                        "SELECT amount FROM rb_balances WHERE tg_id=$1 AND currency='gifts' "
                        "FOR UPDATE",
                        r["victim"]) or 0
                    take = max(0, min(int(r["amount"]), int(vg)))
                    status = "success" if take > 0 else "defended"
                    if take > 0:
                        await db.apply(conn, r["victim"], GIFT, -take, "ny_heist_loss",
                                       f"ny_hl:{r['id']}")
                        await db.apply(conn, r["thief"], COAL, take, "ny_heist_win",
                                       f"ny_hw:{r['id']}")
                        await db.apply(conn, r["victim"], COAL, take, "ny_heist_ash",
                                       f"ny_ha:{r['id']}")
                    await conn.execute(
                        "UPDATE rb_ny_heist SET status=$2, finished_at=now() WHERE id=$1",
                        r["id"], status)
            m = dict(r)
            m["taken"] = take
            m["status"] = status
            if take > 0:
                await _bump(r["thief"], "ny_heists_done")
                await _bump_coal_total(r["thief"])
            out.append(m)
        except Exception as e:
            log.warning("ny expire_heists %s: %s", r["id"], e)
    return out


# ---------------- выключение ивента ----------------
_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rb_ny_advent (
    tg_id BIGINT PRIMARY KEY, last_day DATE NOT NULL,
    streak INT NOT NULL DEFAULT 0, total_opened INT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS rb_ny_gift_cd (tg_id BIGINT PRIMARY KEY, last_day DATE NOT NULL);
CREATE TABLE IF NOT EXISTS rb_ny_give_cd (tg_id BIGINT PRIMARY KEY, last_day DATE NOT NULL);
CREATE TABLE IF NOT EXISTS rb_ny_faction (
    tg_id BIGINT PRIMARY KEY, side TEXT NOT NULL,
    joined_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS rb_ny_heist_cd (tg_id BIGINT PRIMARY KEY, last_day DATE NOT NULL, cnt INTEGER NOT NULL DEFAULT 0);
ALTER TABLE rb_ny_heist_cd ADD COLUMN IF NOT EXISTS cnt INTEGER NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS rb_ny_heist (
    id BIGSERIAL PRIMARY KEY, thief BIGINT NOT NULL, victim BIGINT NOT NULL,
    amount BIGINT NOT NULL, chat_id BIGINT, status TEXT NOT NULL DEFAULT 'active',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), deadline TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS rb_ny_raid (
    tg_id BIGINT PRIMARY KEY, cnt INT NOT NULL DEFAULT 0, last_at TIMESTAMPTZ NOT NULL);
CREATE TABLE IF NOT EXISTS rb_ny_chats (chat_id BIGINT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS rb_ny_sent (key TEXT PRIMARY KEY, at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS rb_ny_final (
    tg_id BIGINT PRIMARY KEY, side TEXT NOT NULL, score BIGINT NOT NULL,
    won BOOLEAN NOT NULL, prize BIGINT NOT NULL);
CREATE INDEX IF NOT EXISTS rb_ny_heist_active_idx ON rb_ny_heist (status) WHERE status='active';
CREATE INDEX IF NOT EXISTS rb_ny_heist_victim_idx ON rb_ny_heist (victim) WHERE status='active';
"""

_ACH_SQL = """
INSERT INTO rb_achievements (code, title, description, hidden, is_event, trigger_type,
    trigger_target, progress_style, rewards) VALUES
 ('ny_first_gift', 'Первый подарок', 'Открыть первый новогодний подарок', FALSE, TRUE,
  'ny_gifts_opened', 1, 'fraction',
  '[{"type":"title","title_name":"Открывашка подарков"}]'::jsonb),
 ('ny_advent_full', 'Марафонец адвента', 'Открыть 24 дня адвент-календаря', FALSE, TRUE,
  'ny_advent_days', 24, 'fraction',
  '[{"type":"title","title_name":"Дух Рождества"}]'::jsonb),
 ('ny_coal_king', 'Король Углей', 'Накопить 100 углей', FALSE, TRUE,
  'ny_coals_total', 100, 'fraction',
  '[{"type":"title","title_name":"Король Углей"}]'::jsonb),
 ('ny_grinch_heists', 'Гринч-налётчик', 'Успешно ограбить 10 раз', FALSE, TRUE,
  'ny_heists_done', 10, 'fraction',
  '[{"type":"title","title_name":"Главный Гринч"}]'::jsonb)
ON CONFLICT (code) DO NOTHING;
"""


async def _ensure_enum() -> None:
    """Долить валюты ивента в enum rb_currency (колонка rb_balances.currency).
    ADD VALUE нельзя внутри транзакции — поэтому по одному стейтменту в autocommit.
    Без этого любые операции с gifts/coals падают InvalidTextRepresentationError."""
    for v in (GIFT, COAL):
        try:
            await db.pool().execute(
                f"ALTER TYPE rb_currency ADD VALUE IF NOT EXISTS '{v}'")
        except Exception as e:
            log.warning("ny ensure_enum %s: %s", v, e)


async def ensure_schema() -> None:
    """Идемпотентно создать таблицы и ивент-достижения Нового года при старте.
    Чтобы ивент работал без ручного наката setup.sql. Безопасно звать каждый запуск."""
    try:
        await _ensure_enum()
        await db.pool().execute(_SCHEMA_SQL)
        try:
            await db.pool().execute(_ACH_SQL)   # зависит от столбца is_event (есть с v242)
        except Exception as e:
            log.warning("ny ensure_schema achievements: %s", e)
        log.info("newyear: схема ивента проверена/создана")
    except Exception as e:
        log.warning("ny ensure_schema: %s", e)


async def cleanup_all() -> None:
    """Завершить висящие налёты при выключенном ивенте (деньги не трогаем)."""
    try:
        await db.pool().execute(
            "UPDATE rb_ny_heist SET status='cancelled', finished_at=now() WHERE status='active'")
    except asyncpg.UndefinedTableError:
        pass
    except Exception as e:
        log.warning("ny cleanup_all: %s", e)
