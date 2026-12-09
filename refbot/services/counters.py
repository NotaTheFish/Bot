"""
Счётчики событий — фундамент достижений. Каждое действие в боте инкрементит
счётчик игрока; достижения читают их и проверяют пороги.

Два вида:
  - накопительные: bump(uid, type, delta) — прибавляет (сыграл, вывел, потратил)
  - пиковые: bump_max(uid, type, value) — хранит МАКСИМУМ (крупнейший баланс/выигрыш за раз)

После изменения счётчика вызывается проверка достижений (achievements.check).
"""
import db

# ---- каталог типов счётчиков (документация; не обязательно все использовать) ----
# Валюты
C_EARNED_MUSH = "earned_mush"        # всего заработано грибов
C_EARNED_COIN = "earned_coin"
C_SPENT_MUSH = "spent_mush"          # всего потрачено
C_SPENT_COIN = "spent_coin"
C_SPENT_SHIM = "spent_shim"
C_MAX_MUSH = "max_mush"              # пиковый баланс грибов (за раз)
C_MAX_COIN = "max_coin"
C_MAX_SHIM = "max_shim"
# Вывод
C_WD_COUNT = "wd_count"              # выводов всего
C_WD_TOTAL = "wd_total"             # выведено суммарно
C_WD_MAX = "max_wd"                 # крупнейший вывод
# Казино
C_CASINO_PLAYED = "casino_played"           # сыграно всего (казино)
C_CASINO_WON = "casino_won"                 # выиграно раз
C_CASE_PLAYED = "case_played"
C_WHEEL_PLAYED = "wheel_played"
C_MINES_PLAYED = "mines_played"
# победы/проигрыши по каждой игре (по количеству раз)
C_CASE_WON = "case_won"
C_CASE_LOST = "case_lost"
C_WHEEL_WON = "wheel_won"
C_WHEEL_LOST = "wheel_lost"
C_MINES_WON = "mines_won"
C_MINES_LOST = "mines_lost"
C_JACKPOT = "jackpot"                       # джекпотов поймано
C_MAX_WIN = "max_win"                       # крупнейший выигрыш за раз
C_CASINO_LOST = "casino_lost"               # ПРОИГРАНО всего (в грибах-эквиваленте)
C_MAX_LOSS = "max_loss"                     # крупнейший проигрыш за раз (грибы-экв.)
# Спин-рулетка (!шайн / ежедневка)
C_SPIN_COUNT = "spin_count"
C_SPIN_WON_TOTAL = "spin_won_total"
C_SPIN_MAX = "max_spin_win"
# PvP
C_PVP_PLAYED = "pvp_played"
C_PVP_WON = "pvp_won"
C_TTT_WON = "ttt_won"
C_RPS_WON = "rps_won"
C_NAVY_WON = "navy_won"
C_QUIZ_WON = "quiz_won"
# Конкурсы / розыгрыши
C_CONTEST_WON = "contest_won"
C_GIVEAWAY_WON = "giveaway_won"
C_GIVEAWAY_JOINED = "giveaway_joined"
# Промо / рефералы
C_PROMO_ENTERED = "promo_entered"
C_PROMO_SECRET = "promo_secret"              # активировано СЕКРЕТНЫХ промокодов
C_REFERRALS = "referrals"
# Магазин / бонусы
C_SHOP_BOUGHT = "shop_bought"
C_SHOP_SPENT = "shop_spent"
C_LUCK_USED = "luck_used"
# воровство: удачи/неудачи в краже и защите
C_STEAL_WIN = "steal_win"              # удачных краж
C_STEAL_WIN_MAX = "steal_win_max"      # макс украдено за раз
C_STEAL_WIN_STREAK = "steal_win_streak"    # удачных краж подряд (текущий стрик)
C_STEAL_LOSS = "steal_loss"            # неудачных краж (отбили)
C_STEAL_LOSS_MAX = "steal_loss_max"    # макс потеряно при неудаче за раз
C_STEAL_LOSS_STREAK = "steal_loss_streak"
C_DEF_WIN = "def_win"                  # удачных защит (отбил атаку)
C_DEF_WIN_MAX = "def_win_max"          # макс компенсация при защите
C_DEF_WIN_STREAK = "def_win_streak"
C_DEF_LOSS = "def_loss"                # неудачных защит (обокрали)
C_DEF_LOSS_MAX = "def_loss_max"        # макс потеряно при неудачной защите
C_DEF_LOSS_STREAK = "def_loss_streak"
# стрики казино/pvp (победы/джекпоты подряд)
C_CASINO_WIN_STREAK = "casino_win_streak"
C_JACKPOT_STREAK = "jackpot_streak"
C_PVP_WIN_STREAK = "pvp_win_streak"
# Мета
C_TITLES = "titles"
C_ACH_DONE = "ach_done"
C_ALL_CURSES = "all_curses"          # собрать все проклятия одновременно (разом)
# Новогодний ивент
C_NY_GIFTS_OPENED = "ny_gifts_opened"   # открыто новогодних подарков (!подарок)
C_NY_ADVENT_DAYS = "ny_advent_days"     # дней открыто в адвент-календаре
C_NY_COALS_TOTAL = "ny_coals_total"     # всего углей накоплено (пик)
C_NY_HEISTS_DONE = "ny_heists_done"     # успешных грабежей Гринча


async def bump(uid: int, counter_type: str, delta: int = 1) -> int:
    """Прибавить к накопительному счётчику. Возвращает новое значение."""
    val = await db.pool().fetchval(
        "INSERT INTO rb_counters (tg_id, counter_type, value, updated_at) "
        "VALUES ($1,$2,$3, now()) "
        "ON CONFLICT (tg_id, counter_type) DO UPDATE "
        "SET value = rb_counters.value + $3, updated_at = now() "
        "RETURNING value", uid, counter_type, delta)
    from services import achievements
    await achievements.check(uid, counter_type, val)
    return val


async def bump_max(uid: int, counter_type: str, value: int) -> int:
    """Обновить пиковый счётчик (хранит максимум). Возвращает текущий максимум."""
    val = await db.pool().fetchval(
        "INSERT INTO rb_counters (tg_id, counter_type, value, updated_at) "
        "VALUES ($1,$2,$3, now()) "
        "ON CONFLICT (tg_id, counter_type) DO UPDATE "
        "SET value = GREATEST(rb_counters.value, $3), updated_at = now() "
        "RETURNING value", uid, counter_type, value)
    from services import achievements
    await achievements.check(uid, counter_type, val)
    return val


async def get(uid: int, counter_type: str) -> int:
    return await db.pool().fetchval(
        "SELECT value FROM rb_counters WHERE tg_id=$1 AND counter_type=$2",
        uid, counter_type) or 0


async def get_all(uid: int) -> dict:
    rows = await db.pool().fetch(
        "SELECT counter_type, value FROM rb_counters WHERE tg_id=$1", uid)
    return {r["counter_type"]: r["value"] for r in rows}


async def casino_event(uid: int, game: str, won: int, is_jackpot: bool = False,
                       bet: int = 0, currency: str = "mushrooms", mult: float | None = None):
    """Единая фиксация казино-события. Классификация по МНОЖИТЕЛЮ (mult):
       mult > 1 — выигрыш, mult < 1 — проигрыш, mult == 1 — ничья (не считается).
    Если mult не передан — определяем по won/bet. Проигрыш в грибах-экв. для достижений."""
    try:
        await bump(uid, C_CASINO_PLAYED)
        pgame = {"case": C_CASE_PLAYED, "wheel": C_WHEEL_PLAYED, "mines": C_MINES_PLAYED}.get(game)
        if pgame:
            await bump(uid, pgame)
        # определить исход по множителю
        if mult is None:
            mult = (won / bet) if bet else (2.0 if won > 0 else 0.0)
        is_win = mult > 1.0
        is_loss = mult < 1.0   # включая 0 (полный проигрыш) и частичный возврат (<ставки)
        # ничья (mult == 1) — ничего не считаем

        won_c = {"case": C_CASE_WON, "wheel": C_WHEEL_WON, "mines": C_MINES_WON}.get(game)
        lost_c = {"case": C_CASE_LOST, "wheel": C_WHEEL_LOST, "mines": C_MINES_LOST}.get(game)

        if is_win:
            await bump(uid, C_CASINO_WON)
            await bump_max(uid, C_MAX_WIN, int(won))
            if won_c:
                await bump(uid, won_c)
            await streak(uid, C_CASINO_WIN_STREAK)
        elif is_loss:
            if lost_c:
                await bump(uid, lost_c)
            await streak_reset(uid, C_CASINO_WIN_STREAK)
        if is_jackpot:
            await bump(uid, C_JACKPOT)
            await streak(uid, C_JACKPOT_STREAK)
        elif bet:
            # была игра, но без джекпота — стрик джекпотов рвётся
            await streak_reset(uid, C_JACKPOT_STREAK)
        # проигрыш: сколько игрок потерял на этой игре (ставка минус возврат)
        if bet:
            loss = bet - won
            if loss > 0:
                from config import COIN_RATE
                loss_mush = loss // COIN_RATE if currency == "coins" else loss
                if loss_mush > 0:
                    await bump(uid, C_CASINO_LOST, int(loss_mush))
                    await bump_max(uid, C_MAX_LOSS, int(loss_mush))
    except Exception:
        pass


# человекочитаемые названия триггеров (для админки достижений)
TRIGGER_LABELS = {
    "secret_word": "🔑 Секретное слово (ввод в ЛС)",
    C_EARNED_MUSH: "Заработано грибов (всего)",
    C_EARNED_COIN: "Заработано коинов (всего)",
    C_SPENT_MUSH: "Потрачено грибов (всего)",
    C_SPENT_COIN: "Потрачено коинов (всего)",
    C_SPENT_SHIM: "Потрачено шимкоинов (всего)",
    C_MAX_MUSH: "Пиковый баланс грибов (за раз)",
    C_MAX_COIN: "Пиковый баланс коинов (за раз)",
    C_MAX_SHIM: "Пиковый баланс шимкоинов (за раз)",
    C_WD_COUNT: "Выводов (количество)",
    C_WD_TOTAL: "Выведено (суммарно)",
    C_WD_MAX: "Крупнейший вывод (за раз)",
    C_CASINO_PLAYED: "Сыграно в казино (всего)",
    C_CASINO_WON: "Побед в казино",
    C_CASE_PLAYED: "Открыто кейсов",
    C_CASE_WON: "Побед в кейсах",
    C_CASE_LOST: "Проигрышей в кейсах",
    C_WHEEL_WON: "Побед в рулетке",
    C_WHEEL_LOST: "Проигрышей в рулетке",
    C_MINES_WON: "Побед в картах",
    C_MINES_LOST: "Проигрышей в картах",
    C_WHEEL_PLAYED: "Прокруток колеса",
    C_MINES_PLAYED: "Сыграно в мины",
    C_JACKPOT: "Джекпотов поймано",
    C_MAX_WIN: "Крупнейший выигрыш в казино (за раз)",
    C_CASINO_LOST: "Проиграно в казино всего (в грибах)",
    C_MAX_LOSS: "Крупнейший проигрыш за раз (в грибах)",
    C_SPIN_COUNT: "Прокруток ежедневки",
    C_SPIN_WON_TOTAL: "Выиграно в ежедневке (всего)",
    C_SPIN_MAX: "Крупнейший выигрыш в ежедневке (за раз)",
    C_PVP_PLAYED: "Сыграно PvP (всего)",
    C_PVP_WON: "Побед в PvP",
    C_TTT_WON: "Побед в крестики-нолики",
    C_RPS_WON: "Побед в камень-ножницы-бумага",
    C_NAVY_WON: "Побед в морском бою",
    C_QUIZ_WON: "Побед в викторине",
    C_CONTEST_WON: "Побед в еженедельном конкурсе",
    C_GIVEAWAY_WON: "Побед в розыгрышах",
    C_GIVEAWAY_JOINED: "Участий в розыгрышах",
    C_PROMO_ENTERED: "Промокодов введено",
    C_PROMO_SECRET: "Секретных промокодов введено",
    C_REFERRALS: "Приглашено друзей",
    C_SHOP_BOUGHT: "Покупок в магазине",
    C_SHOP_SPENT: "Потрачено в магазине",
    C_LUCK_USED: "Активаций удачи",
    C_STEAL_WIN: "Удачных краж",
    C_STEAL_WIN_MAX: "Украдено за раз (макс)",
    C_STEAL_WIN_STREAK: "Удачных краж подряд",
    C_STEAL_LOSS: "Неудачных краж",
    C_STEAL_LOSS_MAX: "Потеряно при краже за раз (макс)",
    C_STEAL_LOSS_STREAK: "Неудачных краж подряд",
    C_DEF_WIN: "Удачных защит",
    C_DEF_WIN_MAX: "Компенсация за защиту (макс)",
    C_DEF_WIN_STREAK: "Удачных защит подряд",
    C_DEF_LOSS: "Неудачных защит",
    C_DEF_LOSS_MAX: "Потеряно при защите за раз (макс)",
    C_DEF_LOSS_STREAK: "Неудачных защит подряд",
    C_CASINO_WIN_STREAK: "Побед в казино подряд",
    C_JACKPOT_STREAK: "Джекпотов подряд",
    C_PVP_WIN_STREAK: "Побед в PvP подряд",
    C_TITLES: "Получено титулов",
    C_ACH_DONE: "Выполнено достижений",
    C_ALL_CURSES: "🔮 Собрать все проклятия разом",
    C_NY_GIFTS_OPENED: "🎁 Открыть новогодних подарков",
    C_NY_ADVENT_DAYS: "🎄 Дней адвент-календаря",
    C_NY_COALS_TOTAL: "⚫ Накопить углей",
    C_NY_HEISTS_DONE: "😈 Успешных грабежей Гринча",
}


async def sync_peak_balances(uid: int):
    """Обновить пиковые счётчики баланса (max_*) из текущих балансов.
    Вызывать после начислений и при открытии достижений.
    ВАЖНО: шимкоины в БД хранятся в ЦЕНТАХ (×100) — пиковый счётчик пишем в
    ЦЕЛЫХ шимкоинах (делим на 100), чтобы порог достижения задавался как «666 ШК»."""
    try:
        b = await db.balances(uid)
        await bump_max(uid, C_MAX_MUSH, int(b.get("mushrooms", 0)))
        await bump_max(uid, C_MAX_COIN, int(b.get("coins", 0)))
        await bump_max(uid, C_MAX_SHIM, int(b.get("shimcoins", 0)) // 100)
    except Exception:
        pass


async def streak(uid: int, inc_type: str):
    """Инкремент стрик-счётчика (растёт при успехе подряд)."""
    return await bump(uid, inc_type)


async def streak_reset(uid: int, stype: str):
    """Сбросить стрик в 0 (при неудаче/промахе)."""
    try:
        await db.pool().execute(
            "INSERT INTO rb_counters (tg_id, counter_type, value, updated_at) "
            "VALUES ($1,$2,0, now()) ON CONFLICT (tg_id, counter_type) DO UPDATE SET value=0",
            uid, stype)
    except Exception:
        pass


# какие триггеры имеют «подряд»-версию: обычный -> стрик-счётчик
STREAK_VARIANTS = {
    C_JACKPOT: C_JACKPOT_STREAK,
    C_CASINO_WON: C_CASINO_WIN_STREAK,
    C_PVP_WON: C_PVP_WIN_STREAK,
    C_STEAL_WIN: C_STEAL_WIN_STREAK,
    C_STEAL_LOSS: C_STEAL_LOSS_STREAK,
    C_DEF_WIN: C_DEF_WIN_STREAK,
    C_DEF_LOSS: C_DEF_LOSS_STREAK,
}
