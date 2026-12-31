"""
Новогодний ивент «Санта против Гринча» — команды, хаб, магазины, воркер.

Команды (группа):
  !нг / !ёлка / !ивент   — хаб ивента
  !адвент                — открыть окошко адвент-календаря (раз в сутки)
  !подарок               — мешок Санды раз в сутки (подарки или угли)
  !санта / !гринч        — выбрать фракцию (в финале можно только уйти к Гринчу)
  !спасти / !сорвать     — вылазка раз в час: главный источник 🧦 и 🩶 в финале
  !гринч (реплай/@ник)   — грабёж Гринча: увести 🧦 у жертвы (без адресата — вступить к Гринчу)
  !подарок (реплай/@ник) — подарить 🧦 другому (без адресата — открыть свой, лимиты раздельные)
  !спугнуть              — отбить налёт на себя
  !подарки / !угли       — баланс валют ивента
  !рейтинг               — лидерборды и сила фракций

Голос Санты/Гринча (ElevenLabs) отправляется в джекпотах и успешном грабеже.
"""
import contextlib
import logging
import os

from aiogram import F, Router
from aiogram.types import CallbackQuery, FSInputFile, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder

import db
from services import ui, profile, newyear as ny, ny_final as fin
from services.ui import btn

router = Router()
log = logging.getLogger("refbot")
_GROUP = {"group", "supergroup"}


def _first(words):
    return (lambda t: bool(t) and t.lower().split()[0] in words)


async def _send_voice(bot, chat_id: int, which: str, caption: str = "") -> None:
    """Отправить голос Санты/Гринча, если файл есть. Нет файла — молча пропустить.
    Отправляем как audio (mp3-совместимо); голосовой бабл требует ogg/opus."""
    if not await ny.voice_enabled():
        return
    from config import NY_VOICE_SANTA, NY_VOICE_GRINCH
    path = NY_VOICE_SANTA if which == "santa" else NY_VOICE_GRINCH
    title = "🧝 Санта" if which == "santa" else "🥀 Гринч"
    with contextlib.suppress(Exception):
        if path and os.path.exists(path):
            await bot.send_audio(chat_id, FSInputFile(path), title=title,
                                 performer="Shine's Casino", caption=caption or None,
                                 parse_mode="HTML")


async def _target(msg: Message):
    if msg.reply_to_message and msg.reply_to_message.from_user:
        u = msg.reply_to_message.from_user
        return None if u.is_bot else u.id
    for w in (msg.text or "").split()[1:]:
        w = w.strip().lstrip("@")
        if not w:
            continue
        uid = await db.resolve_username(w.lower())
        if not uid and w.isdigit():
            uid = int(w)
        if uid:
            return uid
    return None


# ---------------- шкала и вклад ----------------
def _bar(tot: dict) -> str:
    """Шкала битвы: доля Санты против доли Гринча."""
    s_, g_ = tot[ny.SANTA], tot[ny.GRINCH]
    pct = round(100 * s_ / (s_ + g_)) if s_ + g_ else 50
    n = max(0, min(10, round(pct / 10)))
    return f"🧝 {pct}% {ny.E_GIFT * n}{ny.E_COAL * (10 - n)} {100 - pct}% 🥀"


def _score_line(tot: dict) -> str:
    return (f"🧝 Санта: <b>{ny.fmt(tot[ny.SANTA])}</b> {ny.E_GIFT}\n"
            f"🥀 Гринч: <b>{ny.fmt(tot[ny.GRINCH])}</b> {ny.E_COAL}")


def _left() -> str:
    m = max(0, int((fin.FINAL_AT - ny._now_msk()).total_seconds() // 60))
    d, h, m = m // 1440, m % 1440 // 60, m % 60
    return (f"{d} д {h} ч" if d else f"{h} ч {m} мин")


async def _my_line(uid: int, side: str | None) -> str:
    """Личный вклад, место среди своих и прогноз приза."""
    if not side:
        return "Фракция не выбрана. Набор открыт только к Гринчу: <code>!гринч</code>"
    st = await fin.standings()
    mine = [r for r in st if r["side"] == side]
    me = next(((i, r) for i, r in enumerate(mine, 1) if r["tg_id"] == uid), None)
    if not me:
        return "Ты вступил к Санте после 20.12, поэтому играешь без приза."
    i, r = me
    e = ny.E_COAL if side == ny.GRINCH else ny.E_GIFT
    line = f"Твой вклад: <b>{ny.fmt(r['score'])}</b> {e}, место среди своих: <b>{i}</b>"
    if r["admin"]:
        return line + "\nТы админ: силы фракции добавляешь, приз не получаешь."
    need = []
    if r["score"] < fin.MIN_SCORE:
        need.append(f"{fin.MIN_SCORE - r['score']} {e}")
    if r["raids"] < fin.MIN_RAIDS:
        need.append(f"{fin.MIN_RAIDS - r['raids']} выл.")
    if need:
        return line + "\nДо приза не хватает: " + ", ".join(need)
    res = fin.outcome(st, await fin.bonus())
    if side == ny.GRINCH and res["win"] == ny.GRINCH:
        return line + (f"\nГринч клянётся, что поделится {ny.fmt(fin.PRIZE_WIN)} 🍄. "
                       "Честное гринчевское!")
    prize = res["prizes"].get(uid, 0)
    return line + f"\nЕсли закончить сейчас, получишь: <b>{ny.fmt(prize)}</b> 🍄"


# ---------------- хаб ----------------
async def _hub(uid: int):
    g, c = await ny.gifts(uid), await ny.coals(uid)
    side = await ny.get_side(uid)
    side_txt = {"santa": "🧝 Санта", "grinch": "🥀 Гринч"}.get(side, "не выбрана")
    head = (f"⛄ <b>Новый год: Санта против Гринча</b>\n\n"
            f"{ny.E_GIFT} Подарки: <b>{ny.fmt(g)}</b>\n"
            f"{ny.E_COAL} Угли: <b>{ny.fmt(c)}</b>\n"
            f"Фракция: <b>{side_txt}</b>\n\n")
    kb = InlineKeyboardBuilder()
    if fin.closed():
        text = head + "Битва окончена! Остатки можно потратить в магазинах."
        await btn(kb, "🏆 Итоги битвы", "ny_rating")
        await btn(kb, "🧦 Мешки-кейсы", "ny_sacks")
        await btn(kb, "🛷 Магазин Санты", "ny_shop:santa")
        await btn(kb, "🪓 Магазин Гринча", "ny_shop:grinch")
        await btn(kb, "Назад", "menu", "back")
        kb.adjust(1, 1, 2, 1)
        return text, kb.as_markup()
    tot = fin.totals(await fin.standings(), await fin.bonus())
    text = (head + f"{_bar(tot)}\n{await _my_line(uid, side)}\n\n"
            f"До полуночи по МСК: <b>{_left()}</b>. "
            f"На кону <b>{ny.fmt(fin.PRIZE_WIN)}</b> 🍄.")
    raid = "🎇 Сорвать Новый год" if side == ny.GRINCH else "🎇 Спасти Новый год"
    await btn(kb, raid, "ny_raid")
    await btn(kb, "⛄ Адвент-календарь", "ny_advent")
    await btn(kb, "🧝 Мешок (!подарок)", "ny_gift")
    await btn(kb, "🧦 Мешки-кейсы", "ny_sacks")
    await btn(kb, "🛷 Магазин Санты", "ny_shop:santa")
    await btn(kb, "🪓 Магазин Гринча", "ny_shop:grinch")
    await btn(kb, "⚔️ Фракции", "ny_faction")
    await btn(kb, "🏆 Рейтинг", "ny_rating")
    await btn(kb, "Назад", "menu", "back")
    kb.adjust(1, 2, 1, 2, 2, 1)
    return text, kb.as_markup()


@router.message(F.chat.type.in_(_GROUP),
                F.text.func(_first({"!нг", "!ёлка", "!елка", "!ивент", "/нг"})))
async def cmd_hub(msg: Message):
    await db.upsert_user(msg.from_user.id, msg.from_user.username, msg.from_user.first_name)
    await fin.remember_chat(msg.chat.id)
    text, kb = await _hub(msg.from_user.id)
    await ui.send(msg.bot, msg.chat.id, text, reply_markup=kb)


@router.callback_query(F.data == "ny_open")
async def cb_hub(c: CallbackQuery):
    text, kb = await _hub(c.from_user.id)
    await ui.edit(c.message, text, reply_markup=kb)
    await c.answer()


# ---------------- адвент ----------------
async def _do_advent(bot, chat_id: int, uid: int, reply_msg=None):
    info, err = await ny.advent_open(uid)
    if err:
        if reply_msg:
            return await ui.reply(reply_msg, f"⛄ {err}")
        return await ui.send(bot, chat_id, f"⛄ {err}")
    rew = info["reward"]
    parts = []
    if rew.get(ny.GIFT):
        parts.append(f"{ny.E_GIFT} +{ny.fmt(rew[ny.GIFT])} подарков")
    if rew.get("coins"):
        parts.append(f"🪙 +{ny.fmt(rew['coins'])} коинов")
    if rew.get(ny.COAL):
        parts.append(f"{ny.E_COAL} +{rew[ny.COAL]} углей")
    head = "🎇 <b>ДЖЕКПОТ АДВЕНТА!</b>\n\n" if info["jackpot"] else "⛄ <b>Окошко адвента открыто!</b>\n\n"
    text = (head + "\n".join(parts) +
            f"\n\n🔥 Стрик: <b>{info['streak']}</b> дн.  ·  всего открыто: {info['total']}")
    await ui.send(bot, chat_id, text)
    if info["jackpot"]:
        await _send_voice(bot, chat_id, "santa", "🧝 Хо-хо-хо!")


@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!адвент", "/адвент"})))
async def cmd_advent(msg: Message):
    await db.upsert_user(msg.from_user.id, msg.from_user.username, msg.from_user.first_name)
    await _do_advent(msg.bot, msg.chat.id, msg.from_user.id, reply_msg=msg)


@router.callback_query(F.data == "ny_advent")
async def cb_advent(c: CallbackQuery):
    await _do_advent(c.bot, c.message.chat.id, c.from_user.id)
    await c.answer()


# ---------------- !подарок ----------------
async def _do_gift(bot, chat_id: int, uid: int, reply_msg=None):
    res, err = await ny.gift_open(uid)
    if err:
        if reply_msg:
            return await ui.reply(reply_msg, f"🧝 {err}")
        return await ui.send(bot, chat_id, f"🧝 {err}")
    name = await profile.display_name(uid)
    e = ny.E_COAL if res["kind"] == ny.COAL else ny.E_GIFT
    if res.get("jackpot"):
        text = (f"🎇 <b>ДЖЕКПОТ!</b>\n\n{name} урвал <b>{ny.fmt(res['amount'])}</b> "
                f"{e} из мешка!")
    elif res["kind"] == ny.COAL:
        text = (f"{e} <b>Угли!</b>\n\n{name} вытряхнул из мешка "
                f"<b>{ny.fmt(res['amount'])}</b> углей. Гринч доволен 🥀")
    else:
        text = (f"{e} <b>Подарок!</b>\n\n{name} получил "
                f"<b>{ny.fmt(res['amount'])}</b> подарков.")
    await ui.send(bot, chat_id, text)
    if res.get("jackpot"):
        await _send_voice(bot, chat_id, "santa", "🧝 Хо-хо-хо!")


async def _do_give(msg: Message, target: int):
    res, err = await ny.give_gift(msg.from_user.id, target)
    if err:
        return await ui.reply(msg, f"🧝 {err}")
    giver = await profile.display_name(msg.from_user.id)
    rec = await profile.display_name(target)
    await ui.send(msg.bot, msg.chat.id,
        f"🧝 <b>Подарок другу!</b>\n\n{giver} подарил {rec} "
        f"<b>{ny.fmt(res['amount'])}</b> {ny.E_GIFT} — и Санта вернул столько же "
        f"самому {giver}. Доброта возвращается!"
        + (f"\n\nСердце Гринча растаяло: сгорело {ny.fmt(res['burned'])} {ny.E_COAL}"
           if res["burned"] else ""))


@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!подарок", "/подарок"})))
async def cmd_gift(msg: Message):
    await db.upsert_user(msg.from_user.id, msg.from_user.username, msg.from_user.first_name)
    target = await _target(msg)           # с адресатом — дарим, без — открываем свой
    if target:
        await _do_give(msg, target)
    else:
        await _do_gift(msg.bot, msg.chat.id, msg.from_user.id, reply_msg=msg)


@router.callback_query(F.data == "ny_gift")
async def cb_gift(c: CallbackQuery):
    await _do_gift(c.bot, c.message.chat.id, c.from_user.id)
    await c.answer()


# ---------------- фракции ----------------
async def _ask_defect(bot, chat_id: int, uid: int) -> None:
    """Уход от Санты необратим, поэтому сперва переспрашиваем."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🥀 Предать Санту", f"ny_defect:{uid}")
    await ui.send(bot, chat_id,
        f"🥀 {await profile.display_name(uid)}, Гринч протягивает тебе лапу.\n\n"
        f"Твои {ny.E_GIFT} перестанут помогать Санте, вклад у Гринча начнётся с твоих "
        f"{ny.E_COAL}. <b>Вернуться будет нельзя.</b>\n\n"
        f"Он обещает своим {ny.fmt(fin.PRIZE_WIN)} 🍄. Верить Гринчу или нет, решай сам.",
        reply_markup=kb.as_markup())


@router.callback_query(F.data.startswith("ny_defect:"))
async def cb_defect(c: CallbackQuery):
    if c.data.split(":")[1] != str(c.from_user.id):
        return await c.answer("Это предложение не тебе.", show_alert=True)
    err = await _join(c.bot, c.message.chat.id, c.from_user.id, ny.GRINCH, sure=True)
    if err:
        return await c.answer(f"⚠️ {err}", show_alert=True)
    await c.answer("Теперь ты с Гринчем!")
    with contextlib.suppress(Exception):
        await c.message.edit_reply_markup(reply_markup=None)


async def _join(bot, chat_id: int, uid: int, side: str, reply_msg=None, sure=False) -> str:
    """Вступить и объявить. Возвращает текст отказа или пустую строку."""
    traitor = side == ny.GRINCH and (await ny.get_side(uid)) == ny.SANTA
    if traitor and not sure and not fin.closed():
        await _ask_defect(bot, chat_id, uid)
        return ""
    err = await ny.join_side(uid, side)
    if err:
        if reply_msg:
            await ui.reply(reply_msg, f"⚠️ {err}")
        return err
    name = await profile.display_name(uid)
    if side == ny.SANTA:
        t = (f"🧝 {name} встал на сторону <b>Санты</b>! Собирай {ny.E_GIFT}, дари подарки "
             f"и спасай праздник: <code>!спасти</code>")
    elif traitor:
        tot = fin.totals(await fin.standings(), await fin.bonus())
        t = (f"🥀 <b>ПРЕДАТЕЛЬСТВО!</b>\n\n{name} бросил Санту и ушёл к Гринчу!\n\n"
             f"{_bar(tot)}\n{_score_line(tot)}")
    else:
        t = (f"🥀 {name} примкнул к <b>Гринчу</b>! Собирай {ny.E_COAL}, грабь Сант "
             f"(<code>!гринч</code> на игрока) и срывай праздник: <code>!сорвать</code>")
    if reply_msg:
        await ui.reply(reply_msg, t)
    else:
        await ui.send(bot, chat_id, t)
    return ""


@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!санта", "/санта"})))
async def cmd_santa(msg: Message):
    await db.upsert_user(msg.from_user.id, msg.from_user.username, msg.from_user.first_name)
    await _join(msg.bot, msg.chat.id, msg.from_user.id, ny.SANTA, reply_msg=msg)


@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!гринч", "/гринч"})))
async def cmd_grinch(msg: Message):
    await db.upsert_user(msg.from_user.id, msg.from_user.username, msg.from_user.first_name)
    target = await _target(msg)           # с адресатом — грабёж, без — вступить к Гринчу
    if target:
        await _do_heist(msg, target)
    else:
        await _join(msg.bot, msg.chat.id, msg.from_user.id, ny.GRINCH, reply_msg=msg)


@router.callback_query(F.data == "ny_faction")
async def cb_faction(c: CallbackQuery):
    s, g = await ny.faction_counts()
    kb = InlineKeyboardBuilder()
    await btn(kb, f"🧝 Санта ({s})", "ny_join:santa")
    await btn(kb, f"🥀 Гринч ({g})", "ny_join:grinch")
    await btn(kb, "Назад", "ny_open", "back")
    kb.adjust(2, 1)
    await ui.edit(c.message,
        "⚔️ <b>Выбери сторону на Новый год</b>\n\n"
        "🧝 <b>Санта</b> спасает Новый год: собирает 🧦 и дарит подарки.\n"
        "🥀 <b>Гринч</b> срывает его: собирает 🩶 и грабит Сант.\n\n"
        "В зачёт идёт только валюта своей фракции. Набор к Санте закрыт. "
        "К Гринчу можно уйти в любой момент, но вернуться уже нельзя.", reply_markup=kb.as_markup())
    await c.answer()


@router.callback_query(F.data.startswith("ny_join:"))
async def cb_join(c: CallbackQuery):
    import re
    side = c.data.split(":")[1]
    err = await _join(c.bot, c.message.chat.id, c.from_user.id, side)
    if err:
        return await c.answer("⚠️ " + re.sub(r"<[^>]+>", "", err), show_alert=True)
    if (await ny.get_side(c.from_user.id)) != side:      # ждём подтверждения побега
        return await c.answer("Подтверди в сообщении ниже.")
    await c.answer("Сторона выбрана!")
    with contextlib.suppress(Exception):
        text, kb = await _hub(c.from_user.id)
        await ui.edit(c.message, text, reply_markup=kb)


# ---------------- вылазка ----------------
_RAID = {
    ("santa", "fail"): "{n} застрял в дымоходе, но кое-что донёс",
    ("santa", "ok"): "{n} отбил у вьюги сани с подарками",
    ("santa", "good"): "{n} вернул украденный мешок на ёлку",
    ("santa", "epic"): "{n} спас целый поезд с подарками! Город ликует",
    ("grinch", "fail"): "{n} споткнулся о гирлянду, но горсть углей прихватил",
    ("grinch", "ok"): "{n} засыпал углём пару каминов",
    ("grinch", "good"): "{n} погасил ёлку на площади",
    ("grinch", "epic"): "{n} угнал угольный состав прямо на праздник! Хаос",
}


async def _do_raid(bot, chat_id: int, uid: int) -> str:
    res, err = await fin.raid(uid)
    if err:
        return err
    e = ny.E_COAL if res["side"] == ny.GRINCH else ny.E_GIFT
    ico = "🎇" if res["kind"] == "epic" else e
    t = (f"{ico} {_RAID[res['side'], res['kind']].format(n=await profile.display_name(uid))}: "
         f"<b>+{ny.fmt(res['amount'])}</b> {e}")
    if res["double"]:
        t += "\nПолярный час: добыча x2!"
    if res["under"]:
        t += "\nСвоих меньше, поэтому добыча больше."
    await ui.send(bot, chat_id, t)
    return ""


@router.message(F.chat.type.in_(_GROUP),
                F.text.func(_first({"!спасти", "!сорвать", "/спасти", "/сорвать"})))
async def cmd_raid(msg: Message):
    uid = msg.from_user.id
    await db.upsert_user(uid, msg.from_user.username, msg.from_user.first_name)
    await fin.remember_chat(msg.chat.id)
    side = await ny.get_side(uid)
    wrong = {ny.SANTA: "сорвать", ny.GRINCH: "спасти"}.get(side)
    if wrong and wrong in msg.text.lower().split()[0]:
        right = "!спасти" if side == ny.SANTA else "!сорвать"
        return await ui.reply(msg, f"⚠️ Это команда врага. Твоя: <code>{right}</code>")
    if err := await _do_raid(msg.bot, msg.chat.id, uid):
        await ui.reply(msg, f"⏳ {err}")


@router.callback_query(F.data == "ny_raid")
async def cb_raid(c: CallbackQuery):
    import re
    err = await _do_raid(c.bot, c.message.chat.id, c.from_user.id)
    if err:
        return await c.answer(re.sub(r"<[^>]+>", "", err), show_alert=True)
    await c.answer()


# ---------------- грабёж ----------------
async def _do_heist(msg: Message, target: int):
    thief = msg.from_user.id
    m, err = await ny.start_heist(thief, target, msg.chat.id)
    if err:
        return await ui.reply(msg, f"⚠️ {err}")
    tname = await profile.display_name(thief)
    vname = await profile.display_name(target)
    await ui.send(msg.bot, msg.chat.id,
        f"🥀 <b>Налёт Гринча!</b>\n\n{tname} хочет сжечь <b>{ny.fmt(m['amount'])}</b> "
        f"{ny.E_GIFT} у {vname}!\n\n{vname}, у тебя <b>{ny.HEIST_WINDOW_MIN} мин</b> — "
        f"ответь <code>!спугнуть</code>, иначе подарки сгорят в угли.")
    with contextlib.suppress(Exception):
        await ui.send(msg.bot, target,
            f"🥀 {tname} грабит твои подарки! Напиши <code>!спугнуть</code> в чате за "
            f"{ny.HEIST_WINDOW_MIN} мин.")


@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!спугнуть", "/спугнуть"})))
async def cmd_defend(msg: Message):
    m, err = await ny.defend_heist(msg.from_user.id)
    if err:
        return await ui.reply(msg, f"🛡 {err}")
    vname = await profile.display_name(msg.from_user.id)
    tname = await profile.display_name(m["thief"])
    await ui.send(msg.bot, msg.chat.id,
        f"🛡 <b>Отбился!</b>\n\n{vname} пристыдил Гринча: вручил {tname} "
        f"<b>{ny.fmt(m['amount'])}</b> {ny.E_GIFT} и столько же получил сам!")


# ---------------- балансы / рейтинг ----------------
@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!подарки", "!угли", "/подарки", "/угли"})))
async def cmd_bal(msg: Message):
    uid = msg.from_user.id
    g, c = await ny.gifts(uid), await ny.coals(uid)
    await ui.reply(msg, f"{ny.E_GIFT} Подарки: <b>{ny.fmt(g)}</b>\n"
                        f"{ny.E_COAL} Угли: <b>{ny.fmt(c)}</b>")


async def _top(rows: list[dict], key: str, e: str) -> list[str]:
    return [f"{i}. {await profile.display_name(r['tg_id'])}: <b>{ny.fmt(r[key])}</b> {e}"
            for i, r in enumerate(rows, 1)] or ["пока пусто"]


async def _result_text() -> str | None:
    """Итоги битвы (после полуночи)."""
    got = await fin.results()
    if not got:
        return None
    res, rows = got
    if res["win"] == ny.SANTA:
        head = "🎇 <b>НОВЫЙ ГОД СПАСЁН!</b>\n\nСанта и его команда отстояли праздник!"
    else:
        head = ("🥀 <b>НОВЫЙ ГОД СОРВАН!</b>\n\nГринчи завалили праздник углём! А потом главный "
                f"Гринч сгрёб {ny.fmt(fin.PRIZE_WIN)} 🍄 и сбежал. Своим он бросил мелочь. "
                "Обманул даже собственных подчинённых!")
    won = [r for r in rows if r["won"]]
    lost = [r for r in rows if not r["won"]]
    who = "🏆 <b>Победители делят" if res["win"] == ny.SANTA else "🥀 <b>Обманутые Гринчи делят"
    lines = [head, "", _bar(res["totals"]), _score_line(res["totals"]), "",
             f"{who} {ny.fmt(sum(r['prize'] for r in won))} 🍄</b> "
             f"({len(won)} чел.)"]
    lines += await _top(won[:15], "prize", "🍄")
    if len(won) > 15:
        lines.append(f"и ещё {len(won) - 15}")
    if lost:
        lines += ["", f"⛄ <b>Утешительные {'Гринчам' if res['win'] == ny.SANTA else 'Сантам'} {ny.fmt(sum(r['prize'] for r in lost))} 🍄</b> "
                      f"({len(lost)} чел.)"]
        lines += await _top(lost[:5], "prize", "🍄")
        if len(lost) > 5:
            lines.append(f"и ещё {len(lost) - 5}")
    lines += ["", "Грибы уже на балансах. С Новым годом!"]
    return "\n".join(lines)


async def _rating_text(uid: int | None = None) -> str:
    if done := await _result_text():
        return done
    st, bon = await fin.standings(), await fin.bonus()
    tot = fin.totals(st, bon)
    lines = ["🏆 <b>Битва за Новый год</b>\n", _bar(tot), _score_line(tot)]
    for s_, v in bon.items():
        if v:
            who, e = (("Гринча", ny.E_COAL) if s_ == ny.GRINCH else ("Санты", ny.E_GIFT))
            lines.append(f"<i>в счёте {who} стартовая фора {ny.fmt(v)} {e}</i>")
    lines += ["", "🧝 <b>Лучшие у Санты</b>"]
    lines += await _top([r for r in st if r["side"] == ny.SANTA and r["score"]][:7], "score", ny.E_GIFT)
    lines += ["", "🥀 <b>Лучшие у Гринча</b>"]
    lines += await _top([r for r in st if r["side"] == ny.GRINCH and r["score"]][:7], "score", ny.E_COAL)
    lines += ["", "Перейти к Гринчу: <code>!гринч</code>. Обратно к Санте нельзя."]
    if uid:
        lines += ["", await _my_line(uid, await ny.get_side(uid))]
    return "\n".join(lines)


@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!рейтинг", "/рейтинг"})))
async def cmd_rating(msg: Message):
    await ui.send(msg.bot, msg.chat.id, await _rating_text(msg.from_user.id))


@router.callback_query(F.data == "ny_rating")
async def cb_rating(c: CallbackQuery):
    kb = InlineKeyboardBuilder()
    await btn(kb, "Назад", "ny_open", "back")
    await ui.edit(c.message, await _rating_text(c.from_user.id), reply_markup=kb.as_markup())
    await c.answer()


# ---------------- мешки-кейсы ----------------
@router.callback_query(F.data == "ny_sacks")
async def cb_sacks(c: CallbackQuery):
    grinch = (await ny.get_side(c.from_user.id)) == ny.GRINCH
    kb = InlineKeyboardBuilder()
    for key, (name, cur, price, _t) in ny.SACKS.items():
        await btn(kb, f"{name} — {ny.fmt(price)}", f"ny_sack:{key}")
    await btn(kb, "Назад", "ny_open", "back")
    kb.adjust(1)
    await ui.edit(c.message,
        f"🧦 <b>Мешки-кейсы</b>\n\nПлатишь: {'углями 🩶' if grinch else 'подарками 🧦'}. Внутри "
        "своя валюта, грибы или коины. Траты уменьшают счёт твоей фракции!", reply_markup=kb.as_markup())
    await c.answer()


@router.callback_query(F.data.startswith("ny_sack:"))
async def cb_sack_open(c: CallbackQuery):
    res, err = await ny.sack_open(c.from_user.id, c.data.split(":")[1])
    if err:
        return await c.answer(f"⚠️ {err}", show_alert=True)
    label = {"gifts": f"{ny.E_GIFT} подарков", "coals": f"{ny.E_COAL} углей",
             "mushrooms": "🍄 грибов", "coins": "🪙 коинов", "shimcoins": "💠 шимкоинов"}
    await c.answer(f"🧦 {res['name']}: +{ny.fmt(res['amount'])} "
                   f"{label.get(res['cur'], res['cur'])}!", show_alert=True)
    with contextlib.suppress(Exception):
        await cb_sacks(c)


# ---------------- магазины ----------------
async def _render_shop(c: CallbackQuery, shop: str):
    cat = ny.SHOP_SANTA if shop == "santa" else ny.SHOP_GRINCH
    title = "🛷 <b>Магазин Санты</b>\nПлатишь подарками 🧦." if shop == "santa" \
        else "🪓 <b>Магазин Гринча</b>\nПлатишь углями 🩶."
    kb = InlineKeyboardBuilder()
    for key, item in cat.items():
        name, cur, price, *_ = item
        await btn(kb, f"{name} — {ny.fmt(price)}", f"ny_buy:{shop}:{key}")
    await btn(kb, "Назад", "ny_open", "back")
    kb.adjust(1)
    await ui.edit(c.message, title, reply_markup=kb.as_markup())


@router.callback_query(F.data.startswith("ny_shop:"))
async def cb_shop(c: CallbackQuery):
    await _render_shop(c, c.data.split(":")[1])
    await c.answer()


@router.callback_query(F.data.startswith("ny_buy:"))
async def cb_buy(c: CallbackQuery):
    _, shop, key = c.data.split(":")
    res, err = await ny.shop_buy(c.from_user.id, shop, key)
    if err:
        return await c.answer(f"⚠️ {err}", show_alert=True)
    if res.get("title"):
        await c.answer(f"✅ Куплено: титул «{res['title']}»! Надеть — в профиле.",
                       show_alert=True)
    else:
        label = {"mushrooms": "🍄 грибов", "coins": "🪙 коинов", "shimcoins": "💠 шимкоинов",
                 "gifts": f"{ny.E_GIFT} подарков", "coals": f"{ny.E_COAL} углей"}
        await c.answer(f"✅ {res['name']}: +{ny.fmt(res['amount'])} "
                       f"{label.get(res['cur'], res['cur'])}!", show_alert=True)
    with contextlib.suppress(Exception):
        await _render_shop(c, shop)


# ---------------- тумблер голоса (админка) ----------------
@router.callback_query(F.data == "ny_admin_voice")
async def cb_ny_voice(c: CallbackQuery):
    from handlers.admin import can_manage
    import keyboards as kb
    if not await can_manage(c.from_user.id):
        return await c.answer("Только главный админ.", show_alert=True)
    new = not await ny.voice_enabled()
    await ny.set_voice(new)
    await c.answer(f"Голос ивента {'включён 🔊' if new else 'выключен 🔇'}")
    with contextlib.suppress(Exception):
        await ui.edit(c.message, "🛠 <b>Админка</b>",
                      reply_markup=await kb.admin_menu(True))


@router.callback_query(F.data == "ny_admin_final")
async def cb_ny_final(c: CallbackQuery):
    """Превью финала: кто сколько получил бы прямо сейчас. Ничего не начисляет."""
    from handlers.admin import can_manage
    if not await can_manage(c.from_user.id):
        return await c.answer("Только главный админ.", show_alert=True)
    text = await _result_text()
    if not text:
        st = await fin.standings()
        res = fin.outcome(st, await fin.bonus())
        by = {r["tg_id"]: r for r in st}
        lines = ["🏆 <b>Финал: если бы закончился сейчас</b>\n", _bar(res["totals"]),
                 _score_line(res["totals"]),
                 f"\nВедёт: <b>{'🧝 Санта' if res['win'] == ny.SANTA else '🥀 Гринч'}</b>",
                 f"Призы: победителям {res['winners']} чел., утешительные {res['losers']} чел.\n"]
        for uid, p in sorted(res["prizes"].items(), key=lambda x: -x[1])[:25]:
            r = by[uid]
            ico = "🥀" if r["side"] == ny.GRINCH else "🧝"
            lines.append(f"{ico} {await profile.display_name(uid)}: {ny.fmt(r['score'])}, "
                         f"вылазок {r['raids']}, приз {ny.fmt(p)}")
        lines.append(f"\nИтог 01.01 в 00:00 МСК, осталось {_left()}.")
        text = "\n".join(lines)
    kb = InlineKeyboardBuilder()
    await btn(kb, "Админка", "admin", "back")
    await ui.edit(c.message, text, reply_markup=kb.as_markup())
    await c.answer()


# ---------------- объявления ----------------
async def _broadcast(bot, key: str, text: str, voice: str | None = None) -> None:
    """Во все чаты ивента, каждому ровно один раз (ключ переживает рестарт)."""
    import asyncio
    for cid in await fin.chats():
        if not await fin.claim(f"{key}:{cid}"):
            continue
        try:
            await ui.send(bot, cid, text)
            log.info("ny broadcast %s -> %s ок", key, cid)
            if voice:
                await _send_voice(bot, cid, voice)
        except Exception as e:
            log.warning("ny broadcast %s -> %s: %s", key, cid, e)
            if type(e).__name__ == "TelegramMigrateToChat":      # старый id, новый уже есть
                await fin.remember_chat(e.migrate_to_chat_id)
                await fin.forget_chat(cid)
        await asyncio.sleep(0.2)


def _launch_text(tot: dict) -> str:
    return (
        "🎇 <b>ФИНАЛ: СПАСТИ ИЛИ СОРВАТЬ НОВЫЙ ГОД!</b>\n\n"
        "Бот вернулся, и начинается последняя битва. Санты спасают праздник, "
        "Гринчи заваливают его углём.\n\n"
        f"{_bar(tot)}\nСилы уравнены, старт 50 на 50.\n\n"
        f"🏆 <b>{ny.fmt(fin.PRIZE_WIN)} 🍄</b> Сантам, если спасут праздник, делим по вкладу. "
        "Гринч обещает своим столько же, но это же Гринч.\n"
        f"Проигравшим утешительные <b>{ny.fmt(fin.PRIZE_LOSE)} 🍄</b>.\n"
        "Итог в новогоднюю ночь, <b>00:00 по МСК</b>.\n\n"
        "<b>Что изменилось</b>\n"
        f"• В зачёт идёт только своя валюта: у Сант {ny.E_GIFT}, у Гринчей {ny.E_COAL}\n"
        f"• Подарки Гринчей сгорели в угли, угли Сант стали подарками, 1 {ny.E_COAL} = 3\n"
        "• <code>!спасти</code> / <code>!сорвать</code>: вылазка раз в час, главный источник очков\n"
        "• 20:00-21:00 по МСК и последний час года: добыча x2\n"
        "• <code>!гринч @ник</code>: подарки Санты сгорают в угли, отбиться можно "
        "через <code>!спугнуть</code>\n"
        "• <code>!подарок @ник</code>: Санта дарит и топит угли Гринча\n"
        "• Стрик адвента из-за падения бота не сгорел\n"
        "• Уйти от Санты к Гринчу можно, вернуться нельзя\n\n"
        f"Для приза нужно от {fin.MIN_SCORE} своей валюты и от {fin.MIN_RAIDS} вылазок. "
        "Потратил валюту, значит ослабил своих!\n\nСчёт и свой вклад: <code>!рейтинг</code>")


def _defect_text(tot: dict) -> str:
    return (
        "🥀 <b>ГРИНЧ ОТКРЫВАЕТ НАБОР!</b>\n\n"
        "Теперь к Гринчу может уйти любой, даже Санта. "
        f"Гринч клянётся поделить между своими <b>{ny.fmt(fin.PRIZE_WIN)}</b> 🍄. "
        "Правда, слово он ещё ни разу не держал.\n\n"
        f"{_bar(tot)}\n{_score_line(tot)}\n\n"
        "• <code>!гринч</code>: перейти к Гринчу, вступить можно и без фракции\n"
        "• Назад дороги нет, набор к Санте закрыт\n"
        f"• Перебежал: твои {ny.E_GIFT} больше не помогают Санте\n"
        "• Побегов будет много, и Новый год не наступит\n\n"
        "🧝 Санты, держите строй: <code>!спасти</code>. Итог 1 января в <b>00:00 по МСК</b>.")


async def _schedule(bot) -> None:
    """Напоминания. Каждое живёт час: бот лежал дольше — просто пропускаем."""
    now = ny._now_msk()
    st = await fin.standings()
    tot = fin.totals(st, await fin.bonus())
    tail = f"\n\n{_bar(tot)}\n{_score_line(tot)}\n\n"
    eve = now.month == 12 and now.day == 31
    if now.hour == 20:
        await _broadcast(bot, f"polar:{now.date()}",
            "⛄ <b>Полярный час!</b> До 21:00 по МСК вылазки приносят x2." + tail
            + "<code>!спасти</code> или <code>!сорвать</code>, решай!")
    elif eve and now.hour == 12:
        await _broadcast(bot, "eve12",
            "🎇 <b>Последний день битвы!</b> В полночь по МСК всё решится." + tail
            + f"Спасут праздник, и Санты делят <b>{ny.fmt(fin.PRIZE_WIN)}</b> 🍄. Свой вклад: <code>!рейтинг</code>")
    elif eve and now.hour == 23:
        await _broadcast(bot, "eve23",
            "🎇 <b>ПОСЛЕДНИЙ ЧАС ГОДА!</b>\n\nВылазки раз в 10 минут, добыча x2. "
            "Всё ещё можно перевернуть!\n"
            f"Утешительный приз проигравшим подняли до <b>{ny.fmt(fin.PRIZE_LOSE)}</b> 🍄." + tail
            + "<code>!спасти</code>  <code>!сорвать</code>",
            "grinch" if tot[ny.GRINCH] > tot[ny.SANTA] else "santa")


async def _finale(bot) -> None:
    """После полуночи: итог, выплата, титулы, объявления. Можно звать повторно."""
    import asyncio
    await fin.finish()
    got = await fin.results()
    if not got:
        return
    res, rows = got
    if await fin.claim("final:titles"):
        from services import titles
        for r in rows:
            with contextlib.suppress(Exception):
                await titles.grant_title_by_name(r["tg_id"], fin.TITLES[r["side"], r["won"]], None)
    await _broadcast(bot, "final", await _result_text(),
                     "santa" if res["win"] == ny.SANTA else "grinch")
    for r in rows:
        if await fin.claim(f"final:dm:{r['tg_id']}"):
            with contextlib.suppress(Exception):
                await ui.send(bot, r["tg_id"],
                    ("⛄ <b>Битва окончена!</b>" if not r["won"]
                     else "🏆 <b>Твоя фракция победила!</b>" if res["win"] == ny.SANTA
                     else "🥀 <b>Праздник сорван, но Гринч тебя обманул!</b>\n\n"
                          "Главный приз он унёс с собой, тебе досталась мелочь.")
                    + f"\n\nПриз: <b>{ny.fmt(r['prize'])}</b> 🍄, уже на балансе.\n"
                    f"Титул: «{fin.TITLES[r['side'], r['won']]}». С Новым годом!")
            await asyncio.sleep(0.1)
    from config import SUPER_ADMINS
    for a in SUPER_ADMINS:
        if await fin.claim(f"final:admin:{a}"):
            with contextlib.suppress(Exception):
                await ui.send(bot, a, "Отчёт по финалу\n\n" + await _result_text())


# ---------------- воркер ----------------
async def ny_worker(bot):
    """Налёты, напоминания финала и подведение итогов."""
    import asyncio
    log.info("newyear worker запущен")
    while True:
        try:
            await fin.start()                        # сработает один раз
            info = await fin.start_info()
            if info:
                from config import SUPER_ADMINS
                for a in SUPER_ADMINS:
                    if not await fin.claim(f"launch:admin:{a}"):
                        continue
                    with contextlib.suppress(Exception):
                        await ui.send(bot, a,
                            f"⛄ Финал запущен.\nСилы до выравнивания: "
                            f"{ny.fmt(info['raw']['santa'])} {ny.E_GIFT} / "
                            f"{ny.fmt(info['raw']['grinch'])} {ny.E_COAL}\n"
                            f"Бойцов: {info['players']}, стриков починено: {info['fixed']}")
            if not fin.closed():
                tot = fin.totals(await fin.standings(), await fin.bonus())
                await _broadcast(bot, "launch", _launch_text(tot), "grinch")
                await _broadcast(bot, "defect", _defect_text(tot), "grinch")
                await _schedule(bot)
        except Exception as e:
            log.exception("ny final: %s", e)
        try:
            for m in await ny.expire_heists():
                if m["status"] != "success" or m.get("taken", 0) <= 0:
                    continue
                tname = await profile.display_name(m["thief"])
                vname = await profile.display_name(m["victim"])
                with contextlib.suppress(Exception):
                    if m.get("chat_id"):
                        await ui.send(bot, m["chat_id"],
                            f"🥀 <b>Ограбление удалось!</b>\n\n{tname} сжёг "
                            f"<b>{ny.fmt(m['taken'])}</b> {ny.E_GIFT} у {vname} и "
                            f"нагрёб столько же {ny.E_COAL}!")
                        await _send_voice(bot, m["chat_id"], "grinch")
                with contextlib.suppress(Exception):
                    await ui.send(bot, m["victim"],
                        f"🥀 Тебя ограбил Гринч: −{ny.fmt(m['taken'])} {ny.E_GIFT}. "
                        f"Не успел <code>!спугнуть</code>.")
        except Exception as e:
            log.warning("ny_worker: %s", e)
        try:
            if fin.closed():
                await _finale(bot)
        except Exception as e:
            log.exception("ny finale: %s", e)
        # к полуночи просыпаемся точно, чтобы итог вышел в 00:00, а не через полминуты
        left = (fin.FINAL_AT - ny._now_msk()).total_seconds()
        await asyncio.sleep(min(30, left + 0.5) if left > 0 else 30)
