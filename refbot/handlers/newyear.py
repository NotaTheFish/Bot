"""
Новогодний ивент «Санта против Гринча» — команды, хаб, магазины, воркер.

Команды (группа):
  !нг / !ёлка / !ивент   — хаб ивента
  !адвент                — открыть окошко адвент-календаря (раз в сутки)
  !подарок               — мешок Санды раз в сутки (подарки или угли)
  !санта / !гринч        — выбрать фракцию
  !гринч (реплай/@ник)   — грабёж Гринча: увести 🧦 у жертвы (без адресата — вступить к Гринчу)
  !подарок (реплай/@ник) — подарить 🧦 другому (без адресата — открыть свой, лимиты раздельные)
  !спугнуть              — отбить налёт на себя
  !подарки / !угли       — баланс валют ивента
  !рейтинг               — лидерборды и сила фракций

Голос Санты/Гринча (ElevenLabs) отправляется в джекпотах и успешном грабеже.
"""
import contextlib
import os

from aiogram import F, Router
from aiogram.types import CallbackQuery, FSInputFile, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder

import db
from services import ui, profile, newyear as ny
from services.ui import btn

router = Router()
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


# ---------------- хаб ----------------
async def _hub(uid: int):
    g, c = await ny.gifts(uid), await ny.coals(uid)
    side = await ny.get_side(uid)
    side_txt = {"santa": "🧝 Санта", "grinch": "🥀 Гринч"}.get(side, "— не выбрана —")
    elig = await ny.is_eligible(uid)
    dl = ny.WAR_START.strftime("%d.%m")
    if ny.war_started():
        war_line = ("⚔️ <b>Война идёт!</b> "
                    + ("Ты в розыгрыше 🎁" if elig
                       else "Во фракцию не успел — в новогоднем розыгрыше не участвуешь."))
    else:
        war_line = (f"⚔️ Война с <b>{dl}</b> — выбери фракцию до этого, иначе мимо "
                    "новогоднего розыгрыша. "
                    + ("Ты в игре ✅" if elig else "Фракция ещё не выбрана."))
    text = (f"⛄ <b>Новый год: Санта против Гринча</b>\n\n"
            f"{ny.E_GIFT} Подарки: <b>{ny.fmt(g)}</b>\n"
            f"{ny.E_COAL} Угли: <b>{ny.fmt(c)}</b>\n"
            f"Фракция: <b>{side_txt}</b>\n"
            f"{war_line}\n\n"
            f"Открывай адвент каждый день, тряси мешок Санты, вступай в сторону "
            f"и качай лидерборд. Гринчи грабят подарки, добряки копят доброту!")
    kb = InlineKeyboardBuilder()
    await btn(kb, "⛄ Адвент-календарь", "ny_advent")
    await btn(kb, "🧝 Мешок Санты (!подарок)", "ny_gift")
    await btn(kb, "🧦 Мешки-кейсы", "ny_sacks")
    await btn(kb, "🛷 Магазин Санты", "ny_shop:santa")
    await btn(kb, "🪓 Магазин Гринча", "ny_shop:grinch")
    await btn(kb, "⚔️ Выбрать фракцию", "ny_faction")
    await btn(kb, "🏆 Рейтинг", "ny_rating")
    await btn(kb, "Назад", "menu", "back")
    kb.adjust(1, 1, 1, 2, 1, 1, 1)
    return text, kb.as_markup()


@router.message(F.chat.type.in_(_GROUP),
                F.text.func(_first({"!нг", "!ёлка", "!елка", "!ивент", "/нг"})))
async def cmd_hub(msg: Message):
    await db.upsert_user(msg.from_user.id, msg.from_user.username, msg.from_user.first_name)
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
    if res["kind"] == ny.COAL:
        text = (f"{ny.E_COAL} <b>Уголёк!</b>\n\n{name} вытряхнул из мешка "
                f"<b>{res['amount']}</b> угля. Гринч доволен 🥀")
    elif res.get("jackpot"):
        text = (f"🎇 <b>ДЖЕКПОТ!</b>\n\n{name} урвал <b>{ny.fmt(res['amount'])}</b> "
                f"{ny.E_GIFT} подарков из мешка Санты!")
    else:
        text = (f"{ny.E_GIFT} <b>Подарок!</b>\n\n{name} получил "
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
        f"самому {giver}. Доброта возвращается!")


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
async def _join(bot, chat_id: int, uid: int, side: str, reply_msg=None):
    await ny.join_side(uid, side)
    name = await profile.display_name(uid)
    if side == ny.SANTA:
        t = (f"🧝 {name} встал на сторону <b>Санты</b>! +10% к подаркам адвента, "
             f"копи доброту и подарки.")
    else:
        t = (f"🥀 {name} примкнул к <b>Гринчу</b>! Теперь можно грабить подарки "
             f"(<code>!гринч</code> на игрока) и ты ловишь больше углей.")
    if reply_msg:
        await ui.reply(reply_msg, t)
    else:
        await ui.send(bot, chat_id, t)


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
        "🧝 <b>Санта</b> — доброта: +10% к подаркам адвента, копишь подарки.\n"
        "🥀 <b>Гринч</b> — пакость: грабишь чужие подарки, ловишь больше углей.\n\n"
        "Сторону можно сменить в любой момент.", reply_markup=kb.as_markup())
    await c.answer()


@router.callback_query(F.data.startswith("ny_join:"))
async def cb_join(c: CallbackQuery):
    await _join(c.bot, c.message.chat.id, c.from_user.id, c.data.split(":")[1])
    await c.answer("Сторона выбрана!")
    with contextlib.suppress(Exception):
        text, kb = await _hub(c.from_user.id)
        await ui.edit(c.message, text, reply_markup=kb)


# ---------------- грабёж ----------------
async def _do_heist(msg: Message, target: int):
    thief = msg.from_user.id
    m, err = await ny.start_heist(thief, target, msg.chat.id)
    if err:
        return await ui.reply(msg, f"⚠️ {err}")
    tname = await profile.display_name(thief)
    vname = await profile.display_name(target)
    await ui.send(msg.bot, msg.chat.id,
        f"🥀 <b>Налёт Гринча!</b>\n\n{tname} пытается увести <b>{ny.fmt(m['amount'])}</b> "
        f"{ny.E_GIFT} у {vname}!\n\n{vname}, у тебя <b>{ny.HEIST_WINDOW_MIN} мин</b> — "
        f"ответь <code>!спугнуть</code>, иначе подарки уедут.")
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
        f"🛡 <b>Отбился!</b>\n\n{vname} отогнал Гринча — {tname} ушёл ни с чем, "
        f"а {vname} подобрал оброненный {ny.E_COAL} уголёк.")


# ---------------- балансы / рейтинг ----------------
@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!подарки", "!угли", "/подарки", "/угли"})))
async def cmd_bal(msg: Message):
    uid = msg.from_user.id
    g, c = await ny.gifts(uid), await ny.coals(uid)
    await ui.reply(msg, f"{ny.E_GIFT} Подарки: <b>{ny.fmt(g)}</b>\n"
                        f"{ny.E_COAL} Угли: <b>{ny.fmt(c)}</b>")


async def _rating_text():
    s_pow, g_pow = await ny.faction_power()
    top_g = await ny.leaderboard(ny.GIFT, 5)
    top_c = await ny.leaderboard(ny.COAL, 5)
    lines = ["🏆 <b>Рейтинг Нового года</b>\n",
             f"🧝 Санта: <b>{ny.fmt(s_pow)}</b> {ny.E_GIFT}   "
             f"vs   🥀 Гринч: <b>{ny.fmt(g_pow)}</b> {ny.E_COAL}",
             f"Ведёт: <b>{'🧝 Санта' if s_pow >= g_pow else '🥀 Гринч'}</b>\n"]
    lines.append(f"{ny.E_GIFT} <b>Топ по подаркам:</b>")
    for i, r in enumerate(top_g, 1):
        lines.append(f"{i}. {await profile.display_name(r['tg_id'])} — {ny.fmt(r['amount'])}")
    lines.append(f"\n{ny.E_COAL} <b>Короли Углей:</b>")
    for i, r in enumerate(top_c, 1):
        lines.append(f"{i}. {await profile.display_name(r['tg_id'])} — {ny.fmt(r['amount'])}")
    return "\n".join(lines)


@router.message(F.chat.type.in_(_GROUP), F.text.func(_first({"!рейтинг", "/рейтинг"})))
async def cmd_rating(msg: Message):
    await ui.send(msg.bot, msg.chat.id, await _rating_text())


@router.callback_query(F.data == "ny_rating")
async def cb_rating(c: CallbackQuery):
    kb = InlineKeyboardBuilder()
    await btn(kb, "Назад", "ny_open", "back")
    await ui.edit(c.message, await _rating_text(), reply_markup=kb.as_markup())
    await c.answer()


# ---------------- мешки-кейсы ----------------
@router.callback_query(F.data == "ny_sacks")
async def cb_sacks(c: CallbackQuery):
    kb = InlineKeyboardBuilder()
    for key, (name, cur, price, _t) in ny.SACKS.items():
        await btn(kb, f"{name} — {ny.fmt(price)}", f"ny_sack:{key}")
    await btn(kb, "Назад", "ny_open", "back")
    kb.adjust(1)
    await ui.edit(c.message,
        "🧦 <b>Мешки Санты</b>\n\nКупи мешок за подарки и тряси — внутри подарки, "
        "валюта или уголёк. Чем дороже — тем жирнее дроп.", reply_markup=kb.as_markup())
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


# ---------------- воркер ----------------
async def ny_worker(bot):
    """Завершает истёкшие налёты (успех -> голос Гринча в чат)."""
    import asyncio
    import logging
    log = logging.getLogger("refbot")
    log.info("newyear worker запущен")
    while True:
        try:
            for m in await ny.expire_heists():
                if m["status"] != "success" or m.get("taken", 0) <= 0:
                    continue
                tname = await profile.display_name(m["thief"])
                vname = await profile.display_name(m["victim"])
                with contextlib.suppress(Exception):
                    if m.get("chat_id"):
                        await ui.send(bot, m["chat_id"],
                            f"🥀 <b>Ограбление удалось!</b>\n\n{tname} увёл "
                            f"<b>{ny.fmt(m['taken'])}</b> {ny.E_GIFT} у {vname}. "
                            f"Гринч торжествует!")
                        await _send_voice(bot, m["chat_id"], "grinch")
                with contextlib.suppress(Exception):
                    await ui.send(bot, m["victim"],
                        f"🥀 Тебя ограбил Гринч: −{ny.fmt(m['taken'])} {ny.E_GIFT}. "
                        f"Не успел <code>!спугнуть</code>.")
        except Exception as e:
            log.warning("ny_worker: %s", e)
        await asyncio.sleep(30)
