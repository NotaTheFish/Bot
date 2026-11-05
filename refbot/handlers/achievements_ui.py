"""
Достижения игрока: список с прогресс-баром, страницы, рич-кнопка «Получить».
Скрытые достижения не показывают условия, но показывают прогресс и награду.
"""
import contextlib

from aiogram import F, Router
from aiogram.types import CallbackQuery
from aiogram.utils.keyboard import InlineKeyboardBuilder

import db
from services import ui, settings, achievements as ach, richmsg

router = Router()

PER_PAGE = 5


_DIGIT_EMO = ["0️⃣", "1️⃣", "2️⃣", "3️⃣", "4️⃣", "5️⃣", "6️⃣", "7️⃣", "8️⃣", "9️⃣"]


def _num_emoji(n: int) -> str:
    """Число -> эмодзи-цифры: 7 -> 7️⃣, 10 -> 1️⃣0️⃣."""
    return "".join(_DIGIT_EMO[int(d)] for d in str(n))


def _bar(cur: int, target: int, style: str = "percent") -> str:
    pct = min(100, int(cur / target * 100)) if target else 0
    filled = round(pct / 20)
    b = "▰" * filled + "▱" * (5 - filled)
    if style == "fraction":
        return f"{b} {min(cur, target)}/{target}"
    return f"{b} {pct}%"


def _reward_text(rewards: list) -> str:
    """Человекочитаемая награда."""
    parts = []
    for rw in rewards:
        t = rw.get("type")
        if t in ("mushrooms", "coins", "shimcoins", "revive", "max", "partials"):
            names = {"mushrooms": "🍄 грибов", "coins": "🪙 коинов", "shimcoins": "💠 шимкоинов",
                     "revive": "revive", "max": "max", "partials": "partials"}
            amt = rw.get("amount", 0)
            if t == "shimcoins":
                from services.amount_parse import shk_fmt, fmt_mult
                parts.append(f"{shk_fmt(amt)} {names[t]}")
            else:
                parts.append(f"{amt:,}".replace(",", " ") + f" {names.get(t, t)}")
        elif t == "title":
            parts.append(f"🏅 титул «{rw.get('title_name', '?')}»")
        elif t == "emoji":
            parts.append(f"😎 эмодзи {rw.get('emoji', '')}")
        elif t == "luck":
            parts.append(f"🍀 удача ×{fmt_mult(rw.get('mult', 2))} на {rw.get('minutes', 15)} мин")
        elif t == "discount":
            parts.append(f"🏷 скидка {rw.get('percent', 10)}%")
        elif t == "shield":
            if rw.get("kind") == "time":
                parts.append(f"🛡 щит на {rw.get('minutes', 60)} мин")
            else:
                parts.append(f"🛡 щит ×{rw.get('uses', 1)}")
    return " + ".join(parts) if parts else "—"


async def show_achievements(bot, chat_id: int, uid: int, page: int = 0,
                            edit_msg_id: int | None = None, tab: str = "public"):
    import json
    # обновить пиковые балансы (max_*) и перепроверить все достижения по счётчикам
    from services import counters as _cnt
    await _cnt.sync_peak_balances(uid)
    await ach.recheck_all(uid)
    items = await ach.list_for_user(uid)
    # фильтр по вкладке: public | hidden | event
    def _is_event(i):
        return bool(i.get("is_event"))
    if tab == "event":
        items = [i for i in items if _is_event(i)]
    elif tab == "hidden":
        items = [i for i in items if i["hidden"] and not _is_event(i)]
    else:
        items = [i for i in items if not i["hidden"] and not _is_event(i)]

    total = len(items)
    pages = max(1, (total + PER_PAGE - 1) // PER_PAGE)
    page = max(0, min(page, pages - 1))
    chunk = items[page * PER_PAGE:(page + 1) * PER_PAGE]

    done = sum(1 for i in items if i["completed"])
    tab_name = {"hidden": "Скрытые", "event": "Ивентовые"}.get(tab, "Открытые")
    header = f"🏆 <b>Достижения — {tab_name}</b>  ({done} из {total})\n"

    rows = []   # для rich: (текст, [(label, cb)])
    for idx, a in enumerate(chunk):
        num = page * PER_PAGE + idx + 1   # сквозной номер
        rewards = a["rewards"] if isinstance(a["rewards"], list) else json.loads(a["rewards"])
        # статус
        if a["claimed"]:
            status = "✅ Получено"
        elif a["completed"]:
            status = "🎉 Готово — забери награду!"
        else:
            status = "⏳ в процессе"
        title = a["title"]
        # условие
        if a["hidden"] and not a["completed"]:
            cond = "❔ условие скрыто"
        else:
            cond = a["description"] or "—"
        bar = _bar(a["progress"], a["trigger_target"], a["progress_style"])
        reward = _reward_text(rewards)

        # rich не поддерживает html-форматирование в блоках — оформляем текстом/эмодзи
        lines = [
            f"{_num_emoji(num)}  {title}",
            f"   {cond}",
            f"   {bar}   {status}",
            f"   🎁 {reward}",
            "━━━━━━━━━━━━━━",
        ]
        block = "\n".join(lines)

        if a["completed"] and not a["claimed"]:
            rows.append((block, [("🎁 Забрать награду", f"ach_claim:{a['id']}:{tab}:{page}")]))
        else:
            rows.append((block, []))

    if not chunk:
        rows.append(("<i>Здесь пока пусто.</i>", []))

    # управляющие кнопки: тумблер вкладок + страницы
    ctrl = InlineKeyboardBuilder()
    from services.ui import btn
    _tab_btn = {"public": "🔓 Открытые", "hidden": "🔒 Скрытые", "event": "🎃 Ивентовые"}
    tab_btns = 0
    for t in ("public", "hidden", "event"):
        if t != tab:
            await btn(ctrl, _tab_btn[t], f"ach_tab:{t}")
            tab_btns += 1
    nav = 0
    if pages > 1:
        if page > 0:
            await btn(ctrl, "🥕", f"ach_page:{tab}:{page - 1}"); nav += 1
        if page < pages - 1:
            await btn(ctrl, "▶️", f"ach_page:{tab}:{page + 1}"); nav += 1
    await btn(ctrl, "Назад", "profile", "back")
    layout = [tab_btns] + ([nav] if nav else []) + [1]
    ctrl.adjust(*layout)
    fallback = ctrl.as_markup()
    if pages > 1:
        header += f"<i>Стр. {page + 1} из {pages}</i>\n"

    if edit_msg_id:
        await richmsg.edit_rich(bot, chat_id, edit_msg_id, header, rows,
                                fallback_kb=fallback, reply_markup=fallback)
    else:
        await richmsg.send_rich(bot, chat_id, header, rows,
                                fallback_kb=fallback, reply_markup=fallback)


@router.callback_query(F.data == "ach_open")
async def cb_open(c: CallbackQuery):
    with contextlib.suppress(Exception):
        await c.message.delete()
    await show_achievements(c.bot, c.message.chat.id, c.from_user.id, 0, tab="public")
    await c.answer()


@router.callback_query(F.data.startswith("ach_tab:"))
async def cb_tab(c: CallbackQuery):
    tab = c.data.split(":")[1]
    await show_achievements(c.bot, c.message.chat.id, c.from_user.id, 0,
                            edit_msg_id=c.message.message_id, tab=tab)
    await c.answer()


@router.callback_query(F.data.startswith("ach_page:"))
async def cb_page(c: CallbackQuery):
    _, tab, page = c.data.split(":")
    await show_achievements(c.bot, c.message.chat.id, c.from_user.id, int(page),
                            edit_msg_id=c.message.message_id, tab=tab)
    await c.answer()


@router.callback_query(F.data.startswith("ach_claim:"))
async def cb_claim(c: CallbackQuery):
    parts = c.data.split(":")
    ach_id = int(parts[1])
    tab = parts[2] if len(parts) > 2 else "public"
    page = int(parts[3]) if len(parts) > 3 else 0
    ok, err, given = await ach.claim(c.from_user.id, ach_id)
    if not ok:
        return await c.answer(err, show_alert=True)
    reward_str = ", ".join(given) if given else "награда"
    await c.answer(f"🎁 Получено: {reward_str}", show_alert=True)
    # вернуться на ту же страницу и вкладку
    await show_achievements(c.bot, c.message.chat.id, c.from_user.id, page,
                            edit_msg_id=c.message.message_id, tab=tab)
