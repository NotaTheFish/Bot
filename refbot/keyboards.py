from aiogram.types import (InlineKeyboardButton, InlineKeyboardMarkup,
                           KeyboardButton, ReplyKeyboardMarkup)
from aiogram.utils.keyboard import InlineKeyboardBuilder

from services import settings
from services.ui import btn


async def main_menu(currency: str, is_admin: bool,
                    show_casino: bool = False,
                    show_offers: bool = False,
                    in_group: bool = False,
                    eph_on: bool = False,
                    show_payout: bool = False,
                    show_ny: bool = False) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "Профиль", "profile", "profile")
    await btn(kb, "Моя ссылка", "mylink", "link")
    await btn(kb, f"Валюта: {await settings.label(currency)}", "toggle_cur", currency)
    await btn(kb, "Мои рефералы", "myrefs", "refs")
    await btn(kb, "Вывод", "wd_menu", "withdraw")
    # верх: Профиль+Ссылка, Валюта (одна), Рефералы+Вывод
    rows = [2, 1, 2]
    # разделы — собираем в список и раскладываем по 2 в ряд
    sections = []
    await btn(kb, "🏦 Банк", "bank"); sections.append(1)
    await btn(kb, "🛒 Магазин", "shop_open"); sections.append(1)
    await btn(kb, "🐷 Копилки", "piggy_open"); sections.append(1)
    if show_ny:
        await btn(kb, "⛄ Новый год", "ny_open"); sections.append(1)
    if show_offers:
        await btn(kb, "🏷 Предложения", "off_my"); sections.append(1)
    if show_casino:
        await btn(kb, "🎰 Казино", "casino"); sections.append(1)
    # раскладываем разделы по 2 в ряд
    n = len(sections)
    rows += [2] * (n // 2)
    if n % 2:
        rows.append(1)
    if is_admin:
        await btn(kb, "Админка", "admin", "admin")
        rows.append(1)
    if show_payout:
        # payout-админу: та же кнопка, что у главного в админке, но здесь, в обычном меню
        await btn(kb, "💸 Заявки на вывод", "a_pending")
        rows.append(1)
    if in_group:
        await btn(kb, "🙈 Показать меню только мне" if not eph_on
                  else "👁 Обычное меню (видно всем)", "menu_eph_toggle")
        rows.append(1)
    kb.adjust(*rows)
    return kb.as_markup()


async def wd_menu(has_active: bool) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    if has_active:
        await btn(kb, "✏️ Изменить сумму", "wd_cur")
        await btn(kb, "❌ Отменить заявку", "wd_cancel")
    else:
        await btn(kb, "Создать заявку", "wd_cur", "withdraw")
    await btn(kb, "Назад", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def wd_currency(bal: dict | None = None) -> InlineKeyboardMarkup:
    """Выбор валюты вывода. Токены показываем только если у юзера они есть."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🍄 Грибы", "wdcur:mushrooms")
    await btn(kb, "🪙 Коины", "wdcur:coins")
    rows = [2]
    if bal:
        from services import tokens
        tok_emoji = {"revive": "❤️‍🔥", "max": "🔱", "partials": "🧩"}
        added = 0
        for code, name in tokens.TOKENS.items():
            if (bal.get(code, 0) or 0) > 0:
                await btn(kb, f"{tok_emoji.get(code,'🎫')} {name}", f"wdcur:{code}")
                added += 1
        if added:
            rows.append(added)
    await btn(kb, "Назад", "wd_menu", "back")
    rows.append(1)
    kb.adjust(*rows)
    return kb.as_markup()


async def find_card(tg_id: int, banned: bool, manage: bool = True) -> InlineKeyboardMarkup:
    """Тумблер под найденным юзером: не забанен -> «🥳 бан» (забанит),
    забанен -> «😡 бан» (разбанит). У второстепенного тумблера нет — он не банит.
    Плюс начисление/изъятие валюты (только главный админ)."""
    kb = InlineKeyboardBuilder()
    if manage:
        await btn(kb, "➕ Зачислить", f"a_give:{tg_id}")
        await btn(kb, "➖ Изъять", f"a_take:{tg_id}")
        await btn(kb, "🏷 Предложить акцию", f"off_new:{tg_id}")
        await btn(kb, "🏅 Титул", f"a_title:{tg_id}")
        await btn(kb, "🎁 Бонус", f"a_bonus:{tg_id}")
        await btn(kb, "💼 Зарплата", f"a_salary:{tg_id}")
        if banned:
            await btn(kb, "😡 бан", f"a_toggleban:{tg_id}")
        else:
            await btn(kb, "🥳 бан", f"a_toggleban:{tg_id}")
    await btn(kb, "📜 Все логи", f"a_log:{tg_id}:0")
    await btn(kb, "Админка", "admin", "back")
    kb.adjust(2, 1, 2, 1, 1, 1)
    return kb.as_markup()


async def adj_currency(tg_id: int, action: str) -> InlineKeyboardMarkup:
    """Выбор валюты для начисления/изъятия. action = give|take."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🍄 Грибы", f"a_adjcur:{action}:{tg_id}:mushrooms")
    await btn(kb, "🪙 Коины", f"a_adjcur:{action}:{tg_id}:coins")
    await btn(kb, "💠 Шимкоины", f"a_adjcur:{action}:{tg_id}:shimcoins")
    await btn(kb, "❤️‍🔥 Revive", f"a_adjcur:{action}:{tg_id}:revive")
    await btn(kb, "🔱 Max", f"a_adjcur:{action}:{tg_id}:max")
    await btn(kb, "🧩 Partials", f"a_adjcur:{action}:{tg_id}:partials")
    await btn(kb, "Отмена", f"a_findback:{tg_id}", "back")
    kb.adjust(2, 1, 3, 1)
    return kb.as_markup()


async def adj_amount(tg_id: int, action: str, cur: str, show_max: bool) -> InlineKeyboardMarkup:
    """Кнопка max (только для изъятия) + отмена. Сумму игрок вводит текстом."""
    kb = InlineKeyboardBuilder()
    if show_max:
        await btn(kb, "Забрать всё (max)", f"a_adjmax:{action}:{tg_id}:{cur}")
    await btn(kb, "Отмена", f"a_findback:{tg_id}", "back")
    kb.adjust(1)
    return kb.as_markup()


async def admin_wd_card(wid: int, version: int, tg_id: int | None = None,
                        user=None) -> InlineKeyboardMarkup:
    # version зашит в кнопку. Юзер поменял сумму -> version вырос -> старая кнопка мертва.
    kb = InlineKeyboardBuilder()
    if tg_id:
        name = (f"@{user['username']}" if user and user.get("username")
                else ((user["first_name"] if user else None) or str(tg_id)))
        url = (f"https://t.me/{user['username']}" if user and user.get("username")
               else f"tg://user?id={tg_id}")
        kb.button(text=f"👤 {name}", url=url)
    await btn(kb, "✅ Подтвердить вывод", f"wdok:{wid}:{version}")
    await btn(kb, "🚫 Отклонить", f"wdno:{wid}:{version}")
    kb.adjust(1)
    return kb.as_markup()


async def offer_currency(tg_id: int) -> InlineKeyboardMarkup:
    """Выбор валюты для новой акции."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🍄 Грибы", f"off_cur:{tg_id}:mush")
    await btn(kb, "🪙 Коины", f"off_cur:{tg_id}:coin")
    await btn(kb, "Обе валюты", f"off_cur:{tg_id}:both")
    await btn(kb, "Отмена", "admin", "back")
    kb.adjust(2, 1, 1)
    return kb.as_markup()


async def offers_my_list(offers: list) -> InlineKeyboardMarkup:
    """Список акций игрока. Кнопки чистые: «💠 Предложение N» с гибкой нумерацией
    (номер = позиция в текущем списке, не id). Детали — в тексте сообщения."""
    kb = InlineKeyboardBuilder()
    for i, o in enumerate(offers):
        await btn(kb, f"💠 Предложение {i + 1}", f"offb:{o['id']}")
    await btn(kb, "Назад", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def offer_buy_currency(oid: int) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "🍄 Грибы", f"offbc:{oid}:mushrooms")
    await btn(kb, "🪙 Коины", f"offbc:{oid}:coins")
    await btn(kb, "Назад", "off_my", "back")
    kb.adjust(2, 1)
    return kb.as_markup()


async def offer_buy_cancel() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "Отмена", "off_my", "back")
    kb.adjust(1)
    return kb.as_markup()


async def offer_buy_confirm() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "✅ Купить", "offbuy_go")
    await btn(kb, "Отмена", "off_my", "back")
    kb.adjust(1)
    return kb.as_markup()


async def offers_back_user() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "🏷 Ещё предложения", "off_my")
    await btn(kb, "Меню", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def offers_back() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "🏷 Акции", "off_menu")
    await btn(kb, "Админка", "admin", "back")
    kb.adjust(1)
    return kb.as_markup()


async def offers_list(offers: list) -> InlineKeyboardMarkup:
    """Список акций для админа."""
    kb = InlineKeyboardBuilder()
    for o in offers:
        mark = "🟢" if o["active"] else "🔴"
        await btn(kb, f"{mark} #{o['id']} · {o['tg_id']}", f"off_view:{o['id']}")
    await btn(kb, "Админка", "admin", "back")
    n = len(offers)
    rows = [1] * n + [1]
    kb.adjust(*rows)
    return kb.as_markup()


async def offer_card(oid: int) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "🗑 Удалить акцию", f"off_del:{oid}")
    await btn(kb, "Назад", "off_menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def confirm_kbcast() -> InlineKeyboardMarkup:
    """Подтверждение массовой рассылки reply-клавиатуры."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "📢 Запустить рассылку", "a_kbcast_go")
    await btn(kb, "Отмена", "admin", "back")
    kb.adjust(1)
    return kb.as_markup()


async def admin_menu(manage: bool = True) -> InlineKeyboardMarkup:
    """
    manage=True  — главный админ: все кнопки, включая действия.
    manage=False — второстепенный (PAYOUT_ADMINS): видит всё, но «Кастомизация»
                   скрыта (это чистое действие). Баны/Чаты/Найти он видит, но
                   внутри кнопки-действия ему не дадут — там свой гейт.
    """
    kb = InlineKeyboardBuilder()
    await btn(kb, "Топ-25", "a_top", "top")
    await btn(kb, "🔍 Найти юзера", "a_find")
    await btn(kb, "💸 Заявки на вывод", "a_pending")
    await btn(kb, "🚩 На проверке", "a_flagged")
    await btn(kb, "📊 Сводка", "a_stats")
    await btn(kb, "Чаты", "a_chats", "chat")
    await btn(kb, "🚫 Баны", "a_bans")
    n_main = 7  # кнопок до блока manage
    if manage:
        await btn(kb, "🎁 Розыгрыши", "gw_menu")
        await btn(kb, "🎰 Казино (доступ)", "casino_admin")
        await btn(kb, "🎟 Промокоды", "promo_menu")
        await btn(kb, "🏷 Акции", "off_menu")
        await btn(kb, "🏦 Управление банком", "bank_admin")
        await btn(kb, "🎫 Цены токенов", "tok_admin")
        await btn(kb, "🎨 Кастомизация", "a_skin")
        await btn(kb, "📢 Разослать меню", "a_kbcast")
        n_main += 8
        import config as _cfg
        if _cfg.NY_EVENT_ENABLED:
            from services import settings as _st
            _von = (await _st.get("ny.voice", "1")) == "1"
            await btn(kb, f"{'🔊' if _von else '🔇'} Голос ивента", "ny_admin_voice")
            await btn(kb, "🏆 Финал ивента", "ny_admin_final")
            n_main += 2
    await btn(kb, "Назад", "menu", "back")
    # все кнопки по 2 в ряд; «Назад» всегда одна в своём ряду.
    rows = [2] * (n_main // 2)
    if n_main % 2:
        rows.append(1)
    rows.append(1)  # «Назад»
    kb.adjust(*rows)
    return kb.as_markup()


async def chat_admin_list(chats, manage: bool = True) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    for ch in chats:
        active = ch.get("referral") or ch.get("roulette") or ch.get("contest")
        mark = "🟢" if active else "⚪️"
        # Карточка (a_chat:) управляет рефералкой и существует только для чатов
        # с рефералкой. Чат без неё (только рулетка/конкурс) карточки не имеет.
        # Второстепенному все чаты некликабельны (просмотр без действий).
        if manage and ch.get("referral"):
            cb = f"a_chat:{ch['chat_id']}"
        else:
            cb = "a_noop"
        title = ch.get("title") or str(ch["chat_id"])
        await btn(kb, f"{mark} {title}", cb)
    await btn(kb, "Админка", "admin", "back")
    kb.adjust(1)
    return kb.as_markup()


async def chat_card(chat_id: int, active: bool) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    if active:
        await btn(kb, "⚪️ Отключить чат", f"a_choff:{chat_id}")
    else:
        await btn(kb, "🟢 Включить обратно", f"a_chon:{chat_id}")
    await btn(kb, "К списку", "a_chats", "back")
    kb.adjust(1)
    return kb.as_markup()


async def skin_menu() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "😀 Эмодзи", "sk_emoji")
    await btn(kb, "🏷 Названия валют", "sk_label")
    await btn(kb, "♻️ Свободные замены", "sk_free")
    await btn(kb, "⏳ Реакция ожидания", "sk_wait")
    await btn(kb, "📝 Шаблон профиля", "sk_tpl")
    await btn(kb, "🧪 Тест премиум-эмодзи", "sk_test")
    await btn(kb, "🗑 Сбросить всё", "sk_reset")
    await btn(kb, "Админка", "admin", "back")
    kb.adjust(2, 1, 1, 1, 1, 1, 1)
    return kb.as_markup()


async def slot_list(slots: dict, current: dict, prefix: str) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    for slot, (desc, _) in slots.items():
        star = " ⭐️" if current.get(f"premium.{slot}") else ""
        await btn(kb, f"{current.get(slot, '')} {desc}{star}".strip(), f"{prefix}:{slot}")
    await btn(kb, "Кастомизация", "a_skin", "back")
    kb.adjust(2)
    return kb.as_markup()


async def slot_card(slot: str, prefix: str, has_premium: bool) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    if has_premium:
        await btn(kb, "🗑 Убрать премиум", f"sk_prem_off:{slot}")
    await btn(kb, "♻️ Сброс к дефолту", f"sk_def:{prefix}:{slot}")
    await btn(kb, "Назад", "sk_emoji" if prefix == "sk_e" else "sk_label", "back")
    kb.adjust(1)
    return kb.as_markup()


async def pending_list(rows, back_cb: str = "admin") -> InlineKeyboardMarkup:
    """Кнопка на каждую заявку — прислать карточку с кнопками заново.
    back_cb: куда ведёт «Назад» — 'admin' (панель) или 'menu' (для payout-админа)."""
    kb = InlineKeyboardBuilder()
    for w in rows[:20]:
        await btn(kb, f"#{w['id']} — прислать карточку", f"a_wdcard:{w['id']}")
    await btn(kb, "Назад", back_cb, "back")
    kb.adjust(1)
    return kb.as_markup()


async def bans_panel(rows, links_mode: bool, manage: bool = True) -> InlineKeyboardMarkup:
    """
    links_mode=False — обычный вид: заголовок-строки (текст в сообщении), тут только действия.
    links_mode=True  — на месте действий появляются кнопки-ссылки tg://user на каждого.
    """
    kb = InlineKeyboardBuilder()
    if links_mode:
        for r in rows:
            name = f"@{r['username']}" if r["username"] else (r["first_name"] or str(r["tg_id"]))
            kb.button(text=f"👤 {name}", url=f"tg://user?id={r['tg_id']}")
        await btn(kb, "⬅️ Назад к списку", "a_bans")
        kb.adjust(1)
        return kb.as_markup()

    if rows:
        await btn(kb, "🔗 Ссылки на профили", "a_bans_links")
        if manage:
            await btn(kb, "♻️ Разбанить по ID", "a_unban")
    await btn(kb, "Админка", "admin", "back")
    kb.adjust(1)
    return kb.as_markup()


async def confirm(action: str) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "✅ Да", action)
    await btn(kb, "❌ Нет", "a_skin")
    kb.adjust(2)
    return kb.as_markup()


async def free_list(pairs: dict, page: int = 0) -> InlineKeyboardMarkup:
    PER = 40   # замен на страницу (с запасом от лимита 100 кнопок)
    keys = list(pairs)
    total = len(keys)
    pages = max(1, (total + PER - 1) // PER)
    page = max(0, min(page, pages - 1))
    chunk = keys[page * PER:(page + 1) * PER]

    kb = InlineKeyboardBuilder()
    for ch in chunk:
        await btn(kb, f"{ch}  ✕", f"sk_free_del:{ch}")

    # навигация (если больше одной страницы)
    nav = 0
    if pages > 1:
        if page > 0:
            await btn(kb, "◀️", f"sk_free_pg:{page - 1}")
            nav += 1
        if page < pages - 1:
            await btn(kb, "▶️", f"sk_free_pg:{page + 1}")
            nav += 1

    await btn(kb, "➕ Добавить замену", "sk_free_add")
    await btn(kb, "Кастомизация", "a_skin", "back")

    n = len(chunk)
    rows = [4] * (n // 4)
    if n % 4:
        rows.append(n % 4)
    if nav:
        rows.append(nav)
    rows += [1, 1]
    kb.adjust(*rows)
    return kb.as_markup()


async def back_menu() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "Меню", "menu", "back")
    return kb.as_markup()


async def chat_picker(chats, prefix: str) -> InlineKeyboardMarkup:
    """prefix: 'lnk' — выбор чата для реф-ссылки."""
    kb = InlineKeyboardBuilder()
    for ch in chats:
        await btn(kb, ch["title"], f"{prefix}:{ch['chat_id']}", "chat")
    await btn(kb, "Меню", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def link_card(multi: bool) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    if multi:
        await btn(kb, "🔄 Другой чат", "mylink", "chat")
    await btn(kb, "Меню", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


# ==================== РОЗЫГРЫШИ ====================
async def gw_menu() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "➕ Создать розыгрыш", "gw_new")
    await btn(kb, "🎁 Мои розыгрыши", "gw_list")
    await btn(kb, "⚖️ Страйки и баны", "gw_strikes")
    await btn(kb, "Админка", "admin", "back")
    kb.adjust(1)
    return kb.as_markup()


async def gw_reward_mode() -> InlineKeyboardMarkup:
    """Выбор режима валюты при создании."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🍄 Только грибы", "gwr:mushrooms")
    await btn(kb, "🪙 Только коины", "gwr:coins")
    await btn(kb, "🔄 На выбор (грибы/коины)", "gwr:choice")
    await btn(kb, "🎁 Обе сразу (грибы + коины)", "gwr:both")
    await btn(kb, "🎀 Другое (выдам лично)", "gwr:other")
    kb.adjust(2, 1, 1, 1)
    return kb.as_markup()


async def gw_prize_method(both: bool = False) -> InlineKeyboardMarkup:
    """Как задать призы: поровну или вручную по местам."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "⚖️ Распределить поровну", "gwp:equal")
    await btn(kb, "✏️ Задать по местам", "gwp:manual")
    kb.adjust(1)
    return kb.as_markup()


async def gw_timer_choice() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "⏰ Задать таймер", "gwt:set")
    await btn(kb, "✋ Без таймера (вручную)", "gwt:none")
    kb.adjust(1)
    return kb.as_markup()


async def gw_confirm() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "✅ Создать", "gw_save")
    await btn(kb, "❌ Отмена", "gw_menu")
    kb.adjust(2)
    return kb.as_markup()


async def gw_card(gid: int, status: str) -> InlineKeyboardMarkup:
    """Карточка розыгрыша в «Мои розыгрыши»."""
    kb = InlineKeyboardBuilder()
    if status == "draft":
        await btn(kb, "🚀 Запустить", f"gw_run:{gid}")
    if status == "running":
        await btn(kb, "👥 Участники", f"gw_members:{gid}")
        await btn(kb, "🏁 Завершить", f"gw_finish:{gid}")
    await btn(kb, "🗑 Удалить", f"gw_del:{gid}")
    await btn(kb, "К списку", "gw_list", "back")
    kb.adjust(1)
    return kb.as_markup()


async def back_to(callback: str) -> InlineKeyboardMarkup:
    """Одна кнопка «Назад» на заданный callback."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "Назад", callback, "back")
    return kb.as_markup()


async def gw_subscribe(chats: list, gid: int, ready: bool) -> InlineKeyboardMarkup:
    """
    Экран участия в ЛС: кнопки-ссылки на подписку + «Проверить и участвовать».
    ready — если True, показываем кнопку участия (после проверки).
    Всегда есть выход «☰ Меню» — чтобы не застрять на этом экране (deep-link /start
    может возвращать сюда повторно).
    """
    kb = InlineKeyboardBuilder()
    for ch in chats:
        title = ch.get("title") or "чат"
        link = ch.get("invite_link")
        if link:
            kb.button(text=f"➡️ {title}", url=link)
    await btn(kb, "✅ Проверить подписку", f"gwjoin:{gid}")
    await btn(kb, "☰ Главное меню", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def gw_currency_choice(gid: int) -> InlineKeyboardMarkup:
    """Выбор валюты для режима choice."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🍄 Грибы", f"gwcur:{gid}:mushrooms")
    await btn(kb, "🪙 Коины", f"gwcur:{gid}:coins")
    await btn(kb, "☰ Главное меню", "menu", "back")
    kb.adjust(2, 1)
    return kb.as_markup()


# ==================== REPLY-КЛАВИАТУРА ====================
def menu_reply(selective: bool = False) -> ReplyKeyboardMarkup:
    """
    Reply-клавиатура внизу: одна кнопка «☰ Меню».

    selective=True (для групп): клавиатура показывается ТОЛЬКО тому, на чьё
    сообщение бот ответил (reply) или кого упомянул — то есть приватно вызвавшему.
    В личке selective не нужен.

    is_persistent НЕ ставим: с ним Telegram ломает нативную кнопку
    сворачивания/разворачивания (видна, но не жмётся — подтверждено багтрекером
    Telegram). Кнопка сворачивания для пользователя важнее вечного залипания.
    """
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="☰ Меню")]],
        resize_keyboard=True,
        selective=selective,
        input_field_placeholder="Жми ☰ Меню или пиши сообщение")


async def gw_skip_photo(step: str) -> InlineKeyboardMarkup:
    """Кнопка «Без фото» на шаге фото розыгрыша. step: announce|finish."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "⏭ Без фото", f"gwphoto_skip:{step}")
    await btn(kb, "Отмена", "gw_menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def to_menu() -> InlineKeyboardMarkup:
    """Одна кнопка «☰ Главное меню» — выход в главное меню из любого тупика."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "☰ Главное меню", "menu", "back")
    return kb.as_markup()


# ==================== КАЗИНО ====================
async def casino_menu() -> InlineKeyboardMarkup:
    """Верхнее меню казино: Игры / Статистика."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🎮 Игры", "casino_games")
    await btn(kb, "📊 Статистика", "casino_stats")
    await btn(kb, "Назад", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def casino_games() -> InlineKeyboardMarkup:
    """Меню игр: две категории — одиночные и PvP."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🎲 Одиночные", "games_solo")
    await btn(kb, "⚔️ PvP (на двоих)", "games_pvp")
    await btn(kb, "Назад", "casino", "back")
    kb.adjust(1)
    return kb.as_markup()


async def games_solo() -> InlineKeyboardMarkup:
    """Одиночные игры против казино."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "📦 Кейсы", "casino_cases")
    await btn(kb, "🎡 Рулетка", "wheel")
    await btn(kb, "🃏 Карточки", "mines")
    await btn(kb, "Назад", "casino_games", "back")
    kb.adjust(1)
    return kb.as_markup()


async def games_pvp() -> InlineKeyboardMarkup:
    """PvP-игры между игроками."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "❌ Крестики-нолики", "ttt_new")
    await btn(kb, "🤓 Камень-ножницы-бумага", "rps_new_dm")
    await btn(kb, "⚓ Морской бой", "navy_new_dm")
    await btn(kb, "Назад", "casino_games", "back")
    kb.adjust(1)
    return kb.as_markup()


async def wheel_again(bet: int, cur: str) -> InlineKeyboardMarkup:
    """После спина колеса: крутить снова той же ставкой или назад."""
    kb = InlineKeyboardBuilder()
    await btn(kb, f"🎡 Крутить ещё ({bet:,})".replace(",", " "), f"wheelspin:{bet}:{cur}")
    await btn(kb, f"🎡 ×5 ({bet*5:,})".replace(",", " "), f"wheelspin5:{bet}:{cur}")
    await btn(kb, "🎰 Другая ставка", "wheel")
    await btn(kb, "Меню", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def wheel_back() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "Казино", "casino", "back")
    return kb.as_markup()


async def wheel_menu(style: str) -> InlineKeyboardMarkup:
    """Меню рулетки: переключатель стиля анимации + назад."""
    kb = InlineKeyboardBuilder()
    label = "🎞 Анимация: барабан" if style == "drum" else "🎞 Анимация: бегунок"
    await btn(kb, label, "wheel_anim_toggle")
    await btn(kb, "Казино", "casino", "back")
    kb.adjust(1)
    return kb.as_markup()


async def casino_cases(cases: list) -> InlineKeyboardMarkup:
    """Список кейсов. cases: [(key, название, цена_в_грибах)]."""
    kb = InlineKeyboardBuilder()
    for key, title, price in cases:
        await btn(kb, f"{title} — {price:,}".replace(",", " "), f"case:{key}")
    await btn(kb, "Назад", "casino", "back")
    kb.adjust(1)
    return kb.as_markup()


async def case_currency(case_key: str) -> InlineKeyboardMarkup:
    """Выбор валюты оплаты кейса + пакет ×5."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🍄 Грибами", f"casebuy:{case_key}:mushrooms")
    await btn(kb, "🪙 Коинами", f"casebuy:{case_key}:coins")
    await btn(kb, "🍄 ×5 Грибами", f"casebuy5:{case_key}:mushrooms")
    await btn(kb, "🪙 ×5 Коинами", f"casebuy5:{case_key}:coins")
    await btn(kb, "Назад", "casino_cases", "back")
    kb.adjust(2, 2, 1)
    return kb.as_markup()


async def case_again(case_key: str) -> InlineKeyboardMarkup:
    """После открытия: открыть ещё или назад."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🔁 Открыть ещё", f"case:{case_key}")
    await btn(kb, "📦 К кейсам", "casino_cases")
    await btn(kb, "Меню", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def casino_admin_toggle(enabled: bool, anim_eph: bool = False) -> InlineKeyboardMarkup:
    """Переключатель доступа к казино + тумблер эфемерной анимации (тестовый)."""
    kb = InlineKeyboardBuilder()
    state = "🟢 Открыто всем" if enabled else "🔴 Только админ"
    await btn(kb, f"Казино: {state} (переключить)", "casino_toggle")
    anim_state = "🟢 вкл" if anim_eph else "🔴 выкл"
    await btn(kb, f"Анимация в чате приватно: {anim_state}", "casino_anim_toggle")
    await btn(kb, "Админка", "admin", "back")
    kb.adjust(1)
    return kb.as_markup()


# ==================== ПРОМОКОДЫ ====================
async def promo_menu() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "📋 Все промо", "promo_all")
    await btn(kb, "➕ Создать промо", "promo_new")
    await btn(kb, "Админка", "admin", "back")
    kb.adjust(1)
    return kb.as_markup()


async def promo_kind() -> InlineKeyboardMarkup:
    """Выбор валюты выдачи промокода. По одному эмодзи на кнопку (премиум)."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🔁 По курсу", "pkind:rate")
    await btn(kb, "🍄 Только грибы", "pkind:mushrooms")
    await btn(kb, "🪙 Только коины", "pkind:coins")
    await btn(kb, "🍄🪙 Грибы и коины (вручную)", "pkind:both")
    kb.adjust(1)
    return kb.as_markup()


async def promo_rate_mode() -> InlineKeyboardMarkup:
    """По курсу: коины считать автоматически или задать вручную."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🔁 Коины по курсу (авто)", "prate:auto")
    await btn(kb, "✏️ Коины вручную", "prate:manual")
    kb.adjust(1)
    return kb.as_markup()


async def promo_back() -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "Назад", "promo_menu", "back")
    return kb.as_markup()


async def promo_list_kb(rows) -> InlineKeyboardMarkup:
    """Список промо: активные кликабельны (открыть карточку с удалением)."""
    from services import promo as promo_svc
    kb = InlineKeyboardBuilder()
    for p in rows:
        # активные кликабельны, просроченные — просто в тексте (кнопкой удалить тоже даём)
        flag = "🔴" if not promo_svc.is_active(p) else "🟢"
        await btn(kb, f"{flag} {p['code']}", f"promo_view:{p['id']}")
    await btn(kb, "Назад", "promo_menu", "back")
    kb.adjust(1)
    return kb.as_markup()


async def promo_card(pid: int) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    await btn(kb, "🗑 Удалить", f"promo_del:{pid}")
    await btn(kb, "Назад", "promo_all", "back")
    kb.adjust(1)
    return kb.as_markup()


# ==================== КАРТОЧКИ (mines) ====================
async def mines_bet(bets: list) -> InlineKeyboardMarkup:
    """Выбор ставки для карточек."""
    kb = InlineKeyboardBuilder()
    for b in bets:
        await btn(kb, f"{b:,}".replace(",", " "), f"mbet:{b}")
    await btn(kb, "Казино", "casino", "back")
    kb.adjust(1)
    return kb.as_markup()


async def mines_field(presets: dict, bet: int) -> InlineKeyboardMarkup:
    """Выбор поля (пресета) после ставки."""
    kb = InlineKeyboardBuilder()
    for key, (total, mines, label) in presets.items():
        await btn(kb, label, f"mfield:{bet}:{key}")
    await btn(kb, "Назад", "mines", "back")
    kb.adjust(1)
    return kb.as_markup()


async def mines_grid(total: int, opened: dict, mult: float = 1.0,
                     can_cashout: bool = False, cols: int = None) -> InlineKeyboardMarkup:
    """
    Игровое поле + кнопка «Забрать» снизу. opened: {index: '💎'|'💣'}.
    Неоткрытые — пустые кнопки. Раскладка до 6 в ряд.
    """
    import math
    if cols is None:
        cols = {9: 3, 16: 4, 25: 5, 36: 6}.get(total, min(6, int(math.isqrt(total)) or 1))
    kb = InlineKeyboardBuilder()
    for i in range(total):
        if i in opened:
            await btn(kb, opened[i], "mnoop")
        else:
            # закрытая карта — видимый символ (невидимый \u2063 Telegram иногда
            # схлопывал, и кнопка переставала нажиматься). 🎴 надёжно кликается.
            await btn(kb, "🎴", f"mopen:{i}")
    rows = [cols] * ((total + cols - 1) // cols)
    if can_cashout:
        await btn(kb, f"💰 Забрать (×{mult:g})", "mcashout")
        rows.append(1)
    kb.adjust(*rows)
    return kb.as_markup()


async def mines_after() -> InlineKeyboardMarkup:
    """После раунда: играть ещё (та же ставка+поле) или к настройкам."""
    kb = InlineKeyboardBuilder()
    await btn(kb, "🔁 Играть ещё", "magain")
    await btn(kb, "⚙️ Настройки", "mines")
    await btn(kb, "Меню", "menu", "back")
    kb.adjust(1)
    return kb.as_markup()
