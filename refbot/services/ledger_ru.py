"""Русские названия операций леджера (reason -> человекочитаемое) для админ-карточек."""

REASON_RU = {
    # вывод / банк / копилка
    "wd_hold": "Вывод: заморозка",
    "wd_hold_return": "Вывод: возврат",
    "bank_exch_in": "Обмен в банке (+)",
    "bank_exch_out": "Обмен в банке (−)",
    "piggy_deposit": "Копилка: вклад",
    "piggy_withdraw": "Копилка: снятие",
    "piggy_smash": "Копилка: разбита",
    # рулетка / колесо / кейсы / мины
    "roulette": "Рулетка (!шайн)",
    "wheel_bet": "Колесо: ставка",
    "wheel_win": "Колесо: выигрыш",
    "cch_wheel_bet": "Колесо (чат): ставка",
    "cch_wheel_win": "Колесо (чат): выигрыш",
    "case_buy": "Кейс: покупка",
    "case_win": "Кейс: выигрыш",
    "cch_case_bet": "Кейс (чат): ставка",
    "cch_case_win": "Кейс (чат): выигрыш",
    "mines_bet": "Мины: ставка",
    "mines_win": "Мины: выигрыш",
    "cch_mines_bet": "Мины (чат): ставка",
    # pvp-игры
    "match_stake": "Матч: ставка",
    "match_win": "Матч: выигрыш",
    "match_refund": "Матч: возврат",
    "rps_win": "Камень-ножницы: выигрыш",
    "quiz_win": "Викторина: выигрыш",
    # кражи / подарки
    "steal_success": "Кража: успех",
    "steal_defended": "Кража: отбита",
    "steal_penalty": "Кража: штраф",
    "gift_in": "Подарок получен",
    "gift_out": "Подарок отправлен",
    # магазин / акции / токены / титулы
    "shop_buy": "Магазин: покупка",
    "offer_buy": "Акция: покупка",
    "offer_get": "Акция: получено",
    "offer_bonus": "Акция: бонус",
    "token_buy": "Покупка токенов",
    "title_buy": "Покупка титула",
    # начисления
    "salary": "Зарплата",
    "bonus": "Бонус",
    "referral": "Реферал",
    "giveaway": "Розыгрыш",
    "contest": "Конкурс",
    "admin_adjust": "Правка админом",
    "adjust": "Правка админом",
    # хэллоуин
    "boo_treat": "Хэллоуин: угощение",
    "curse_glutton": "Проклятие: обжора",
    "curse_leak": "Проклятие: дыра",
    # новогодний ивент
    "ny_advent": "НГ: адвент",
    "ny_gift": "НГ: подарок (мешок)",
    "ny_give_in": "НГ: подарок получен",
    "ny_give_back": "НГ: подарок другу (возврат)",
    "ny_sack_buy": "НГ: мешок (покупка)",
    "ny_sack_win": "НГ: мешок (дроп)",
    "ny_heist_win": "НГ: удачный налёт",
    "ny_heist_loss": "НГ: ограблен",
    "ny_heist_defend": "НГ: отбил налёт",
    "ny_heist_shame": "НГ: налёт отбит, утешили",
    "ny_heist_ash": "НГ: угли после налёта",
    "ny_give_melt": "НГ: угли растаяли",
    "ny_raid": "НГ: вылазка",
    "ny_convert": "НГ: обмен валюты на старте финала",
    "ny_final_prize": "НГ: приз финала",
    "ny_shop_santa": "НГ: магазин Санты",
    "ny_shop_grinch": "НГ: магазин Гринча",
    "ny_shop_santa_win": "НГ: магазин Санты (товар)",
    "ny_shop_grinch_win": "НГ: магазин Гринча (товар)",
}


def ru_reason(reason: str) -> str:
    """reason -> русское название; для переводов вида transfer_12345 режем хвост."""
    if reason in REASON_RU:
        return REASON_RU[reason]
    if reason.startswith("transfer"):
        return "Перевод"
    return reason
