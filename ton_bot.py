"""SkyTon — ربات فروش TON با پرداخت کارت‌به‌کارت و تأیید ادمین.
pip install "python-telegram-bot>=21,<23" "tonutils>=2,<3" python-dotenv

.env: BOT_TOKEN, ADMIN_ID, MNEMONIC, CARD_INFO, SUPPORT (مثلاً @my_support),
TURSO_DATABASE_URL, TURSO_AUTH_TOKEN
اختیاری: TESTNET (پیش‌فرض 1)، TONCENTER_KEY, MIN_TON, MAX_TON,
MARKUP_PERCENT, NOBITEX_SYMBOL
همه چیز با دکمه است؛ ادمین دکمه‌ی «پنل ادمین» را در منو می‌بیند.
مقادیر .env فقط پیش‌فرض‌اند؛ بعداً از پنل تغییر می‌کنند.
"""
import asyncio, html, inspect, logging, os, re, sqlite3, time
from decimal import Decimal, InvalidOperation

import httpx
from dotenv import load_dotenv
from telegram import InlineKeyboardButton as Btn, InlineKeyboardMarkup as Kb, Update
from telegram.ext import (Application, CallbackQueryHandler, CommandHandler,
                          ContextTypes, MessageHandler, filters)
from ton_core import Address, NetworkGlobalID
from tonutils.clients import ToncenterClient
from tonutils.contracts import SeqnoGuard, WalletV5R1

load_dotenv()
logging.basicConfig(level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)  # تا توکن در لاگ نیاید

TOKEN = os.environ["BOT_TOKEN"]
ADMIN = int(os.environ["ADMIN_ID"])
MNEMONIC = os.environ["MNEMONIC"]
TESTNET = os.getenv("TESTNET", "1") == "1"
EXPIRE = 20 * 60  # مهلت فرستادن رسید
FEE = 50_000_000  # حدود 0.05 برای کارمزد
SYMBOL = os.getenv("NOBITEX_SYMBOL", "gram")
DEFAULTS = {  # قابل تغییر از پنل ادمین
    "markup": os.getenv("MARKUP_PERCENT", "7"),
    "card": os.environ["CARD_INFO"],
    "support": os.environ["SUPPORT"],
    "holder": os.getenv("CARD_HOLDER", "رهام کمالزاده"),
    "min": os.getenv("MIN_TON", "1"),
    "max": os.getenv("MAX_TON", "20"),
}
LABELS = {"markup": "درصد سود", "card": "شماره کارت و نام صاحب کارت",
          "support": "آیدی پشتیبانی", "holder": "نام صاحب کارت", "min": "حداقل خرید", "max": "حداکثر خرید"}
cache = {"at": 0.0, "price": 0}

# ---------- اتصال به Turso از طریق HTTP ----------
def _encode(v):
    if v is None:
        return {"type": "null"}
    if isinstance(v, int):
        return {"type": "integer", "value": str(v)}
    if isinstance(v, float):
        return {"type": "float", "value": v}
    return {"type": "text", "value": str(v)}


def _decode(c):
    if c["type"] == "null":
        return None
    if c["type"] == "integer":
        return int(c["value"])
    if c["type"] == "float":
        return float(c["value"])
    return c.get("value")


class Result:
    def __init__(self, data):
        self.rows = [tuple(_decode(c) for c in row) for row in data["rows"]]
        self.rowcount = data["affected_row_count"]
        self.lastrowid = int(data.get("last_insert_rowid") or 0)

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class TursoDB:
    def __init__(self, url, token):
        url = url.strip().replace("libsql://", "https://", 1).rstrip("/")
        self.http = httpx.Client(
            base_url=url, timeout=10,
            headers={"Authorization": f"Bearer {token.strip()}"})

    def execute(self, sql, args=()):
        # هر دستور جدا ثبت می‌شود (autocommit). عمداً تکرار خودکار ندارد
        # تا یک نوشتن دو بار انجام نشود.
        r = self.http.post("/v2/pipeline", json={"requests": [
            {"type": "execute",
             "stmt": {"sql": sql, "args": [_encode(a) for a in args]}},
            {"type": "close"}]})
        r.raise_for_status()
        first = r.json()["results"][0]
        if first["type"] == "error":
            message = first["error"]["message"]
            if "UNIQUE constraint" in message:
                raise sqlite3.IntegrityError(message)
            raise sqlite3.OperationalError(message)
        return Result(first["response"]["result"])

    def commit(self):
        pass  # لازم نیست؛ فقط برای سازگاری


# ---------- دیتابیس ----------
db = TursoDB(os.environ["TURSO_DATABASE_URL"], os.environ["TURSO_AUTH_TOKEN"])
db.execute("""CREATE TABLE IF NOT EXISTS orders(
    id INTEGER PRIMARY KEY, user INTEGER, amount TEXT, toman INTEGER,
    address TEXT, status TEXT, created REAL, receipt TEXT UNIQUE,
    file_id TEXT, kind TEXT, note TEXT, tx TEXT, memo TEXT)""")
db.execute("CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT)")
settings = dict(db.execute("SELECT k,v FROM settings").fetchall())  # کش تنظیمات
lock = asyncio.Lock()


def cfg(key):
    return settings.get(key, DEFAULTS.get(key))


def save(key, value):
    db.execute("INSERT OR REPLACE INTO settings VALUES(?, ?)", (key, value))
    settings[key] = value
    cache["at"] = 0.0  # قیمت دوباره حساب شود


async def price():
    """قیمت فروش هر GRAM به تومان؛ صفر یعنی فروش بسته است."""
    if cfg("sale") == "off":
        return 0
    if time.time() - cache["at"] < 30:  # کش، برای رعایت محدودیت نوبیتکس
        return cache["price"]
    try:
        async with httpx.AsyncClient(timeout=10) as http:
            r = await http.get(
                "https://apiv2.nobitex.ir/market/stats",
                params={"srcCurrency": SYMBOL, "dstCurrency": "rls"},
                headers={"User-Agent": "TraderBot/TonSaleBot-1.0"})
        r.raise_for_status()
        stats = r.json()["stats"][f"{SYMBOL}-rls"]
        if stats.get("isClosed"):
            return 0
        rial = Decimal(stats["latest"])
        if rial <= 0:
            return 0
        value = int(rial / 10 * (1 + Decimal(cfg("markup")) / 100))  # ریال به تومان + سود
    except Exception:
        logging.exception("price fetch failed")
        return 0  # با قیمت قدیمی نمی‌فروشیم
    cache.update(at=time.time(), price=value)
    return value


SHOP = "SkyTon"


def B(label, data=None, style=None, url=None):
    """دکمه‌ی شیشه‌ای رنگی: success سبز، primary آبی، danger قرمز."""
    return Btn(label, callback_data=data, url=url,
               api_kwargs={"style": style} if style else None)


def esc(value):
    return html.escape(str(value))


def explorer(path):
    return f"https://{'testnet.' if TESTNET else ''}tonviewer.com/{path}"


async def tx_hash(message_hash):
    """هش تراکنش واقعی را از روی هش پیام پیدا می‌کند؛ اگر نشد None."""
    base = f"https://{'testnet.' if TESTNET else ''}tonapi.io"
    for _ in range(6):
        try:
            async with httpx.AsyncClient(timeout=10) as http:
                r = await http.get(f"{base}/v2/blockchain/messages/{message_hash}/transaction")
            if r.status_code == 200:
                return r.json()["hash"]
        except Exception:
            logging.warning("tx lookup failed", exc_info=True)
        await asyncio.sleep(3)
    return None


async def notify_sent(bot, chat, oid, amount, address, tx, extra=""):
    """رسید واریز با دکمه‌ی مشاهده‌ی تراکنش."""
    if tx:
        link = B("🔎 مـشـاهـده تـراکـنـش", url=explorer(f"transaction/{tx}"), style="primary")
    else:
        link = B("👛 مـشـاهـده کـیـف پـول", url=explorer(address), style="primary")
    body = (f"✅ <b>واریز موفق | {SHOP}</b>\n━━━━━━━━━━━━━━━\n"
            f"🧾 سفارش: <code>#{oid}</code>\n💎 مقدار: <b>{esc(amount)} GRAM</b>\n"
            f"👛 مقصد:\n<code>{esc(address)}</code>\n")
    if tx:
        body += f"🔗 هش تراکنش:\n<code>{esc(tx)}</code>\n"
    body += f"━━━━━━━━━━━━━━━\n{extra or 'از خرید شما ممنونیم 🌟'}"
    await tell(bot, chat, body, parse_mode="HTML", reply_markup=Kb([[link]]))


def nano(amount):
    return int(Decimal(amount) * 10**9)


def move(oid, old, new):
    """تغییر وضعیت فقط یک بار (جلوگیری از ارسال دوباره)."""
    cur = db.execute("UPDATE orders SET status=? WHERE id=? AND status=?", (new, oid, old))
    db.commit()
    return cur.rowcount == 1


def reserved(uid):
    """مقداری که برای سفارش‌های باز دیگران کنار گذاشته شده."""
    rows = db.execute(
        "SELECT amount FROM orders WHERE status IN ('review','sending','check') "
        "OR (status='waiting' AND created>? AND user!=?)",
        (time.time() - EXPIRE, uid)).fetchall()
    return sum(nano(a) + FEE for (a,) in rows)


def buttons(oid, status):
    if status == "review":
        rows = [[B("✅ تأیید و ارسال", f"ok:{oid}", "success"),
                 B("❌ رد", f"no:{oid}", "danger")]]
    else:  # check: نتیجه‌ی ارسال معلوم نیست
        rows = [[B("✔️ ارسال شده بود", f"done:{oid}", "success")],
                [B("🔁 ارسال دوباره", f"ask:{oid}", "primary")],
                [B("❌ رد", f"no:{oid}", "danger")]]
    return Kb(rows)


async def tell(bot, chat, message, **kw):
    """ارسال پیام؛ خطای تلگرام نباید روند سفارش را خراب کند."""
    try:
        await bot.send_message(chat, message, **kw)
        return True
    except Exception:
        logging.exception("message to %s failed", chat)
        return False


async def show_order(bot, oid):
    """رسید و دکمه‌های سفارش را برای ادمین می‌فرستد."""
    user, amount, toman, address, status, file_id, kind, note, memo = db.execute(
        "SELECT user,amount,toman,address,status,file_id,kind,note,memo "
        "FROM orders WHERE id=?", (oid,)).fetchone()
    caption = (f"سفارش #{oid} ({status})\nکاربر: {user}\n{note or ''}\n"
               f"{amount} GRAM = {toman:,} تومان\n{address}\nممو: {memo or 'ندارد'}\n\n")
    caption += ("⚠️ اول واریز را در حساب بانکی چک کن، نه فقط عکس."
                if status == "review" else
                "⚠️ قبل از هر کاری کیف پول را در Tonviewer چک کن.")
    markup = buttons(oid, status)
    try:
        if file_id:
            send = bot.send_document if kind == "document" else bot.send_photo
            await send(ADMIN, file_id, caption=caption, reply_markup=markup)
        else:
            await bot.send_message(ADMIN, caption, reply_markup=markup)
    except Exception:
        logging.exception("could not show order %s to admin; use admin panel", oid)


def menu(uid):
    rows = [[B("🛒 خـریـد مـحـصـول", "m:shop", "success")],
            [B("📞 پـشـتـیـبـانـی", "m:support", "primary")]]
    if uid == ADMIN:
        rows.append([B("⚙️ پـنـل ادمـیـن", "m:admin")])
    return Kb(rows)


HOME = [B("🔙 بــرگـشـت", "m:home")]
CANCEL = Kb([[B("❌ انـصـراف", "m:home", "danger")]])
WELCOME = (f"🌟 <b>به {SHOP} خوش آمدید!</b> 🌟\n\n"
           "💎 خرید تون (GRAM) با تحویل سریع به کیف پول شخصی شما 🚀\n"
           "🔎 بعد از واریز، لینک تراکنش برایتان ارسال می‌شود.\n\n"
           "🔻 از منوی زیر انتخاب کنید:")
async def start(u: Update, c: ContextTypes.DEFAULT_TYPE):
    c.user_data.clear()
    await u.effective_message.reply_text(
        WELCOME, parse_mode="HTML", reply_markup=menu(u.effective_user.id))


async def menu_button(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    await q.answer()
    key, uid = q.data.split(":")[1], q.from_user.id
    reply = u.effective_message.reply_text
    c.user_data.clear()
    if key == "admin" and uid == ADMIN:
        body, keys = panel()
        return await reply(body, reply_markup=keys)
    if key == "support":
        return await reply(f"📞 <b>پشتیبانی {SHOP}</b>\n\n{esc(cfg('support'))}",
                           parse_mode="HTML", reply_markup=Kb([HOME]))
    if key == "shop":
        return await reply(
            "💎 <b>خرید رمز ارز</b>\n\n🔻 ارز مورد نظر را انتخاب کنید:", parse_mode="HTML",
            reply_markup=Kb([[B("💎 خـریـد ارز تـون (GRAM)", "m:buy", "primary")], HOME]))
    if key == "buy":
        now = await price()
        if not now:
            return await reply(f"⛔️ فروش فعلاً بسته است.\nپشتیبانی: {cfg('support')}",
                               reply_markup=Kb([HOME]))
        c.user_data["buy"] = True
        return await reply(
            f"💎 <b>تون‌کوین (GRAM) — کیف پول شخصی</b>\n\n"
            f"💰 قیمت هر واحد: <b>{now:,}</b> تومان\n"
            f"🔢 حداقل: {cfg('min')} | حداکثر: {cfg('max')}\n\n"
            "✍️ مقدار مورد نظر را ارسال کنید:", parse_mode="HTML", reply_markup=CANCEL)
    await reply(WELCOME, parse_mode="HTML", reply_markup=menu(uid))


def panel():
    on = cfg("sale") != "off"
    info = "\n".join(f"{LABELS[k]}: {cfg(k)}" for k in LABELS)
    keys = [[B(f"✏️ {LABELS[k]}", f"adm:{k}", "primary")] for k in LABELS]
    keys.append([B("⛔️ بستن فروش" if on else "✅ باز کردن فروش",
                   f"adm:{'off' if on else 'on'}", "danger" if on else "success")])
    keys.append([B("📋 سفارش‌های باز", "adm:pending", "success"),
                 B("👛 موجودی کیف پول", "adm:wallet", "success")])
    keys.append(HOME)
    return f"⚙️ پنل ادمین {SHOP}\nفروش: {'باز' if on else 'بسته'}\n\n{info}", Kb(keys)


async def admin_button(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    if q.from_user.id != ADMIN:
        return await q.answer()
    await q.answer()
    key = q.data.split(":")[1]
    c.user_data.clear()
    if key in LABELS:
        c.user_data["edit"] = key
        return await tell(c.bot, ADMIN, f"مقدار جدید «{LABELS[key]}» را بفرست.",
                          reply_markup=Kb([[B("❌ لغو", "m:admin", "danger")]]))
    if key == "pending":
        return await show_pending(c.bot)
    if key == "wallet":
        try:
            wallet = c.application.bot_data["wallet"]
            await wallet.refresh()
            return await tell(
                c.bot, ADMIN, f"موجودی: {Decimal(wallet.balance) / 10**9} GRAM\n"
                f"{wallet.address.to_str(is_bounceable=False)}")
        except Exception:
            logging.exception("balance check failed")
            return await tell(c.bot, ADMIN, "موجودی خوانده نشد. دوباره بزن.")
    save("sale", key)
    body, keys = panel()
    await tell(c.bot, ADMIN, body, reply_markup=keys)


async def set_value(u: Update, c: ContextTypes.DEFAULT_TYPE, value):
    key = c.user_data["edit"]
    try:
        if key in ("markup", "min", "max"):
            number = Decimal(value.replace("٫", "."))
            if key == "markup":
                ok = 0 <= number <= 100
            elif key == "min":
                ok = Decimal("0.01") <= number <= Decimal(cfg("max"))
            else:
                ok = Decimal(cfg("min")) <= number <= 100000
            if not ok:
                raise InvalidOperation
            value = f"{number.quantize(Decimal('0.01')).normalize():f}"
        elif key == "card" and (sum(ch.isdigit() for ch in value) < 16 or len(value) > 200):
            raise InvalidOperation
        elif key in ("support", "holder") and len(value) > 64:
            raise InvalidOperation
    except InvalidOperation:
        return await u.message.reply_text(
            "مقدار نامعتبر است. دوباره بفرست.",
            reply_markup=Kb([[B("❌ لغو", "m:admin", "danger")]]))
    save(key, value)
    c.user_data.clear()
    body, keys = panel()
    await u.message.reply_text("ذخیره شد ✅\n\n" + body, reply_markup=keys)


async def show_pending(bot):
    rows = db.execute("SELECT id FROM orders WHERE status IN ('review','check') "
                      "ORDER BY id LIMIT 20").fetchall()
    if not rows:
        return await tell(bot, ADMIN, "سفارش بازی نیست.")
    for (oid,) in rows:
        await show_order(bot, oid)


async def text(u: Update, c: ContextTypes.DEFAULT_TYPE):
    msg, data = u.message.text.strip(), c.user_data
    uid = u.effective_user.id
    if uid == ADMIN and "edit" in data:
        return await set_value(u, c, msg)
    if "buy" not in data:
        return await start(u, c)
    if not await price():
        return await u.message.reply_text(f"فروش فعلاً بسته است.\nپشتیبانی: {cfg('support')}")
    if "amount" not in data:
        low, high = Decimal(cfg("min")), Decimal(cfg("max"))
        try:
            amount = Decimal(msg.replace("٫", ".")).quantize(Decimal("0.01"))
            if not low <= amount <= high:
                raise InvalidOperation
        except InvalidOperation:
            return await u.message.reply_text(f"یک عدد بین {low} و {high} بفرست.",
                                             reply_markup=CANCEL)
        data["amount"] = amount
        return await u.message.reply_text("آدرس کیف پول TON خودت را بفرست:",
                                         reply_markup=CANCEL)
    if "address" not in data:
        try:
            Address(msg)
        except Exception:
            return await u.message.reply_text("آدرس معتبر نیست. دوباره بفرست.",
                                             reply_markup=CANCEL)
        data["address"] = msg
        return await u.message.reply_text(
            "اگر کیف پولت ممو (Memo / Comment) دارد، دقیق همان را بفرست.\n"
            "⚠️ برای صرافی‌ها معمولاً لازم است و بدون آن واریز گم می‌شود.",
            reply_markup=Kb([[B("ممو ندارم", "nomemo", "success")],
                             [B("❌ انـصـراف", "m:home", "danger")]]))
    if len(msg) > 120:
        return await u.message.reply_text("ممو خیلی طولانی است. دوباره بفرست.")
    await create_order(u, c, msg)


async def no_memo(u: Update, c: ContextTypes.DEFAULT_TYPE):
    await u.callback_query.answer()
    if "address" in c.user_data:
        await create_order(u, c, "")


async def create_order(u: Update, c: ContextTypes.DEFAULT_TYPE, memo):
    data, uid, reply = c.user_data, u.effective_user.id, u.effective_message.reply_text
    amount, address = data["amount"], data["address"]
    now = await price()
    if not now:
        return await reply(f"فروش فعلاً بسته است.\nپشتیبانی: {cfg('support')}")
    try:  # قبل از گرفتن پول، موجودی کافی باشد
        wallet = c.application.bot_data["wallet"]
        await wallet.refresh()
        free = wallet.balance - reserved(uid)
    except Exception:
        logging.exception("balance check failed")
        return await reply("خطای موقت. چند لحظه بعد ممو را بفرست یا دکمه را دوباره بزن.")
    data.clear()
    if free < nano(amount) + FEE:
        return await reply(
            f"الان این مقدار موجود نیست. مقدار کمتری بفرست.\nپشتیبانی: {cfg('support')}")
    toman = int(amount * now)
    db.execute("UPDATE orders SET status='cancelled' WHERE user=? AND status='waiting'", (uid,))
    cur = db.execute(
        "INSERT INTO orders(user,amount,toman,address,memo,status,created) "
        "VALUES(?,?,?,?,?,'waiting',?)",
        (uid, str(amount), toman, address, memo, time.time()))
    db.commit()
    card = cfg("card")
    found = re.search(r"(?:\d[ -]?){15}\d", card)
    copy = [f"<code>{esc(found.group())}</code>"] if found else []
    await reply(
        f"🧾 <b>فاکتور {SHOP} — سفارش #{cur.lastrowid}</b>\n━━━━━━━━━━━━━━━\n"
        f"💎 مقدار: <b>{amount} GRAM</b>\n"
        f"👛 آدرس:\n<code>{esc(address)}</code>\n"
        f"📝 ممو: <code>{esc(memo or 'ندارد')}</code>\n"
        f"💰 مبلغ: <b>{toman:,}</b> تومان\n━━━━━━━━━━━━━━━\n"
        + "\n".join([f"💳 {esc(card)}"] + copy + [f"👤 به نام: <b>{esc(cfg('holder'))}</b>"]) +
        "\n\n⏱ تا ۲۰ دقیقه <b>عکس رسید</b> را همین‌جا بفرستید.",
        parse_mode="HTML", reply_markup=CANCEL)


async def receipt(u: Update, c: ContextTypes.DEFAULT_TYPE):
    who, m = u.effective_user, u.message
    row = db.execute(
        "SELECT id,created FROM orders WHERE user=? AND status='waiting'",
        (who.id,)).fetchone()
    if not row:
        return await m.reply_text(
            f"سفارش بازی نداری.\nاگر واریز کرده‌ای: {cfg('support')}",
            reply_markup=menu(who.id))
    oid, created = row
    kind = "photo" if m.photo else "document"
    file = m.photo[-1] if m.photo else m.document
    try:
        db.execute("UPDATE orders SET receipt=?, file_id=?, kind=?, note=? WHERE id=?",
                   (file.file_unique_id, file.file_id, kind,
                    who.full_name + (" ⏰ رسید بعد از مهلت؛ قیمت را چک کن"
                                     if time.time() - created > EXPIRE else ""), oid))
    except sqlite3.IntegrityError:
        return await m.reply_text(f"این رسید قبلاً استفاده شده.\nپشتیبانی: {cfg('support')}")
    move(oid, "waiting", "review")
    await m.reply_text(f"رسید سفارش #{oid} ثبت شد. منتظر تأیید باش.\nپشتیبانی: {cfg('support')}")
    await show_order(c.bot, oid)


async def decide(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    if q.from_user.id != ADMIN:
        return await q.answer()
    action, oid = q.data.split(":")
    oid = int(oid)
    row = db.execute("SELECT user,amount,address,status FROM orders WHERE id=?",
                     (oid,)).fetchone()
    allowed = {"ok": ("review",), "no": ("review", "check"), "done": ("check",),
               "ask": ("check",), "again": ("check",)}
    if not row or row[3] not in allowed[action]:
        return await q.answer("این دکمه دیگر معتبر نیست. از پنل «سفارش‌های باز» را بزن.", show_alert=True)
    user, amount, address, status = row
    if action == "ask":
        await q.answer()
        return await tell(
            c.bot, ADMIN,
            f"#{oid}: مطمئنی در Tonviewer چنین تراکنشی نیست؟ ارسال دوباره‌ی اشتباه برنمی‌گردد.",
            reply_markup=Kb([[B("بله، دوباره بفرست", f"again:{oid}", "danger")]]))
    new = {"ok": "sending", "again": "sending", "no": "rejected", "done": "sent"}[action]
    if not move(oid, status, new):
        return await q.answer("این سفارش قبلاً بررسی شده.", show_alert=True)
    await q.answer()
    try:
        await q.edit_message_reply_markup(None)
    except Exception:
        logging.warning("could not remove buttons of order %s", oid)
    if action == "no":
        await tell(c.bot, user, f"سفارش #{oid} رد شد. پشتیبانی: {cfg('support')}")
        return await tell(c.bot, ADMIN, f"#{oid} رد شد.")
    if action == "done":
        await notify_sent(c.bot, user, oid, amount, address, None)
        return await tell(c.bot, ADMIN, f"#{oid} بسته شد.")
    await send_ton(c, oid, user, amount, address, status)


async def send_ton(c, oid, user, amount, address, previous):
    bd = c.application.bot_data
    async with lock:
        try:  # تا اینجا چیزی ارسال نشده، پس برگشت امن است
            await bd["wallet"].refresh()
            if bd["wallet"].balance < nano(amount) + FEE:
                raise RuntimeError("موجودی کافی نیست. شارژ کن.")
            destination = Address(address)
            memo = db.execute("SELECT memo FROM orders WHERE id=?", (oid,)).fetchone()[0]
        except Exception as e:
            logging.exception("not sent, order %s", oid)
            move(oid, "sending", previous)
            return await tell(c.bot, ADMIN, f"#{oid} ارسال نشد: {e}",
                              reply_markup=buttons(oid, previous))
        try:
            # bounce=False تا واریز به کیف پول فعال‌نشده برنگردد
            sent = await bd["guard"].transfer(
                destination=destination, amount=nano(amount),
                body=memo or f"Order {oid}", bounce=False)
        except Exception:
            logging.exception("send failed, order %s", oid)
            move(oid, "sending", "check")
            return await tell(
                c.bot, ADMIN,
                f"⚠️ خطا در سفارش #{oid}. شاید ارسال شده باشد؛ اول Tonviewer را چک کن.",
                reply_markup=buttons(oid, "check"))
        for attempt in range(3):  # تکرار این دستور بی‌خطر است
            try:
                db.execute("UPDATE orders SET status='sent', tx=? WHERE id=?",
                           (f"msg:{sent.normalized_hash}", oid))
                break
            except Exception:
                logging.exception("could not record order %s", oid)
                if attempt == 2:
                    await tell(c.bot, ADMIN, f"⚠️ #{oid} ارسال شد ولی در دیتابیس ثبت نشد. "
                                             "دوباره نفرست.")
                else:
                    await asyncio.sleep(2)
    # بیرون از قفل: پیدا کردن تراکنش واقعی برای لینک
    tx = await tx_hash(sent.normalized_hash)
    if tx:
        try:
            db.execute("UPDATE orders SET tx=? WHERE id=?", (f"tx:{tx}", oid))
        except Exception:
            logging.exception("could not save tx of order %s", oid)
    await notify_sent(c.bot, user, oid, amount, address, tx)
    await notify_sent(c.bot, ADMIN, oid, amount, address, tx, extra="(نسخه‌ی ادمین)")


async def on_error(u, c: ContextTypes.DEFAULT_TYPE):
    logging.error("unhandled error", exc_info=c.error)


async def post_init(app: Application):
    net = NetworkGlobalID.TESTNET if TESTNET else NetworkGlobalID.MAINNET
    client = ToncenterClient(network=net, api_key=os.getenv("TONCENTER_KEY") or None)
    await client.connect()
    wallet, _, _, _ = WalletV5R1.from_mnemonic(client, MNEMONIC)
    if "bounce" not in inspect.signature(wallet.transfer).parameters:
        raise RuntimeError("این نسخه‌ی tonutils پارامتر bounce ندارد")
    app.bot_data.update(client=client, wallet=wallet, guard=SeqnoGuard(wallet))
    logging.info("Wallet: %s (testnet=%s)",
                 wallet.address.to_str(is_bounceable=False), TESTNET)
    # ربات وسط ارسال خاموش شده بوده
    stuck = db.execute("UPDATE orders SET status='check' WHERE status='sending'").rowcount
    db.commit()
    if stuck:
        await tell(app.bot, ADMIN, f"⚠️ {stuck} سفارش نیمه‌کاره مانده.",
                   reply_markup=Kb([[B("📋 سفارش‌های باز", "adm:pending", "success")]]))


async def post_shutdown(app: Application):
    if "client" in app.bot_data:
        await app.bot_data["client"].close()


def main():
    app = (Application.builder().token(TOKEN)
           .post_init(post_init).post_shutdown(post_shutdown).build())
    # پیام ویرایش‌شده نادیده گرفته می‌شود
    private = filters.ChatType.PRIVATE & filters.UpdateType.MESSAGE
    app.add_handler(CommandHandler("start", start, private))
    app.add_handler(CallbackQueryHandler(menu_button, pattern=r"^m:(home|shop|buy|support|admin)$"))
    app.add_handler(CallbackQueryHandler(
        admin_button, pattern=r"^adm:(markup|card|holder|support|min|max|on|off|pending|wallet)$"))
    app.add_handler(CallbackQueryHandler(no_memo, pattern=r"^nomemo$"))
    app.add_handler(CallbackQueryHandler(
        decide, pattern=r"^(ok|no|done|ask|again):\d+$", block=False))
    app.add_handler(MessageHandler(
        private & (filters.PHOTO | filters.Document.IMAGE | filters.Document.PDF), receipt))
    app.add_handler(MessageHandler(private & filters.TEXT & ~filters.COMMAND, text))
    app.add_error_handler(on_error)
    app.run_polling()


if __name__ == "__main__":
    main()
