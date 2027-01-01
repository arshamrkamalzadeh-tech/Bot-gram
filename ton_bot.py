"""SkyTon — ربات فروش TON با کیف پول (شارژ کارت‌به‌کارت با تأیید ادمین).
pip install "python-telegram-bot>=21,<23" "tonutils>=2,<3" python-dotenv

.env: BOT_TOKEN, ADMIN_ID, MNEMONIC, CARD_INFO, SUPPORT (مثلاً @my_support),
TURSO_DATABASE_URL, TURSO_AUTH_TOKEN
اختیاری: TESTNET (پیش‌فرض 1)، TONCENTER_KEY, MIN_TON, MAX_TON,
MARKUP_PERCENT, NOBITEX_SYMBOL
همه چیز با دکمه است؛ ادمین دکمه‌ی «پنل ادمین» را در منو می‌بیند.
مقادیر .env فقط پیش‌فرض‌اند؛ بعداً از پنل تغییر می‌کنند.
"""
import asyncio, base64, binascii, html, inspect, json, logging, os, re, sqlite3, time, uuid
from functools import partial
from decimal import Decimal, InvalidOperation

import httpx
from dotenv import load_dotenv
from telegram import InlineKeyboardButton as Btn, InlineKeyboardMarkup as Kb, Update
from telegram import KeyboardButton, ReplyKeyboardMarkup
from telegram.error import BadRequest, EndPointNotFound
from telegram.ext import (Application, CallbackQueryHandler, CommandHandler,
                          ApplicationHandlerStop, ContextTypes, MessageHandler,
                          TypeHandler, filters)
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
FEE = 50_000_000  # حدود 0.05 برای کارمزد
SYMBOL = os.getenv("NOBITEX_SYMBOL", "gram")
DEFAULTS = {  # قابل تغییر از پنل ادمین
    "markup": os.getenv("MARKUP_PERCENT", "7"),
    "card": os.environ["CARD_INFO"],
    "support": os.environ["SUPPORT"],
    "holder": os.getenv("CARD_HOLDER", "رهام کمالزاده"),
    "min": os.getenv("MIN_TON", "1"),
    "max": os.getenv("MAX_TON", "20"),
    "shop": "SkyTon",
    "welcome": "",  # خالی یعنی متن پیش‌فرض
    "min_topup": "10000",
    "max_topup": "100000000",
    "expire": "20",  # مهلت رسید (دقیقه)
    "quote": "5",    # اعتبار قیمت (دقیقه)
    "daily0": "400000",  # سقف روزانه بدون احراز هویت (0 = نامحدود)
    "daily1": "800000",  # سقف روزانه احراز سطح یک (0 = نامحدود)
    "daily2": "1200000",  # سقف روزانه احراز سطح دو (0 = نامحدود)
}
LABELS = {"markup": "درصد سود", "min": "حداقل خرید (GRAM)", "max": "حداکثر خرید (GRAM)",
          "quote": "اعتبار قیمت (دقیقه)", "card": "شماره کارت", "holder": "نام صاحب کارت",
          "min_topup": "حداقل شارژ (تومان)", "max_topup": "حداکثر شارژ (تومان)",
          "expire": "مهلت رسید (دقیقه)",
          "daily0": "سقف روزانه بدون احراز (0 = نامحدود)",
          "daily1": "سقف روزانه احراز سطح ۱ (0 = نامحدود)",
          "daily2": "سقف روزانه احراز سطح ۲ (0 = نامحدود)", "shop": "نام فروشگاه", "welcome": "متن خوش‌آمد",
          "support": "آیدی پشتیبانی"}
CATEGORIES = {  # عنوان دسته و تنظیمات آن
    "sale": ("💎 فروش و قیمت", ["markup", "min", "max", "quote"]),
    "pay": ("💳 پرداخت و کیف پول", ["card", "holder", "min_topup", "max_topup", "daily0", "daily1", "daily2", "expire"]),
    "texts": ("📝 متن‌ها و فروشگاه", ["shop", "welcome", "support"]),
}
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
            limits=httpx.Limits(keepalive_expiry=60),  # اتصال باز بماند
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
db.execute("""CREATE TABLE IF NOT EXISTS discounts(
    code TEXT PRIMARY KEY, kind TEXT, value INTEGER, max_uses INTEGER)""")
for column in ("code TEXT", "discount INTEGER DEFAULT 0", "paid INTEGER DEFAULT 0"):  # ارتقای دیتابیس قبلی
    try:
        db.execute(f"ALTER TABLE orders ADD COLUMN {column}")
    except sqlite3.OperationalError as e:
        if "duplicate column" not in str(e):
            raise

# ---------- کیف پول کاربران ----------
# موجودی = جمع ردیف‌های ledger. کسر، واریز و برگشت وجه با trigger انجام می‌شود
# تا هر کدام با همان یک دستور (اتمیک) ثبت شود و دو بار تکرار نشود.
BALANCE = "(SELECT COALESCE(SUM(amount),0) FROM ledger WHERE user={})"
for statement in (
    """CREATE TABLE IF NOT EXISTS ledger(
        id INTEGER PRIMARY KEY, user INTEGER NOT NULL, amount INTEGER NOT NULL,
        ref TEXT NOT NULL UNIQUE, created REAL DEFAULT (strftime('%s','now')))""",
    "CREATE INDEX IF NOT EXISTS ledger_user ON ledger(user)",
    """CREATE TABLE IF NOT EXISTS topups(
        id INTEGER PRIMARY KEY, user INTEGER, toman INTEGER, status TEXT, created REAL,
        receipt TEXT UNIQUE, file_id TEXT, kind TEXT, note TEXT)""",
    "CREATE TABLE IF NOT EXISTS sessions(user INTEGER PRIMARY KEY, data TEXT)",
    f"""CREATE TRIGGER IF NOT EXISTS order_check BEFORE INSERT ON orders
        WHEN NEW.paid=1 AND {BALANCE.format('NEW.user')} < NEW.toman
        BEGIN SELECT RAISE(ABORT, 'NO_BALANCE'); END""",
    """CREATE TRIGGER IF NOT EXISTS order_pay AFTER INSERT ON orders WHEN NEW.paid=1
        BEGIN INSERT INTO ledger(user,amount,ref)
        VALUES(NEW.user, -NEW.toman, 'buy:' || NEW.id); END""",
    """CREATE TRIGGER IF NOT EXISTS order_refund AFTER UPDATE OF status ON orders
        WHEN NEW.paid=1 AND NEW.status='rejected' AND OLD.status!='rejected'
        BEGIN INSERT OR IGNORE INTO ledger(user,amount,ref)
        VALUES(NEW.user, NEW.toman, 'refund:' || NEW.id); END""",
    """CREATE TRIGGER IF NOT EXISTS topup_credit AFTER UPDATE OF status ON topups
        WHEN NEW.status='approved' AND OLD.status='review'
        BEGIN INSERT OR IGNORE INTO ledger(user,amount,ref)
        VALUES(NEW.user, NEW.toman, 'top:' || NEW.id); END""",
):
    db.execute(statement)
db.execute("""CREATE TABLE IF NOT EXISTS users(
    id INTEGER PRIMARY KEY, name TEXT, blocked INTEGER DEFAULT 0, created REAL)""")
for source in ("orders", "topups", "ledger", "sessions"):  # کاربران قبلی
    db.execute(f"INSERT OR IGNORE INTO users(id) SELECT DISTINCT user FROM {source}")
try:  # شماره‌ی تأییدشده (احراز سطح ۱)
    db.execute("ALTER TABLE users ADD COLUMN phone TEXT")
except sqlite3.OperationalError as e:
    if "duplicate column" not in str(e):
        raise
for column in ("username TEXT", "verified REAL"):
    try:
        db.execute(f"ALTER TABLE users ADD COLUMN {column}")
    except sqlite3.OperationalError as e:
        if "duplicate column" not in str(e):
            raise
for column in ("card TEXT", "card_status TEXT"):  # احراز سطح ۲
    try:
        db.execute(f"ALTER TABLE users ADD COLUMN {column}")
    except sqlite3.OperationalError as e:
        if "duplicate column" not in str(e):
            raise
db.execute("""CREATE TABLE IF NOT EXISTS channels(
    chat_id INTEGER PRIMARY KEY, title TEXT, link TEXT)""")
FAILED = "❌ پردازش با خطا مواجه شد"
ROUND_STEP = 1000  # قیمت‌ها رو به بالا به این مضرب رند می‌شوند

MIN_PAY = 1000  # حداقل مبلغ قابل پرداخت بعد از تخفیف
ADDRESS_PROMPT = (
    "💼 <b>آدرس ولت تون (TON)</b>\n\n"
    "⚠️ <b>نکات مهم پیش از ارسال آدرس:</b>\n\n"
    "• آدرس باید مخصوص شبکه‌ی TON باشد.\n"
    "• آدرس را کامل و بدون فاصله یا تغییر ارسال فرمایید.\n"
    "• مسئولیت صحت آدرس واردشده بر عهده‌ی کاربر است.\n\n"
    "📎 <b>نمونه‌ی قالب آدرس:</b>\n"
    "<code>UQ…………………xY</code>\nیا\n<code>EQ…………………9K</code>\n\n"
    "🔓 لطفاً آدرس ولت تون (TON) خود را ارسال فرمایید:")


def valid_address(value):
    """قالب، نوع شبکه و checksum آدرس را بررسی می‌کند."""
    prefix = "[UEk0]Q" if TESTNET else "[UE]Q"
    if not re.fullmatch(prefix + r"[A-Za-z0-9_+/-]{46}", value):
        return False
    try:
        raw = base64.urlsafe_b64decode(value.replace("+", "-").replace("/", "_"))
        if binascii.crc_hqx(raw[:34], 0) != int.from_bytes(raw[34:], "big"):
            return False
        Address(value)
    except Exception:
        return False
    return True


def find_discount(code, uid, toman):
    """(مبلغ تخفیف, پیام خطا)"""
    row = db.execute("SELECT kind,value,max_uses FROM discounts WHERE code=?", (code,)).fetchone()
    if not row:
        return 0, "❌ کد تخفیف واردشده معتبر نیست."
    kind, value, max_uses = row
    active = ("(status IN ('review','sending','check','sent') "
              "OR (status='waiting' AND created>?))")
    since = time.time() - expire()
    if db.execute(f"SELECT COUNT(*) FROM orders WHERE code=? AND user=? AND {active} "
                  "AND status!='waiting'", (code, uid, since)).fetchone()[0]:
        return 0, "⚠️ شما پیش‌تر از این کد استفاده کرده‌اید."
    if max_uses:
        used = db.execute(f"SELECT COUNT(*) FROM orders WHERE code=? AND {active} "
                          "AND NOT (user=? AND status='waiting')",
                          (code, since, uid)).fetchone()[0]
        if used >= max_uses:
            return 0, "😔 ظرفیت استفاده از این کد تکمیل شده است."
    off = toman * value // 100 if kind == "percent" else value
    if toman - off >= MIN_PAY:
        off = max(toman - round_up(toman - off), 0)  # مبلغ نهایی هم رند باشد
    if toman - off < MIN_PAY:
        return 0, "⚠️ این کد برای مبلغ این فاکتور قابل استفاده نیست."
    return off, None


# ---------- تمیز نگه داشتن چت ----------
screens = {}    # آخرین پیام موقت هر چت (با هر صفحه‌ی جدید پاک می‌شود)
keyboards = {}  # آخرین پیامی که کیبورد پایین را آورده


async def remove(bot, chat, mid):
    if mid:
        try:
            await bot.delete_message(chat, mid)
        except Exception:
            logging.debug("could not delete message %s", mid)


def track(chat, mid, markup=None):
    """پیام جدید را ثبت می‌کند و شناسه‌ی پیام‌هایی که باید پاک شوند را برمی‌گرداند."""
    old = [screens.pop(chat, None)]
    if isinstance(markup, ReplyKeyboardMarkup):
        old.append(keyboards.get(chat))  # کیبورد قبلی فقط وقتی پاک می‌شود که جدید آمده
        keyboards[chat] = mid
    else:
        screens[chat] = mid
    return old


async def screen(bot, chat, message, **kw):
    """ارسال صفحه‌ی جدید و پاک کردن صفحه‌ی قبلی. برای پیام‌های مهم استفاده نشود."""
    sent = await bot.send_message(chat, message, **kw)
    for mid in track(chat, sent.message_id, kw.get("reply_markup")):
        await remove(bot, chat, mid)
    return sent


def say(u, c):
    return partial(screen, c.bot, u.effective_chat.id)


async def send_rich(bot, chat, rich, fallback, markup):
    """پیام جدول‌دار؛ اگر پشتیبانی نشد، متن ساده."""
    try:
        return (await bot.do_api_request("sendRichMessage", api_kwargs={
            "chat_id": chat, "rich_message": {"html": rich, "is_rtl": True},
            "reply_markup": markup.to_dict()}))["message_id"]
    except (BadRequest, EndPointNotFound):
        logging.warning("rich message failed", exc_info=True)
        return (await bot.send_message(chat, fallback, parse_mode="HTML", reply_markup=markup)).message_id


# تگ‌ها، کدها و موجودیت‌های HTML دست‌نخورده می‌مانند؛ عددها mono می‌شوند
NUMBER = re.compile(r"(<code>.*?</code>|<[^>]*>|&#?\w+;)|(\d+(?:[,.:/٬٫-]\d+)*(?: \d{4})*)", re.S)


def mono(text):
    """هر عدد جداگانه <code> می‌شود تا با یک ضربه کپی شود."""
    return NUMBER.sub(lambda m: m[1] or f"<code>{m[2]}</code>", str(text))


def table(title, rows, head=None):
    out = f"<table bordered striped><caption>{title}</caption>"
    if head:
        out += "<tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr>"
    for row in rows:
        out += "<tr>" + "".join(f'<td align="center">{mono(v)}</td>' for v in row) + "</tr>"
    return out + "</table>"


async def show_quote(u, c):
    """پیش‌فاکتور برای بررسی نهایی کاربر."""
    d = c.user_data
    if time.time() - d["at"] > int(cfg("quote")) * 60:  # ساعت قفل قیمت گذشته
        return await make_quote(u, c, d["memo"])
    off = d.get("off", 0)
    rows = [["💎 مقدار خرید", f"{d['amount']} تون"],
            ["📝 ممو", esc(d["memo"] or "ندارد")],
            ["💰 مبلغ فاکتور", f"{d['toman']:,} تومان"]]
    if off:
        rows.append([f"🎟 تخفیف ({esc(d['code'])})", f"{off:,} تومان"])
    rows.append(["💳 مبلغ نهایی", f"{d['toman'] - off:,} تومان"])
    until = time.gmtime(d["at"] + int(cfg("quote")) * 60 + 12600)  # ساعت تهران
    rows.append(["🔒 قیمت ثابت تا ساعت", time.strftime("%H:%M", until)])
    address = f"<code>{esc(d['address'])}</code>"
    guide = "در صورت صحت اطلاعات، دکمه‌ی «تأیید» را بزنید."
    rich = (table("🧾 فاکتور خرید ارز تون", rows, ["📊 مشخصه", "📋 اطلاعات"])
            + table("👛 آدرس کیف پول", [[address]])
            + table("💡 راهنما", [[guide]]))
    plain = ("🧾 <b>فاکتور خرید ارز تون</b>\n\n"
             + "\n".join(f"{k}: <b>{v}</b>" for k, v in rows)
             + f"\n\n👛 آدرس کیف پول:\n{address}\n\n💡 {guide}")
    keys = Kb([[B("✅ تـأیـیـد", "q:ok", "success"), B("❌ لـغـو خـریـد", "q:cancel", "danger")],
               [B("🗑 حـذف کـد تـخـفـیـف", "q:nocode", "primary") if off
                else B("🎟 اعـمـال کـد تـخـفـیـف", "q:code", "primary")]])
    chat = u.effective_chat.id
    for mid in track(chat, await send_rich(c.bot, chat, rich, plain, keys)):
        await remove(c.bot, chat, mid)


async def make_quote(u, c, memo):
    now = await price()
    if not now:
        return await say(u, c)(
            f"⛔️ در حال حاضر فروش غیرفعال است.\n📞 پشتیبانی: {cfg('support')}")
    d = c.user_data
    d.update(memo=memo, toman=round_up(d["amount"] * now), at=time.time())
    d.pop("await_code", None)
    if d.get("code"):
        d["off"], error = find_discount(d["code"], u.effective_user.id, d["toman"])
        if error:
            d.pop("code")
            await u.effective_message.reply_text(error)
    await show_quote(u, c)


async def quote_button(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q, d = u.callback_query, c.user_data
    await q.answer()
    action = q.data.split(":")[1]
    reply = say(u, c)
    d.pop("topup", None)
    d.pop("card", None)
    d.pop("support", None)
    if action == "drop":  # لغو فاکتور پرداخت
        db.execute("UPDATE orders SET status='cancelled' WHERE user=? AND status='waiting'",
                   (q.from_user.id,))
        d.clear()
        return await reply("🗑 سفارش شما لغو شد.", reply_markup=menu(q.from_user.id))
    if "toman" not in d:
        return await reply("⌛️ این فاکتور منقضی شده است. لطفاً دوباره اقدام فرمایید.",
                           reply_markup=menu(q.from_user.id))
    if action == "cancel":
        d.clear()
        return await reply("🗑 خرید لغو شد.", reply_markup=menu(q.from_user.id))
    if action == "code":
        d["await_code"] = True
        return await reply("🎟 لطفاً کد تخفیف خود را ارسال فرمایید:",
                           reply_markup=Kb([[B("🔙 بازگشت به فاکتور", "q:back", "primary")]]))
    if action == "back":
        d.pop("await_code", None)
        return await show_quote(u, c)
    if action == "nocode":
        d.pop("code", None)
        d.pop("off", None)
        return await show_quote(u, c)
    if time.time() - d["at"] > int(cfg("quote")) * 60:
        await u.effective_message.reply_text("🔄 قیمت به‌روز شد. لطفاً فاکتور جدید را بررسی و تأیید فرمایید.")
        return await make_quote(u, c, d["memo"])
    await create_order(u, c)




def expire():
    return int(cfg("expire")) * 60


def cfg(key):
    return settings.get(key, DEFAULTS.get(key))


def save(key, value):
    db.execute("INSERT OR REPLACE INTO settings VALUES(?, ?)", (key, value))
    settings[key] = value
    cache["at"] = 0.0  # قیمت دوباره حساب شود


def round_up(toman):
    """رند رو به بالا؛ مثلاً 219500 و 219767 ← 220000."""
    return -(-int(toman) // ROUND_STEP) * ROUND_STEP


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
        value = round_up(rial / 10 * (1 + Decimal(cfg("markup")) / 100))  # ریال به تومان + سود
    except Exception:
        logging.exception("price fetch failed")
        return 0  # با قیمت قدیمی نمی‌فروشیم
    cache.update(at=time.time(), price=value)
    return value


def stretch(text):
    """کشیده‌نویسی فارسی: «برگشت» ← «بـرگـشـت»."""
    return re.sub(r"([بپتثجچحخسشصضطظعغفقکگلمنهیئ])(?=[آ-غف-یپچژکگ])(?!(?<=ل)[اأإآ])",
                  "\\1ـ", text)


# ---------- اسم دکمه‌ها (قابل تغییر از پنل ادمین) ----------
BUTTONS = {  # کلید: اسم پیش‌فرض
    "shop": "🛒 خرید محصول",
    "charge": "➕ افزایش موجودی",
    "wallet": "👛 حساب کاربری",
    "support": "📞 پشتیبانی",
    "admin": "⚙️ پنل ادمین",
    "home": "🔙 برگشت",
    "cancel": "❌ انصراف",
    "calc": "🧮 محاسبه با موجودی من",
    "confirm": "✅ تأیید",
    "cancelbuy": "❌ لغو خرید",
    "addcode": "🎟 اعمال کد تخفیف",
    "delcode": "🗑 حذف کد تخفیف",
    "tofactor": "🔙 بازگشت به فاکتور",
    "nomemo": "🚫 ممو ندارم",
    "topup": "➕ شارژ کیف پول",
    "back": "↩️ بازگشت",
    "tomenu": "🏠 به منو",
    "copycard": "💳 کپی شماره کارت",
    "verify": "🔐 احراز هویت",
    "verify2": "🔐 احراز هویت سطح ۲",
    "sharephone": "📱 اشتراک شماره‌ی من",
    "cancelverify": "❌ انصراف از احراز هویت",
    "direct": "👤 ارتباط مستقیم",
    "indirect": "✉️ ارتباط غیرمستقیم",
    "sendmsg": "✉️ ارسال پیام",
    "joined": "✅ عضو شدم",
    "viewtx": "🔎 مشاهده تراکنش",
    "viewwallet": "👛 مشاهده کیف پول",
}
REPLY_KEYS = ("shop", "charge", "wallet", "support", "admin", "cancelverify")


def plain(label):
    """اسم دکمه بدون کشیدگی، برای مقایسه."""
    return label.replace("ـ", "")


BUTTON_KEYS = {plain(label): key for key, label in BUTTONS.items()}


def button_name(key):
    """اسم فعلی دکمه؛ اسم دلخواه ادمین بدون تغییر نمایش داده می‌شود."""
    return cfg(f"btn_{key}") or stretch(BUTTONS[key])


def shown(label):
    key = BUTTON_KEYS.get(plain(label))
    return button_name(key) if key else stretch(label)


def reply_key(value):
    """متن دکمه‌ی پایین صفحه ← کلید آن (اسم فعلی، پیش‌فرض یا قدیمی)."""
    for key in REPLY_KEYS:
        if value == button_name(key):
            return key
    key = BUTTON_KEYS.get(plain(value))
    if key not in REPLY_KEYS:
        key = json.loads(cfg("oldnames") or "{}").get(value)
    if plain(value) == "👛 کیف پول":  # کیبورد نسخه‌ی قبلی
        key = "wallet"
    return key if key in REPLY_KEYS else None


class ReplyButton(filters.MessageFilter):
    def __init__(self, *keys):
        super().__init__()
        self.keys = keys

    def filter(self, message):
        return reply_key(message.text or "") in self.keys


def set_button_name(key, value):
    """value خالی یعنی برگشت به پیش‌فرض."""
    old = json.loads(cfg("oldnames") or "{}")
    old[button_name(key)] = key  # کیبورد قبلی کاربرها هنوز کار کند
    save("oldnames", json.dumps(old, ensure_ascii=False))
    save(f"btn_{key}", value)


def button_list():
    keys = [Btn(button_name(key), callback_data=f"adm:btn_{key}") for key in BUTTONS]
    rows = [keys[i:i + 2] for i in range(0, len(keys), 2)]
    return "✏️ اسم کدام دکمه را عوض می‌کنی؟", Kb(rows + [BACK])


async def set_button(u: Update, c: ContextTypes.DEFAULT_TYPE, value):
    key = c.user_data["edit"].partition("_")[2]
    value = value.strip()
    taken = any(plain(value) == plain(name) for other in BUTTONS if other != key
                for name in (button_name(other), BUTTONS[other]))
    if not value or len(value) > 40 or "\n" in value or value.startswith("/") or taken:
        return await say(u, c)(
            "❌ اسم نامعتبر یا تکراری است (حداکثر ۴۰ کاراکتر، یک خط). دوباره بفرست.",
            reply_markup=Kb([[B("❌ لغو", "m:admin", "danger")]]))
    set_button_name(key, value)
    c.user_data.clear()
    body, keys = button_list()
    await say(u, c)("⌨️ منوی پایین به‌روز شد.", reply_markup=menu(ADMIN))
    await say(u, c)("ذخیره شد ✅\n\n" + body, reply_markup=keys)


def editing_button(u, c):
    return u.effective_user.id == ADMIN and c.user_data.get("edit", "").startswith("btn_")


def B(label, data=None, style=None, url=None, copy=None):
    """دکمه‌ی شیشه‌ای رنگی: success سبز، primary آبی، danger قرمز."""
    if not str(data).startswith(("adm:", "del:")):
        label = shown(label)
    extra = {}
    if style:
        extra["style"] = style
    if copy:
        extra["copy_text"] = {"text": copy}
    return Btn(label, callback_data=data, url=url, api_kwargs=extra or None)


def esc(value):
    return html.escape(str(value))


def explorer(path):
    return f"https://{'testnet.' if TESTNET else ''}tonscan.org/{path}"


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


def jalali(stamp=None):
    """تاریخ و ساعت شمسی به وقت تهران."""
    t = time.gmtime((stamp or time.time()) + 12600)
    gy, gm, gd = t.tm_year, t.tm_mon, t.tm_mday
    y2 = gy + 1 if gm > 2 else gy
    days = (355666 + 365 * gy + (y2 + 3) // 4 - (y2 + 99) // 100 + (y2 + 399) // 400 + gd
            + (0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334)[gm - 1])
    jy = -1595 + 33 * (days // 12053)
    days %= 12053
    jy += 4 * (days // 1461)
    days %= 1461
    if days > 365:
        jy += (days - 1) // 365
        days = (days - 1) % 365
    jm, jd = divmod(days, 31) if days < 186 else divmod(days - 186, 30)
    jm += 1 if days < 186 else 7
    return f"{jy}/{jm:02}/{jd + 1:02} {t.tm_hour:02}:{t.tm_min:02}:{t.tm_sec:02}"


def duration(seconds):
    minutes, sec = divmod(max(1, round(seconds)), 60)
    hours, minutes = divmod(minutes, 60)
    parts = [(hours, "ساعت"), (minutes, "دقیقه"), (sec, "ثانیه")]
    return " و ".join(f"{n} {unit}" for n, unit in parts if n)


async def send_table(bot, chat, title, rows, notes=(), keys=None):
    """پیام جدولی سفارش؛ خطای ارسال نباید روند سفارش را متوقف کند."""
    rich = table(title, rows, ["📊 مشخصه", "📋 اطلاعات سفارش"]) if rows else ""
    plain = [f"<b>{title}</b>"] + [f"{k}: {v}" for k, v in rows]
    for heading, lines in notes:
        rich += table(heading, [[line] for line in lines])
        plain += ["", f"<b>{heading}</b>", *lines]
    try:
        await send_rich(bot, chat, rich, "\n".join(plain), keys or Kb([]))
    except Exception:
        logging.exception("order message to %s failed", chat)


def order_rows(amount, address):
    return [["⚜️ نوع خدمات", "💎 خرید ارز تون"],
            ["🔢 مقدار", f"{esc(amount)} تون"],
            ["🔗 آدرس ولت", f"<code>{esc(address)}</code>"]]


async def notify_sent(bot, chat, oid, amount, address, tx, extra=""):
    """جدول تکمیل سفارش با دکمه‌ی مشاهده‌ی تراکنش."""
    if tx:
        link = B("🔎 مـشـاهـده تـراکـنـش", url=explorer(f"tx/{tx}"), style="primary")
    else:
        link = B("👛 مـشـاهـده کـیـف پـول", url=explorer(f"address/{address}"), style="primary")
    paid, created = db.execute("SELECT toman,created FROM orders WHERE id=?", (oid,)).fetchone()
    done = time.time() - 1  # نمایش ساعت انجام یک ثانیه عقب‌تر
    rows = order_rows(amount, address) + [
        ["💰 مبلغ پرداختی", f"{paid:,} تومان"],
        ["💡 کد پیگیری", f"<code>{oid}</code>"],
        ["🕓 زمان انجام", jalali(done)]]
    if created:
        rows.append(["⏱ مدت انجام سفارش", duration(done - created)])
    last = ["🚀 سفارش شما با بالاترین سرعت پردازش شد و ارز تون خریداری‌شده به ولت شما ارسال شد.", "از اعتماد و انتخاب شما سپاسگزاریم!"]
    if extra:
        last.append(extra)
    await send_table(bot, chat, "✅ سفارش شما با موفقیت تکمیل شد! 🎉", rows,
                     [("👏 پیام پایانی", last)], Kb([[link]]))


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
        (time.time() - expire(), uid)).fetchall()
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


def discount_note(oid):
    code, off = db.execute("SELECT code,discount FROM orders WHERE id=?", (oid,)).fetchone()
    return f" (کد {code}: {off:,} تخفیف)" if code else ""


def risk_report(uid):
    """خلاصه‌ی پرونده‌ی کاربر و هشدارها، برای تصمیم‌گیری موقع تأیید رسید."""
    name, username, phone, created = db.execute(
        "SELECT name,username,phone,created FROM users WHERE id=?", (uid,)).fetchone()
    stats_sql = "SELECT COUNT(*), COALESCE(SUM(toman),0) FROM {} WHERE user=? AND status=?"
    ok_count, ok_sum = db.execute(stats_sql.format("topups"), (uid, "approved")).fetchone()
    bad_count = db.execute(stats_sql.format("topups"), (uid, "rejected")).fetchone()[0]
    buy_count, buy_sum = db.execute(stats_sql.format("orders"), (uid, "sent")).fetchone()
    shared = db.execute(
        "SELECT COUNT(DISTINCT user) FROM orders WHERE user!=? AND address IN "
        "(SELECT address FROM orders WHERE user=?)", (uid, uid)).fetchone()[0]
    warnings = []
    if not phone:
        warnings.append("احراز هویت نشده")
    if not ok_count:
        warnings.append("اولین شارژ این کاربر است")
    if created and time.time() - created < 86400:
        warnings.append("کمتر از ۲۴ ساعت از عضویت گذشته")
    if bad_count:
        warnings.append(f"{bad_count} شارژ ردشده دارد")
    if shared:
        warnings.append(f"آدرس ولت او با {shared} کاربر دیگر مشترک است")
    head = "🚨 هشدارها:\n• " + "\n• ".join(warnings) if warnings else "🟢 مورد مشکوکی در سابقه دیده نشد"
    return (f"{head}\n\n👤 {(name or 'بدون نام')[:40]} | {'@' + username if username else 'بدون یوزرنیم'}\n"
            f"🆔 {uid}\n📱 {phone or '—'}\n📅 عضویت: {when(created)}\n"
            f"👛 موجودی: {balance(uid):,} | امروز: {paid_today(uid):,}\n"
            f"➕ شارژ موفق: {ok_count} ({ok_sum:,})\n🧾 خرید موفق: {buy_count} ({buy_sum:,})")


def profile_row(uid):
    return [B("👤 پرونده", f"adm:user_{uid}", "primary"),
            B("🧾 رسیدها", f"adm:rcpt_{uid}", "primary"),
            B("✉️ پیام", f"s:reply_{uid}")]


async def show_order(bot, oid):
    """رسید و دکمه‌های سفارش را برای ادمین می‌فرستد."""
    user, amount, toman, address, status, file_id, kind, note, memo = db.execute(
        "SELECT user,amount,toman,address,status,file_id,kind,note,memo "
        "FROM orders WHERE id=?", (oid,)).fetchone()
    caption = (f"🧾 سفارش #{oid} ({status})\n👤 کاربر: {user}\n{note or ''}\n"
               f"💎 {amount} GRAM = {toman:,} تومان{discount_note(oid)}\n👛 {address}\n📝 ممو: {memo or 'ندارد'}\n\n")
    caption += ("⚠️ اول واریز را در حساب بانکی چک کن، نه فقط عکس."
                if status == "review" else
                "⚠️ قبل از هر کاری کیف پول را در Tonscan چک کن.")
    caption = (caption + "\n\n" + risk_report(user))[:1024]  # سقف کپشن تلگرام
    markup = Kb(list(buttons(oid, status).inline_keyboard) + [profile_row(user)])
    try:
        if file_id:
            send = bot.send_document if kind == "document" else bot.send_photo
            await send(ADMIN, file_id, caption=caption, reply_markup=markup)
        else:
            await bot.send_message(ADMIN, caption, reply_markup=markup)
    except Exception:
        logging.exception("could not show order %s to admin; use admin panel", oid)


def KB(label, style=None, **kw):
    """دکمه‌ی کیبورد پایین صفحه."""
    return KeyboardButton(shown(label), api_kwargs={"style": style} if style else None, **kw)


def menu(uid):
    styles = {"shop": "success", "charge": "primary", "wallet": "primary",
              "support": "danger", "admin": None}
    btn = {key: KB(BUTTONS[key], style) for key, style in styles.items()}
    rows = [[btn["shop"]],
            [btn["charge"], btn["wallet"]],  # چپ، راست
            [btn["support"]]]
    if uid == ADMIN:
        rows.append([btn["admin"]])
    return ReplyKeyboardMarkup(rows, resize_keyboard=True, is_persistent=True)


def home_row():
    return [B("🔙 برگشت", "m:home")]


def cancel_keys():
    return Kb([[B("❌ انصراف", "m:home", "danger")]])


def amount_keys():
    return Kb([[B("🧮 محاسبه با موجودی من", "amt:calc", "primary")],
               *cancel_keys().inline_keyboard])


QUICK = (Decimal("0.1"), Decimal("0.5"))  # مقدارهای خرید سریع


def shop_keys(now):
    low, high = Decimal(cfg("min")), Decimal(cfg("max"))
    quick = [[B(f"💎 {amount} تون ← {round_up(amount * now):,} تومان", f"amt:buy:{amount}", "success")]
             for amount in QUICK if low <= amount <= high]
    return Kb(quick + list(amount_keys().inline_keyboard))


HOME_TEXT = ("🛒 وقتشه محصولت رو انتخاب کنی !\n\n"
             "🚀 تمامی سفارشات با بالاترین سرعت و همراه با پشتیبانی کامل انجام می‌شن "
             "تا تجربه‌ای مطمئن و بی‌دغدغه داشته باشی !\n\n"
             "🫶 از لیست زیر ، گزینه مورد نظرت رو انتخاب کن :")


def welcome():
    if cfg("welcome"):
        return esc(cfg("welcome"))
    return (f"🌟 <b>به {esc(cfg('shop'))} خوش آمدید!</b> 🌟\n\n"
            "💎 خرید تون (GRAM) با تحویل سریع به کیف پول شخصی شما 🚀\n"
            "🔎 بعد از واریز، لینک تراکنش برایتان ارسال می‌شود.\n\n"
            "🔻 لطفاً از منوی زیر انتخاب فرمایید:")


async def start(u: Update, c: ContextTypes.DEFAULT_TYPE):
    c.user_data.clear()
    await say(u, c)(
        welcome(), parse_mode="HTML", reply_markup=menu(u.effective_user.id))


async def menu_button(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    await q.answer()
    await open_menu(u, c, q.data.split(":")[1])


async def menu_text(u: Update, c: ContextTypes.DEFAULT_TYPE):
    """دکمه‌های کیبورد اصلی."""
    if editing_button(u, c):
        return await set_button(u, c, u.message.text)
    key = reply_key(u.message.text)
    await remove(c.bot, u.effective_chat.id, u.message.message_id)
    if key == "charge":
        c.user_data.clear()
        return await start_charge(u, c)
    if key == "wallet":
        return await show_wallet(u, c)
    await open_menu(u, c, key)


async def open_menu(u: Update, c: ContextTypes.DEFAULT_TYPE, key):
    uid = u.effective_user.id
    reply = say(u, c)
    c.user_data.clear()
    if key == "admin" and uid == ADMIN:
        body, keys = panel()
        return await reply(body, reply_markup=keys)
    if key == "support":
        name = cfg("support").strip().lstrip("@").split("t.me/")[-1]
        link = (f"https://t.me/{name}" if re.fullmatch(r"[A-Za-z0-9_]{5,32}", name)
                else f"tg://user?id={ADMIN}")
        return await reply(
            "📞 <b>لطفاً یکی از گزینه‌های زیر را برای ارتباط با پشتیبانی انتخاب کنید</b> 👇",
            parse_mode="HTML", reply_markup=Kb([
                [B("👤 ارتباط مستقیم", url=link, style="primary"),
                 B("✉️ ارتباط غیرمستقیم", "s:write", "primary")], home_row()]))
    if key in ("shop", "buy"):
        now = await price()
        if not now:
            return await reply(f"⛔️ در حال حاضر فروش غیرفعال است.\n📞 پشتیبانی: {cfg('support')}",
                               reply_markup=Kb([home_row()]))
        c.user_data["buy"] = True
        return await reply(
            f"💎 <b>تون‌کوین (GRAM) — کیف پول شخصی</b>\n\n"
            f"💰 قیمت هر واحد: <b>{now:,}</b> تومان\n"
            f"🔢 حداقل: {cfg('min')} | حداکثر: {cfg('max')}\n\n"
            "✍️ لطفاً مقدار مورد نظر را ارسال فرمایید:", parse_mode="HTML", reply_markup=shop_keys(now))
    await reply(HOME_TEXT, reply_markup=menu(uid))


BACK = [B("🔙 پنل ادمین", "m:admin")]


def panel():
    sale, top = cfg("sale") != "off", cfg("topup") != "off"
    keys = [[B(CATEGORIES["sale"][0], "adm:cat_sale", "primary"),
             B(CATEGORIES["pay"][0], "adm:cat_pay", "primary")],
            [B(CATEGORIES["texts"][0], "adm:cat_texts", "primary"),
             B("🎟 کدهای تخفیف", "adm:discounts", "primary")],
            [B("📋 سفارش‌ها و شارژها", "adm:pending", "success"),
             B("👥 کاربران", "adm:users", "success")],
            [B("📊 گزارش فروش", "adm:stats", "success"),
             B("👛 موجودی ولت بات", "adm:wallet", "success")],
            [B("📢 کانال‌های عضویت اجباری", "adm:channels", "primary")],
            [B("📣 پیام همگانی", "adm:broadcast", "success")],
            [B("✏️ اسم دکمه‌ها", "adm:buttons", "primary")],
            [B("🩺 استعلام وضعیت", "adm:health", "success")],
            home_row()]
    return (f"⚙️ پنل ادمین {cfg('shop')}\n\n"
            f"{'🟢' if sale else '🔴'} فروش: {'باز' if sale else 'بسته'}\n"
            f"{'🟢' if top else '🔴'} شارژ کیف پول: {'باز' if top else 'بسته'}"), Kb(keys)


def category(name):
    title, names = CATEGORIES[name]
    info = "\n".join(f"▫️ {LABELS[k]}: {cfg(k) or 'پیش‌فرض'}" for k in names)
    keys = [[B(f"✏️ {LABELS[k]}", f"adm:{k}", "primary")] for k in names]
    toggle = {"sale": ("sale", "فروش", "on", "off"), "pay": ("topup", "شارژ", "topon", "topoff")}.get(name)
    if toggle:
        key, label, open_, close = toggle
        on = cfg(key) != "off"
        keys.append([B(f"{'⛔️ بستن' if on else '✅ باز کردن'} {label}",
                       f"adm:{close if on else open_}", "danger" if on else "success")])
    if name == "texts":
        keys.append([B("↩️ متن خوش‌آمد پیش‌فرض", "adm:resetwelcome")])
    keys.append(BACK)
    return f"{title}\n\n{info}", Kb(keys)


def stats():
    def sales(since):
        return db.execute("SELECT COUNT(*), COALESCE(SUM(toman),0), COALESCE(SUM(CAST(amount AS REAL)),0) "
                          "FROM orders WHERE status='sent' AND created>?", (since,)).fetchone()

    def one(sql):
        return db.execute(sql).fetchone()[0]

    lines = ["📊 گزارش فروش"]
    for label, since in (("۲۴ ساعت اخیر", time.time() - 86400), ("کل", 0)):
        count, toman, gram = sales(since)
        lines.append(f"\n🗓 {label}:\n🧾 {count} سفارش | 💎 {gram:.2f} GRAM\n💰 {toman:,} تومان")
    lines.append(f"\n👥 کاربران: {one('SELECT COUNT(*) FROM users'):,}")
    lines.append(f"👛 جمع موجودی کیف پول کاربران: {one('SELECT COALESCE(SUM(amount),0) FROM ledger'):,} تومان")
    return "\n".join(lines)


def when(stamp):
    """تاریخ و ساعت تهران (میلادی)."""
    return time.strftime("%Y-%m-%d %H:%M", time.gmtime(stamp + 12600)) if stamp else "—"


def user_card(uid):
    row = db.execute("SELECT name,username,phone,blocked,created,verified FROM users WHERE id=?",
                     (uid,)).fetchone()
    if not row:
        return "❌ کاربری با این مشخصات پیدا نشد.", Kb([BACK])
    name, username, phone, blocked, created, verified = row
    count, spent = db.execute("SELECT COUNT(*), COALESCE(SUM(toman),0) FROM orders "
                              "WHERE user=? AND status='sent'", (uid,)).fetchone()
    top_count, top_sum = db.execute("SELECT COUNT(*), COALESCE(SUM(toman),0) FROM topups "
                                    "WHERE user=? AND status='approved'", (uid,)).fetchone()
    rejected = db.execute("SELECT COUNT(*) FROM topups WHERE user=? AND status='rejected'",
                          (uid,)).fetchone()[0]
    tops = db.execute("SELECT id,toman,status,created FROM topups WHERE user=? "
                      "AND status NOT IN ('waiting','cancelled') ORDER BY id DESC LIMIT 5", (uid,)).fetchall()
    orders = db.execute("SELECT id,amount,status,address,created FROM orders WHERE user=? "
                        "ORDER BY id DESC LIMIT 5", (uid,)).fetchall()
    states = {"approved": "✅", "rejected": "❌", "review": "⏳", "sent": "✅",
              "sending": "⏳", "check": "⚠️"}
    body = (f"👤 {name or 'بدون نام'}\n🆔 {uid}\n🔗 {'@' + username if username else 'بدون یوزرنیم'}\n"
            f"📱 {phone or 'احراز نشده'}\n🔐 تاریخ احراز: {when(verified)}\n💳 کارت: {card_of(uid)[0] or '-'} ({card_of(uid)[1] or 'ثبت نشده'})\n📅 عضویت: {when(created)}\n"
            f"{'⛔️ مسدود' if blocked else '🟢 فعال'}\n\n"
            f"👛 موجودی: {balance(uid):,} تومان\n📊 واریز امروز: {paid_today(uid):,} تومان\n"
            f"➕ شارژ تأییدشده: {top_count} بار، {top_sum:,} تومان\n❌ شارژ ردشده: {rejected}\n"
            f"🧾 خرید موفق: {count} بار، {spent:,} تومان")
    if tops:
        body += "\n\n💳 آخرین شارژها:\n" + "\n".join(
            f"{states.get(s, s)} #{i} | {t:,} | {when(d)}" for i, t, s, d in tops)
    if orders:
        body += "\n\n💎 آخرین خریدها:\n" + "\n".join(
            f"{states.get(s, s)} #{i} | {m} GRAM | {when(d)}\n{ad}" for i, m, s, ad, d in orders)
    keys = Kb([[B("➕➖ تغییر موجودی", f"adm:adjust_{uid}", "primary"),
                B("🧾 رسیدها", f"adm:rcpt_{uid}", "primary")],
               [B("✅ رفع مسدودی" if blocked else "⛔️ مسدود کردن",
                  f"adm:{'unblock' if blocked else 'block'}_{uid}",
                  "success" if blocked else "danger")],
               BACK])
    return body, keys


def user_list(page):
    size = 10
    rows = db.execute("SELECT id,name,phone FROM users ORDER BY created DESC LIMIT ? OFFSET ?",
                      (size + 1, page * size)).fetchall()
    keys = [[Btn(f"{'✅' if phone else '▫️'} {name or uid} | {phone or uid}",
                 callback_data=f"adm:user_{uid}")] for uid, name, phone in rows[:size]]
    nav = []
    if page:
        nav.append(B("⬅️ قبلی", f"adm:list_{page - 1}"))
    if len(rows) > size:
        nav.append(B("بعدی ➡️", f"adm:list_{page + 1}"))
    if nav:
        keys.append(nav)
    keys.append(BACK)
    return f"📇 لیست کاربران، صفحه {page + 1}\n✅ = احراز شده", Kb(keys)


def find_user(value):
    """جستجو با آیدی عددی، @یوزرنیم یا شماره موبایل."""
    value = value.strip()
    value = value.translate(str.maketrans("۰۱۲۳۴۵۶۷۸۹", "0123456789"))
    phone = iran_phone(re.sub(r"^0(?=9)", "98", value))
    if phone:
        row = db.execute("SELECT id FROM users WHERE phone=?", (phone,)).fetchone()
    elif value.startswith("@"):
        row = db.execute("SELECT id FROM users WHERE lower(username)=?", (value[1:].lower(),)).fetchone()
    else:
        return int(value) if value.isdecimal() and len(value) < 19 else 0
    return row[0] if row else 0


async def show_receipts(bot, uid):
    rows = db.execute("SELECT id,toman,status,created,file_id,kind FROM topups WHERE user=? "
                      "AND file_id IS NOT NULL ORDER BY id DESC LIMIT 5", (uid,)).fetchall()
    if not rows:
        return await tell(bot, ADMIN, "📭 رسیدی از این کاربر ثبت نشده است.")
    for tid, toman, status, created, file_id, kind in rows:
        send = bot.send_document if kind == "document" else bot.send_photo
        try:
            await send(ADMIN, file_id, caption=f"#{tid} | {toman:,} تومان | {status}\n{when(created)}")
        except Exception:
            logging.exception("could not show receipt %s", tid)


async def broadcast(bot, message):
    rows = db.execute("SELECT id FROM users WHERE blocked=0").fetchall()
    done = 0
    for (uid,) in rows:
        done += await tell(bot, uid, message)
        await asyncio.sleep(0.05)  # محدودیت تلگرام
    await tell(bot, ADMIN, f"📣 پیام همگانی تمام شد: {done} از {len(rows)}")


async def admin_button(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    if q.from_user.id != ADMIN:
        return await q.answer()
    await q.answer()
    key = q.data.split(":", 1)[1]
    draft = c.user_data.get("broadcast")
    c.user_data.clear()
    cancel = Kb([[B("❌ لغو", "m:admin", "danger")]])

    async def show(body, keys=None):
        await screen(c.bot, ADMIN, body, reply_markup=keys)

    if key == "buttons":
        return await show(*button_list())
    if key.startswith("btnreset_"):
        set_button_name(key.partition("_")[2], "")
        await show("↩️ اسم پیش‌فرض برگشت.", menu(ADMIN))
        return await show(*button_list())
    if key.startswith("btn_"):
        name = key.partition("_")[2]
        if name not in BUTTONS:
            return
        c.user_data["edit"] = key
        return await show(
            f"✏️ اسم فعلی: {button_name(name)}\nاسم جدید را بفرست (ایموجی هم می‌شود).",
            Kb([[B("↩️ اسم پیش‌فرض", f"adm:btnreset_{name}")], *cancel.inline_keyboard]))
    if key == "discounts":
        return await show_discounts(c.bot)
    if key == "health":
        await show("⏳ در حال استعلام...")
        return await show(await health_report(c), Kb([[B("🔄 استعلام دوباره", "adm:health", "success")], BACK]))
    if key == "channels":
        return await show_channels(c.bot)
    if key == "addchannel":
        c.user_data["edit"] = "channel"
        return await show("📢 اول ربات را در کانال ادمین کن (با دسترسی دعوت کاربران).\n"
                          "بعد یوزرنیم کانال (@name) یا آیدی عددی آن (-100...) را بفرست، "
                          "یا یک پست از کانال را فوروارد کن.", cancel)
    if key == "newcode":
        c.user_data["edit"] = "discount"
        return await show("🎟 کد را به این شکل بفرست:\nکد  مقدار  تعداد(اختیاری)\n\n"
                          "OFF10 10% 50  ← ده درصد، ۵۰ بار\nGIFT 20000  ← ۲۰ هزار تومان، نامحدود", cancel)
    if key.startswith("cat_"):
        return await show(*category(key[4:]))
    if key in LABELS:
        c.user_data["edit"] = key
        return await show(f"✏️ مقدار جدید «{LABELS[key]}» را بفرست.", cancel)
    if key == "resetwelcome":
        save("welcome", "")
        return await show(*category("texts"))
    if key == "pending":
        return await show_pending(c.bot)
    if key == "stats":
        return await show(stats(), Kb([BACK]))
    if key == "users":
        total, blocked = db.execute("SELECT COUNT(*), COALESCE(SUM(blocked),0) FROM users").fetchone()
        return await show(f"👥 کاربران: {total}\n⛔️ مسدود: {blocked}", Kb([
            [B("🔎 جستجوی کاربر", "adm:finduser", "primary"),
             B("📇 لیست کاربران", "adm:list_0", "primary")],
            [B("📣 پیام همگانی", "adm:broadcast", "success")], BACK]))
    if key == "finduser":
        c.user_data["edit"] = "finduser"
        return await show("🔎 آیدی عددی، @یوزرنیم یا شماره موبایل کاربر را بفرست.", cancel)
    if key == "broadcast":
        c.user_data["edit"] = "broadcast"
        return await show("📣 متن پیام همگانی را بفرست.", cancel)
    if key == "sendall":
        if not draft:
            return await show("⚠️ پیامی برای ارسال نیست.", Kb([BACK]))
        c.application.create_task(broadcast(c.bot, draft))
        return await show("⏳ ارسال همگانی شروع شد.", Kb([BACK]))
    action, _, target = key.partition("_")
    if action == "list":
        return await show(*user_list(int(target)))
    if action == "user":
        return await show(*user_card(int(target)))
    if action == "rcpt":
        return await show_receipts(c.bot, int(target))
    if action == "adjust":
        c.user_data.update(edit="adjust", target=int(target))
        return await show("➕➖ مبلغ را به تومان بفرست.\nمثال: 50000 برای افزایش، -50000 برای کسر", cancel)
    if action in ("block", "unblock"):
        if int(target) != ADMIN:
            db.execute("UPDATE users SET blocked=? WHERE id=?", (int(action == "block"), int(target)))
            seen.pop(int(target), None)
        return await show(*user_card(int(target)))
    if key == "wallet":
        try:
            wallet = c.application.bot_data["wallet"]
            await wallet.refresh()
            return await show(f"👛 موجودی: {Decimal(wallet.balance) / 10**9} GRAM\n"
                              f"📍 {wallet.address.to_str(is_bounceable=False)}", Kb([BACK]))
        except Exception:
            logging.exception("balance check failed")
            return await show("⚠️ موجودی خوانده نشد. دوباره بزن.", Kb([BACK]))
    if key in ("on", "off"):
        save("sale", key)
        return await show(*category("sale"))
    if key in ("topon", "topoff"):
        save("topup", "on" if key == "topon" else "off")
        return await show(*category("pay"))


async def admin_input(u: Update, c: ContextTypes.DEFAULT_TYPE, value):
    """متن‌هایی که ادمین برای بخش کاربران می‌فرستد."""
    kind, reply = c.user_data["edit"], say(u, c)
    cancel = Kb([[B("❌ لغو", "m:admin", "danger")]])
    if kind == "broadcast":
        c.user_data.clear()
        c.user_data["broadcast"] = value
        return await reply(f"👀 پیش‌نمایش:\n\n{value}", reply_markup=Kb([
            [B("📣 ارسال به همه", "adm:sendall", "success")], BACK]))
    if kind == "finduser":
        c.user_data.clear()
        body, keys = user_card(find_user(value))
        return await reply(body, reply_markup=keys)
    try:
        number = int(value.replace(",", "").replace("٬", ""))
        if abs(number) > 10**10:
            raise ValueError
    except ValueError:
        return await reply("❌ عدد معتبر بفرست.", reply_markup=cancel)
    if kind == "adjust":
        target = c.user_data["target"]
        cur = db.execute(  # موجودی هرگز منفی نمی‌شود
            "INSERT INTO ledger(user,amount,ref) SELECT ?,?,? WHERE " + BALANCE.format("?") + "+?>=0",
            (target, number, f"adm:{uuid.uuid4().hex}", target, number))
        if cur.rowcount != 1:
            return await reply("❌ موجودی کاربر منفی می‌شود.", reply_markup=cancel)
        await tell(c.bot, target, f"👛 موجودی کیف پول شما توسط پشتیبانی تغییر کرد: {number:+,} تومان")
        number = target
    c.user_data.clear()
    body, keys = user_card(number)
    await reply(body, reply_markup=keys)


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
        elif key == "shop" and len(value) > 32:
            raise InvalidOperation
        elif key == "welcome" and len(value) > 1000:
            raise InvalidOperation
        elif key in ("min_topup", "max_topup", "expire", "quote", "daily0", "daily1", "daily2"):
            number = int(value.replace(",", "").replace("٬", ""))
            low, high = {"min_topup": (1000, int(cfg("max_topup"))),
                         "max_topup": (int(cfg("min_topup")), 10**10),
                         "expire": (5, 1440), "quote": (1, 60),
                         "daily0": (0, 10**10), "daily1": (0, 10**10),
                         "daily2": (0, 10**10)}[key]
            if not low <= number <= high:
                raise InvalidOperation
            value = str(number)
    except (InvalidOperation, ValueError):
        return await say(u, c)(
            "❌ مقدار نامعتبر است. دوباره بفرست.",
            reply_markup=Kb([[B("❌ لغو", "m:admin", "danger")]]))
    save(key, value)
    c.user_data.clear()
    body, keys = category(next(n for n, (_, ks) in CATEGORIES.items() if key in ks))
    await say(u, c)("ذخیره شد ✅\n\n" + body, reply_markup=keys)


async def show_discounts(bot):
    rows = db.execute("SELECT code,kind,value,max_uses FROM discounts ORDER BY code").fetchall()
    lines, keys = [], []
    for code, kind, value, max_uses in rows:
        amount = f"{value}٪" if kind == "percent" else f"{value:,} تومان"
        lines.append(f"🏷 {code}: {amount} | سقف: {max_uses or 'نامحدود'}")
        keys.append([B(f"🗑 حذف {code}", f"del:{code}", "danger")])
    keys.append([B("➕ کد جدید", "adm:newcode", "success")])
    keys.append([B("🔙 پنل ادمین", "m:admin")])
    await tell(bot, ADMIN, "🎟 کدهای تخفیف\n\n" + ("\n".join(lines) or "📭 کدی ثبت نشده است."),
               reply_markup=Kb(keys))


async def add_discount(u: Update, c: ContextTypes.DEFAULT_TYPE, value):
    match = re.fullmatch(r"([A-Za-z0-9_-]{2,32})\s+(\d+)\s*([%٪]?)(?:\s+(\d+))?", value)
    if match:
        code, number, percent, uses = match.groups()
        number, uses = int(number), int(uses or 0)
    if not match or number <= 0 or (percent and number > 99) or number > 10**9 or uses > 10**9:
        return await u.message.reply_text("❌ قالب نامعتبر است. مثال: OFF10 10% 50")
    db.execute("INSERT OR REPLACE INTO discounts VALUES(?,?,?,?)",
               (code.upper(), "percent" if percent else "fixed", number, uses))
    c.user_data.clear()
    await u.message.reply_text("کد تخفیف ذخیره شد ✅")
    await show_discounts(c.bot)


async def delete_discount(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    await q.answer()
    if q.from_user.id == ADMIN:
        db.execute("DELETE FROM discounts WHERE code=?", (q.data.split(":", 1)[1],))
        await show_discounts(c.bot)


# ---------- استعلام وضعیت ----------
async def health_report(c):
    """همه‌ی سرویس‌های متصل را فقط می‌خواند؛ چیزی تغییر نمی‌دهد."""
    lines, problems = [], []

    def add(ok, name, detail):
        lines.append(f"{'✅' if ok else '❌'} {name}: {detail}")
        if not ok:
            problems.append(name)

    async def check(name, probe):
        start = time.time()
        try:
            ok, detail = await asyncio.wait_for(probe(), 15)
            add(ok, name, f"{detail} ({int((time.time() - start) * 1000)}ms)")
        except Exception as e:  # متن خطا ممکن است اطلاعات محرمانه داشته باشد
            logging.exception("health check failed: %s", name)
            add(False, name, f"خطا ({type(e).__name__})")

    async def telegram():
        me = await c.bot.get_me()
        return True, f"@{me.username}"

    async def database():
        users = db.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        return True, f"وصل، {users} کاربر"

    async def nobitex():
        async with httpx.AsyncClient(timeout=10) as http:
            r = await http.get("https://apiv2.nobitex.ir/market/stats",
                               params={"srcCurrency": SYMBOL, "dstCurrency": "rls"},
                               headers={"User-Agent": "TraderBot/TonSaleBot-1.0"})
        r.raise_for_status()
        market = r.json()["stats"][f"{SYMBOL}-rls"]
        if market.get("isClosed") or Decimal(market["latest"]) <= 0:
            return False, "بازار بسته یا قیمت نامعتبر"
        raw = Decimal(market["latest"]) / 10
        sale = round_up(raw * (1 + Decimal(cfg("markup")) / 100))
        return True, f"بازار {int(raw):,} | فروش {sale:,} تومان"

    async def ton_wallet():
        wallet = c.application.bot_data["wallet"]
        await wallet.refresh()
        have = Decimal(wallet.balance) / 10**9
        need = Decimal(cfg("max")) + Decimal(FEE) / 10**9
        note = "" if have >= need else f" ⚠️ کمتر از حداکثر خرید ({cfg('max')})"
        return wallet.balance >= nano(cfg("min")) + FEE, (
            f"{have} GRAM{note}\n📍 {wallet.address.to_str(is_bounceable=False)}")

    async def tonapi():
        async with httpx.AsyncClient(timeout=10) as http:
            r = await http.get(f"https://{'testnet.' if TESTNET else ''}tonapi.io/v2/status")
        return r.status_code == 200, f"کد {r.status_code}"

    for name, probe in (("تلگرام", telegram), ("دیتابیس Turso", database), ("نوبیتکس", nobitex),
                        ("ولت (Toncenter)", ton_wallet), ("TonAPI (لینک تراکنش)", tonapi)):
        await check(name, probe)

    for cid, title in db.execute("SELECT chat_id,title FROM channels").fetchall():
        async def channel():
            me = await c.bot.get_chat_member(cid, c.bot.id)
            ok = me.status == "administrator"
            return ok, "ربات ادمین است" if ok else "ربات ادمین نیست"
        await check(f"کانال {title}", channel)

    card = re.search(r"(?:\d[ -]?){15}\d", cfg("card"))
    digits = [int(ch) for ch in re.sub(r"\D", "", card.group())] if card else []
    luhn = sum(digits[-1::-2]) + sum(sum(divmod(2 * d, 10)) for d in digits[-2::-2])
    add(bool(digits) and luhn % 10 == 0, "شماره کارت",
        f"…{''.join(map(str, digits[-4:]))} به نام {cfg('holder')}" if digits and luhn % 10 == 0
        else "نامعتبر، از پنل بررسی کن")

    def count(sql):
        return db.execute(sql).fetchone()[0]

    info = (f"🌐 شبکه: {'⚠️ TESTNET (آزمایشی)' if TESTNET else 'MAINNET (واقعی)'}\n"
            f"🛒 فروش: {'باز' if cfg('sale') != 'off' else '⛔️ بسته'}\n"
            f"💳 شارژ: {'باز' if cfg('topup') != 'off' else '⛔️ بسته'}\n"
            f"⏳ شارژ منتظر تأیید: {count('''SELECT COUNT(*) FROM topups WHERE status='review' ''')}\n"
            f"⏳ سفارش در حال ارسال: {count('''SELECT COUNT(*) FROM orders WHERE status='sending' ''')}\n"
            f"⚠️ سفارش منتظر بررسی: {count('''SELECT COUNT(*) FROM orders WHERE status IN ('check','review')''')}")
    head = "❌ مشکل در: " + "، ".join(problems) if problems else "🟢 همه‌ی سرویس‌ها پاسخ دادند"
    return f"🩺 استعلام وضعیت | {when(time.time())}\n{head}\n\n" + "\n".join(lines) + "\n\n" + info


# ---------- عضویت اجباری ----------
async def show_channels(bot):
    rows = db.execute("SELECT chat_id,title FROM channels ORDER BY title").fetchall()
    keys = [[Btn(f"🗑 حذف {title}", callback_data=f"chan:del:{cid}",
                 api_kwargs={"style": "danger"})] for cid, title in rows]
    keys.append([B("➕ افزودن کانال", "adm:addchannel", "success")])
    keys.append(BACK)
    names = "\n".join(f"▫️ {title} ({cid})" for cid, title in rows) or "📭 کانالی ثبت نشده است."
    await tell(bot, ADMIN, "📢 کانال‌های عضویت اجباری\n\n" + names, reply_markup=Kb(keys))


async def add_channel(u: Update, c: ContextTypes.DEFAULT_TYPE):
    m = u.message
    origin = getattr(m.forward_origin, "chat", None)
    value = (m.text or "").strip()
    if not origin:
        value = re.sub(r"^(https?://)?t\.me/", "@", value)
        if not re.fullmatch(r"@[A-Za-z0-9_]{4,32}|-100\d+", value):
            return await m.reply_text("❌ @یوزرنیم، آیدی عددی یا پست فورواردی از کانال بفرست.")
    try:
        chat = await c.bot.get_chat(origin.id if origin else value)
        me = await c.bot.get_chat_member(chat.id, c.bot.id)
        if me.status != "administrator":
            return await m.reply_text("❌ ربات در این کانال ادمین نیست. اول ادمینش کن و دوباره بفرست.")
        if chat.username:
            link = f"https://t.me/{chat.username}"
        else:
            link = (await c.bot.create_chat_invite_link(chat.id)).invite_link
    except Exception:
        logging.exception("could not add channel")
        return await m.reply_text("❌ کانال در دسترس نیست. ربات را ادمین کن (با دسترسی دعوت) و دوباره بفرست.")
    db.execute("INSERT OR REPLACE INTO channels VALUES(?,?,?)", (chat.id, chat.title, link))
    c.application.bot_data.pop("joined", None)
    c.user_data.clear()
    await m.reply_text(f"✅ کانال «{chat.title}» اضافه شد.")
    await show_channels(c.bot)


async def delete_channel(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    await q.answer()
    if q.from_user.id == ADMIN:
        db.execute("DELETE FROM channels WHERE chat_id=?", (int(q.data.split(":")[2]),))
        c.application.bot_data.pop("joined", None)
        await show_channels(c.bot)


async def missing_channels(c, uid):
    """کانال‌هایی که کاربر هنوز عضوشان نیست."""
    cache_ = c.application.bot_data.setdefault("joined", {})
    if cache_.get(uid, 0) > time.time():
        return []
    missing = []
    for cid, title, link in db.execute("SELECT chat_id,title,link FROM channels").fetchall():
        try:
            member = await c.bot.get_chat_member(cid, uid)
            joined = (member.status in ("member", "administrator", "creator")
                      or (member.status == "restricted" and member.is_member))
        except BadRequest as e:
            reason = str(e).lower()
            joined = not ("user not found" in reason or "participant" in reason)
            if joined:  # مشکل از تنظیم کانال است؛ همه‌ی کاربران قفل نشوند
                await warn_channel(c, title, e)
        except Exception as e:
            joined = True
            await warn_channel(c, title, e)
        if not joined:
            missing.append((title, link))
    if not missing:
        cache_[uid] = time.time() + 60
    return missing


async def warn_channel(c, title, error):
    logging.warning("membership check failed for %s: %s", title, error)
    if time.time() - c.application.bot_data.get("warned", 0) > 3600:
        c.application.bot_data["warned"] = time.time()
        await tell(c.bot, ADMIN, f"⚠️ عضویت کانال «{title}» بررسی نشد. ادمین بودن ربات را چک کن.")


async def require_join(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    if not (q or u.message) or not u.effective_chat or u.effective_chat.type != "private":
        return
    uid, checking = u.effective_user.id, bool(q and q.data == "join:check")
    missing = [] if uid == ADMIN else await missing_channels(c, uid)
    if not missing:
        if checking:
            await q.answer("✅ عضویت تأیید شد.")
            await c.bot.send_message(uid, welcome(), parse_mode="HTML", reply_markup=menu(uid))
            raise ApplicationHandlerStop
        return
    if q:
        await q.answer("❌ هنوز در همه‌ی کانال‌ها عضو نشده‌اید." if checking else None,
                       show_alert=checking)
    if not checking:
        keys = [[Btn(f"📢 {title}", url=link)] for title, link in missing]
        keys.append([B("✅ عضو شدم", "join:check", "success")])
        await tell(c.bot, uid, "🔒 برای استفاده از ربات ابتدا در کانال‌های زیر عضو شوید، "
                               "سپس «عضو شدم» را بزنید:", reply_markup=Kb(keys))
    raise ApplicationHandlerStop


async def show_pending(bot):
    rows = db.execute("SELECT id FROM orders WHERE status IN ('review','check') "
                      "ORDER BY id LIMIT 20").fetchall()
    tops = db.execute("SELECT id FROM topups WHERE status='review' ORDER BY id LIMIT 20").fetchall()
    cards = db.execute("SELECT id FROM users WHERE card_status='review' LIMIT 20").fetchall()
    if not rows and not tops and not cards:
        return await tell(bot, ADMIN, "📭 سفارش یا شارژ بازی نیست.")
    for (uid,) in cards:
        await show_card_request(bot, uid)
    for (tid,) in tops:
        await show_topup(bot, tid)
    for (oid,) in rows:
        await show_order(bot, oid)


async def text(u: Update, c: ContextTypes.DEFAULT_TYPE):
    if u.effective_user.id == ADMIN and c.user_data.get("edit") == "channel":
        return await add_channel(u, c)
    if await relay(u, c):
        return
    msg, data = u.message.text.strip(), c.user_data
    uid = u.effective_user.id
    if editing_button(u, c):
        return await set_button(u, c, msg)
    if uid == ADMIN and data.get("edit") == "discount":
        return await add_discount(u, c, msg)
    if uid == ADMIN and data.get("edit") in ("finduser", "adjust", "broadcast"):
        return await admin_input(u, c, msg)
    if uid == ADMIN and "edit" in data:
        return await set_value(u, c, msg)
    if data.get("card"):
        return await card_input(u, c, msg)
    if data.get("topup"):
        return await topup_amount(u, c, msg)
    if "buy" not in data:
        return await start(u, c)
    if not await price():
        return await say(u, c)(
            f"⛔️ در حال حاضر فروش غیرفعال است.\n📞 پشتیبانی: {cfg('support')}")
    if "toman" in data:  # پیش‌فاکتور باز است
        if data.get("await_code"):
            code = msg.upper()
            off, error = find_discount(code, uid, data["toman"])
            if error:
                return await say(u, c)(
                    error, reply_markup=Kb([[B("🔙 بازگشت به فاکتور", "q:back", "primary")]]))
            data.update(code=code, off=off)
            data.pop("await_code")
        return await show_quote(u, c)
    if "amount" not in data:
        low, high = Decimal(cfg("min")), Decimal(cfg("max"))
        try:
            amount = Decimal(msg.replace("٫", ".")).quantize(Decimal("0.01"))
            if not low <= amount <= high:
                raise InvalidOperation
        except InvalidOperation:
            return await say(u, c)(
                f"⚠️ لطفاً عددی بین {low} تا {high} ارسال فرمایید.", reply_markup=cancel_keys())
        data["amount"] = amount
        return await say(u, c)(
            ADDRESS_PROMPT, parse_mode="HTML", reply_markup=address_keys(uid))
    if "address" not in data:
        if not valid_address(msg):
            return await say(u, c)(
                "❌ آدرس واردشده معتبر نیست.\nلطفاً آدرس صحیح ولت تون (TON) را ارسال فرمایید "
                "(با UQ یا EQ آغاز می‌شود و ۴۸ کاراکتر است).", reply_markup=cancel_keys())
        data["address"] = msg
        return await ask_memo(say(u, c))
    if len(msg) > 120:
        return await say(u, c)("⚠️ ممو بیش از حد طولانی است. لطفاً دوباره ارسال فرمایید.")
    await make_quote(u, c, msg)


def saved_addresses(uid):
    """سه آدرس آخری که کاربر با آن‌ها سفارش ثبت کرده."""
    return db.execute("SELECT MAX(id),address FROM orders WHERE user=? "
                      "GROUP BY address ORDER BY MAX(id) DESC LIMIT 3", (uid,)).fetchall()


def address_keys(uid):
    rows = [[Btn(f"👛 {address[:6]}...{address[-6:]}", callback_data=f"addr:{oid}")]
            for oid, address in saved_addresses(uid) if valid_address(address)]
    return Kb(rows + list(cancel_keys().inline_keyboard))


async def ask_memo(reply):
    await reply(
        "📝 در صورتی که کیف پول شما ممو (Memo / Comment) دارد، دقیقاً همان را ارسال فرمایید.\n"
        "⚠️ برای واریز به صرافی‌ها معمولاً ممو الزامی است و بدون آن مبلغ از دست می‌رود.",
        reply_markup=Kb([[B("🚫 ممو ندارم", "nomemo", "success")],
                         [B("❌ انـصـراف", "m:home", "danger")]]))


async def saved_address(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q, data = u.callback_query, c.user_data
    await q.answer()
    if "amount" not in data or "address" in data:
        return
    row = db.execute("SELECT address FROM orders WHERE id=? AND user=?",
                     (int(q.data.split(":")[1]), q.from_user.id)).fetchone()
    if not row:
        return
    data["address"] = row[0]
    reply = say(u, c)
    await ask_memo(reply)


def affordable(money, unit_price):
    """بیشترین تونی که با این موجودی می‌شود خرید (با احتساب رند فاکتور)."""
    usable = max(money, 0) // ROUND_STEP * ROUND_STEP
    amount = (Decimal(usable) / unit_price).quantize(Decimal("0.01"), rounding="ROUND_DOWN")
    return min(amount, Decimal(cfg("max")))


async def amount_button(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q, data = u.callback_query, c.user_data
    await q.answer()
    uid, reply = q.from_user.id, say(u, c)
    if "buy" not in data or "amount" in data:  # دکمه‌ی پیام قدیمی
        return
    now = await price()
    if not now:
        return await reply(f"⛔️ در حال حاضر فروش غیرفعال است.\n📞 پشتیبانی: {cfg('support')}")
    money, low = balance(uid), Decimal(cfg("min"))
    parts = q.data.split(":")
    if parts[1] == "calc":
        amount = affordable(money, now)
        if amount < low:
            return await reply(
                f"👛 موجودی شما: {money:,} تومان\n"
                f"⚠️ برای حداقل خرید ({low} تون) حدود {round_up(low * now):,} تومان لازم است.",
                reply_markup=Kb([[B("➕ شارژ کیف پول", "w:charge", "success")], *cancel_keys().inline_keyboard]))
        return await reply(
            f"👛 موجودی شما: <b>{money:,}</b> تومان\n"
            f"💰 قیمت هر تون: <b>{now:,}</b> تومان\n\n"
            f"💎 می‌توانید <b>{amount}</b> تون بخرید.\n\n"
            "یا مقدار دیگری ارسال فرمایید.", parse_mode="HTML",
            reply_markup=Kb([[B(f"✅ خرید {amount} تون", f"amt:buy:{amount}", "success")],
                             *cancel_keys().inline_keyboard]))
    amount = Decimal(parts[2])
    if not low <= amount <= Decimal(cfg("max")):
        return
    data["amount"] = amount
    await reply(ADDRESS_PROMPT, parse_mode="HTML", reply_markup=address_keys(uid))


async def no_memo(u: Update, c: ContextTypes.DEFAULT_TYPE):
    await u.callback_query.answer()
    if "address" in c.user_data and "toman" not in c.user_data:
        await make_quote(u, c, "")


def balance(uid):
    return db.execute("SELECT " + BALANCE.format("?"), (uid,)).fetchone()[0]


def need_charge(uid, price_toman):
    body = (f"👛 <b>اول کیف پول را شارژ کن</b>\n\n💰 موجودی شما: <b>{balance(uid):,}</b> تومان\n"
            f"🧾 مبلغ فاکتور: <b>{price_toman:,}</b> تومان")
    keys = Kb([[B("➕ شارژ کیف پول", "w:charge", "success")],
               [B("🔙 بازگشت به فاکتور", "q:back", "primary")]])
    return body, keys


async def create_order(u: Update, c: ContextTypes.DEFAULT_TYPE):
    data, uid, reply = c.user_data, u.effective_user.id, u.effective_message.reply_text
    amount, address, memo, toman = data["amount"], data["address"], data["memo"], data["toman"]
    if not await price():
        return await reply(f"⛔️ در حال حاضر فروش غیرفعال است.\n📞 پشتیبانی: {cfg('support')}")
    code, off = data.get("code"), 0
    if code:  # کد ممکن است در این فاصله حذف یا پر شده باشد
        off, error = find_discount(code, uid, toman)
        if error:
            data.pop("code")
            data.pop("off", None)
            await reply(error)
            return await show_quote(u, c)
    total = toman - off
    if balance(uid) < total:
        body, keys = need_charge(uid, total)
        return await say(u, c)(body, parse_mode="HTML", reply_markup=keys)
    try:  # قبل از کسر پول، ولت بات موجودی داشته باشد
        wallet = c.application.bot_data["wallet"]
        await wallet.refresh()
        if wallet.balance - reserved(uid) < nano(amount) + FEE:
            return await reply(f"{FAILED}\n📞 پشتیبانی: {cfg('support')}", reply_markup=menu(uid))
    except Exception:
        logging.exception("balance check failed")
        return await reply(FAILED)
    token = f"buy:{uuid.uuid4().hex}"  # برای پیدا کردن سفارش اگر پاسخ دیتابیس نرسید
    try:
        db.execute(
            "INSERT INTO orders(user,amount,toman,address,memo,status,created,code,discount,paid,receipt) "
            "VALUES(?,?,?,?,?,'sending',?,?,?,1,?)",
            (uid, str(amount), total, address, memo, time.time(), code, off, token))
    except Exception:
        logging.exception("order insert failed for %s", uid)
    row = db.execute("SELECT id FROM orders WHERE receipt=?", (token,)).fetchone()
    if not row:
        return await reply(f"{FAILED}\n📞 پشتیبانی: {cfg('support')}", reply_markup=menu(uid))
    oid = row[0]
    data.clear()
    save_session(uid, data)
    await remove(c.bot, uid, screens.pop(uid, None))  # فاکتور
    await send_table(
        c.bot, uid, "✅ سفارش شما با موفقیت ثبت شد",
        order_rows(amount, address) + [
            ["💰 مبلغ پرداختی", f"{total:,} تومان"],
            ["👛 موجودی باقیمانده", f"{balance(uid):,} تومان"],
            ["💡 کد پیگیری", f"<code>{oid}</code>"],
            ["🕓 زمان ثبت", jalali()]],
        [("👏 پیام پایانی", ["سفارش شما ثبت شد و به‌زودی وضعیت آن اطلاع‌رسانی می‌شود.",
                             "از اعتماد شما سپاسگزاریم."])])
    await send_table(c.bot, uid, "⚠️ در حال پردازش سفارش شما...", order_rows(amount, address),
                     [("⚡️ وضعیت", ["لطفاً چند لحظه صبر کنید..."])])
    c.application.create_task(send_ton(c, oid, uid, str(amount), address, "sending"))


# ---------- شارژ کیف پول ----------
def iran_phone(value):
    """موبایل ایران را به شکل +989xxxxxxxxx برمی‌گرداند؛ در غیر این صورت None."""
    found = re.fullmatch(r"(?:\+|00)?98(9\d{9})", re.sub(r"[ -]", "", value or ""))
    return "+98" + found.group(1) if found else None


def phone_of(uid):
    row = db.execute("SELECT phone FROM users WHERE id=?", (uid,)).fetchone()
    return row[0] if row else None


def card_of(uid):
    """(شماره کارت، وضعیت: review / approved / rejected)"""
    row = db.execute("SELECT card,card_status FROM users WHERE id=?", (uid,)).fetchone()
    return tuple(row) if row else (None, None)


def level(uid):
    if not phone_of(uid):
        return 0
    return 2 if card_of(uid)[1] == "approved" else 1


def daily_cap(uid):
    return int(cfg(f"daily{level(uid)}"))


def valid_card(number):
    """۱۶ رقم با رقم کنترل درست (الگوریتم لون)."""
    if not re.fullmatch(r"[0-9]{16}", number):
        return False
    return sum(sum(divmod(int(d) * (2 - i % 2), 10)) for i, d in enumerate(number)) % 10 == 0


async def show_card_request(bot, uid):
    name, username, phone = db.execute("SELECT name,username,phone FROM users WHERE id=?", (uid,)).fetchone()
    card = card_of(uid)[0]
    body = (f"🔐 درخواست احراز هویت سطح ۲\n\n👤 {name or '-'}\n🆔 {uid}\n"
            f"🔗 {'@' + username if username else 'بدون یوزرنیم'}\n📱 {phone}\n💳 {card}\n\n"
            + risk_report(uid))
    keys = Kb([[B("✅ تأیید", f"l2ok:{uid}", "success"), B("❌ رد", f"l2no:{uid}", "danger")],
               profile_row(uid)])
    await tell(bot, ADMIN, body[:4000], reply_markup=keys)


async def card_input(u, c, value):
    uid = u.effective_user.id
    raw = re.sub(r"[ -]", "", value)
    number = "".join(str(int(ch)) for ch in raw) if raw.isdecimal() else ""  # رقم فارسی هم قبول است
    if not valid_card(number):
        return await say(u, c)("❌ شماره کارت معتبر نیست. ۱۶ رقم روی کارت را دوباره بفرستید.",
                               reply_markup=cancel_keys())
    c.user_data.pop("card", None)
    cur = db.execute("UPDATE users SET card=?, card_status='review' WHERE id=? "
                     "AND COALESCE(card_status,'') NOT IN ('review','approved')", (number, uid))
    if cur.rowcount != 1:
        return await say(u, c)("⏳ درخواست شما قبلاً ثبت شده است.", reply_markup=menu(uid))
    await remove(c.bot, uid, screens.pop(uid, None))
    await u.message.reply_text("✅ برای پشتیبانی ارسال شد. لطفاً منتظر بمانید.", reply_markup=menu(uid))
    await show_card_request(c.bot, uid)


async def decide_card(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    if q.from_user.id != ADMIN:
        return await q.answer()
    action, uid = q.data.split(":")
    uid = int(uid)
    new = "approved" if action == "l2ok" else "rejected"
    cur = db.execute("UPDATE users SET card_status=? WHERE id=? AND card_status='review'", (new, uid))
    if cur.rowcount != 1:
        return await q.answer("⚠️ این درخواست قبلاً بررسی شده.", show_alert=True)
    await q.answer()
    try:
        await q.edit_message_reply_markup(None)
    except Exception:
        logging.warning("could not remove buttons of card request %s", uid)
    if new == "approved":
        await tell(c.bot, uid, "✅ احراز هویت سطح ۲ تأیید شد.\n"
                               f"📈 سقف شارژ روزانه‌ی شما: {cap_text(daily_cap(uid))}")
    else:
        await tell(c.bot, uid, f"❌ احراز هویت سطح ۲ تأیید نشد.\n📞 پشتیبانی: {cfg('support')}")
    await tell(c.bot, ADMIN, f"{'✅ تأیید' if new == 'approved' else '🚫 رد'} شد: کاربر {uid}")


def cap_text(cap):
    return f"{cap:,} تومان" if cap else "نامحدود"


async def show_wallet(u: Update, c: ContextTypes.DEFAULT_TYPE):
    c.user_data.clear()
    uid = u.effective_user.id
    rows = db.execute("SELECT amount,ref FROM ledger WHERE user=? ORDER BY id DESC LIMIT 5",
                      (uid,)).fetchall()
    names = {"top": "➕ شارژ", "buy": "🛒 خرید", "refund": "↩️ برگشت وجه", "adm": "🛠 اصلاح پشتیبانی"}
    history = "\n".join(f"{names[ref.split(':')[0]]}: {abs(a):,} تومان" for a, ref in rows)
    verified = bool(phone_of(uid))
    keys = [[B("➕ شارژ کیف پول", "w:charge", "success")]]
    if not verified:
        keys.append([B("🔐 احراز هویت", "w:verify", "primary")])
    elif level(uid) < 2 and card_of(uid)[1] != "review":
        keys.append([B("🔐 احراز هویت سطح ۲", "w:verify2", "primary")])
    keys.append(home_row())
    await say(u, c)(
        f"👛 <b>کیف پول شما</b>\n\n💰 موجودی: <b>{balance(uid):,}</b> تومان\n"
        f"🔐 احراز هویت: {('انجام نشده', 'سطح ۱ ✅', 'سطح ۲ ✅')[level(uid)]}{' (سطح ۲ در حال بررسی ⏳)' if card_of(uid)[1] == 'review' else ''}\n"
        f"📊 سقف شارژ روزانه: {cap_text(daily_cap(uid))}"
        + (f"\n\n📜 آخرین تراکنش‌ها:\n{history}" if history else ""),
        parse_mode="HTML", reply_markup=Kb(keys))


async def contact(u: Update, c: ContextTypes.DEFAULT_TYPE):
    if await relay(u, c):
        return
    m, uid = u.message, u.effective_user.id
    if m.contact.user_id != uid:  # شماره‌ی شخص دیگر پذیرفته نمی‌شود
        return await m.reply_text(
            f"❌ فقط شماره‌ی خودتان را با دکمه‌ی «{button_name('sharephone')}» بفرستید.")
    phone = iran_phone(m.contact.phone_number)
    if not phone:
        return await m.reply_text("❌ فقط شماره‌ی موبایل ایران (98+) قبول است.", reply_markup=menu(uid))
    db.execute("UPDATE users SET phone=?, verified=? WHERE id=?", (phone, time.time(), uid))
    await m.reply_text(
        f"✅ احراز هویت سطح ۱ انجام شد.\n📈 سقف شارژ روزانه‌ی شما: {cap_text(daily_cap(uid))}",
        reply_markup=menu(uid))


async def cancel_verify(u: Update, c: ContextTypes.DEFAULT_TYPE):
    if editing_button(u, c):
        return await set_button(u, c, u.message.text)
    await say(u, c)("انصراف دادید.", reply_markup=menu(u.effective_user.id))


async def wallet_button(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    await q.answer()
    action, uid = q.data.split(":")[1], q.from_user.id
    reply = say(u, c)
    if action == "home":
        return await show_wallet(u, c)
    if action == "verify":
        c.user_data.clear()
        if phone_of(uid):
            return await reply("✅ احراز هویت سطح ۱ شما قبلاً انجام شده است.", reply_markup=menu(uid))
        return await reply(
            "🔐 <b>احراز هویت سطح ۱</b>\n\n"
            f"دکمه‌ی «{esc(button_name('sharephone'))}» در پایین صفحه را بزنید.\n"
            "🇮🇷 فقط شماره‌ی ایران قبول است. شماره برای امنیت و جلوگیری از کلاهبرداری ذخیره می‌شود.\n"
            f"📈 سقف شارژ روزانه بعد از احراز: <b>{cap_text(int(cfg('daily1')))}</b>",
            parse_mode="HTML", reply_markup=ReplyKeyboardMarkup(
                [[KB(BUTTONS["sharephone"], "success", request_contact=True)],
                 [KB(BUTTONS["cancelverify"], "danger")]], resize_keyboard=True, one_time_keyboard=True))
    if action == "verify2":
        c.user_data.clear()
        status = card_of(uid)[1]
        if not phone_of(uid):
            return await reply("⚠️ اول احراز هویت سطح ۱ را انجام دهید.",
                               reply_markup=Kb([[B("🔐 احراز هویت", "w:verify", "primary")], home_row()]))
        if status in ("review", "approved"):
            return await reply("✅ سطح ۲ شما تأیید شده است." if status == "approved"
                               else "⏳ درخواست شما در حال بررسی است.", reply_markup=menu(uid))
        c.user_data["card"] = True
        return await reply(
            "🔐 <b>احراز هویت سطح ۲</b>\n\n💳 شماره کارت ۱۶ رقمی به نام خودتان را بفرستید.\n"
            f"📈 سقف شارژ روزانه بعد از تأیید: <b>{cap_text(int(cfg('daily2')))}</b>",
            parse_mode="HTML", reply_markup=cancel_keys())
    if action in ("drop", "back"):  # فاکتور پرداختِ لغوشده پاک شود
        await remove(c.bot, uid, q.message.message_id)
    if action == "drop":
        db.execute("UPDATE topups SET status='cancelled' WHERE user=? AND status='waiting'", (uid,))
        c.user_data.pop("topup", None)
        return await reply("🗑 شارژ لغو شد.", reply_markup=menu(uid))
    if action == "back":
        db.execute("UPDATE topups SET status='cancelled' WHERE user=? AND status='waiting'", (uid,))
    await start_charge(u, c)


async def start_charge(u: Update, c: ContextTypes.DEFAULT_TYPE):
    uid = u.effective_user.id
    reply = say(u, c)
    if cfg("topup") == "off":
        return await reply("⛔️ شارژ کیف پول فعلاً غیرفعال است.", reply_markup=menu(uid))
    c.user_data.pop("support", None)
    c.user_data.pop("card", None)
    c.user_data["topup"] = True
    await reply(
        "👋🏻 <b>شـارژ حـسـاب کـاربـری</b>\n\n"
        "💰 <b>مبلغ شارژ را به تومان ارسال کنید.</b>\n\n"
        "✅ 157879\n❌ 157,879\n❌ 157.879\n\n"
        "⚠️ فقط عدد؛ بدون فاصله، کاما، نقطه یا حروف.\n"
        f"🔢 حداقل {int(cfg('min_topup')):,} و حداکثر {int(cfg('max_topup')):,} تومان\n\n"
        "🪙 بعد از پرداخت، موجودی شما امن و سریع زیاد می‌شود.",
        parse_mode="HTML", reply_markup=Kb([[B("↩️ بازگشت", "w:drop", "danger")]]))


def paid_today(uid):
    offset = 12600  # تهران: UTC+3:30
    start_day = (time.time() + offset) // 86400 * 86400 - offset
    return db.execute("SELECT COALESCE(SUM(toman),0) FROM topups WHERE user=? "
                      "AND status IN ('review','approved') AND created>=?",
                      (uid, start_day)).fetchone()[0]


async def topup_amount(u: Update, c: ContextTypes.DEFAULT_TYPE, value):
    uid = u.effective_user.id
    number = value  # فقط عدد؛ کاما و نقطه پذیرفته نمی‌شود
    if not number.isdecimal() or not int(cfg("min_topup")) <= int(number) <= int(cfg("max_topup")):
        return await say(u, c)(
            f"⚠️ لطفاً مبلغی بین {int(cfg('min_topup')):,} تا {int(cfg('max_topup')):,} تومان ارسال فرمایید.",
            reply_markup=Kb([[B("❌ انـصـراف", "w:drop", "danger")]]))
    if cfg("topup") == "off":
        c.user_data.pop("topup", None)
        return await say(u, c)("⛔️ شارژ کیف پول فعلاً غیرفعال است.", reply_markup=menu(uid))
    toman = int(number)
    today, cap = paid_today(uid), daily_cap(uid)
    if cap and today + toman > cap:
        return await say(u, c)(
            f"⚠️ سقف باقیمانده‌ی امروز شما {max(cap - today, 0):,} تومان است."
            + ("" if phone_of(uid) else "\n🔐 با احراز هویت سقف شما بیشتر می‌شود."),
            reply_markup=Kb(([[B("🔐 احراز هویت", "w:verify", "success")]] if not phone_of(uid) else
                             [[B("🔐 احراز هویت سطح ۲", "w:verify2", "success")]]
                             if card_of(uid)[1] in (None, "rejected") else [])
                            + [[B("↩️ بازگشت", "w:drop", "danger")]]))
    db.execute("UPDATE topups SET status='cancelled' WHERE user=? AND status='waiting'", (uid,))
    tid = db.execute("INSERT INTO topups(user,toman,status,created) VALUES(?,?,'waiting',?)",
                     (uid, toman, time.time())).lastrowid
    c.user_data.pop("topup", None)
    card = cfg("card")
    found = re.search(r"(?:\d[ -]?){15}\d", card)
    digits = re.sub(r"\D", "", found.group()) if found else ""
    rows = [["👛 مبلغ واریز", f"{toman:,} تومان"],
            ["📊 واریز امروز", f"{today:,} تومان"],
            ["💎 سقف باقیمانده", f"{max(cap - today, 0):,} تومان" if cap else "نامحدود"]]
    owner = f"به نام <b>{esc(cfg('holder'))}</b>"
    steps = ["<b>1</b> مبلغ را دقیقاً به کارت بالا واریز کن.",
             "<b>2</b> بعد از واریز، عکس رسید بانکی را بفرست.",
             f"<b>3</b> مهلت ارسال رسید {cfg('expire')} دقیقه است.",
             "<b>4</b> تا تأیید پشتیبانی کمی صبور باش."]
    rich = (table("💳 جزئیات فاکتور پرداخت کارت به کارت", rows, ["📊 مشخصه", "📋 اطلاعات"])
            + table("💳 شماره کارت مقصد", [[f"<code>{esc(digits or card)}</code>"], [owner]])
            + table("💡 راهنمای پرداخت", [[step] for step in steps]))
    plain = ("💳 <b>فاکتور پرداخت کارت به کارت</b>\n\n"
             + "\n".join(f"{k}: <b>{v}</b>" for k, v in rows)
             + f"\n\n💳 <code>{esc(digits or card)}</code>\n👤 {owner}\n\n" + "\n".join(steps))
    first = [B("🏠 به منو", "w:drop", "danger")]
    if digits:
        first.insert(0, B("💳 کپی شماره کارت", style="primary", copy=digits))
    await send_rich(c.bot, u.effective_chat.id, rich, plain,
                    Kb([first, [B("↩️ بازگشت", "w:back", "danger")]]))


async def show_topup(bot, tid):
    user, toman, file_id, kind, note = db.execute(
        "SELECT user,toman,file_id,kind,note FROM topups WHERE id=?", (tid,)).fetchone()
    caption = (f"➕ شارژ کیف پول #{tid}\n💰 {toman:,} تومان\n📝 {note or ''}\n"
               + (f"💳 کارت تأییدشده: {card_of(user)[0]}\n" if level(user) == 2 else "") +
               "⚠️ واریز را در حساب بانکی چک کن (مبلغ، ساعت، نام واریزکننده)، نه فقط عکس.\n\n"
               + risk_report(user))[:1024]
    keys = Kb([[B("✅ تأیید شارژ", f"tok:{tid}", "success"), B("❌ رد", f"tno:{tid}", "danger")],
               profile_row(user)])
    try:
        send = bot.send_document if kind == "document" else bot.send_photo
        await send(ADMIN, file_id, caption=caption, reply_markup=keys)
    except Exception:
        logging.exception("could not show topup %s to admin; use admin panel", tid)


async def decide_topup(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    if q.from_user.id != ADMIN:
        return await q.answer()
    action, tid = q.data.split(":")
    new = "approved" if action == "tok" else "rejected"
    cur = db.execute("UPDATE topups SET status=? WHERE id=? AND status='review'", (new, int(tid)))
    if cur.rowcount < 1:
        return await q.answer("⚠️ این درخواست قبلاً بررسی شده.", show_alert=True)
    await q.answer()
    try:
        await q.edit_message_reply_markup(None)
    except Exception:
        logging.warning("could not remove buttons of topup %s", tid)
    user, toman = db.execute("SELECT user,toman FROM topups WHERE id=?", (int(tid),)).fetchone()
    if new == "rejected":
        await tell(c.bot, user, f"❌ شارژ #{tid} تأیید نشد.\n📞 پشتیبانی: {cfg('support')}")
        return await tell(c.bot, ADMIN, f"🚫 شارژ #{tid} رد شد.")
    pending_quote = "toman" in c.application.user_data.get(user, {})
    keys = Kb([[B("🔙 بازگشت به فاکتور", "q:back", "primary")]]) if pending_quote else menu(user)
    await tell(c.bot, user, f"✅ کیف پول شما {toman:,} تومان شارژ شد.\n👛 موجودی: {balance(user):,} تومان",
               reply_markup=keys)
    await tell(c.bot, ADMIN, f"✅ شارژ #{tid} تأیید شد.")


# ---------- پشتیبانی داخل بات ----------
db.execute("""CREATE TABLE IF NOT EXISTS tickets(
    id INTEGER PRIMARY KEY, user INTEGER, sender TEXT, text TEXT, created REAL)""")


async def support_button(u: Update, c: ContextTypes.DEFAULT_TYPE):
    q = u.callback_query
    await q.answer()
    action, _, target = q.data.split(":")[1].partition("_")
    if action == "reply" and q.from_user.id != ADMIN:
        return
    c.user_data.clear()
    if action == "reply":
        c.user_data["reply_to"] = int(target)
        body = f"✍️ پاسخ خود را برای کاربر {target} بفرست."
    else:
        c.user_data["support"] = True
        body = "✉️ پیام خود را بنویسید (متن، عکس، ویس یا فایل)."
    await say(u, c)(body, reply_markup=cancel_keys())


async def relay(u: Update, c: ContextTypes.DEFAULT_TYPE):
    """پیام پشتیبانی را رد و بدل می‌کند؛ اگر پیام مربوط نبود False."""
    m, who, data = u.message, u.effective_user, c.user_data
    if who.id == ADMIN and "reply_to" in data:
        user, sender = data["reply_to"], "admin"
    elif data.get("support"):
        user, sender = who.id, "user"
    else:
        return False
    try:
        if sender == "admin":
            await c.bot.send_message(user, "📩 پاسخ پشتیبانی:")
            await c.bot.copy_message(user, m.chat_id, m.message_id, reply_markup=Kb(
                [[B("✉️ ارسال پیام", "s:write", "primary")]]))
        else:
            await c.bot.send_message(ADMIN, f"📨 پیام پشتیبانی از {who.full_name}\n🆔 {user}")
            await c.bot.copy_message(ADMIN, m.chat_id, m.message_id, reply_markup=Kb(
                [[B("↩️ پاسخ", f"s:reply_{user}", "success")]]))
    except Exception:
        logging.exception("support relay failed for %s", user)
        await m.reply_text(FAILED)
        return True
    data.clear()
    await remove(c.bot, who.id, screens.pop(who.id, None))
    db.execute("INSERT INTO tickets(user,sender,text,created) VALUES(?,?,?,?)",
               (user, sender, m.text or m.caption or "[فایل]", time.time()))
    await m.reply_text("✅ پیام شما ارسال شد.", reply_markup=menu(who.id))
    return True


async def other_message(u: Update, c: ContextTypes.DEFAULT_TYPE):
    if u.effective_user.id == ADMIN and c.user_data.get("edit") == "channel":
        return await add_channel(u, c)
    await relay(u, c)


# ---------- ذخیره‌ی مرحله‌ی گفتگو ----------
saved = {}  # آخرین مرحله‌ی ذخیره‌شده‌ی هر کاربر
seen = {}   # (نام، یوزرنیم، مسدود) تا هر پیام دیتابیس را صدا نزند


def save_session(uid, data):
    value = json.dumps(data, default=str, ensure_ascii=False)
    if saved.get(uid) != value:
        db.execute("INSERT OR REPLACE INTO sessions VALUES(?,?)", (uid, value))
        saved[uid] = value


async def load_state(u: Update, c: ContextTypes.DEFAULT_TYPE):
    if u.effective_user is None:
        return
    who = u.effective_user
    info = seen.get(who.id)
    if not info or info[:2] != (who.full_name, who.username):
        db.execute("INSERT INTO users(id,name,username,created) VALUES(?,?,?,?) "
                   "ON CONFLICT(id) DO UPDATE SET name=excluded.name, username=excluded.username",
                   (who.id, who.full_name, who.username, time.time()))
        blocked = db.execute("SELECT blocked FROM users WHERE id=?", (who.id,)).fetchone()[0]
        info = seen[who.id] = (who.full_name, who.username, blocked)
    if who.id != ADMIN and info[2]:
        if u.callback_query:
            await u.callback_query.answer("⛔️ دسترسی شما مسدود است.", show_alert=True)
        raise ApplicationHandlerStop
    if not c.user_data and who.id not in saved:  # فقط بعد از ری‌استارت
        restore_session(u, c)
    await require_join(u, c)


def restore_session(u: Update, c: ContextTypes.DEFAULT_TYPE):
    row = db.execute("SELECT data FROM sessions WHERE user=?", (u.effective_user.id,)).fetchone()
    if row:
        c.user_data.update(json.loads(row[0]))
        if "amount" in c.user_data:
            c.user_data["amount"] = Decimal(c.user_data["amount"])


async def store_state(u: Update, c: ContextTypes.DEFAULT_TYPE):
    if u.effective_user is not None:
        save_session(u.effective_user.id, c.user_data)


async def receipt(u: Update, c: ContextTypes.DEFAULT_TYPE):
    if u.effective_user.id == ADMIN and c.user_data.get("edit") == "channel":
        return await add_channel(u, c)
    if await relay(u, c):
        return
    who, m = u.effective_user, u.message
    kind = "photo" if m.photo else "document"
    file = m.photo[-1] if m.photo else m.document
    table_name = "topups"
    query = "SELECT id,created FROM {} WHERE user=? AND status='waiting' ORDER BY id DESC"
    row = db.execute(query.format(table_name), (who.id,)).fetchone()
    if not row:  # سفارش‌های کارت‌به‌کارتِ نسخه‌ی قبلی
        table_name = "orders"
        row = db.execute(query.format(table_name), (who.id,)).fetchone()
    if not row:
        return await m.reply_text(
            f"⚠️ درخواست شارژ بازی برای شما ثبت نشده است.\n📞 در صورت واریز وجه، با پشتیبانی تماس بگیرید: {cfg('support')}",
            reply_markup=menu(who.id))
    rid, created = row
    duplicate = f"⚠️ این رسید پیش‌تر ثبت شده است.\n📞 پشتیبانی: {cfg('support')}"
    if any(db.execute(f"SELECT 1 FROM {t} WHERE receipt=?", (file.file_unique_id,)).fetchone()
           for t in ("orders", "topups")):
        return await m.reply_text(duplicate)
    note = who.full_name + (" ⏰ رسید بعد از مهلت" if time.time() - created > expire() else "")
    try:
        db.execute(f"UPDATE {table_name} SET receipt=?, file_id=?, kind=?, note=?, status='review' "
                   "WHERE id=? AND status='waiting'",
                   (file.file_unique_id, file.file_id, kind, note, rid))
    except sqlite3.IntegrityError:
        return await m.reply_text(duplicate)
    await m.reply_text(f"✅ رسید #{rid} ثبت شد. ⏳ لطفاً منتظر تأیید بمانید.\n📞 پشتیبانی: {cfg('support')}")
    await (show_topup if table_name == "topups" else show_order)(c.bot, rid)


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
        return await q.answer("⚠️ این دکمه دیگر معتبر نیست. از پنل «سفارش‌های باز» را بزن.", show_alert=True)
    user, amount, address, status = row
    if action == "ask":
        await q.answer()
        return await tell(
            c.bot, ADMIN,
            f"❓ #{oid}: مطمئنی در Tonscan چنین تراکنشی نیست؟ ارسال دوباره‌ی اشتباه برنمی‌گردد.",
            reply_markup=Kb([[B("🔁 بله، دوباره بفرست", f"again:{oid}", "danger")]]))
    new = {"ok": "sending", "again": "sending", "no": "rejected", "done": "sent"}[action]
    if not move(oid, status, new):
        return await q.answer("⚠️ این سفارش قبلاً بررسی شده.", show_alert=True)
    await q.answer()
    try:
        await q.edit_message_reply_markup(None)
    except Exception:
        logging.warning("could not remove buttons of order %s", oid)
    if action == "no":
        await tell(c.bot, user, f"❌ سفارش #{oid} تأیید نشد.\n💰 اگر از کیف پول پرداخت شده بود، مبلغ برگشت.\n📞 پشتیبانی: {cfg('support')}")
        return await tell(c.bot, ADMIN, f"🚫 #{oid} رد شد.")
    if action == "done":
        await notify_sent(c.bot, user, oid, amount, address, None)
        return await tell(c.bot, ADMIN, f"✅ #{oid} بسته شد.")
    await send_ton(c, oid, user, amount, address, status)


async def send_ton(c, oid, user, amount, address, previous):
    bd = c.application.bot_data
    async with lock:
        try:  # تا اینجا چیزی ارسال نشده، پس برگشت امن است
            await bd["wallet"].refresh()
            if bd["wallet"].balance < nano(amount) + FEE:
                raise RuntimeError(FAILED)
            destination = Address(address)
            memo = db.execute("SELECT memo FROM orders WHERE id=?", (oid,)).fetchone()[0]
        except Exception as e:
            logging.exception("not sent, order %s", oid)
            if previous == "sending":  # خرید از کیف پول: برگشت خودکار وجه
                move(oid, "sending", "rejected")
                await tell(c.bot, user, f"{FAILED}\n💰 مبلغ سفارش #{oid} به کیف پول شما برگشت.")
                return await tell(c.bot, ADMIN, f"⚠️ #{oid} ارسال نشد و وجه برگشت: {e}")
            move(oid, "sending", previous)
            return await tell(c.bot, ADMIN, f"⚠️ #{oid} ارسال نشد: {e}",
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
                f"⚠️ خطا در سفارش #{oid}. شاید ارسال شده باشد؛ اول Tonscan را چک کن.",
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
    chat = getattr(u, "effective_chat", None)
    if chat and chat.type == "private":  # کاربر بی‌جواب نماند
        await tell(c.bot, chat.id, "⚠️ مشکلی پیش آمد. لطفاً کمی بعد دوباره تلاش کنید.")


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
    app.add_handler(TypeHandler(Update, load_state), group=-1)
    app.add_handler(TypeHandler(Update, store_state), group=1)
    app.add_handler(CommandHandler("start", start, private))
    app.add_handler(CallbackQueryHandler(wallet_button, pattern=r"^w:(home|charge|drop|back|verify|verify2)$"))
    app.add_handler(CallbackQueryHandler(decide_card, pattern=r"^(l2ok|l2no):\d+$"))
    app.add_handler(CallbackQueryHandler(decide_topup, pattern=r"^(tok|tno):\d+$"))
    app.add_handler(CallbackQueryHandler(menu_button, pattern=r"^m:(home|shop|buy|support|admin)$"))
    app.add_handler(CallbackQueryHandler(
        admin_button, pattern=r"^adm:[a-z0-9_]+$"))
    app.add_handler(CallbackQueryHandler(
        quote_button, pattern=r"^q:(ok|cancel|code|back|nocode|drop)$"))
    app.add_handler(CallbackQueryHandler(delete_discount, pattern=r"^del:[A-Z0-9_-]+$"))
    app.add_handler(CallbackQueryHandler(saved_address, pattern=r"^addr:\d+$"))
    app.add_handler(CallbackQueryHandler(amount_button, pattern=r"^amt:(calc|buy:\d{1,6}(\.\d{1,2})?)$"))
    app.add_handler(CallbackQueryHandler(no_memo, pattern=r"^nomemo$"))
    app.add_handler(CallbackQueryHandler(
        decide, pattern=r"^(ok|no|done|ask|again):\d+$", block=False))
    app.add_handler(CallbackQueryHandler(delete_channel, pattern=r"^chan:del:-?\d+$"))
    app.add_handler(MessageHandler(private & ReplyButton("shop", "charge", "wallet", "support", "admin"), menu_text))
    app.add_handler(MessageHandler(private & ReplyButton("cancelverify"), cancel_verify))
    app.add_handler(MessageHandler(private & filters.CONTACT, contact))
    app.add_handler(MessageHandler(
        private & (filters.PHOTO | filters.Document.IMAGE | filters.Document.PDF), receipt))
    app.add_handler(MessageHandler(private & filters.TEXT & ~filters.COMMAND, text))
    app.add_handler(CallbackQueryHandler(support_button, pattern=r"^s:(write|reply_\d+)$"))
    app.add_handler(MessageHandler(private & ~filters.COMMAND, other_message))
    app.add_error_handler(on_error)
    app.run_polling()


if __name__ == "__main__":
    main()
