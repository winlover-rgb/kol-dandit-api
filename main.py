# -*- coding: utf-8 -*-
"""
=====================================================================
 خادم API تطبيق «كل دنديط» — Kol Dandit API Server
 FastAPI + psycopg + Neon PostgreSQL
=====================================================================
 ليه الخادم ده موجود؟
   تطبيق الأندرويد وبرنامج إدارة الويندوز لا يتصلان بقاعدة Neon
   مباشرة أبداً. هذا الخادم هو الوسيط الوحيد: هو فقط من يعرف
   رابط القاعدة (DATABASE_URL)، وكلمة السر لا تُحفظ في التطبيق
   ولا في برنامج الإدارة، ولا في هذا الملف.

---------------------------------------------------------------------
 1) التشغيل المحلي (على جهازك)
---------------------------------------------------------------------
   pip install fastapi uvicorn "psycopg[binary]"

   # ويندوز (PowerShell):
   $env:DATABASE_URL="postgresql://USER:PASSWORD@HOST/DB?sslmode=require"
   $env:ADMIN_KEY="اختر-مفتاح-سري-طويل"
   uvicorn kol-dandit-api-server:app --host 0.0.0.0 --port 8000 --reload
   # ملحوظة: اسم الملف فيه شرطات، فالأسهل إعادة تسميته main.py
   # ثم:  uvicorn main:app --host 0.0.0.0 --port 8000

   # لينكس / ماك:
   export DATABASE_URL="postgresql://USER:PASSWORD@HOST/DB?sslmode=require"
   export ADMIN_KEY="اختر-مفتاح-سري-طويل"
   uvicorn main:app --host 0.0.0.0 --port 8000

   جرّب:  http://localhost:8000/        (فحص الصحة)
          http://localhost:8000/docs    (توثيق Swagger تفاعلي)

   DATABASE_URL انسخه من لوحة Neon (Connection String الـ pooled).
   لا تكتب الرابط ولا كلمة السر داخل الكود أبداً — متغيرات بيئة فقط.

---------------------------------------------------------------------
 2) النشر على Render (مجاني للتجربة)
---------------------------------------------------------------------
   1. ارفع هذا الملف باسم main.py + ملف requirements.txt فيه:
        fastapi
        uvicorn
        psycopg[binary]
      إلى مستودع GitHub خاص.
   2. Render > New > Web Service > اختر المستودع.
   3. Build Command:  pip install -r requirements.txt
      Start Command:  uvicorn main:app --host 0.0.0.0 --port $PORT
   4. Environment: أضف DATABASE_URL (من Neon) و ADMIN_KEY (سرّي).
   5. Deploy — هتاخد رابط زي https://kol-dandit-api.onrender.com

---------------------------------------------------------------------
 3) النشر على Railway
---------------------------------------------------------------------
   1. Railway > New Project > Deploy from GitHub (نفس المستودع).
   2. Variables: أضف DATABASE_URL و ADMIN_KEY.
   3. Start Command: uvicorn main:app --host 0.0.0.0 --port $PORT
   4. Settings > Networking > Generate Domain — هتاخد رابط عام.

---------------------------------------------------------------------
 4) ربط التطبيق وبرنامج الإدارة بالخادم
---------------------------------------------------------------------
   عرّف ثابتاً واحداً في التطبيق (Android) وبرنامج الويندوز:
        API_BASE_URL = "https://kol-dandit-api.onrender.com"
   وكل الطلبات تكون:  API_BASE_URL + "/providers"  إلخ.
   أثناء التجربة المحلية على نفس الشبكة:
        API_BASE_URL = "http://192.168.1.X:8000"   (IP جهازك المحلي)
   والمحاكي (Emulator) يستخدم: http://10.0.2.2:8000

   عمليات الإدارة فقط (إضافة/تعديل/حذف، تغيير الحالات، الإحصائيات)
   تحتاج ترويسة:   X-Admin-Key: <قيمة ADMIN_KEY>
   بدونها ترجع 401. الطلبات العامة (الدليل، الحجز، الطلب) لا تحتاجها.

=====================================================================
 الجداول والأعمدة مطابقة تماماً لملف السكيما:
 qaryaty-neon-schema.sql (app_settings, users, categories, providers,
 provider_services, provider_hours, provider_availability, bookings,
 products, orders, order_items, market_prices, farm_equipment,
 equipment_bookings, marketplace_listings, announcements,
 emergency_contacts, sos_alerts, reviews, v_admin_stats)
=====================================================================
"""

import os
import json
from contextlib import contextmanager
from datetime import date, time, datetime
from decimal import Decimal
from typing import Any, Optional
from uuid import UUID

import psycopg
from psycopg.rows import dict_row
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

# ------------------------------------------------------------------
# الإعدادات — من متغيرات البيئة فقط، لا أسرار في الكود
# ------------------------------------------------------------------
DATABASE_URL = os.environ.get("DATABASE_URL", "")
ADMIN_KEY = os.environ.get("ADMIN_KEY", "")
# أرقام هواتف مالك التطبيق (بصيغة دولية، مفصولة بفواصل): أي حساب
# يتحقق برقم منها يحصل على دور admin تلقائياً عند تسجيل الدخول.
ADMIN_PHONES = {
    p.strip() for p in os.environ.get("ADMIN_PHONES", "").split(",")
    if p.strip()
}

app = FastAPI(title="كل دنديط — Kol Dandit API", version="1.0.0")
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"],
    allow_headers=["*"],
)


@contextmanager
def db():
    if not DATABASE_URL:
        raise HTTPException(500, "DATABASE_URL غير مضبوط على الخادم")
    conn = psycopg.connect(DATABASE_URL, row_factory=dict_row)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def clean(row: Optional[dict]) -> Optional[dict]:
    """تحويل UUID و Decimal والتاريخ لقيم JSON آمنة."""
    if row is None:
        return None
    out = {}
    for k, v in row.items():
        if isinstance(v, (UUID, Decimal)):
            out[k] = str(v) if isinstance(v, UUID) else float(v)
        elif isinstance(v, (datetime, date, time)):
            out[k] = v.isoformat()
        else:
            out[k] = v
    return out


def rows(cur) -> list:
    return [clean(r) for r in cur.fetchall()]


def one(cur) -> Optional[dict]:
    return clean(cur.fetchone())


def require_admin(x_admin_key: Optional[str] = Header(default=None)):
    if not ADMIN_KEY:
        raise HTTPException(503, "ADMIN_KEY غير مضبوط على الخادم")
    if x_admin_key != ADMIN_KEY:
        raise HTTPException(401, "مفتاح إدارة غير صحيح")
    return True


def _phone_forms(phone: str) -> list:
    """صيغ الرقم المحتملة في القاعدة: كما هو + الصيغة الدولية + المحلية."""
    forms = {(phone or "").strip()}
    try:
        forms.add(normalize_eg_phone(phone))
    except HTTPException:
        pass
    intl = next((f for f in forms if f.startswith("+20")), None)
    if intl and len(intl) == 13:
        forms.add("0" + intl[3:])
    return [f for f in forms if f]


def _is_configured_admin_phone(phone: Optional[str]) -> bool:
    """هل الرقم ضمن ADMIN_PHONES (بأي صيغة مصرية مقبولة)؟"""
    if not phone or not ADMIN_PHONES:
        return False
    forms = set(_phone_forms(phone))
    for p in ADMIN_PHONES:
        if forms & set(_phone_forms(p)):
            return True
    return False


def _ensure_configured_admin(cur, user: Optional[dict]) -> Optional[dict]:
    """ترقية حسابات أرقام ADMIN_PHONES إلى دور admin تلقائياً."""
    if user and user.get("role") != "admin" \
            and _is_configured_admin_phone(user.get("phone")):
        cur.execute("UPDATE users SET role='admin' WHERE id=%s RETURNING *",
                    (user["id"],))
        return cur.fetchone() or user
    return user


def _is_admin_phone(phone: str) -> bool:
    """الرقم يخص مستخدماً موجوداً بدور admin وحسابه نشط (is_active)؟"""
    forms = _phone_forms(phone)
    if not forms:
        return False
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM users WHERE phone = ANY(%s) "
            "AND role='admin' AND is_active LIMIT 1", (forms,))
        return cur.fetchone() is not None


async def require_admin_any(
        request: Request,
        x_admin_key: Optional[str] = Header(default=None),
        x_user_phone: Optional[str] = Header(default=None)):
    """تفويض إدارة موسّع (لعمل مالك التطبيق من الموبايل/الويب):
    يمرّ الطلب إذا تحقق أيٌّ مما يلي:
    1) ترويسة X-Admin-Key مطابقة لـ ADMIN_KEY (السلوك الأصلي)، أو
    2) رقم مسؤول نشط في ترويسة X-User-Phone، أو
    3) رقم مسؤول نشط في حقل admin_phone داخل جسم الطلب (JSON)، أو
    4) رقم مسؤول نشط في معامل admin_phone ضمن سلسلة الاستعلام
       (لطلبات GET التي لا تحمل جسماً).
    المسؤول هنا: مستخدم موجود في users بدور admin وحسابه is_active."""
    if ADMIN_KEY and x_admin_key and x_admin_key == ADMIN_KEY:
        return True
    phone = (x_user_phone or "").strip()
    if not phone:
        try:
            data = await request.json()
        except Exception:
            data = None
        if isinstance(data, dict):
            phone = str(data.get("admin_phone") or "").strip()
    if not phone:
        phone = (request.query_params.get("admin_phone") or "").strip()
    if phone and _is_admin_phone(phone):
        return True
    raise HTTPException(
        401, "صلاحيات إدارة مطلوبة — مفتاح إدارة صحيح أو حساب مسؤول نشط")


def _reject_if_banned(phone: str) -> None:
    """رقم له حساب موجود ومعطّل (is_active=false) محظور من التحقق:
    لا تُرسل له رموز ولا تُقبل منه. غير الموجود أصلاً لا يُرفض."""
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT is_active FROM users WHERE phone = ANY(%s)",
                    (_phone_forms(phone),))
        banned = any(not r["is_active"] for r in cur.fetchall())
    if banned:
        raise HTTPException(
            403, "هذا الحساب محظور من استخدام التطبيق — تواصل مع الإدارة")


def get_or_create_user(cur, phone: str, full_name: Optional[str]) -> dict:
    """bookings/orders تتطلب user_id — ننشئ المواطن تلقائياً بالموبايل."""
    phone = (phone or "").strip()
    if not phone:
        raise HTTPException(422, "رقم الموبايل مطلوب")
    cur.execute("SELECT * FROM users WHERE phone=%s", (phone,))
    user = cur.fetchone()
    if user:
        if full_name and full_name.strip() and user["full_name"] != full_name:
            cur.execute("UPDATE users SET full_name=%s WHERE id=%s",
                        (full_name.strip(), user["id"]))
        return _ensure_configured_admin(cur, user)
    cur.execute(
        "INSERT INTO users (full_name, phone, role) VALUES (%s,%s,'citizen')"
        " RETURNING *",
        ((full_name or "مواطن").strip() or "مواطن", phone))
    return _ensure_configured_admin(cur, cur.fetchone())


# ------------------------------------------------------------------
# نماذج الإدخال (Pydantic)
# ------------------------------------------------------------------
class SettingsIn(BaseModel):
    values: dict[str, Optional[str]]  # {"app_name": "كل دنديط", ...}

class CategoryIn(BaseModel):
    name_ar: str
    slug: Optional[str] = None  # اختياري: يُولّد تلقائياً عند الإنشاء لو غاب
    icon: Optional[str] = None
    parent_id: Optional[str] = None
    sort_order: int = 0
    is_active: bool = True

class ProviderIn(BaseModel):
    owner_user_id: Optional[str] = None
    owner_name: Optional[str] = None  # اسم صاحب النشاط (نص حر يُعرض في الكارت)
    category_id: Optional[str] = None
    type: str  # shop|craftsman|doctor|pharmacy|restaurant|grocery|service|farm|other
    name: str
    description: Optional[str] = None
    phone: Optional[str] = None
    whatsapp: Optional[str] = None
    address_text: Optional[str] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    image_url: Optional[str] = None
    is_verified: bool = False
    is_featured: bool = False
    is_open_now: bool = True
    is_active: bool = True

class ServiceIn(BaseModel):
    name: str
    description: Optional[str] = None
    price_from: Optional[float] = None
    price_to: Optional[float] = None
    duration_min: Optional[int] = None
    is_active: bool = True

class HoursIn(BaseModel):
    day_of_week: int = Field(ge=0, le=6)  # 0=الأحد
    open_time: Optional[str] = None
    close_time: Optional[str] = None
    is_closed: bool = False

class AvailabilityIn(BaseModel):
    work_date: date
    start_time: str
    end_time: str
    is_booked: bool = False

class BookingIn(BaseModel):
    phone: str
    full_name: Optional[str] = None
    provider_id: str
    service_id: Optional[str] = None
    scheduled_date: date
    scheduled_time: Optional[str] = None
    problem_desc: Optional[str] = None
    image_url: Optional[str] = None

class StatusIn(BaseModel):
    status: str
    price_agreed: Optional[float] = None
    admin_note: Optional[str] = None

class ProductIn(BaseModel):
    provider_id: str
    name: str
    description: Optional[str] = None
    price: float
    old_price: Optional[float] = None
    unit: str = "قطعة"
    image_url: Optional[str] = None
    stock: Optional[int] = None
    is_active: bool = True
    sort_order: int = 0

class OrderItemIn(BaseModel):
    product_id: str
    quantity: float = 1

class OrderIn(BaseModel):
    phone: str
    full_name: Optional[str] = None
    provider_id: str
    items: list[OrderItemIn]
    delivery_fee: float = 0
    discount: float = 0
    payment_method: str = "cash"  # cash|vodafone_cash|card|wallet
    notes: Optional[str] = None
    address_text: Optional[str] = None

class MarketPriceIn(BaseModel):
    item_name: str
    category: Optional[str] = None
    price: float
    unit: str = "كيلو"
    price_date: Optional[date] = None
    source_note: Optional[str] = None

class EquipmentIn(BaseModel):
    owner_phone: Optional[str] = None
    owner_name: Optional[str] = None
    name: str
    description: Optional[str] = None
    price_per_day: Optional[float] = None
    price_per_hour: Optional[float] = None
    phone: Optional[str] = None
    image_url: Optional[str] = None
    is_available: bool = True
    is_active: bool = True

class EquipmentBookingIn(BaseModel):
    phone: str
    full_name: Optional[str] = None
    equipment_id: str
    book_date: date
    hours: Optional[float] = None
    notes: Optional[str] = None

class ListingIn(BaseModel):
    phone: str
    full_name: Optional[str] = None
    category_id: Optional[str] = None
    title: str
    description: Optional[str] = None
    price: Optional[float] = None
    image_url: Optional[str] = None
    listing_phone: Optional[str] = None

class AnnouncementIn(BaseModel):
    type: str = "general"  # general|outage|health|event|lost_found|job|urgent
    title: str
    body: Optional[str] = None
    image_url: Optional[str] = None
    is_pinned: bool = False
    starts_at: Optional[datetime] = None
    ends_at: Optional[datetime] = None
    is_active: bool = True

class EmergencyContactIn(BaseModel):
    name: str
    phone: str
    sort_order: int = 0
    is_active: bool = True

class SosIn(BaseModel):
    phone: str
    full_name: Optional[str] = None
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    message: Optional[str] = None

class ReviewIn(BaseModel):
    phone: str
    full_name: Optional[str] = None
    provider_id: str
    booking_id: Optional[str] = None
    rating: int = Field(ge=1, le=5)
    comment: Optional[str] = None


# ==================================================================
# الصحة + إعدادات التطبيق (app_settings)
# ==================================================================
@app.get("/")
def health():
    return {"ok": True, "app": "kol-dandit", "docs": "/docs"}


@app.get("/health/db")
def health_db():
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT 1 AS ok")
        return {"db": "ok", "row": one(cur)}


@app.get("/public/stats")
def public_stats():
    """إحصائية عامة (بدون تسجيل دخول) للعرض أعلى التطبيق:
    عدد المستخدمين المسجلين. عند أي خطأ في القاعدة ترجع 0 بدل التعطّل."""
    try:
        with db() as c, c.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS n FROM users")
            r = one(cur)
            return {"users_count": int(r["n"]) if r else 0}
    except Exception:
        return {"users_count": 0}


@app.get("/settings")
def get_settings():
    """كل الإعدادات كقاموس: app_name, village_name, logo_url..."""
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT key, value FROM app_settings ORDER BY key")
        return {r["key"]: r["value"] for r in cur.fetchall()}


@app.get("/settings/{key}")
def get_setting(key: str):
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM app_settings WHERE key=%s", (key,))
        r = one(cur)
        if not r:
            raise HTTPException(404, "إعداد غير موجود")
        return r


@app.put("/admin/settings", dependencies=[Depends(require_admin)])
def set_settings(body: SettingsIn):
    with db() as c, c.cursor() as cur:
        for k, v in body.values.items():
            cur.execute(
                "INSERT INTO app_settings (key,value) VALUES (%s,%s) "
                "ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value,"
                " updated_at=now()", (k, v))
        cur.execute("SELECT key, value FROM app_settings ORDER BY key")
        return {r["key"]: r["value"] for r in cur.fetchall()}


# ==================================================================
# الأقسام (categories)
# ==================================================================
@app.get("/categories")
def list_categories(active_only: bool = True):
    q = "SELECT * FROM categories"
    if active_only:
        q += " WHERE is_active"
    q += " ORDER BY sort_order, name_ar"
    with db() as c, c.cursor() as cur:
        cur.execute(q)
        return rows(cur)


def _gen_category_slug(cur) -> str:
    """معرّف (slug) فريد تلقائي لقسم جديد لم يُرسل معه slug —
    الأسماء العربية لا تُختصر تلقائياً بشكل موثوق، فنولّد cat-<hex>."""
    while True:
        slug = "cat-" + secrets.token_hex(3)
        cur.execute("SELECT 1 FROM categories WHERE slug=%s", (slug,))
        if not cur.fetchone():
            return slug


@app.post("/admin/categories", dependencies=[Depends(require_admin_any)])
def create_category(b: CategoryIn):
    with db() as c, c.cursor() as cur:
        slug = (b.slug or "").strip() or _gen_category_slug(cur)
        cur.execute(
            "INSERT INTO categories (name_ar,slug,icon,parent_id,sort_order,"
            "is_active) VALUES (%s,%s,%s,%s,%s,%s) RETURNING *",
            (b.name_ar, slug, b.icon, b.parent_id, b.sort_order, b.is_active))
        return one(cur)


@app.put("/admin/categories/{cid}", dependencies=[Depends(require_admin_any)])
def update_category(cid: str, b: CategoryIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE categories SET name_ar=%s,slug=COALESCE(%s,slug),icon=%s,"
            "parent_id=%s,sort_order=%s,is_active=%s WHERE id=%s RETURNING *",
            (b.name_ar, (b.slug or "").strip() or None, b.icon, b.parent_id,
             b.sort_order, b.is_active, cid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "قسم غير موجود")
        return r


@app.delete("/admin/categories/{cid}", dependencies=[Depends(require_admin_any)])
def delete_category(cid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE categories SET is_active=false WHERE id=%s", (cid,))
        return {"ok": True}


# ==================================================================
# الدليل (providers) — بحث وفلترة + خدمات + مواعيد
# ==================================================================
_providers_owner_ready = False


def ensure_providers_owner_column():
    """إضافة عمود owner_name (اسم صاحب النشاط) لجدول providers عند
    الحاجة (آمن للتكرار، مرة لكل عملية) — بنفس نمط
    ensure_users_password_column. نقاط القراءة تستخدم SELECT p.*
    فيمرّ الحقل تلقائياً في الردود بمجرد وجود العمود."""
    global _providers_owner_ready
    if _providers_owner_ready:
        return
    with db() as c, c.cursor() as cur:
        cur.execute("ALTER TABLE providers ADD COLUMN IF NOT EXISTS "
                    "owner_name text")
    _providers_owner_ready = True


@app.on_event("startup")
def _providers_owner_startup():
    """إضافة العمود عند إقلاع الخادم — دون منع الإقلاع لو القاعدة
    غير متاحة مؤقتاً (سيُضاف كسولاً عند أول قراءة/إنشاء)."""
    try:
        ensure_providers_owner_column()
    except Exception:
        pass


@app.get("/providers")
def list_providers(
    q: Optional[str] = Query(default=None, description="بحث بالاسم"),
    category_id: Optional[str] = None,
    category_slug: Optional[str] = None,
    type: Optional[str] = Query(default=None, alias="type"),
    featured: Optional[bool] = None,
    open_now: Optional[bool] = None,
    limit: int = Query(default=100, le=500),
    offset: int = 0,
):
    sql = ("SELECT p.*, c.name_ar AS category_name, c.slug AS category_slug "
           "FROM providers p LEFT JOIN categories c ON c.id=p.category_id "
           "WHERE p.is_active")
    args: list[Any] = []
    if q:
        sql += " AND p.name ILIKE %s"
        args.append(f"%{q}%")
    if category_id:
        sql += " AND p.category_id=%s"
        args.append(category_id)
    if category_slug:
        sql += " AND c.slug=%s"
        args.append(category_slug)
    if type:
        sql += " AND p.type=%s"
        args.append(type)
    if featured is not None:
        sql += " AND p.is_featured=%s"
        args.append(featured)
    if open_now is not None:
        sql += " AND p.is_open_now=%s"
        args.append(open_now)
    sql += " ORDER BY p.is_featured DESC, p.rating_avg DESC, p.name LIMIT %s OFFSET %s"
    args += [limit, offset]
    ensure_providers_owner_column()
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


@app.get("/providers/{pid}")
def get_provider(pid: str):
    ensure_providers_owner_column()
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT p.*, c.name_ar AS category_name FROM providers p "
            "LEFT JOIN categories c ON c.id=p.category_id WHERE p.id=%s", (pid,))
        p = one(cur)
        if not p:
            raise HTTPException(404, "مقدم خدمة غير موجود")
        cur.execute("SELECT * FROM provider_services WHERE provider_id=%s "
                    "AND is_active ORDER BY name", (pid,))
        p["services"] = rows(cur)
        cur.execute("SELECT * FROM provider_hours WHERE provider_id=%s "
                    "ORDER BY day_of_week", (pid,))
        p["hours"] = rows(cur)
        cur.execute("SELECT * FROM doctor_profiles WHERE provider_id=%s", (pid,))
        p["doctor_profile"] = one(cur)
        return p


@app.post("/admin/providers", dependencies=[Depends(require_admin_any)])
def create_provider(b: ProviderIn):
    ensure_providers_owner_column()
    with db() as c, c.cursor() as cur:
        cur.execute(
            "INSERT INTO providers (owner_user_id,owner_name,category_id,"
            "type,name,description,phone,whatsapp,address_text,latitude,"
            "longitude,image_url,is_verified,is_featured,is_open_now,"
            "is_active) VALUES "
            "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",
            (b.owner_user_id, b.owner_name, b.category_id, b.type, b.name,
             b.description, b.phone, b.whatsapp, b.address_text, b.latitude,
             b.longitude, b.image_url, b.is_verified, b.is_featured,
             b.is_open_now, b.is_active))
        return one(cur)


@app.put("/admin/providers/{pid}", dependencies=[Depends(require_admin)])
def update_provider(pid: str, b: ProviderIn):
    ensure_providers_owner_column()
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE providers SET owner_user_id=%s,owner_name=%s,"
            "category_id=%s,type=%s,name=%s,description=%s,phone=%s,"
            "whatsapp=%s,address_text=%s,latitude=%s,longitude=%s,"
            "image_url=%s,is_verified=%s,is_featured=%s,is_open_now=%s,"
            "is_active=%s WHERE id=%s RETURNING *",
            (b.owner_user_id, b.owner_name, b.category_id, b.type, b.name,
             b.description, b.phone, b.whatsapp, b.address_text, b.latitude,
             b.longitude, b.image_url, b.is_verified, b.is_featured,
             b.is_open_now, b.is_active, pid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "مقدم خدمة غير موجود")
        return r


@app.delete("/admin/providers/{pid}", dependencies=[Depends(require_admin)])
def delete_provider(pid: str):
    """حذف ناعم: is_active=false حتى لا تنكسر الحجوزات القديمة."""
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE providers SET is_active=false WHERE id=%s", (pid,))
        return {"ok": True}


# ---- خدمات المقدم ومواعيده ----
@app.get("/providers/{pid}/services")
def list_services(pid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM provider_services WHERE provider_id=%s "
                    "AND is_active ORDER BY name", (pid,))
        return rows(cur)


@app.post("/admin/providers/{pid}/services",
          dependencies=[Depends(require_admin_any)])
def create_service(pid: str, b: ServiceIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "INSERT INTO provider_services (provider_id,name,description,"
            "price_from,price_to,duration_min,is_active) VALUES "
            "(%s,%s,%s,%s,%s,%s,%s) RETURNING *",
            (pid, b.name, b.description, b.price_from, b.price_to,
             b.duration_min, b.is_active))
        return one(cur)


@app.put("/admin/services/{sid}", dependencies=[Depends(require_admin)])
def update_service(sid: str, b: ServiceIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE provider_services SET name=%s,description=%s,price_from=%s,"
            "price_to=%s,duration_min=%s,is_active=%s WHERE id=%s RETURNING *",
            (b.name, b.description, b.price_from, b.price_to, b.duration_min,
             b.is_active, sid))
        return one(cur)


@app.delete("/admin/services/{sid}", dependencies=[Depends(require_admin)])
def delete_service(sid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE provider_services SET is_active=false WHERE id=%s",
                    (sid,))
        return {"ok": True}


@app.get("/providers/{pid}/hours")
def list_hours(pid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM provider_hours WHERE provider_id=%s "
                    "ORDER BY day_of_week", (pid,))
        return rows(cur)


@app.put("/admin/providers/{pid}/hours", dependencies=[Depends(require_admin)])
def set_hours(pid: str, items: list[HoursIn]):
    with db() as c, c.cursor() as cur:
        for h in items:
            cur.execute(
                "INSERT INTO provider_hours (provider_id,day_of_week,open_time,"
                "close_time,is_closed) VALUES (%s,%s,%s,%s,%s) "
                "ON CONFLICT (provider_id,day_of_week) DO UPDATE SET "
                "open_time=EXCLUDED.open_time,close_time=EXCLUDED.close_time,"
                "is_closed=EXCLUDED.is_closed",
                (pid, h.day_of_week, h.open_time, h.close_time, h.is_closed))
        cur.execute("SELECT * FROM provider_hours WHERE provider_id=%s "
                    "ORDER BY day_of_week", (pid,))
        return rows(cur)


@app.get("/providers/{pid}/availability")
def list_availability(pid: str, from_date: Optional[date] = None):
    sql = ("SELECT * FROM provider_availability WHERE provider_id=%s "
           "AND NOT is_booked")
    args: list[Any] = [pid]
    if from_date:
        sql += " AND work_date>=%s"
        args.append(from_date)
    else:
        sql += " AND work_date>=CURRENT_DATE"
    sql += " ORDER BY work_date, start_time"
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


@app.post("/admin/providers/{pid}/availability",
          dependencies=[Depends(require_admin)])
def add_availability(pid: str, items: list[AvailabilityIn]):
    with db() as c, c.cursor() as cur:
        for a in items:
            cur.execute(
                "INSERT INTO provider_availability (provider_id,work_date,"
                "start_time,end_time,is_booked) VALUES (%s,%s,%s,%s,%s) "
                "ON CONFLICT (provider_id,work_date,start_time) DO NOTHING",
                (pid, a.work_date, a.start_time, a.end_time, a.is_booked))
        return {"ok": True, "added": len(items)}


# ==================================================================
# الحجوزات (bookings)
# ==================================================================
BOOKING_STATUSES = {"pending", "confirmed", "on_the_way", "done",
                    "cancelled", "rejected"}


@app.post("/bookings")
def create_booking(b: BookingIn):
    """إنشاء حجز برقم الموبايل والاسم فقط — المستخدم يُنشأ تلقائياً."""
    with db() as c, c.cursor() as cur:
        user = get_or_create_user(cur, b.phone, b.full_name)
        cur.execute("SELECT id FROM providers WHERE id=%s AND is_active",
                    (b.provider_id,))
        if not cur.fetchone():
            raise HTTPException(404, "مقدم الخدمة غير موجود")
        cur.execute(
            "INSERT INTO bookings (user_id,provider_id,service_id,"
            "scheduled_date,scheduled_time,problem_desc,image_url) VALUES "
            "(%s,%s,%s,%s,%s,%s,%s) RETURNING *",
            (user["id"], b.provider_id, b.service_id, b.scheduled_date,
             b.scheduled_time, b.problem_desc, b.image_url))
        booking = one(cur)
        # حجز نفس الخانة الزمنية في جدول التوفر إن وُجدت
        if b.scheduled_time:
            cur.execute(
                "UPDATE provider_availability SET is_booked=true WHERE "
                "provider_id=%s AND work_date=%s AND start_time=%s",
                (b.provider_id, b.scheduled_date, b.scheduled_time))
        return booking


@app.get("/bookings/by-phone/{phone}")
def bookings_by_phone(phone: str):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT b.*, p.name AS provider_name, p.phone AS provider_phone,"
            " s.name AS service_name FROM bookings b "
            "JOIN users u ON u.id=b.user_id "
            "JOIN providers p ON p.id=b.provider_id "
            "LEFT JOIN provider_services s ON s.id=b.service_id "
            "WHERE u.phone=%s ORDER BY b.created_at DESC", (phone,))
        return rows(cur)


@app.get("/admin/bookings", dependencies=[Depends(require_admin)])
def admin_bookings(status: Optional[str] = None,
                   provider_id: Optional[str] = None, limit: int = 200):
    sql = ("SELECT b.*, u.full_name AS user_name, u.phone AS user_phone,"
           " p.name AS provider_name FROM bookings b "
           "JOIN users u ON u.id=b.user_id "
           "JOIN providers p ON p.id=b.provider_id WHERE 1=1")
    args: list[Any] = []
    if status:
        sql += " AND b.status=%s"
        args.append(status)
    if provider_id:
        sql += " AND b.provider_id=%s"
        args.append(provider_id)
    sql += " ORDER BY b.created_at DESC LIMIT %s"
    args.append(limit)
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


@app.patch("/admin/bookings/{bid}/status",
           dependencies=[Depends(require_admin)])
@app.patch("/bookings/{bid}/status", dependencies=[Depends(require_admin)])
def set_booking_status(bid: str, b: StatusIn):
    if b.status not in BOOKING_STATUSES:
        raise HTTPException(422, f"حالة غير صالحة: {sorted(BOOKING_STATUSES)}")
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE bookings SET status=%s, "
            "price_agreed=COALESCE(%s,price_agreed), "
            "admin_note=COALESCE(%s,admin_note) WHERE id=%s RETURNING *",
            (b.status, b.price_agreed, b.admin_note, bid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "حجز غير موجود")
        return r


# ==================================================================
# المنتجات والطلبات (products, orders, order_items)
# ==================================================================
@app.get("/products")
def list_products(provider_id: Optional[str] = None,
                  q: Optional[str] = None, active_only: bool = True):
    sql = "SELECT * FROM products WHERE 1=1"
    args: list[Any] = []
    if active_only:
        sql += " AND is_active"
    if provider_id:
        sql += " AND provider_id=%s"
        args.append(provider_id)
    if q:
        sql += " AND name ILIKE %s"
        args.append(f"%{q}%")
    sql += " ORDER BY sort_order, name"
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


@app.get("/products/{pid}")
def get_product(pid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM products WHERE id=%s", (pid,))
        r = one(cur)
        if not r:
            raise HTTPException(404, "منتج غير موجود")
        return r


@app.post("/admin/products", dependencies=[Depends(require_admin)])
def create_product(b: ProductIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "INSERT INTO products (provider_id,name,description,price,"
            "old_price,unit,image_url,stock,is_active,sort_order) VALUES "
            "(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",
            (b.provider_id, b.name, b.description, b.price, b.old_price,
             b.unit, b.image_url, b.stock, b.is_active, b.sort_order))
        return one(cur)


@app.put("/admin/products/{pid}", dependencies=[Depends(require_admin)])
def update_product(pid: str, b: ProductIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE products SET provider_id=%s,name=%s,description=%s,"
            "price=%s,old_price=%s,unit=%s,image_url=%s,stock=%s,"
            "is_active=%s,sort_order=%s WHERE id=%s RETURNING *",
            (b.provider_id, b.name, b.description, b.price, b.old_price,
             b.unit, b.image_url, b.stock, b.is_active, b.sort_order, pid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "منتج غير موجود")
        return r


@app.delete("/admin/products/{pid}", dependencies=[Depends(require_admin)])
def delete_product(pid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE products SET is_active=false WHERE id=%s", (pid,))
        return {"ok": True}


ORDER_STATUSES = {"pending", "accepted", "preparing", "out_for_delivery",
                  "delivered", "cancelled", "rejected"}


@app.post("/orders")
def create_order(b: OrderIn):
    """إنشاء طلب: الأسعار تُقرأ من قاعدة البيانات، لا من العميل أبداً."""
    if not b.items:
        raise HTTPException(422, "الطلب فارغ")
    with db() as c, c.cursor() as cur:
        user = get_or_create_user(cur, b.phone, b.full_name)
        address_id = None
        if b.address_text:
            cur.execute(
                "INSERT INTO user_addresses (user_id,address_text) VALUES "
                "(%s,%s) RETURNING id", (user["id"], b.address_text))
            address_id = cur.fetchone()["id"]
        subtotal = Decimal("0")
        lines = []
        for it in b.items:
            cur.execute("SELECT * FROM products WHERE id=%s AND is_active",
                        (it.product_id,))
            p = cur.fetchone()
            if not p:
                raise HTTPException(404, f"منتج غير موجود: {it.product_id}")
            if str(p["provider_id"]) != b.provider_id:
                raise HTTPException(422, "كل منتجات الطلب من مقدم واحد")
            if p["stock"] is not None and p["stock"] < it.quantity:
                raise HTTPException(422, f"المخزون لا يكفي: {p['name']}")
            subtotal += Decimal(str(p["price"])) * Decimal(str(it.quantity))
            lines.append((p, it))
        total = subtotal + Decimal(str(b.delivery_fee)) - Decimal(str(b.discount))
        cur.execute(
            "INSERT INTO orders (user_id,provider_id,address_id,subtotal,"
            "delivery_fee,discount,total,payment_method,notes) VALUES "
            "(%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",
            (user["id"], b.provider_id, address_id, subtotal, b.delivery_fee,
             b.discount, total, b.payment_method, b.notes))
        order = cur.fetchone()
        items_out = []
        for p, it in lines:
            cur.execute(
                "INSERT INTO order_items (order_id,product_id,name_snapshot,"
                "unit_price,quantity) VALUES (%s,%s,%s,%s,%s) RETURNING *",
                (order["id"], p["id"], p["name"], p["price"], it.quantity))
            items_out.append(clean(cur.fetchone()))
            if p["stock"] is not None:
                cur.execute("UPDATE products SET stock=stock-%s WHERE id=%s",
                            (it.quantity, p["id"]))
        result = clean(order)
        result["items"] = items_out
        return result  # يشمل order_no — رقم الطلب السهل للعميل


def _order_with_items(cur, order: dict) -> dict:
    cur.execute("SELECT * FROM order_items WHERE order_id=%s", (order["id"],))
    out = clean(order)
    out["items"] = rows(cur)
    return out


@app.get("/orders/by-phone/{phone}")
def orders_by_phone(phone: str):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT o.*, p.name AS provider_name FROM orders o "
            "JOIN users u ON u.id=o.user_id "
            "JOIN providers p ON p.id=o.provider_id "
            "WHERE u.phone=%s ORDER BY o.created_at DESC", (phone,))
        return [_order_with_items(cur, o) for o in cur.fetchall()]


@app.get("/admin/orders", dependencies=[Depends(require_admin)])
def admin_orders(status: Optional[str] = None, limit: int = 200):
    sql = ("SELECT o.*, u.full_name AS user_name, u.phone AS user_phone,"
           " p.name AS provider_name FROM orders o "
           "JOIN users u ON u.id=o.user_id "
           "JOIN providers p ON p.id=o.provider_id WHERE 1=1")
    args: list[Any] = []
    if status:
        sql += " AND o.status=%s"
        args.append(status)
    sql += " ORDER BY o.created_at DESC LIMIT %s"
    args.append(limit)
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return [_order_with_items(cur, o) for o in cur.fetchall()]


@app.patch("/admin/orders/{oid}/status", dependencies=[Depends(require_admin)])
def set_order_status(oid: str, b: StatusIn):
    if b.status not in ORDER_STATUSES:
        raise HTTPException(422, f"حالة غير صالحة: {sorted(ORDER_STATUSES)}")
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE orders SET status=%s WHERE id=%s RETURNING *",
                    (b.status, oid))
        r = cur.fetchone()
        if not r:
            raise HTTPException(404, "طلب غير موجود")
        return _order_with_items(cur, r)


# ==================================================================
# ركن الفلاح: أسعار السوق (market_prices)
# ==================================================================
@app.get("/market-prices")
def list_market_prices(on_date: Optional[date] = None,
                       category: Optional[str] = None):
    """بدون تاريخ: أسعار اليوم، وإن لم توجد فأحدث تاريخ متاح."""
    with db() as c, c.cursor() as cur:
        if on_date is None:
            cur.execute("SELECT max(price_date) AS d FROM market_prices")
            on_date = cur.fetchone()["d"]
            if on_date is None:
                return []
        sql = "SELECT * FROM market_prices WHERE price_date=%s"
        args: list[Any] = [on_date]
        if category:
            sql += " AND category=%s"
            args.append(category)
        sql += " ORDER BY category, item_name"
        cur.execute(sql, args)
        return rows(cur)


@app.post("/admin/market-prices", dependencies=[Depends(require_admin)])
def upsert_market_price(b: MarketPriceIn):
    d = b.price_date or date.today()
    with db() as c, c.cursor() as cur:
        cur.execute(
            "INSERT INTO market_prices (item_name,category,price,unit,"
            "price_date,source_note) VALUES (%s,%s,%s,%s,%s,%s) "
            "ON CONFLICT (item_name,price_date) DO UPDATE SET "
            "category=EXCLUDED.category, price=EXCLUDED.price,"
            " unit=EXCLUDED.unit, source_note=EXCLUDED.source_note "
            "RETURNING *",
            (b.item_name, b.category, b.price, b.unit, d, b.source_note))
        return one(cur)


@app.delete("/admin/market-prices/{mid}", dependencies=[Depends(require_admin)])
def delete_market_price(mid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("DELETE FROM market_prices WHERE id=%s", (mid,))
        return {"ok": True}


# ==================================================================
# المعدات الزراعية وحجزها (farm_equipment, equipment_bookings)
# ==================================================================
@app.get("/equipment")
def list_equipment(available_only: bool = True, q: Optional[str] = None):
    sql = "SELECT * FROM farm_equipment WHERE is_active"
    args: list[Any] = []
    if available_only:
        sql += " AND is_available"
    if q:
        sql += " AND name ILIKE %s"
        args.append(f"%{q}%")
    sql += " ORDER BY name"
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


@app.post("/admin/equipment", dependencies=[Depends(require_admin)])
def create_equipment(b: EquipmentIn):
    with db() as c, c.cursor() as cur:
        owner_id = None
        if b.owner_phone:
            owner_id = get_or_create_user(cur, b.owner_phone,
                                          b.owner_name)["id"]
        cur.execute(
            "INSERT INTO farm_equipment (owner_user_id,name,description,"
            "price_per_day,price_per_hour,phone,image_url,is_available,"
            "is_active) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",
            (owner_id, b.name, b.description, b.price_per_day,
             b.price_per_hour, b.phone, b.image_url, b.is_available,
             b.is_active))
        return one(cur)


@app.put("/admin/equipment/{eid}", dependencies=[Depends(require_admin)])
def update_equipment(eid: str, b: EquipmentIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE farm_equipment SET name=%s,description=%s,price_per_day=%s,"
            "price_per_hour=%s,phone=%s,image_url=%s,is_available=%s,"
            "is_active=%s WHERE id=%s RETURNING *",
            (b.name, b.description, b.price_per_day, b.price_per_hour, b.phone,
             b.image_url, b.is_available, b.is_active, eid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "معدة غير موجودة")
        return r


@app.delete("/admin/equipment/{eid}", dependencies=[Depends(require_admin)])
def delete_equipment(eid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE farm_equipment SET is_active=false WHERE id=%s",
                    (eid,))
        return {"ok": True}


@app.post("/equipment-bookings")
def create_equipment_booking(b: EquipmentBookingIn):
    with db() as c, c.cursor() as cur:
        user = get_or_create_user(cur, b.phone, b.full_name)
        cur.execute("SELECT id FROM farm_equipment WHERE id=%s AND is_active "
                    "AND is_available", (b.equipment_id,))
        if not cur.fetchone():
            raise HTTPException(404, "المعدة غير موجودة أو غير متاحة")
        cur.execute(
            "INSERT INTO equipment_bookings (equipment_id,user_id,book_date,"
            "hours,notes) VALUES (%s,%s,%s,%s,%s) RETURNING *",
            (b.equipment_id, user["id"], b.book_date, b.hours, b.notes))
        return one(cur)


@app.get("/equipment-bookings/by-phone/{phone}")
def equipment_bookings_by_phone(phone: str):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT eb.*, e.name AS equipment_name, e.phone AS equipment_phone"
            " FROM equipment_bookings eb "
            "JOIN users u ON u.id=eb.user_id "
            "JOIN farm_equipment e ON e.id=eb.equipment_id "
            "WHERE u.phone=%s ORDER BY eb.created_at DESC", (phone,))
        return rows(cur)


@app.patch("/admin/equipment-bookings/{bid}/status",
           dependencies=[Depends(require_admin)])
def set_equipment_booking_status(bid: str, b: StatusIn):
    if b.status not in BOOKING_STATUSES:
        raise HTTPException(422, f"حالة غير صالحة: {sorted(BOOKING_STATUSES)}")
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE equipment_bookings SET status=%s WHERE id=%s "
                    "RETURNING *", (b.status, bid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "حجز معدة غير موجود")
        return r


# ==================================================================
# سوق القرية (marketplace_listings)
# ==================================================================
@app.get("/marketplace")
def list_listings(category_id: Optional[str] = None, q: Optional[str] = None,
                  limit: int = 100):
    sql = ("SELECT l.*, u.full_name AS seller_name FROM marketplace_listings l "
           "JOIN users u ON u.id=l.seller_id WHERE l.status='active' "
           "AND (l.expires_at IS NULL OR l.expires_at>now())")
    args: list[Any] = []
    if category_id:
        sql += " AND l.category_id=%s"
        args.append(category_id)
    if q:
        sql += " AND l.title ILIKE %s"
        args.append(f"%{q}%")
    sql += " ORDER BY l.created_at DESC LIMIT %s"
    args.append(limit)
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


@app.post("/marketplace")
def create_listing(b: ListingIn):
    """إعلان جديد يدخل بحالة pending — لا يظهر إلا بعد موافقة الإدارة."""
    with db() as c, c.cursor() as cur:
        user = get_or_create_user(cur, b.phone, b.full_name)
        cur.execute(
            "INSERT INTO marketplace_listings (seller_id,category_id,title,"
            "description,price,image_url,phone) VALUES (%s,%s,%s,%s,%s,%s,%s)"
            " RETURNING *",
            (user["id"], b.category_id, b.title, b.description, b.price,
             b.image_url, b.listing_phone or b.phone))
        return one(cur)


@app.get("/marketplace/by-phone/{phone}")
def listings_by_phone(phone: str):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT l.* FROM marketplace_listings l JOIN users u "
            "ON u.id=l.seller_id WHERE u.phone=%s ORDER BY l.created_at DESC",
            (phone,))
        return rows(cur)


@app.get("/admin/marketplace", dependencies=[Depends(require_admin_any)])
def admin_listings(status: Optional[str] = "pending", limit: int = 200):
    sql = "SELECT * FROM marketplace_listings"
    args: list[Any] = []
    if status:
        sql += " WHERE status=%s"
        args.append(status)
    sql += " ORDER BY created_at DESC LIMIT %s"
    args.append(limit)
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


@app.patch("/admin/marketplace/{lid}/status",
           dependencies=[Depends(require_admin_any)])
def set_listing_status(lid: str, b: StatusIn):
    allowed = {"pending", "active", "sold", "hidden", "rejected"}
    if b.status not in allowed:
        raise HTTPException(422, f"حالة غير صالحة: {sorted(allowed)}")
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE marketplace_listings SET status=%s WHERE id=%s "
                    "RETURNING *", (b.status, lid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "إعلان سوق غير موجود")
        return r


# ==================================================================
# إعلانات القرية (announcements)
# ==================================================================
@app.get("/announcements")
def list_announcements(limit: int = 50):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT * FROM announcements WHERE is_active "
            "AND (starts_at IS NULL OR starts_at<=now()) "
            "AND (ends_at IS NULL OR ends_at>now()) "
            "ORDER BY is_pinned DESC, created_at DESC LIMIT %s", (limit,))
        return rows(cur)


@app.post("/admin/announcements", dependencies=[Depends(require_admin_any)])
def create_announcement(b: AnnouncementIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "INSERT INTO announcements (type,title,body,image_url,is_pinned,"
            "starts_at,ends_at,is_active) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) "
            "RETURNING *",
            (b.type, b.title, b.body, b.image_url, b.is_pinned, b.starts_at,
             b.ends_at, b.is_active))
        return one(cur)


@app.put("/admin/announcements/{aid}", dependencies=[Depends(require_admin_any)])
def update_announcement(aid: str, b: AnnouncementIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE announcements SET type=%s,title=%s,body=%s,image_url=%s,"
            "is_pinned=%s,starts_at=%s,ends_at=%s,is_active=%s WHERE id=%s "
            "RETURNING *",
            (b.type, b.title, b.body, b.image_url, b.is_pinned, b.starts_at,
             b.ends_at, b.is_active, aid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "إعلان غير موجود")
        return r


@app.delete("/admin/announcements/{aid}", dependencies=[Depends(require_admin_any)])
def delete_announcement(aid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE announcements SET is_active=false WHERE id=%s",
                    (aid,))
        return {"ok": True}


# ==================================================================
# الطوارئ و SOS (emergency_contacts, sos_alerts)
# ==================================================================
@app.get("/emergency-contacts")
def list_emergency_contacts():
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM emergency_contacts WHERE is_active "
                    "ORDER BY sort_order, name")
        return rows(cur)


@app.post("/admin/emergency-contacts", dependencies=[Depends(require_admin)])
def create_emergency_contact(b: EmergencyContactIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "INSERT INTO emergency_contacts (name,phone,sort_order,is_active) "
            "VALUES (%s,%s,%s,%s) RETURNING *",
            (b.name, b.phone, b.sort_order, b.is_active))
        return one(cur)


@app.put("/admin/emergency-contacts/{eid}",
         dependencies=[Depends(require_admin)])
def update_emergency_contact(eid: str, b: EmergencyContactIn):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE emergency_contacts SET name=%s,phone=%s,sort_order=%s,"
            "is_active=%s WHERE id=%s RETURNING *",
            (b.name, b.phone, b.sort_order, b.is_active, eid))
        return one(cur)


@app.delete("/admin/emergency-contacts/{eid}",
            dependencies=[Depends(require_admin)])
def delete_emergency_contact(eid: str):
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE emergency_contacts SET is_active=false WHERE id=%s",
                    (eid,))
        return {"ok": True}


@app.post("/sos")
def create_sos(b: SosIn):
    """تنبيه طوارئ من التطبيق برقم الموبايل — المستخدم يُنشأ تلقائياً."""
    with db() as c, c.cursor() as cur:
        user = get_or_create_user(cur, b.phone, b.full_name)
        cur.execute(
            "INSERT INTO sos_alerts (user_id,latitude,longitude,message) "
            "VALUES (%s,%s,%s,%s) RETURNING *",
            (user["id"], b.latitude, b.longitude, b.message))
        return one(cur)


@app.get("/admin/sos", dependencies=[Depends(require_admin)])
def admin_sos(status: Optional[str] = "new", limit: int = 100):
    sql = ("SELECT s.*, u.full_name AS user_name, u.phone AS user_phone "
           "FROM sos_alerts s JOIN users u ON u.id=s.user_id WHERE 1=1")
    args: list[Any] = []
    if status:
        sql += " AND s.status=%s"
        args.append(status)
    sql += " ORDER BY s.created_at DESC LIMIT %s"
    args.append(limit)
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


@app.patch("/admin/sos/{sid}/status", dependencies=[Depends(require_admin)])
def set_sos_status(sid: str, b: StatusIn):
    allowed = {"new", "acknowledged", "resolved", "false_alarm"}
    if b.status not in allowed:
        raise HTTPException(422, f"حالة غير صالحة: {sorted(allowed)}")
    with db() as c, c.cursor() as cur:
        resolved = "resolved_at=now()," if b.status in (
            "resolved", "false_alarm") else ""
        cur.execute(
            f"UPDATE sos_alerts SET status=%s, {resolved} handled_by=NULL "
            "WHERE id=%s RETURNING *", (b.status, sid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "تنبيه غير موجود")
        return r


# ==================================================================
# التقييمات (reviews) — وتحديث متوسط المقدم تلقائياً
# ==================================================================
@app.get("/reviews")
def list_reviews(provider_id: str, limit: int = 100):
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT r.*, u.full_name AS user_name FROM reviews r "
            "JOIN users u ON u.id=r.user_id WHERE r.provider_id=%s "
            "AND r.is_visible ORDER BY r.created_at DESC LIMIT %s",
            (provider_id, limit))
        return rows(cur)


@app.post("/reviews")
def create_review(b: ReviewIn):
    with db() as c, c.cursor() as cur:
        user = get_or_create_user(cur, b.phone, b.full_name)
        cur.execute(
            "INSERT INTO reviews (user_id,provider_id,booking_id,rating,"
            "comment) VALUES (%s,%s,%s,%s,%s) "
            "ON CONFLICT (user_id,provider_id,booking_id) DO UPDATE SET "
            "rating=EXCLUDED.rating, comment=EXCLUDED.comment RETURNING *",
            (user["id"], b.provider_id, b.booking_id, b.rating, b.comment))
        review = one(cur)
        cur.execute(
            "UPDATE providers SET rating_avg=(SELECT COALESCE(avg(rating),0)"
            " FROM reviews WHERE provider_id=%s AND is_visible), "
            "rating_count=(SELECT count(*) FROM reviews WHERE provider_id=%s "
            "AND is_visible) WHERE id=%s",
            (b.provider_id, b.provider_id, b.provider_id))
        return review


@app.patch("/admin/reviews/{rid}/visibility",
           dependencies=[Depends(require_admin)])
def set_review_visibility(rid: str, visible: bool = True):
    with db() as c, c.cursor() as cur:
        cur.execute("UPDATE reviews SET is_visible=%s WHERE id=%s RETURNING *",
                    (visible, rid))
        return one(cur)


# ==================================================================
# لوحة تحكم الإدارة: إحصائيات + مستخدمون
# ==================================================================
@app.get("/admin/stats", dependencies=[Depends(require_admin)])
def admin_stats():
    """من الـ View الجاهز في السكيما: v_admin_stats (صف واحد)."""
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM v_admin_stats")
        return one(cur) or {}


@app.get("/admin/users", dependencies=[Depends(require_admin_any)])
def admin_users(role: Optional[str] = None, q: Optional[str] = None,
                limit: int = 200):
    sql = ("SELECT id,full_name,phone,role,avatar_url,is_active,is_verified,"
           "created_at,last_seen_at FROM users WHERE 1=1")
    args: list[Any] = []
    if role:
        sql += " AND role=%s"
        args.append(role)
    if q:
        sql += " AND (full_name ILIKE %s OR phone ILIKE %s)"
        args += [f"%{q}%", f"%{q}%"]
    sql += " ORDER BY created_at DESC LIMIT %s"
    args.append(limit)
    with db() as c, c.cursor() as cur:
        cur.execute(sql, args)
        return rows(cur)


class UserAdminIn(BaseModel):
    role: Optional[str] = None  # citizen|provider|courier|admin
    is_active: Optional[bool] = None
    is_verified: Optional[bool] = None


@app.patch("/admin/users/{uid}", dependencies=[Depends(require_admin)])
def admin_update_user(uid: str, b: UserAdminIn):
    sets, args = [], []
    if b.role is not None:
        if b.role not in {"citizen", "provider", "courier", "admin"}:
            raise HTTPException(422, "دور غير صالح")
        sets.append("role=%s")
        args.append(b.role)
    if b.is_active is not None:
        sets.append("is_active=%s")
        args.append(b.is_active)
    if b.is_verified is not None:
        sets.append("is_verified=%s")
        args.append(b.is_verified)
    if not sets:
        raise HTTPException(422, "لا تعديلات")
    with db() as c, c.cursor() as cur:
        cur.execute(f"UPDATE users SET {', '.join(sets)} WHERE id=%s "
                    "RETURNING id,full_name,phone,role,is_active,is_verified",
                    (*args, uid))
        r = one(cur)
        if not r:
            raise HTTPException(404, "مستخدم غير موجود")
        return r


class BanUserIn(BaseModel):
    phone: str                     # رقم المستهدف (أي صيغة مصرية)
    banned: bool = True            # true = حظر (is_active=false)
    admin_phone: Optional[str] = None  # بديل تفويض: رقم مسؤول نشط


@app.post("/admin/users/ban", dependencies=[Depends(require_admin_any)])
def ban_user(b: BanUserIn,
             x_user_phone: Optional[str] = Header(default=None)):
    """حظر/فك حظر مستخدم برقم موبايله: is_active = عكس banned.
    التفويض: مفتاح الإدارة أو رقم مسؤول نشط (ترويسة X-User-Phone
    أو حقل admin_phone). حظر النفس مرفوض."""
    target = normalize_eg_phone(b.phone)
    caller = (x_user_phone or b.admin_phone or "").strip()
    if caller and b.banned:
        try:
            caller = normalize_eg_phone(caller)
        except HTTPException:
            pass
        if caller == target:
            raise HTTPException(400, "لا يمكنك حظر حسابك أنت")
    with db() as c, c.cursor() as cur:
        cur.execute(
            "UPDATE users SET is_active=%s WHERE phone = ANY(%s) "
            "RETURNING id,full_name,phone,role,avatar_url,is_active,"
            "is_verified,created_at",
            (not b.banned, _phone_forms(target)))
        r = one(cur)
        if not r:
            raise HTTPException(404, "مستخدم غير موجود بهذا الرقم")
        return {"ok": True, "banned": b.banned, "user": r}


class ResetPasswordIn(BaseModel):
    phone: str                         # رقم المستهدف (أي صيغة مصرية)
    new_password: str                  # كلمة المرور الجديدة
    admin_phone: Optional[str] = None  # بديل تفويض: رقم مسؤول نشط


@app.post("/admin/users/reset-password",
          dependencies=[Depends(require_admin_any)])
def reset_user_password(
        b: ResetPasswordIn,
        admin_phone: Optional[str] = None,
        x_user_phone: Optional[str] = Header(default=None)):
    """إعادة تعيين كلمة مرور مستخدم من الإدارة (حالة نسيان كلمة
    المرور): التفويض بمفتاح الإدارة أو رقم مسؤول نشط (ترويسة
    X-User-Phone أو حقل/معامل admin_phone). كلمة المرور الجديدة
    4 أحرف على الأقل وتُجزّأ بنفس _hash_password. مستخدم غير
    موجود → 404. إعادة تعيين كلمة مرور مسؤول آخر → 403 (النفس
    مسموحة)، والمستخدم المحظور (is_active=false) يمكن إعادة
    تعيين كلمته أيضاً."""
    new_password = b.new_password or ""
    if len(new_password) < 4:
        raise HTTPException(
            400, "كلمة المرور قصيرة جداً — 4 أحرف على الأقل")
    target = normalize_eg_phone(b.phone)
    caller = (x_user_phone or b.admin_phone or admin_phone
              or "").strip()
    caller_forms: list = []
    if caller:
        try:
            caller_forms = _phone_forms(normalize_eg_phone(caller))
        except HTTPException:
            caller_forms = _phone_forms(caller)
    ensure_users_password_column()
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM users WHERE phone = ANY(%s)",
                    (_phone_forms(target),))
        user = cur.fetchone()
        if not user:
            raise HTTPException(404, "مستخدم غير موجود بهذا الرقم")
        if user.get("role") == "admin" and caller_forms \
                and user["phone"] not in caller_forms:
            raise HTTPException(
                403, "لا يمكنك إعادة تعيين كلمة مرور مسؤول آخر")
        cur.execute("UPDATE users SET password_hash=%s WHERE id=%s",
                    (_hash_password(new_password), user["id"]))
        return {"ok": True}


@app.get("/admin/db-tables", dependencies=[Depends(require_admin_any)])
def admin_db_tables():
    """فحص قاعدة البيانات (قراءة فقط): كل الجداول الأساسية في
    مخطط public — بما فيها جداول لا يستخدمها التطبيق — مع عدد
    صفوف كل جدول بالعدّ الفعلي COUNT(*)، وأسماء الـ Views.
    التفويض: مفتاح الإدارة أو رقم مسؤول نشط مثل باقي نقاط
    الإدارة. لو فشل عدّ جدول معيّن تُرجع قيمته -1 بدل إفشال
    الطلب كله. لا يكتب أي شيء في القاعدة."""
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_schema='public' ORDER BY table_name")
        catalog = cur.fetchall()
        views = [r["table_name"] for r in catalog
                 if r["table_type"] == "VIEW"]
        tables = []
        for r in catalog:
            if r["table_type"] != "BASE TABLE":
                continue
            name = r["table_name"]
            try:
                with c.transaction():
                    cur.execute(psycopg.sql.SQL(
                        "SELECT COUNT(*) AS n FROM {}").format(
                            psycopg.sql.Identifier(name)))
                    count = cur.fetchone()["n"]
            except Exception:
                count = -1
            tables.append({"name": name, "rows": count})
        return {"tables": tables, "views": views}


def _json_safe(v):
    """تحويل قيمة من القاعدة إلى قيمة آمنة لـ JSON: الأنواع
    الأساسية تمر كما هي، وكل ما عداها (تواريخ، UUID، Decimal،
    bytes...) يتحوّل إلى نص."""
    if v is None or isinstance(v, (str, int, float, bool)):
        return v
    if isinstance(v, dict):
        return {str(k): _json_safe(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_json_safe(x) for x in v]
    return str(v)


@app.get("/admin/kd-dump", dependencies=[Depends(require_admin_any)])
def admin_kd_dump():
    """فحص جداول kd_* القديمة (قراءة فقط): لكل جدول — أعمدته
    (الاسم والنوع بترتيب التعريف) وحتى 200 صف بكل الأعمدة،
    بقيم آمنة لـ JSON. الجدول غير الموجود يرجع بقائمتين
    فارغتين. التفويض: مفتاح الإدارة أو رقم مسؤول نشط مثل
    باقي نقاط الإدارة. لا يكتب أي شيء في القاعدة."""
    kd_tables = ["kd_categories", "kd_providers", "kd_news",
                 "kd_emergency", "kd_users", "kd_flags", "kd_otp",
                 "kd_relatives", "kd_requests"]
    out: dict = {}
    with db() as c, c.cursor() as cur:
        for name in kd_tables:
            cur.execute(
                "SELECT column_name, data_type FROM "
                "information_schema.columns WHERE table_schema='public' "
                "AND table_name=%s ORDER BY ordinal_position",
                (name,))
            cols = [{"name": r["column_name"], "type": r["data_type"]}
                    for r in cur.fetchall()]
            if not cols:
                out[name] = {"columns": [], "rows": []}
                continue
            table_rows: list = []
            try:
                with c.transaction():
                    cur.execute(psycopg.sql.SQL(
                        "SELECT * FROM {} LIMIT 200").format(
                            psycopg.sql.Identifier(name)))
                    table_rows = [
                        {k: _json_safe(v) for k, v in row.items()}
                        for row in cur.fetchall()]
            except Exception:
                table_rows = []
            out[name] = {"columns": cols, "rows": table_rows}
        return out


@app.get("/users/by-phone/{phone}")
def user_by_phone(phone: str):
    """ملف المواطن + عناوينه (بدون أي بيانات حساسة)."""
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT id,full_name,phone,role,avatar_url,is_active,created_at "
            "FROM users WHERE phone=%s", (phone,))
        u = one(cur)
        if not u:
            raise HTTPException(404, "مستخدم غير موجود")
        cur.execute("SELECT * FROM user_addresses WHERE user_id=%s "
                    "ORDER BY is_default DESC, created_at", (u["id"],))
        u["addresses"] = rows(cur)
        return u


# ==================================================================
# التحقق برمز واتساب (WhatsApp OTP) — تسجيل الدخول برقم الموبايل
# ==================================================================
# الرمز يُولّد على الخادم ويُرسل برسالة واتساب عبر Meta Cloud API،
# ولا يُحفظ إلا مُجزّأً (SHA-256) في جدول otp_codes — لا يرجع في أي رد.
# متغيرات البيئة المطلوبة للإرسال (بدونها ترجع النقاط 503):
#   WHATSAPP_TOKEN          توكن الوصول الدائم من Meta for Developers
#   WHATSAPP_PHONE_ID       معرّف رقم الإرسال (Phone Number ID)
#   WHATSAPP_TEMPLATE       اسم قالب المصادقة (افتراضي: kol_dandit_otp)
#   WHATSAPP_TEMPLATE_LANG  لغة القالب (افتراضي: ar)
import hashlib
import hmac
import re
import secrets
import urllib.error
import urllib.request
from datetime import timedelta, timezone

WHATSAPP_TOKEN = os.environ.get("WHATSAPP_TOKEN", "")
WHATSAPP_PHONE_ID = os.environ.get("WHATSAPP_PHONE_ID", "")
WHATSAPP_TEMPLATE = os.environ.get("WHATSAPP_TEMPLATE", "kol_dandit_otp")
WHATSAPP_TEMPLATE_LANG = os.environ.get("WHATSAPP_TEMPLATE_LANG", "ar")
WHATSAPP_GRAPH_VERSION = os.environ.get("WHATSAPP_GRAPH_VERSION", "v21.0")

OTP_TTL_SECONDS = 300        # صلاحية الرمز: 5 دقائق
OTP_MAX_ATTEMPTS = 5         # أقصى محاولات إدخال خاطئة لكل رمز
OTP_RESEND_SECONDS = 60      # أقل فترة بين طلبَي رمز لنفس الرقم
OTP_DAILY_LIMIT = 5          # أقصى رموز في اليوم لنفس الرقم

_otp_table_ready = False


def ensure_otp_table():
    """إنشاء جدول otp_codes عند الحاجة (آمن للتكرار، مرة لكل عملية)."""
    global _otp_table_ready
    if _otp_table_ready:
        return
    with db() as c, c.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS otp_codes (
                id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
                phone text NOT NULL,
                code_hash text NOT NULL,
                purpose text NOT NULL DEFAULT 'login',
                attempts int NOT NULL DEFAULT 0,
                expires_at timestamptz NOT NULL,
                consumed boolean NOT NULL DEFAULT false,
                created_at timestamptz NOT NULL DEFAULT now()
            )""")
        # مواءمة مع جدول قديم موجود من مخطط التطبيق الأصلي (أعمدة ناقصة)
        cur.execute("ALTER TABLE otp_codes ADD COLUMN IF NOT EXISTS "
                    "purpose text NOT NULL DEFAULT 'login'")
        cur.execute("ALTER TABLE otp_codes ADD COLUMN IF NOT EXISTS "
                    "attempts int NOT NULL DEFAULT 0")
        cur.execute("ALTER TABLE otp_codes ADD COLUMN IF NOT EXISTS "
                    "consumed boolean NOT NULL DEFAULT false")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_otp_codes_phone "
                    "ON otp_codes (phone, created_at DESC)")
    _otp_table_ready = True


@app.on_event("startup")
def _otp_startup():
    """إنشاء الجدول عند إقلاع الخادم — دون منع الإقلاع لو القاعدة
    غير متاحة مؤقتاً (سيُنشأ كسولاً عند أول طلب رمز)."""
    try:
        ensure_otp_table()
    except Exception:
        pass


def normalize_eg_phone(raw: str) -> str:
    """تطبيع رقم موبايل مصري إلى الصورة الدولية +20.
    يقبل: 01xxxxxxxxx أو 201xxxxxxxxx أو +201xxxxxxxxx أو 00201xxxxxxxxx."""
    p = re.sub(r"[\s\-()]", "", (raw or "").strip())
    if p.startswith("0020"):
        p = "+" + p[2:]
    elif p.startswith("+"):
        pass
    elif p.startswith("20") and len(p) == 12:
        p = "+" + p
    elif p.startswith("0"):
        p = "+20" + p[1:]
    elif len(p) == 10 and p.startswith("1"):
        p = "+20" + p
    if not re.fullmatch(r"\+201[0125]\d{8}", p):
        raise HTTPException(
            422, "رقم موبايل مصري غير صحيح — اكتبه بصورة 01xxxxxxxxx")
    return p


def _otp_hash(phone: str, code: str) -> str:
    """تجزئة الرمز مربوطة بالرقم — لا يُحفظ الرمز نفسه أبداً."""
    return hashlib.sha256(f"{phone}:{code}".encode("utf-8")).hexdigest()


def send_whatsapp_otp(phone_international: str, code: str) -> None:
    """إرسال الرمز عبر Meta WhatsApp Cloud API بقالب مصادقة:
    الرمز يمرَّر كمعامل نص الرسالة وكمعامل زر نسخ الرمز معاً،
    كما تتطلب قوالب المصادقة (Authentication Templates)."""
    if not WHATSAPP_TOKEN or not WHATSAPP_PHONE_ID:
        raise HTTPException(
            503, "إرسال رموز التحقق عبر واتساب غير مُعدّ على الخادم بعد")
    url = (f"https://graph.facebook.com/{WHATSAPP_GRAPH_VERSION}/"
           f"{WHATSAPP_PHONE_ID}/messages")
    payload = {
        "messaging_product": "whatsapp",
        "to": phone_international.lstrip("+"),
        "type": "template",
        "template": {
            "name": WHATSAPP_TEMPLATE,
            "language": {"code": WHATSAPP_TEMPLATE_LANG},
            "components": [
                {"type": "body",
                 "parameters": [{"type": "text", "text": code}]},
                {"type": "button", "sub_type": "url", "index": "0",
                 "parameters": [{"type": "text", "text": code}]},
            ],
        },
    }
    req = urllib.request.Request(
        url, data=json.dumps(payload).encode("utf-8"), method="POST",
        headers={"Authorization": f"Bearer {WHATSAPP_TOKEN}",
                 "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            resp.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")[:300]
        raise HTTPException(
            502, f"فشل إرسال رمز التحقق عبر واتساب: {detail}")
    except Exception:
        raise HTTPException(
            502, "فشل الاتصال بخدمة واتساب — حاول مرة أخرى")


class OtpRequestIn(BaseModel):
    phone: str
    purpose: str = "login"
    # قناة الإرسال: whatsapp | telegram — بدون تحديد: واتساب إن كان
    # مُعدّاً، وإلا تليجرام إن كان مُعدّاً
    channel: Optional[str] = None


class OtpVerifyIn(BaseModel):
    phone: str
    code: str
    full_name: Optional[str] = None
    purpose: str = "login"


@app.post("/auth/request-otp")
def request_otp(b: OtpRequestIn):
    """طلب رمز تحقق من 6 أرقام يُرسل إلى الرقم عبر القناة المطلوبة:
    واتساب (channel="whatsapp") أو تليجرام (channel="telegram").
    بدون تحديد قناة: واتساب إن كان مُعدّاً، وإلا تليجرام إن كان مُعدّاً.
    حدود الإرسال: مرة كل 60 ثانية، وبحد أقصى 5 رموز في اليوم للرقم —
    وتسري على الرقم عبر كل القنوات معاً. الرد لا يحتوي الرمز أبداً —
    الرمز يصل في رسالة القناة المختارة فقط."""
    channel = (b.channel or "").strip().lower() or None
    if channel is not None and channel not in ("whatsapp", "telegram"):
        raise HTTPException(
            422, "قناة إرسال غير صالحة — اختر whatsapp أو telegram")
    if channel is None:
        if WHATSAPP_TOKEN and WHATSAPP_PHONE_ID:
            channel = "whatsapp"
        elif TELEGRAM_BOT_TOKEN and TELEGRAM_BOT_USERNAME:
            channel = "telegram"
    if channel is None:
        raise HTTPException(
            503, "إرسال رموز التحقق غير مُعدّ على الخادم بعد")
    if channel == "whatsapp" and not (WHATSAPP_TOKEN and WHATSAPP_PHONE_ID):
        raise HTTPException(
            503, "إرسال رموز التحقق عبر واتساب غير مُعدّ على الخادم بعد")
    if channel == "telegram" and not (TELEGRAM_BOT_TOKEN
                                      and TELEGRAM_BOT_USERNAME):
        raise HTTPException(
            503, "إرسال رموز التحقق عبر تليجرام غير مُعدّ على الخادم بعد")
    phone = normalize_eg_phone(b.phone)
    _reject_if_banned(phone)  # حساب محظور؟ لا رموز له إطلاقاً
    purpose = (b.purpose or "login").strip() or "login"
    ensure_otp_table()
    telegram_chat_id = None
    if channel == "telegram":
        # تليجرام يتطلب ربط الحساب بالرقم أولاً — بدونه نرجع رابط الربط
        ensure_telegram_tables()
        with db() as c, c.cursor() as cur:
            cur.execute("SELECT chat_id FROM telegram_links WHERE phone=%s",
                        (phone,))
            link = cur.fetchone()
            if not link:
                token = _create_link_token(cur, phone)
                return JSONResponse(status_code=400, content={
                    "ok": False,
                    "detail": "رقمك غير مربوط بتليجرام بعد — افتح رابط "
                              "الربط واضغط «ابدأ» في تليجرام، ثم اطلب "
                              "الرمز مرة أخرى",
                    "needs_telegram_link": True,
                    "deep_link": _telegram_deep_link(token),
                    "expires_in": TELEGRAM_LINK_TTL_SECONDS,
                })
            telegram_chat_id = link["chat_id"]
    now = datetime.now(timezone.utc)
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT created_at FROM otp_codes WHERE phone=%s "
                    "ORDER BY created_at DESC LIMIT 1", (phone,))
        last = cur.fetchone()
        if last and (now - last["created_at"]).total_seconds() \
                < OTP_RESEND_SECONDS:
            raise HTTPException(429, "انتظر دقيقة قبل طلب رمز جديد")
        cur.execute("SELECT count(*) AS n FROM otp_codes WHERE phone=%s "
                    "AND created_at >= date_trunc('day', now())", (phone,))
        if (cur.fetchone() or {}).get("n", 0) >= OTP_DAILY_LIMIT:
            raise HTTPException(
                429, "وصلت للحد اليومي لطلبات الرموز — حاول غداً")
        # إبطال أي رموز سابقة غير مستخدمة لنفس الرقم والغرض
        cur.execute("UPDATE otp_codes SET consumed=true WHERE phone=%s "
                    "AND purpose=%s AND NOT consumed", (phone, purpose))
        code = f"{secrets.randbelow(1000000):06d}"
        cur.execute(
            "INSERT INTO otp_codes (phone, code_hash, purpose, expires_at) "
            "VALUES (%s,%s,%s,%s)",
            (phone, _otp_hash(phone, code), purpose,
             now + timedelta(seconds=OTP_TTL_SECONDS)))
    # الإرسال بعد حفظ الرمز وتثبيته في القاعدة
    if channel == "telegram":
        send_telegram_otp(telegram_chat_id, code)
        return {"ok": True, "expires_in": OTP_TTL_SECONDS,
                "channel": "telegram"}
    send_whatsapp_otp(phone, code)
    return {"ok": True, "expires_in": OTP_TTL_SECONDS}


@app.post("/auth/verify-otp")
def verify_otp(b: OtpVerifyIn):
    """تأكيد الرمز: عند النجاح يُستهلك الرمز ويُنشأ/يُجلب المواطن
    برقمه (ويُعلَّم كمُتحقق منه)، ويرجع ملفه. بلا رموز جلسات —
    بنفس أسلوب باقي الخادم."""
    phone = normalize_eg_phone(b.phone)
    _reject_if_banned(phone)  # حساب محظور؟ لا تأكيد له ولو الرمز صحيح
    purpose = (b.purpose or "login").strip() or "login"
    code = (b.code or "").strip()
    if not re.fullmatch(r"\d{6}", code):
        raise HTTPException(400, "اكتب رمز التحقق المكوّن من 6 أرقام")
    ensure_otp_table()
    now = datetime.now(timezone.utc)
    with db() as c, c.cursor() as cur:
        cur.execute(
            "SELECT * FROM otp_codes WHERE phone=%s AND purpose=%s "
            "AND NOT consumed ORDER BY created_at DESC LIMIT 1",
            (phone, purpose))
        rec = cur.fetchone()
        if not rec:
            raise HTTPException(
                400, "لا يوجد رمز تحقق صالح لهذا الرقم — اطلب رمزاً جديداً")
        if rec["expires_at"] < now:
            raise HTTPException(
                400, "انتهت صلاحية رمز التحقق — اطلب رمزاً جديداً")
        if rec["attempts"] >= OTP_MAX_ATTEMPTS:
            raise HTTPException(
                400, "تم تجاوز عدد المحاولات المسموح — اطلب رمزاً جديداً")
        if not hmac.compare_digest(rec["code_hash"],
                                   _otp_hash(phone, code)):
            # نثبّت المحاولة فوراً حتى لا يلغيها التراجع عند رفع الخطأ
            cur.execute("UPDATE otp_codes SET attempts=attempts+1 "
                        "WHERE id=%s", (rec["id"],))
            c.commit()
            left = OTP_MAX_ATTEMPTS - rec["attempts"] - 1
            raise HTTPException(
                400, f"رمز التحقق غير صحيح — تبقّى {max(left, 0)} محاولات")
        cur.execute("UPDATE otp_codes SET consumed=true WHERE id=%s",
                    (rec["id"],))
        user = get_or_create_user(cur, phone, b.full_name)
        cur.execute(
            "UPDATE users SET is_verified=true WHERE id=%s "
            "RETURNING id,full_name,phone,role,avatar_url,is_active,"
            "is_verified,created_at", (user["id"],))
        return {"ok": True, "user": one(cur) or clean(user)}


# ==================================================================
# التسجيل والدخول بكلمة المرور (طريقة الدخول الافتراضية)
# ==================================================================
# قرار المنتج: ربط تليجرام/واتساب خطوة زائدة تمنع الناس من إكمال
# التسجيل، فالدخول الافتراضي صار برقم الموبايل + كلمة مرور يختارها
# المستخدم نفسه. نقاط رموز التحقق (واتساب/تليجرام) باقية كما هي
# لكنها غير مستخدمة من التطبيقات حالياً. كلمة المرور لا تُحفظ
# صريحة أبداً: PBKDF2-HMAC-SHA256 بملح عشوائي لكل مستخدم،
# بالصيغة pbkdf2$<salt-hex>$<hash-hex>.

PBKDF2_ITERATIONS = 120_000

_users_pw_ready = False


def ensure_users_password_column():
    """إضافة عمود password_hash لجدول users عند الحاجة
    (آمن للتكرار، مرة لكل عملية) — بنفس نمط ensure_otp_table."""
    global _users_pw_ready
    if _users_pw_ready:
        return
    with db() as c, c.cursor() as cur:
        cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS "
                    "password_hash text")
    _users_pw_ready = True


@app.on_event("startup")
def _password_startup():
    """إضافة العمود عند إقلاع الخادم — دون منع الإقلاع لو القاعدة
    غير متاحة مؤقتاً (سيُضاف كسولاً عند أول تسجيل/دخول)."""
    try:
        ensure_users_password_column()
    except Exception:
        pass


def _hash_password(password: str) -> str:
    """تجزئة كلمة المرور بـ PBKDF2 مع ملح عشوائي لكل مستخدم."""
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac(
        "sha256", (password or "").encode("utf-8"), salt,
        PBKDF2_ITERATIONS)
    return f"pbkdf2${salt.hex()}${dk.hex()}"


def _check_password(password: str, stored: Optional[str]) -> bool:
    """مقارنة آمنة زمنياً بين كلمة مرور مُدخلة وتجزئة محفوظة."""
    if not stored:
        return False
    try:
        scheme, salt_hex, hash_hex = stored.split("$", 2)
        if scheme != "pbkdf2":
            return False
        salt = bytes.fromhex(salt_hex)
    except Exception:
        return False
    dk = hashlib.pbkdf2_hmac(
        "sha256", (password or "").encode("utf-8"), salt,
        PBKDF2_ITERATIONS)
    return hmac.compare_digest(dk.hex(), hash_hex)


# أعمدة ملف المستخدم المرجَّعة للعميل — نفس قائمة verify-otp بالضبط
_USER_PUBLIC_COLS = ("id,full_name,phone,role,avatar_url,is_active,"
                     "is_verified,created_at")


def _public_user(cur, user_id) -> Optional[dict]:
    cur.execute(f"SELECT {_USER_PUBLIC_COLS} FROM users WHERE id=%s",
                (user_id,))
    return one(cur)


class RegisterIn(BaseModel):
    phone: str
    password: str
    name: Optional[str] = None       # الاسم كما يرسله العميل
    full_name: Optional[str] = None  # اسم بديل مقبول لنفس الحقل


class LoginIn(BaseModel):
    phone: str
    password: str


@app.post("/auth/register")
def register(b: RegisterIn):
    """إنشاء حساب جديد برقم الموبايل + كلمة مرور (4 أحرف على الأقل).
    الرقم المسجَّل قبلاً بكلمة مرور يُرفض — سجّل الدخول بدلاً من
    ذلك؛ وحساب موجود بلا كلمة مرور (أُنشئ تلقائياً من حجز/طلب)
    تُضبط له كلمة المرور فيُكمل تسجيله. حساب محظور لا يمكن إعادة
    تسجيله (403 بنفس رسالة الحظر). الرد بنفس صيغة verify-otp."""
    phone = normalize_eg_phone(b.phone)
    password = b.password or ""
    if len(password) < 4:
        raise HTTPException(
            400, "كلمة المرور قصيرة جداً — 4 أحرف على الأقل")
    _reject_if_banned(phone)  # حساب محظور؟ لا إعادة تسجيل له
    ensure_users_password_column()
    name = (b.name or b.full_name or "").strip() or None
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM users WHERE phone = ANY(%s)",
                    (_phone_forms(phone),))
        existing = cur.fetchone()
        if existing and existing.get("password_hash"):
            raise HTTPException(
                400, "هذا الرقم مسجل بالفعل — سجل الدخول")
        if existing:
            user = _ensure_configured_admin(cur, existing)
            if name and user["full_name"] != name:
                cur.execute(
                    "UPDATE users SET full_name=%s WHERE id=%s",
                    (name, user["id"]))
        else:
            user = get_or_create_user(cur, phone, name)
        cur.execute("UPDATE users SET password_hash=%s WHERE id=%s",
                    (_hash_password(password), user["id"]))
        return {"ok": True,
                "user": _public_user(cur, user["id"]) or clean(user)}


@app.post("/auth/login")
def login(b: LoginIn):
    """تسجيل الدخول برقم الموبايل + كلمة المرور. رقم أو كلمة مرور
    خاطئة → 401 برسالة واحدة (لا نكشف أيَّهما الخطأ). حساب محظور
    (is_active=false) → 403 بنفس رسالة الحظر. أرقام ADMIN_PHONES
    تُرقّى إلى admin عند الدخول. الرد بنفس صيغة verify-otp."""
    phone = normalize_eg_phone(b.phone)
    ensure_users_password_column()
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM users WHERE phone = ANY(%s)",
                    (_phone_forms(phone),))
        user = cur.fetchone()
        if not user:
            raise HTTPException(
                401, "رقم الموبايل أو كلمة المرور غير صحيحة")
        if not user["is_active"]:
            raise HTTPException(
                403, "هذا الحساب محظور من استخدام التطبيق — "
                     "تواصل مع الإدارة")
        if not _check_password(b.password or "",
                               user.get("password_hash")):
            raise HTTPException(
                401, "رقم الموبايل أو كلمة المرور غير صحيحة")
        user = _ensure_configured_admin(cur, user)
        return {"ok": True,
                "user": _public_user(cur, user["id"]) or clean(user)}


class ChangePasswordIn(BaseModel):
    phone: str
    old_password: str
    new_password: str


@app.post("/auth/change-password")
def change_password(b: ChangePasswordIn):
    """تغيير كلمة المرور بنفسك: نتحقق من كلمة المرور الحالية
    أولاً (_check_password) ثم نضبط الجديدة بنفس _hash_password.
    الجديدة 4 أحرف على الأقل (400). حساب محظور → 403 بنفس رسالة
    تسجيل الدخول؛ كلمة مرور حالية خاطئة أو رقم غير موجود → 401
    بنفس رسالة الدخول (لا نكشف أيَّهما الخطأ)."""
    phone = normalize_eg_phone(b.phone)
    new_password = b.new_password or ""
    if len(new_password) < 4:
        raise HTTPException(
            400, "كلمة المرور قصيرة جداً — 4 أحرف على الأقل")
    ensure_users_password_column()
    with db() as c, c.cursor() as cur:
        cur.execute("SELECT * FROM users WHERE phone = ANY(%s)",
                    (_phone_forms(phone),))
        user = cur.fetchone()
        if not user:
            raise HTTPException(
                401, "رقم الموبايل أو كلمة المرور غير صحيحة")
        if not user["is_active"]:
            raise HTTPException(
                403, "هذا الحساب محظور من استخدام التطبيق — "
                     "تواصل مع الإدارة")
        if not _check_password(b.old_password or "",
                               user.get("password_hash")):
            raise HTTPException(
                401, "رقم الموبايل أو كلمة المرور غير صحيحة")
        cur.execute("UPDATE users SET password_hash=%s WHERE id=%s",
                    (_hash_password(new_password), user["id"]))
        return {"ok": True}


# ==================================================================
# قناة تليجرام المجانية لرموز التحقق (Telegram OTP)
# ==================================================================
# بديل مجاني تماماً لواتساب: المستخدم يربط حساب تليجرام برقمه مرة
# واحدة من رابط عميق داخل التطبيق (يضغط «ابدأ» في البوت)، وبعدها
# تصله رموز التحقق من البوت. الرموز نفسها وحدودها وجدولها مشتركة
# مع قناة واتساب (otp_codes) — القناة تغيّر وسيلة الإرسال فقط.
# متغيرات البيئة المطلوبة (بدونها ترجع نقاط تليجرام 503):
#   TELEGRAM_BOT_TOKEN      توكن البوت من BotFather
#   TELEGRAM_BOT_USERNAME   اسم مستخدم البوت (دون @)
#   TELEGRAM_WEBHOOK_SECRET سر اختياري: إن ضُبط، يتحقق الويب هوك من
#                           ترويسة X-Telegram-Bot-Api-Secret-Token
# تسجيل الويب هوك عند تليجرام (مرة واحدة):
#   https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/setWebhook
#     ?url=https://<API-DOMAIN>/telegram/webhook
#     &secret_token=<TELEGRAM_WEBHOOK_SECRET>
from fastapi import Request
from fastapi.responses import JSONResponse

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_BOT_USERNAME = os.environ.get(
    "TELEGRAM_BOT_USERNAME", "").strip().lstrip("@")
TELEGRAM_WEBHOOK_SECRET = os.environ.get("TELEGRAM_WEBHOOK_SECRET", "")

TELEGRAM_LINK_TTL_SECONDS = 600  # صلاحية رابط الربط: 10 دقائق

_telegram_tables_ready = False


def ensure_telegram_tables():
    """إنشاء جدولي ربط تليجرام عند الحاجة (آمن للتكرار، مرة لكل عملية)."""
    global _telegram_tables_ready
    if _telegram_tables_ready:
        return
    with db() as c, c.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS telegram_links (
                phone text PRIMARY KEY,
                chat_id bigint NOT NULL,
                username text,
                linked_at timestamptz NOT NULL DEFAULT now()
            )""")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS telegram_link_tokens (
                token text PRIMARY KEY,
                phone text NOT NULL,
                expires_at timestamptz NOT NULL,
                used boolean NOT NULL DEFAULT false,
                created_at timestamptz NOT NULL DEFAULT now()
            )""")
    _telegram_tables_ready = True


@app.on_event("startup")
def _telegram_startup():
    """إنشاء جدولي تليجرام عند الإقلاع — دون منع الإقلاع لو القاعدة
    غير متاحة مؤقتاً (سيُنشآن كسولاً عند أول استخدام)."""
    try:
        ensure_telegram_tables()
    except Exception:
        pass


def _telegram_deep_link(token: str) -> str:
    return f"https://t.me/{TELEGRAM_BOT_USERNAME}?start={token}"


def _create_link_token(cur, phone: str) -> str:
    """رمز ربط جديد للرقم: يُبطل أي رموز سابقة غير مستخدمة له،
    وصلاحيته 10 دقائق. الرمز آمن للروابط وصالِح كمعامل start."""
    cur.execute("UPDATE telegram_link_tokens SET used=true "
                "WHERE phone=%s AND NOT used", (phone,))
    token = secrets.token_urlsafe(12)  # 16 حرفاً تقريباً
    cur.execute(
        "INSERT INTO telegram_link_tokens (token, phone, expires_at) "
        "VALUES (%s,%s,%s)",
        (token, phone,
         datetime.now(timezone.utc)
         + timedelta(seconds=TELEGRAM_LINK_TTL_SECONDS)))
    return token


def telegram_send_message(chat_id, text: str) -> None:
    """إرسال رسالة عبر Telegram Bot API (stdlib فقط، دون تبعيات)."""
    if not TELEGRAM_BOT_TOKEN:
        raise HTTPException(
            503, "إرسال رسائل تليجرام غير مُعدّ على الخادم بعد")
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    req = urllib.request.Request(
        url,
        data=json.dumps({"chat_id": chat_id, "text": text}).encode("utf-8"),
        method="POST", headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            resp.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")[:300]
        raise HTTPException(502, f"فشل إرسال رسالة تليجرام: {detail}")
    except Exception:
        raise HTTPException(
            502, "فشل الاتصال بخدمة تليجرام — حاول مرة أخرى")


def send_telegram_otp(chat_id, code: str) -> None:
    """إرسال رمز التحقق برسالة تليجرام نصية بسيطة إلى الحساب المرتبط."""
    telegram_send_message(
        chat_id,
        f"كود التحقق الخاص بك في كل دنديط هو: {code}\n"
        "صالح لمدة 5 دقائق. لا تشاركه مع أي شخص.")


class TelegramLinkStartIn(BaseModel):
    phone: str


@app.post("/auth/telegram/link-start")
def telegram_link_start(b: TelegramLinkStartIn):
    """بدء ربط تليجرام: يرجع رابطاً عميقاً (deep link) يفتحه المستخدم
    في تليجرام ويضغط «ابدأ»، فيربط الويب هوك حسابه برقمه.
    الرابط صالح 10 دقائق ولمرة واحدة."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_BOT_USERNAME:
        raise HTTPException(
            503, "ربط تليجرام غير مُعدّ على الخادم بعد")
    phone = normalize_eg_phone(b.phone)
    ensure_telegram_tables()
    with db() as c, c.cursor() as cur:
        token = _create_link_token(cur, phone)
    return {"ok": True, "deep_link": _telegram_deep_link(token),
            "expires_in": TELEGRAM_LINK_TTL_SECONDS}


@app.post("/telegram/webhook")
async def telegram_webhook(request: Request):
    """يستقبل تحديثات البوت من تليجرام. «/start <token>» برمز ربط
    صالح يربط الرقم بحساب تليجرام ويرد بتأكيد الربط فقط. البوت صامت
    في كل ما عدا ذلك (رمز غير صالح أو أي رسالة): لا معالجة ولا رد.
    يرد 200 دائماً حتى لا يعيد تليجرام الإرسال — عدا رفض سر الويب
    هوك الخاطئ (403)."""
    if TELEGRAM_WEBHOOK_SECRET:
        if request.headers.get("x-telegram-bot-api-secret-token") \
                != TELEGRAM_WEBHOOK_SECRET:
            raise HTTPException(403, "سر ويب هوك تليجرام غير صحيح")
    try:
        update = await request.json()
    except Exception:
        return {"ok": True}
    try:
        msg = (update or {}).get("message") or {}
        text = (msg.get("text") or "").strip()
        chat_id = (msg.get("chat") or {}).get("id")
        if chat_id is None or not text:
            return {"ok": True}
        username = (msg.get("from") or {}).get("username")
        if text.startswith("/start"):
            parts = text.split(maxsplit=1)
            token = parts[1].strip() if len(parts) > 1 else ""
            linked = False
            if token:
                ensure_telegram_tables()
                with db() as c, c.cursor() as cur:
                    cur.execute(
                        "SELECT phone FROM telegram_link_tokens "
                        "WHERE token=%s AND NOT used AND expires_at>now()",
                        (token,))
                    rec = cur.fetchone()
                    if rec:
                        cur.execute(
                            "INSERT INTO telegram_links "
                            "(phone, chat_id, username, linked_at) "
                            "VALUES (%s,%s,%s,now()) "
                            "ON CONFLICT (phone) DO UPDATE SET "
                            "chat_id=EXCLUDED.chat_id, "
                            "username=EXCLUDED.username, "
                            "linked_at=now()",
                            (rec["phone"], chat_id, username))
                        cur.execute(
                            "UPDATE telegram_link_tokens SET used=true "
                            "WHERE token=%s", (token,))
                        linked = True
            if linked:
                telegram_send_message(
                    chat_id,
                    "تم ربط حسابك في كل دنديط بنجاح ✅ "
                    "من دلوقتي كود التحقق هيوصلك هنا.")
            # أي شيء آخر — /start برمز غير صالح/منتهٍ أو أي رسالة
            # عشوائية — يُتجاهل بصمت تام: البوت للإرسال فقط (تأكيد
            # الربط ورموز التحقق)، حتى لا يلعب به أحد.
    except Exception:
        pass
    return {"ok": True}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0",
                port=int(os.environ.get("PORT", "8000")))
