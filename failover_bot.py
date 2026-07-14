#!/usr/bin/env python3
import os
import logging
import math
from datetime import datetime, timezone, timedelta
import pymongo
from pymongo.errors import PyMongoError
import telebot
from telebot.types import InlineKeyboardMarkup, InlineKeyboardButton
from telebot.apihelper import ApiTelegramException
from dotenv import load_dotenv

# Load configurations
load_dotenv()

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
OWNER_ID = os.getenv("OWNER_ID", "0")
MONGO_URI = os.getenv("MONGO_URI")
DATABASE_NAME = "Failover"
COLLECTION_NAME = "Services"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("failover_telebot")

try:
    OWNER_ID = int(OWNER_ID)
except ValueError:
    logger.critical("OWNER_ID must be a numeric Telegram user id, got: %r", OWNER_ID)
    exit(1)

# NOTE: previously MONGO_URI had a hardcoded placeholder default
# ("mongodb+srv://ky...") which made this guard clause useless -- an unset
# MONGO_URI would silently pass validation and fail later with a confusing
# PyMongo connection error instead of this clear startup message.
if not BOT_TOKEN or OWNER_ID == 0 or not MONGO_URI:
    logger.critical("Missing core configuration settings (TELEGRAM_BOT_TOKEN, OWNER_ID, MONGO_URI)!")
    exit(1)

bot = telebot.TeleBot(BOT_TOKEN)
db_client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
db_collection = db_client[DATABASE_NAME][COLLECTION_NAME]

# Items configuration
STANDBY_PAGE_SIZE = 3
TARGETS_PAGE_SIZE = 5

# --- UNIFIED DETAILED SYSTEM MANUAL (SIMPLE ENGLISH) ---
UNIFIED_HELP_TEXT = r"""📖 *FAILOVER DASHBOARD SYSTEM MANUAL*

This bot allows you to manage high\-availability process nodes that use MongoDB leadership locks\.

🔹 *What the Interface Details Mean:*
• *Active Leader:* The server node that is currently running the target script \(`main.py`\)\.
• *Forced Cluster Bypass:* Shows if a node is manually locked as the leader by an administrator\.
• *Standby Stand\-ins:* Back up nodes that are actively running and waiting to take over if the active leader crashes\.

🔹 *Available Interactive Controls:*
• `📊 View Cluster Services`: Lists all services tracked inside your MongoDB database\.
• `⚡ Assign Forced Override`: Manually forces a specific node \(from active or standby pools\) to become the absolute leader immediately\.
• `🔓 Clear Lock`: Removes the manual administrative override lock\. This returns the cluster to dynamic, automated failover mode\.
• `🔄 Refresh Status`: Pulls the latest live metrics from MongoDB\. Safe to press repeatedly without causing modification errors\."""

# --- HELPER FUNCTIONS ---

def is_owner(message):
    return message.from_user.id == OWNER_ID

def escape_md(text):
    """Escapes MarkdownV2 special characters to prevent rendering crashes"""
    if not text and text != 0:
        return ""
    str_text = str(text)
    escape_chars = r'_*[]()~`>#+-=|{}.!'
    return "".join(f"\\{c}" if c in escape_chars else c for c in str_text)

def format_date_to_ist(date_obj):
    if not date_obj:
        return "N/A"
    try:
        dt = None
        if isinstance(date_obj, dict) and "$date" in date_obj:
            iso_str = date_obj["$date"].replace("Z", "+00:00")
            dt = datetime.fromisoformat(iso_str)
        elif isinstance(date_obj, datetime):
            dt = date_obj

        if dt:
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            ist_tz = timezone(timedelta(hours=5, minutes=30))
            return escape_md(dt.astimezone(ist_tz).strftime("%Y-%m-%d %H:%M:%S IST"))
    except Exception as e:
        logger.error(f"Error parsing date to IST: {e}")
    return escape_md(str(date_obj))

def safe_edit_text(text, chat_id, message_id, reply_markup=None):
    try:
        bot.edit_message_text(text, chat_id, message_id, parse_mode="MarkdownV2", reply_markup=reply_markup)
    except ApiTelegramException as e:
        if "message is not modified" in e.description.lower():
            pass
        else:
            raise e

def render_dashboard_view(svc_id, standby_page=1):
    doc = db_collection.find_one({"_id": svc_id})
    if not doc:
        return r"❌ Service document missing\.", None

    leader = doc.get("current_leader", {}) or {}
    forced = doc.get("forced_leader", {}) or {}
    stats = doc.get("statistics", {}) or {}
    standby_list = doc.get("standby_nodes", []) or []

    forced_alias = forced.get("node_alias")
    forced_status_str = f"`{escape_md(forced_alias)}`" if forced_alias else r"_None \(Dynamic Allocation\)_"

    # Paginate standby nodes list
    total_standby = len(standby_list)
    total_pages = max(1, math.ceil(total_standby / STANDBY_PAGE_SIZE))

    if standby_page < 1:
        standby_page = 1
    if standby_page > total_pages:
        standby_page = total_pages

    start_idx = (standby_page - 1) * STANDBY_PAGE_SIZE
    end_idx = start_idx + STANDBY_PAGE_SIZE
    sliced_standby = standby_list[start_idx:end_idx]

    standby_details = ""
    if standby_list:
        for idx, node in enumerate(sliced_standby, start=start_idx + 1):
            standby_details += (
                rf"  🔸 *\[{idx}\] {escape_md(node.get('node_alias', 'N/A'))}*" + "\n"
                rf"      💻 {escape_md(node.get('os', 'N/A'))}" + "\n"
                rf"      🐍 Py v{escape_md(node.get('python_version', 'N/A'))}" + "\n"
                rf"      👁 Last seen: {format_date_to_ist(node.get('last_heartbeat'))}" + "\n"
            )
        # NOTE: this used to be `rf"\n_Page ..."` -- inside a raw string, "\n"
        # is a literal backslash+n, not a newline, so it rendered as a stray
        # "n" glued to the previous line instead of a blank line.
        standby_details += "\n" + rf"📄 _Page {standby_page} of {total_pages} \({total_standby} total\)_" + "\n"
    else:
        standby_details = r"  💤 _No backup nodes currently checking in\._" + "\n"

    separator = "▬" * 20
    status_report = (
        f"🏷 *{escape_md(doc['_id'])}*\n"
        f"🐕 Watchdog v{escape_md(doc.get('watchdog_version', '1.0.0'))}\n"
        f"{separator}\n"
        rf"👑 *LEADER*" + "\n"
        rf"  🆔 Node: `{escape_md(leader.get('node_alias', 'None'))}`" + "\n"
        rf"  🖥 Host: `{escape_md(leader.get('hostname', 'N/A'))}`" + "\n"
        rf"  ⚙ PID: `{escape_md(leader.get('pid', 'N/A'))}`  \|  {escape_md(leader.get('os', 'N/A'))}" + "\n"
        rf"  💓 Heartbeats: {escape_md(leader.get('heartbeat_count', 0))}" + "\n"
        rf"  🕐 Last pulse: {format_date_to_ist(leader.get('last_heartbeat'))}" + "\n"
        rf"  🚀 Started: {format_date_to_ist(leader.get('started_at'))}" + "\n"
        f"{separator}\n"
        rf"🔒 *OVERRIDE & STATS*" + "\n"
        rf"  🎯 Forced leader: {forced_status_str}" + "\n"
        rf"  🔁 Leader changes: {escape_md(stats.get('leader_changes', 0))}" + "\n"
        rf"  💥 Crashes: {escape_md(stats.get('bot_restarts', 0))}" + "\n"
        f"{separator}\n"
        rf"👥 *STANDBY NODES* \({escape_md(total_standby)}\)" + "\n"
        f"{standby_details}"
    )

    markup = InlineKeyboardMarkup()

    if total_pages > 1:
        nav_buttons = []
        if standby_page > 1:
            nav_buttons.append(InlineKeyboardButton("◀️ Prev Standby", callback_data=f"stpg:{svc_id}:{standby_page-1}"))
        if standby_page < total_pages:
            nav_buttons.append(InlineKeyboardButton("Next Standby ▶️", callback_data=f"stpg:{svc_id}:{standby_page+1}"))
        markup.row(*nav_buttons)

    markup.row(
        InlineKeyboardButton("⚡ Assign Forced Override", callback_data=f"forc:{svc_id}:1"),
        InlineKeyboardButton("🔓 Clear Lock", callback_data=f"cler:{svc_id}")
    )
    markup.row(
        InlineKeyboardButton("🔄 Refresh Status", callback_data=f"view:{svc_id}:{standby_page}"),
        InlineKeyboardButton("🔙 Back List", callback_data="list_services")
    )

    return status_report, markup

def collect_target_nodes(doc):
    """Alias list of the current leader plus standby nodes, de-duplicated in order."""
    all_nodes = []
    leader_alias = (doc.get("current_leader") or {}).get("node_alias")
    if leader_alias:
        all_nodes.append(leader_alias)
    for node in doc.get("standby_nodes", []) or []:
        alias = node.get("node_alias")
        if alias and alias not in all_nodes:
            all_nodes.append(alias)
    return all_nodes

# --- COMMANDS ---

@bot.message_handler(commands=['start', 'menu'])
def send_menu(message):
    if not is_owner(message):
        bot.reply_to(message, "❌ Unauthorized Access.")
        return
    markup = InlineKeyboardMarkup()
    markup.row(InlineKeyboardButton("📊 View Cluster Services", callback_data="list_services"))
    bot.send_message(message.chat.id, "⚙️ *HA Failover Dashboard Control*\n\nSelect an action below:", parse_mode="MarkdownV2", reply_markup=markup)

@bot.message_handler(commands=['help'])
def send_help_cmd(message):
    if not is_owner(message):
        return
    bot.send_message(message.chat.id, UNIFIED_HELP_TEXT, parse_mode="MarkdownV2")

# --- CALLBACK ROUTERS ---

@bot.callback_query_handler(func=lambda call: True)
def handle_callbacks(call):
    if call.from_user.id != OWNER_ID:
        bot.answer_callback_query(call.id, "❌ Access Denied.")
        return

    data = call.data
    logger.info(f"Callback trace: {data}")

    try:
        if data == "list_services":
            markup = InlineKeyboardMarkup()
            try:
                services = list(db_collection.find({}))
                if not services:
                    safe_edit_text(r"ℹ️ No active cluster records found\.", call.message.chat.id, call.message.message_id, reply_markup=InlineKeyboardMarkup().row(InlineKeyboardButton("🔙 Menu", callback_data="list_services")))
                    return
                for svc in services:
                    svc_id = svc["_id"]
                    leader = svc.get("current_leader", {}).get("node_alias", "UNKNOWN")
                    markup.row(InlineKeyboardButton(f"📦 {svc_id} ➔ Active: {leader}", callback_data=f"view:{svc_id}:1"))
            except PyMongoError as db_err:
                bot.answer_callback_query(call.id, f"Database down: {db_err}", show_alert=True)
                return
            safe_edit_text("✨ *Active Service Instances Inside Cluster Lock:*", call.message.chat.id, call.message.message_id, reply_markup=markup)

        elif data.startswith("view:"):
            parts = data.split(":")
            svc_id = parts[1]
            st_page = int(parts[2]) if len(parts) > 2 else 1

            report, markup = render_dashboard_view(svc_id, standby_page=st_page)
            safe_edit_text(report, call.message.chat.id, call.message.message_id, reply_markup=markup)

        elif data.startswith("stpg:"):
            parts = data.split(":")
            svc_id = parts[1]
            target_page = int(parts[2])

            report, markup = render_dashboard_view(svc_id, standby_page=target_page)
            safe_edit_text(report, call.message.chat.id, call.message.message_id, reply_markup=markup)

        elif data.startswith("cler:"):
            svc_id = data.split(":", 1)[1]
            db_collection.update_one({"_id": svc_id}, {"$set": {"forced_leader.node_alias": None}})
            bot.answer_callback_query(call.id, "✅ Administrative override bypass cleared.")

            report, markup = render_dashboard_view(svc_id, standby_page=1)
            safe_edit_text(report, call.message.chat.id, call.message.message_id, reply_markup=markup)

        elif data.startswith("forc:"):
            parts = data.split(":")
            svc_id = parts[1]
            tg_page = int(parts[2]) if len(parts) > 2 else 1

            doc = db_collection.find_one({"_id": svc_id})
            if not doc:
                bot.answer_callback_query(call.id, "❌ Service document missing.", show_alert=True)
                return
            all_nodes = collect_target_nodes(doc)

            if not all_nodes:
                bot.send_message(call.message.chat.id, r"❌ No active target node signatures parsed\.")
                return

            total_targets = len(all_nodes)
            total_tg_pages = max(1, math.ceil(total_targets / TARGETS_PAGE_SIZE))

            if tg_page < 1:
                tg_page = 1
            if tg_page > total_tg_pages:
                tg_page = total_tg_pages

            start_idx = (tg_page - 1) * TARGETS_PAGE_SIZE
            end_idx = start_idx + TARGETS_PAGE_SIZE
            sliced_nodes = all_nodes[start_idx:end_idx]

            markup = InlineKeyboardMarkup()

            for idx, node_alias in enumerate(sliced_nodes, start=start_idx):
                markup.row(InlineKeyboardButton(f"🎯 {node_alias}", callback_data=f"set:{svc_id}:{idx}"))

            nav_buttons = []
            if tg_page > 1:
                nav_buttons.append(InlineKeyboardButton("◀️ Prev Nodes", callback_data=f"forc:{svc_id}:{tg_page-1}"))
            if tg_page < total_tg_pages:
                nav_buttons.append(InlineKeyboardButton("Next Nodes ▶️", callback_data=f"forc:{svc_id}:{tg_page+1}"))
            markup.row(*nav_buttons)

            markup.row(InlineKeyboardButton("🔙 Cancel", callback_data=f"view:{svc_id}:1"))

            safe_edit_text(
                rf"⚠️ *Forced Target Selection*" + "\n"
                rf"Select a node alias below to lock leadership master configuration for `{escape_md(svc_id)}`:" + "\n\n"
                rf"_Page {tg_page} of {total_tg_pages}_",
                call.message.chat.id,
                call.message.message_id,
                reply_markup=markup
            )

        elif data.startswith("set:"):
            parts = data.split(":")
            svc_id = parts[1]
            target_idx = int(parts[2])

            doc = db_collection.find_one({"_id": svc_id})
            if not doc:
                bot.answer_callback_query(call.id, "❌ Service document missing.", show_alert=True)
                return
            all_nodes = collect_target_nodes(doc)

            if target_idx < 0 or target_idx >= len(all_nodes):
                bot.answer_callback_query(call.id, r"❌ Node selection mismatch or expired data context\.", show_alert=True)
                return

            chosen_node_alias = all_nodes[target_idx]
            db_collection.update_one(
                {"_id": svc_id},
                {"$set": {"forced_leader.node_alias": chosen_node_alias}}
            )
            bot.answer_callback_query(call.id, f"🔒 Assigned Leader: {chosen_node_alias}", show_alert=True)

            report, markup = render_dashboard_view(svc_id, standby_page=1)
            safe_edit_text(report, call.message.chat.id, call.message.message_id, reply_markup=markup)

    except PyMongoError as err:
        logger.error(f"MongoDB exception intercepted: {err}")
        bot.send_message(call.message.chat.id, f"❌ Database operations fault: `{escape_md(err)}`", parse_mode="MarkdownV2")
    except Exception as err:
        # Previously unhandled: a bad/missing service document (e.g. deleted
        # between listing and clicking) or any other unexpected error would
        # crash this handler silently with no feedback to the operator.
        logger.exception(f"Unexpected error handling callback '{data}': {err}")
        try:
            bot.answer_callback_query(call.id, "❌ Unexpected error, check server logs.", show_alert=True)
        except ApiTelegramException:
            pass

if __name__ == "__main__":
    logger.info("Initializing Failover Management Interface Daemon...")
    bot.infinity_polling()
