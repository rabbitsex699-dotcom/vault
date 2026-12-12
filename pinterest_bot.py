"""
PFP vault bot: watches public Pinterest boards and posts new pins as
image-only sets (several images per message), skipping duplicates.

Setup:
    pip install discord.py aiohttp Pillow imagehash

Environment variable:
    DISCORD_TOKEN   your bot token
    PINTEREST_TOKEN (optional) Pinterest API token, needed for /addapiboard

Invite the bot with the "bot" and "applications.commands" scopes and the
Send Messages, Attach Files and Add Reactions permissions.

Slash commands (admin ones need Manage Server):
    /addboard <url> [channel]     watch a board
    /removeboard <url>            stop watching a board
    /setchannel <url> <channel>   change where a board posts
    /setpingrole [role]           role to ping every 100 pfps
    /send [channel]               post 31 random pfps
    /addapiboard <board> [channel]  import a whole board of yours via the Pinterest API
    /listboards                   show watched boards
    /top                          most-liked pfps this week
"""

import asyncio
import html
import io
import os
import random
import re
import sqlite3
import time
import xml.etree.ElementTree as ET
from urllib.parse import urlparse

import aiohttp
import discord
import imagehash
from discord import app_commands
from discord.ext import tasks
from PIL import Image

TOKEN = os.environ["DISCORD_TOKEN"]
PINTEREST_TOKEN = os.environ.get("PINTEREST_TOKEN")  # optional

POLL_SECONDS = 60                  # how often to check every board
DUPE_DISTANCE = 5                  # 0 = identical only; higher = looser matching
SET_SIZE = 10                      # images per message (Discord's max is 10)
MAX_IMAGE_BYTES = 8 * 1024 * 1024  # Discord's upload limit on most servers
MAX_SET_BYTES = 8 * 1024 * 1024    # total upload size per message
MILESTONE = 100                    # announce/ping every this many pfps
SEND_COUNT = 31                    # how many pfps /send posts each time
API_POLL_SECONDS = 300             # how often API boards are checked for new pins
API_IMPORT_PAGES = 20              # pages of 250 pins read when importing a board
LIKE_EMOJI = "\u2764"              # the heart the bot adds to every post

HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; PfpVaultBot/1.0)"}
IMG_RE = re.compile(r'<img[^>]+src="([^"]+)"')

# ---------------------------------------------------------------- database

db = sqlite3.connect(os.environ.get("DB_PATH", "vault.db"))
db.executescript(
    """
CREATE TABLE IF NOT EXISTS boards(
    guild_id INTEGER, rss_url TEXT, channel_id INTEGER, label TEXT,
    PRIMARY KEY (guild_id, rss_url));
CREATE TABLE IF NOT EXISTS seen(
    guild_id INTEGER, rss_url TEXT, pin_id TEXT,
    PRIMARY KEY (guild_id, rss_url, pin_id));
CREATE TABLE IF NOT EXISTS hashes(
    guild_id INTEGER, phash TEXT, pin_link TEXT);
CREATE TABLE IF NOT EXISTS library(
    guild_id INTEGER, pin_link TEXT, image_url TEXT, sent INTEGER DEFAULT 0,
    PRIMARY KEY (guild_id, pin_link));
CREATE TABLE IF NOT EXISTS guild_settings(
    guild_id INTEGER PRIMARY KEY, ping_role_id INTEGER);
CREATE TABLE IF NOT EXISTS posts(
    message_id INTEGER PRIMARY KEY, guild_id INTEGER, channel_id INTEGER,
    pin_link TEXT, posted_at INTEGER, likes INTEGER DEFAULT 0);
"""
)
try:  # older databases don't have this column yet
    db.execute("ALTER TABLE posts ADD COLUMN pfps INTEGER DEFAULT 1")
except sqlite3.OperationalError:
    pass
try:
    db.execute("ALTER TABLE library ADD COLUMN sent INTEGER DEFAULT 0")
except sqlite3.OperationalError:
    pass
try:
    db.execute("ALTER TABLE boards ADD COLUMN label TEXT")
except sqlite3.OperationalError:
    pass
db.commit()

# ----------------------------------------------------------------- helpers


async def to_rss(url: str) -> str | None:
    """Turn a board link into its RSS URL. Returns None if it isn't Pinterest.

    Accepts full links, links without https://, and pin.it short links
    (the kind the Pinterest app's Share button gives you).
    """
    url = url.strip()
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    host = urlparse(url).hostname or ""

    if host == "pin.it" or host.endswith(".pin.it"):
        try:
            async with aiohttp.ClientSession(headers=HEADERS) as session:
                async with session.get(
                    url, allow_redirects=True, timeout=aiohttp.ClientTimeout(total=15)
                ) as resp:
                    url = str(resp.url)
        except Exception:
            return None
        host = urlparse(url).hostname or ""

    if not re.search(r"(^|\.)pinterest\.", host):
        return None
    url = url.split("?")[0].rstrip("/")
    return url if url.endswith(".rss") else url + ".rss"


async def fetch_pins(session: aiohttp.ClientSession, url: str) -> list[dict]:
    """Return pins from a board's RSS feed (or the API), newest first."""
    if url.startswith("api:"):
        return await fetch_api_pins(session, url[4:])
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as resp:
        resp.raise_for_status()
        text = await resp.text()

    pins = []
    for item in ET.fromstring(text).iter("item"):
        link = (item.findtext("link") or "").strip()
        guid = (item.findtext("guid") or link).strip()
        desc = html.unescape(item.findtext("description") or "")
        match = IMG_RE.search(desc)
        image = re.sub(r"/\d+x/", "/736x/", match.group(1)) if match else None
        pins.append({"id": guid, "link": link, "image": image})
    return pins


# ------------------------------------------------- Pinterest API (optional)

API_BASE = "https://api.pinterest.com/v5"
last_polled: dict[str, float] = {}
_boards_cache = {"at": 0.0, "boards": []}


class PinterestAuthError(Exception):
    """The token was rejected (expired, revoked, or no access to the board)."""


async def api_get(session, path, params=None):
    if not PINTEREST_TOKEN:
        raise RuntimeError("PINTEREST_TOKEN is not set")
    async with session.get(
        API_BASE + path,
        params=params,
        headers={"Authorization": f"Bearer {PINTEREST_TOKEN}"},
        timeout=aiohttp.ClientTimeout(total=30),
    ) as resp:
        if resp.status in (401, 403):
            raise PinterestAuthError(f"Pinterest returned {resp.status}")
        resp.raise_for_status()
        return await resp.json()


def best_image(pin: dict) -> str | None:
    images = (pin.get("media") or {}).get("images") or {}
    for key in ("1200x", "600x", "400x300", "150x150"):
        if key in images:
            return images[key]["url"]
    for value in images.values():
        return value.get("url")
    return None


async def fetch_api_pins(session, board_id: str, max_pages: int = 1) -> list[dict]:
    """Read pins from a board through the API. One page (250) by default."""
    pins, bookmark = [], None
    for _ in range(max_pages):
        params = {"page_size": 250}
        if bookmark:
            params["bookmark"] = bookmark
        data = await api_get(session, f"/boards/{board_id}/pins", params)
        for p in data.get("items", []):
            pins.append(
                {
                    "id": p["id"],
                    "link": f"https://www.pinterest.com/pin/{p['id']}/",
                    "image": best_image(p),
                }
            )
        bookmark = data.get("bookmark")
        if not bookmark:
            break
    return pins


async def list_api_boards(session) -> list[tuple[str, str]]:
    """Return [(board_id, name)] for the token's account (cached 5 minutes)."""
    if _boards_cache["boards"] and time.time() - _boards_cache["at"] < 300:
        return _boards_cache["boards"]
    boards, bookmark = [], None
    while True:
        params = {"page_size": 250}
        if bookmark:
            params["bookmark"] = bookmark
        data = await api_get(session, "/boards", params)
        boards += [(b["id"], b["name"]) for b in data.get("items", [])]
        bookmark = data.get("bookmark")
        if not bookmark:
            break
    _boards_cache.update(at=time.time(), boards=boards)
    return boards


async def download(session: aiohttp.ClientSession, url: str) -> bytes | None:
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as r:
            if r.status != 200:
                return None
            data = await r.read()
            return data if len(data) <= MAX_IMAGE_BYTES else None
    except Exception:
        return None


def compute_hash(data: bytes) -> str | None:
    try:
        return str(imagehash.phash(Image.open(io.BytesIO(data))))
    except Exception:
        return None


def find_dupe(guild_id: int, h: str) -> str | None:
    """Return the pin link of a visually similar earlier post, if any."""
    n = int(h, 16)
    rows = db.execute(
        "SELECT phash, pin_link FROM hashes WHERE guild_id=?", (guild_id,)
    )
    for other, link in rows:
        if bin(n ^ int(other, 16)).count("1") <= DUPE_DISTANCE:
            return link
    return None


def norm_emoji(e) -> str:
    return str(e).replace("\ufe0f", "")


# ------------------------------------------------------------------ client


class VaultClient(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.default())
        self.tree = app_commands.CommandTree(self)

    async def setup_hook(self):
        await self.tree.sync()
        check_boards.start()


client = VaultClient()


# ----------------------------------------------------------------- polling


async def prepare_pin(session, guild_id, rss_url, pin, batch_hashes):
    """Download and vet one pin.

    Returns a dict with the image data if it should be posted, or None if it
    was skipped (no image, duplicate) or should be retried on the next poll.
    """

    def mark_seen():
        db.execute(
            "INSERT OR IGNORE INTO seen VALUES (?,?,?)",
            (guild_id, rss_url, pin["id"]),
        )
        db.commit()

    if not pin["image"]:
        mark_seen()
        return None

    data = await download(session, pin["image"])
    if data is None:
        print(f"Download failed, will retry: {pin['image']}")
        return None

    h = await asyncio.to_thread(compute_hash, data)
    if h:
        dupe = find_dupe(guild_id, h)
        if dupe is None:
            # Also compare against other pins in this same batch.
            n = int(h, 16)
            for other, link in batch_hashes:
                if bin(n ^ int(other, 16)).count("1") <= DUPE_DISTANCE:
                    dupe = link
                    break
        if dupe:
            print(f"Skipped duplicate: {pin['link']} looks like {dupe}")
            mark_seen()
            return None
        batch_hashes.append((h, pin["link"]))

    return {"pin": pin, "data": data, "hash": h}


def save_to_library(guild_id: int, pins: list[dict]) -> None:
    """Remember every pin seen so /send can pick from them later."""
    db.executemany(
        "INSERT OR IGNORE INTO library (guild_id, pin_link, image_url) VALUES (?,?,?)",
        [(guild_id, p["link"], p["image"]) for p in pins if p["image"] and p["link"]],
    )
    db.commit()


def chunk_items(items):
    """Split prepared pins into sets of up to SET_SIZE images (and under the
    upload size limit)."""
    sets, current, size = [], [], 0
    for item in items:
        n = len(item["data"])
        if current and (len(current) >= SET_SIZE or size + n > MAX_SET_BYTES):
            sets.append(current)
            current, size = [], 0
        current.append(item)
        size += n
    if current:
        sets.append(current)
    return sets


async def resolve_channel(channel_id):
    channel = client.get_channel(channel_id)
    if channel is None:
        try:
            channel = await client.fetch_channel(channel_id)
        except discord.HTTPException as e:
            print(f"Can't reach channel {channel_id}: {e}")
            return None
    return channel


async def post_set(channel, guild_id, rss_url, items, record=True):
    """Post one set of images as a single message."""
    files = []
    for i, item in enumerate(items, start=1):
        ext = item["pin"]["image"].split("?")[0].rsplit(".", 1)[-1][:4] or "jpg"
        files.append(
            discord.File(io.BytesIO(item["data"]), filename=f"pfp{i}.{ext}")
        )

    try:
        msg = await channel.send(files=files)
    except discord.HTTPException as e:
        print(f"Failed to post set: {e}")
        return False

    try:
        await msg.add_reaction(LIKE_EMOJI)
    except discord.HTTPException:
        pass

    for item in items if record else []:
        if item["hash"]:
            db.execute(
                "INSERT INTO hashes VALUES (?,?,?)",
                (guild_id, item["hash"], item["pin"]["link"]),
            )
        db.execute(
            "INSERT OR IGNORE INTO seen VALUES (?,?,?)",
            (guild_id, rss_url, item["pin"]["id"]),
        )
    db.execute(
        "INSERT INTO posts (message_id, guild_id, channel_id, pin_link, posted_at, pfps)"
        " VALUES (?,?,?,?,?,?)",
        (
            msg.id,
            guild_id,
            channel.id,
            " ".join(i["pin"]["link"] for i in items),
            int(time.time()),
            len(items),
        ),
    )
    db.commit()

    # Ping when this set carries the total past a multiple of MILESTONE.
    total = db.execute(
        "SELECT COALESCE(SUM(pfps), 0) FROM posts WHERE guild_id=?", (guild_id,)
    ).fetchone()[0]
    if total // MILESTONE > (total - len(items)) // MILESTONE:
        row = db.execute(
            "SELECT ping_role_id FROM guild_settings WHERE guild_id=?", (guild_id,)
        ).fetchone()
        if row and row[0]:
            try:
                await channel.send(f"<@&{row[0]}>")
            except discord.HTTPException as e:
                print(f"Failed to post milestone ping: {e}")

    return True


@tasks.loop(seconds=POLL_SECONDS)
async def check_boards():
    boards = db.execute(
        "SELECT guild_id, rss_url, channel_id FROM boards"
    ).fetchall()
    async with aiohttp.ClientSession(headers=HEADERS) as session:
        for guild_id, rss_url, channel_id in boards:
            if rss_url.startswith("api:"):
                # Keep API calls modest: check these boards less often.
                if time.time() - last_polled.get(rss_url, 0) < API_POLL_SECONDS:
                    continue
                last_polled[rss_url] = time.time()
            try:
                pins = await fetch_pins(session, rss_url)
            except Exception as e:
                print(f"Feed fetch failed for {rss_url}: {e}")
                continue

            seen = {
                r[0]
                for r in db.execute(
                    "SELECT pin_id FROM seen WHERE guild_id=? AND rss_url=?",
                    (guild_id, rss_url),
                )
            }
            save_to_library(guild_id, pins)
            # Oldest first so the channel reads in the order they were pinned.
            new_pins = list(reversed([p for p in pins if p["id"] not in seen]))
            if not new_pins:
                continue

            channel = await resolve_channel(channel_id)
            if channel is None:
                continue

            items, batch_hashes = [], []
            for pin in new_pins:
                try:
                    item = await prepare_pin(
                        session, guild_id, rss_url, pin, batch_hashes
                    )
                except Exception as e:
                    print(f"Error preparing {pin['link']}: {e!r}")
                    continue
                if item:
                    items.append(item)

            for group in chunk_items(items):
                try:
                    await post_set(channel, guild_id, rss_url, group)
                except Exception as e:
                    print(f"Error posting set: {e!r}")
                await asyncio.sleep(1)


@check_boards.before_loop
async def before_check():
    await client.wait_until_ready()


# ------------------------------------------------------------ like tracking


@client.event
async def on_raw_reaction_add(payload: discord.RawReactionActionEvent):
    if payload.user_id == client.user.id or norm_emoji(payload.emoji) != LIKE_EMOJI:
        return
    db.execute(
        "UPDATE posts SET likes = likes + 1 WHERE message_id=?",
        (payload.message_id,),
    )
    db.commit()


@client.event
async def on_raw_reaction_remove(payload: discord.RawReactionActionEvent):
    if payload.user_id == client.user.id or norm_emoji(payload.emoji) != LIKE_EMOJI:
        return
    db.execute(
        "UPDATE posts SET likes = MAX(likes - 1, 0) WHERE message_id=?",
        (payload.message_id,),
    )
    db.commit()


# ---------------------------------------------------------- slash commands


async def board_autocomplete(interaction: discord.Interaction, current: str):
    rows = db.execute(
        "SELECT rss_url, label FROM boards WHERE guild_id=?", (interaction.guild_id,)
    ).fetchall()
    return [
        app_commands.Choice(name=(label or url)[:100], value=url)
        for url, label in rows
        if len(url) <= 100 and current.lower() in (label or url).lower()
    ][:25]


@client.tree.command(name="addboard", description="Watch a Pinterest board for new pins")
@app_commands.describe(
    url="Link to a public Pinterest board",
    channel="Where to post (defaults to this channel)",
)
@app_commands.guild_only()
@app_commands.default_permissions(manage_guild=True)
async def addboard(
    interaction: discord.Interaction,
    url: str,
    channel: discord.TextChannel | None = None,
):
    await interaction.response.defer(ephemeral=True)
    rss = await to_rss(url)
    if rss is None:
        await interaction.followup.send("That doesn't look like a Pinterest link.")
        return

    channel = channel or interaction.channel
    perms = channel.permissions_for(interaction.guild.me)
    if not (perms.send_messages and perms.attach_files and perms.add_reactions):
        await interaction.followup.send(
            f"I need Send Messages, Attach Files and Add Reactions in {channel.mention}."
        )
        return

    try:
        async with aiohttp.ClientSession(headers=HEADERS) as session:
            pins = await fetch_pins(session, rss)
    except Exception:
        await interaction.followup.send(
            "I couldn't read that board. Make sure it's public and the link is right."
        )
        return

    gid = interaction.guild_id
    db.execute(
        "INSERT OR REPLACE INTO boards (guild_id, rss_url, channel_id) VALUES (?,?,?)",
        (gid, rss, channel.id),
    )
    # Forget which pins were seen for this board so the next poll posts the
    # existing ones oldest first. Pins already posted are skipped by the
    # duplicate check, so re-adding a board won't repost them.
    db.execute("DELETE FROM seen WHERE guild_id=? AND rss_url=?", (gid, rss))
    db.commit()
    await interaction.followup.send(
        f"Watching {rss}\n"
        f"Posting the {len(pins)} existing pins in {channel.mention} within a minute "
        f"(oldest first), then new pins as they're added."
    )


@client.tree.command(name="removeboard", description="Stop watching a board")
@app_commands.describe(url="The board to stop watching")
@app_commands.autocomplete(url=board_autocomplete)
@app_commands.guild_only()
@app_commands.default_permissions(manage_guild=True)
async def removeboard(interaction: discord.Interaction, url: str):
    rss = await to_rss(url) or url
    cur = db.execute(
        "DELETE FROM boards WHERE guild_id=? AND rss_url=?",
        (interaction.guild_id, rss),
    )
    db.commit()
    msg = "Board removed." if cur.rowcount else "I'm not watching that board."
    await interaction.response.send_message(msg, ephemeral=True)


@client.tree.command(name="setchannel", description="Change where a board posts")
@app_commands.describe(url="The board", channel="The new channel")
@app_commands.autocomplete(url=board_autocomplete)
@app_commands.guild_only()
@app_commands.default_permissions(manage_guild=True)
async def setchannel(
    interaction: discord.Interaction, url: str, channel: discord.TextChannel
):
    perms = channel.permissions_for(interaction.guild.me)
    if not (perms.send_messages and perms.attach_files and perms.add_reactions):
        await interaction.response.send_message(
            f"I need Send Messages, Attach Files and Add Reactions in {channel.mention}.",
            ephemeral=True,
        )
        return

    rss = await to_rss(url) or url
    cur = db.execute(
        "UPDATE boards SET channel_id=? WHERE guild_id=? AND rss_url=?",
        (channel.id, interaction.guild_id, rss),
    )
    db.commit()
    msg = (
        f"That board now posts in {channel.mention}."
        if cur.rowcount
        else "I'm not watching that board."
    )
    await interaction.response.send_message(msg, ephemeral=True)


@client.tree.command(
    name="setpingrole",
    description="Role to ping every 100 pfps (leave empty to remove the ping)",
)
@app_commands.describe(role="The role to ping")
@app_commands.guild_only()
@app_commands.default_permissions(manage_guild=True)
async def setpingrole(
    interaction: discord.Interaction, role: discord.Role | None = None
):
    db.execute(
        "INSERT OR REPLACE INTO guild_settings VALUES (?,?)",
        (interaction.guild_id, role.id if role else None),
    )
    db.commit()
    if role:
        msg = f"I'll ping {role.mention} every {MILESTONE} pfps."
    else:
        msg = "Ping removed. Nothing will be posted at milestones."
    await interaction.response.send_message(msg, ephemeral=True)


async def api_board_autocomplete(interaction: discord.Interaction, current: str):
    if not PINTEREST_TOKEN:
        return []
    try:
        async with aiohttp.ClientSession(headers=HEADERS) as session:
            boards = await list_api_boards(session)
    except Exception:
        return []
    return [
        app_commands.Choice(name=name[:100], value=board_id)
        for board_id, name in boards
        if current.lower() in name.lower()
    ][:25]


@client.tree.command(
    name="addapiboard",
    description="Import a whole board of yours through the Pinterest API",
)
@app_commands.describe(
    board="One of your Pinterest boards",
    channel="Where new pins post (defaults to this channel)",
)
@app_commands.autocomplete(board=api_board_autocomplete)
@app_commands.guild_only()
@app_commands.default_permissions(manage_guild=True)
async def addapiboard(
    interaction: discord.Interaction,
    board: str,
    channel: discord.TextChannel | None = None,
):
    await interaction.response.defer(ephemeral=True)
    if not PINTEREST_TOKEN:
        await interaction.followup.send(
            "PINTEREST_TOKEN isn't set. Add it as a variable on your host and redeploy."
        )
        return

    channel = channel or interaction.channel
    perms = channel.permissions_for(interaction.guild.me)
    if not (perms.send_messages and perms.attach_files and perms.add_reactions):
        await interaction.followup.send(
            f"I need Send Messages, Attach Files and Add Reactions in {channel.mention}."
        )
        return

    try:
        async with aiohttp.ClientSession(headers=HEADERS) as session:
            names = dict(await list_api_boards(session))
            pins = await fetch_api_pins(session, board, max_pages=API_IMPORT_PAGES)
    except PinterestAuthError:
        await interaction.followup.send(
            "Pinterest rejected the token. It may have expired, or it can't see that "
            "board. Generate a new token and update PINTEREST_TOKEN."
        )
        return
    except Exception as e:
        print(f"API import failed: {e!r}")
        await interaction.followup.send("I couldn't read that board through the API.")
        return

    gid = interaction.guild_id
    url = f"api:{board}"
    label = names.get(board, board)
    db.execute(
        "INSERT OR REPLACE INTO boards (guild_id, rss_url, channel_id, label)"
        " VALUES (?,?,?,?)",
        (gid, url, channel.id, label),
    )
    # The whole board goes into the library for /send. Existing pins are marked
    # as seen so only pins added later get posted automatically.
    save_to_library(gid, pins)
    db.executemany(
        "INSERT OR IGNORE INTO seen VALUES (?,?,?)",
        [(gid, url, p["id"]) for p in pins],
    )
    db.commit()
    await interaction.followup.send(
        f"Imported {len(pins)} pins from \"{label}\". Use /send to post {SEND_COUNT} "
        f"at a time. New pins will post in {channel.mention} automatically."
    )


@client.tree.command(name="listboards", description="Show the boards being watched")
@app_commands.guild_only()
async def listboards(interaction: discord.Interaction):
    rows = db.execute(
        "SELECT rss_url, channel_id, label FROM boards WHERE guild_id=?",
        (interaction.guild_id,),
    ).fetchall()
    if not rows:
        await interaction.response.send_message(
            "No boards yet. Add one with /addboard.", ephemeral=True
        )
        return
    lines = [f"{label or url} -> <#{cid}>" for url, cid, label in rows]
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


@client.tree.command(
    name="send", description=f"Post {SEND_COUNT} random pfps from the vault"
)
@app_commands.describe(channel="Where to post (defaults to this channel)")
@app_commands.guild_only()
@app_commands.default_permissions(manage_guild=True)
async def send(
    interaction: discord.Interaction, channel: discord.TextChannel | None = None
):
    await interaction.response.defer(ephemeral=True)
    channel = channel or interaction.channel
    perms = channel.permissions_for(interaction.guild.me)
    if not (perms.send_messages and perms.attach_files and perms.add_reactions):
        await interaction.followup.send(
            f"I need Send Messages, Attach Files and Add Reactions in {channel.mention}."
        )
        return

    gid = interaction.guild_id
    boards = db.execute(
        "SELECT rss_url FROM boards WHERE guild_id=?", (gid,)
    ).fetchall()
    if not boards:
        await interaction.followup.send("No boards yet. Add one with /addboard.")
        return

    async with aiohttp.ClientSession(headers=HEADERS) as session:
        # Refresh the saved pins from each board's current feed first.
        for (rss_url,) in boards:
            try:
                save_to_library(gid, await fetch_pins(session, rss_url))
            except Exception as e:
                print(f"Feed fetch failed for {rss_url}: {e}")

        rows = db.execute(
            "SELECT pin_link, image_url FROM library WHERE guild_id=? AND sent=0",
            (gid,),
        ).fetchall()
        started_over = False
        if not rows:
            # Everything saved has been sent already, so begin a new round.
            db.execute("UPDATE library SET sent=0 WHERE guild_id=?", (gid,))
            db.commit()
            rows = db.execute(
                "SELECT pin_link, image_url FROM library WHERE guild_id=?", (gid,)
            ).fetchall()
            started_over = True
        random.shuffle(rows)

        items, batch_hashes = [], []
        for link, image_url in rows:
            if len(items) >= SEND_COUNT:
                break
            data = await download(session, image_url)
            if data is None:
                continue
            h = await asyncio.to_thread(compute_hash, data)
            if h:
                n = int(h, 16)
                if any(
                    bin(n ^ int(o, 16)).count("1") <= DUPE_DISTANCE
                    for o, _ in batch_hashes
                ):
                    continue  # too similar to one already picked
                batch_hashes.append((h, link))
            items.append(
                {
                    "pin": {"id": link, "link": link, "image": image_url},
                    "data": data,
                    "hash": h,
                }
            )

    if not items:
        await interaction.followup.send(
            "I don't have any pins saved yet. Make sure a board is added and public."
        )
        return

    sent = 0
    for group in chunk_items(items):
        if await post_set(channel, gid, None, group, record=False):
            sent += len(group)
            db.executemany(
                "UPDATE library SET sent=1 WHERE guild_id=? AND pin_link=?",
                [(gid, i["pin"]["link"]) for i in group],
            )
            db.commit()
        await asyncio.sleep(1)

    note = ""
    if started_over:
        note += " You'd been through every saved pin, so this starts a new round."
    if sent < SEND_COUNT:
        note += (
            " That was the last of the unsent pins. The next /send starts a new round,"
            " and new pins join the pool as they're added."
        )
    await interaction.followup.send(f"Sent {sent} random pfps to {channel.mention}.{note}")


@client.tree.command(name="top", description="Most-liked pfps this week")
@app_commands.guild_only()
async def top(interaction: discord.Interaction):
    await interaction.response.defer()
    since = int(time.time()) - 7 * 86400
    rows = db.execute(
        "SELECT channel_id, message_id, likes FROM posts "
        "WHERE guild_id=? AND posted_at>? AND likes>0 "
        "ORDER BY likes DESC LIMIT 5",
        (interaction.guild_id, since),
    ).fetchall()

    embeds = []
    for rank, (cid, mid, likes) in enumerate(rows, start=1):
        try:
            channel = client.get_channel(cid) or await client.fetch_channel(cid)
            msg = await channel.fetch_message(mid)
        except discord.HTTPException:
            continue  # post was deleted
        if not msg.attachments:
            continue
        n = len(msg.attachments)
        note = f" \u00b7 set of {n}" if n > 1 else ""
        embed = discord.Embed(
            description=f"#{rank} \u00b7 {likes} \u2764{note} \u00b7 [Jump to post]({msg.jump_url})",
            color=0xE60023,
        )
        embed.set_image(url=msg.attachments[0].url)
        embeds.append(embed)

    if not embeds:
        await interaction.followup.send(
            "No liked pfps this week yet. React with \u2764 on a post to vote."
        )
        return
    await interaction.followup.send("**Top pfps this week**", embeds=embeds)


client.run(TOKEN)
