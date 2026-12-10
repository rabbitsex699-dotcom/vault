"""
PFP vault bot: watches public Pinterest boards and posts new pins as
image-only messages, skipping duplicates.

Setup:
    pip install discord.py aiohttp Pillow imagehash

Environment variable:
    DISCORD_TOKEN   your bot token

Invite the bot with the "bot" and "applications.commands" scopes and the
Send Messages, Attach Files and Add Reactions permissions.

Slash commands (admin ones need Manage Server):
    /addboard <url> [channel]     watch a board
    /removeboard <url>            stop watching a board
    /setchannel <url> <channel>   change where a board posts
    /setpingrole [role]           role to ping every 100 pfps
    /listboards                   show watched boards
    /top                          most-liked pfps this week
"""

import asyncio
import html
import io
import os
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

POLL_SECONDS = 60                  # how often to check every board
DUPE_DISTANCE = 5                  # 0 = identical only; higher = looser matching
MAX_IMAGE_BYTES = 8 * 1024 * 1024  # Discord's upload limit on most servers
MILESTONE = 100                    # announce/ping every this many pfps
LIKE_EMOJI = "\u2764"              # the heart the bot adds to every post

HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; PfpVaultBot/1.0)"}
IMG_RE = re.compile(r'<img[^>]+src="([^"]+)"')

# ---------------------------------------------------------------- database

db = sqlite3.connect(os.environ.get("DB_PATH", "vault.db"))
db.executescript(
    """
CREATE TABLE IF NOT EXISTS boards(
    guild_id INTEGER, rss_url TEXT, channel_id INTEGER,
    PRIMARY KEY (guild_id, rss_url));
CREATE TABLE IF NOT EXISTS seen(
    guild_id INTEGER, rss_url TEXT, pin_id TEXT,
    PRIMARY KEY (guild_id, rss_url, pin_id));
CREATE TABLE IF NOT EXISTS hashes(
    guild_id INTEGER, phash TEXT, pin_link TEXT);
CREATE TABLE IF NOT EXISTS guild_settings(
    guild_id INTEGER PRIMARY KEY, ping_role_id INTEGER);
CREATE TABLE IF NOT EXISTS posts(
    message_id INTEGER PRIMARY KEY, guild_id INTEGER, channel_id INTEGER,
    pin_link TEXT, posted_at INTEGER, likes INTEGER DEFAULT 0);
"""
)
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
    """Return pins from a board's RSS feed, newest first."""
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


async def handle_pin(session, guild_id, rss_url, channel_id, pin):
    def mark_seen():
        db.execute(
            "INSERT OR IGNORE INTO seen VALUES (?,?,?)",
            (guild_id, rss_url, pin["id"]),
        )
        db.commit()

    if not pin["image"]:
        mark_seen()
        return

    data = await download(session, pin["image"])
    if data is None:
        return  # try again on the next poll

    h = await asyncio.to_thread(compute_hash, data)
    if h and find_dupe(guild_id, h):
        print(f"Skipped duplicate: {pin['link']}")
        mark_seen()
        return

    channel = client.get_channel(channel_id)
    if channel is None:
        try:
            channel = await client.fetch_channel(channel_id)
        except discord.HTTPException as e:
            print(f"Can't reach channel {channel_id}: {e}")
            return

    ext = pin["image"].split("?")[0].rsplit(".", 1)[-1][:4] or "jpg"
    try:
        msg = await channel.send(
            file=discord.File(io.BytesIO(data), filename=f"pfp.{ext}")
        )
    except discord.HTTPException as e:
        print(f"Failed to post {pin['link']}: {e}")
        return

    try:
        await msg.add_reaction(LIKE_EMOJI)
    except discord.HTTPException:
        pass

    if h:
        db.execute(
            "INSERT INTO hashes VALUES (?,?,?)", (guild_id, h, pin["link"])
        )
    db.execute(
        "INSERT INTO posts (message_id, guild_id, channel_id, pin_link, posted_at)"
        " VALUES (?,?,?,?,?)",
        (msg.id, guild_id, channel_id, pin["link"], int(time.time())),
    )
    mark_seen()

    total = db.execute(
        "SELECT COUNT(*) FROM posts WHERE guild_id=?", (guild_id,)
    ).fetchone()[0]
    if total % MILESTONE == 0:
        row = db.execute(
            "SELECT ping_role_id FROM guild_settings WHERE guild_id=?", (guild_id,)
        ).fetchone()
        if row and row[0]:
            try:
                await channel.send(f"<@&{row[0]}>")
            except discord.HTTPException as e:
                print(f"Failed to post milestone ping: {e}")


@tasks.loop(seconds=POLL_SECONDS)
async def check_boards():
    boards = db.execute(
        "SELECT guild_id, rss_url, channel_id FROM boards"
    ).fetchall()
    async with aiohttp.ClientSession(headers=HEADERS) as session:
        for guild_id, rss_url, channel_id in boards:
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
            # Oldest first so the channel reads in the order they were pinned.
            for pin in reversed([p for p in pins if p["id"] not in seen]):
                await handle_pin(session, guild_id, rss_url, channel_id, pin)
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
        "SELECT rss_url FROM boards WHERE guild_id=?", (interaction.guild_id,)
    ).fetchall()
    return [
        app_commands.Choice(name=r[0], value=r[0])
        for r in rows
        if len(r[0]) <= 100 and current.lower() in r[0].lower()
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
        "INSERT OR REPLACE INTO boards VALUES (?,?,?)", (gid, rss, channel.id)
    )
    # Existing pins are left unseen, so the next poll posts them oldest first,
    # followed by new pins as they're added.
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


@client.tree.command(name="listboards", description="Show the boards being watched")
@app_commands.guild_only()
async def listboards(interaction: discord.Interaction):
    rows = db.execute(
        "SELECT rss_url, channel_id FROM boards WHERE guild_id=?",
        (interaction.guild_id,),
    ).fetchall()
    if not rows:
        await interaction.response.send_message(
            "No boards yet. Add one with /addboard.", ephemeral=True
        )
        return
    lines = [f"{url} -> <#{cid}>" for url, cid in rows]
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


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
        embed = discord.Embed(
            description=f"#{rank} \u00b7 {likes} \u2764 \u00b7 [Jump to post]({msg.jump_url})",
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
