import asyncio
import os
from pathlib import Path

import discord
import pyodbc
from discord.ext import commands
from dotenv import load_dotenv
from gx_validator import run_validation

ENV_PATH = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(ENV_PATH)

intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix="!", intents=intents)


async def run_and_reply(ctx: commands.Context, label: str, inject_failure: bool):
    await ctx.send(f"Running Great Expectations on {label}...")
    try:
        report = await asyncio.to_thread(run_validation, inject_failure=inject_failure)
        await ctx.send(report)
    except (pyodbc.Error, OSError, RuntimeError, ValueError, KeyError) as exc:
        await ctx.send(f"Error running validation: `{exc}`")


@bot.event
async def on_ready():
    print(f"Discord GX Bot online as {bot.user}")


@bot.command(name="check")
async def check_gold(ctx: commands.Context):
    await run_and_reply(ctx, "`warehouse_gold` (3 Fact tables)", False)


@bot.command(name="check_fail")
async def check_fail(ctx: commands.Context):
    await run_and_reply(ctx, "simulated dirty sample", True)


if __name__ == "__main__":
    token = os.environ.get("DISCORD_BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("Missing DISCORD_BOT_TOKEN in integrations/.env")
    bot.run(token)
