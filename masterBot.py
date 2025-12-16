# -*- coding: utf-8 -*-
"""
global_match_multiserver.py
完全版 — Multi-Guild Global Match System
✅ 多サーバー対応
✅ ホストサーバーにロビー作成
✅ DM 投票
✅ TrueSkill
✅ 永続DB
✅ /endmatch 追加
✅ 全 slash command defer 対応
"""

from __future__ import annotations
import os
import json
import random
import sqlite3
import asyncio
from typing import Dict, List, Set, Any

import discord
from discord.ext import commands, tasks
import trueskill

import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
import aiohttp

class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"OK")

def run_health_server():
    server = HTTPServer(("0.0.0.0", 8000), HealthHandler)
    server.serve_forever()

# 別スレッドで起動
threading.Thread(target=run_health_server, daemon=True).start()

# ======================================================
# ✅ 設定 — 必ず BOT_TOKEN を書き換えてください
# ======================================================

BOT_TOKEN = os.getenv("DISCORD_BOT_TOKEN")  # ← あなたのボットトークンを入れる

HOST_GUILD_ID = 1440945405230583924      # ロビーを作るホストサーバー
PARENT_CATEGORY_ID = 1440945408632422513 # 作成先カテゴリID

TEAM_SIZE = 2
PLAYERS_NEEDED = TEAM_SIZE * 2
TOTAL_GAMES = 5
VOTE_THRESHOLD = 2
MATCHMAKING_INTERVAL = 20
DB_PATH = "match_multiserver.db"


HEALTH_CHECK_URL = os.getenv("HEALTH_CHECK_URL")

if not HEALTH_CHECK_URL:
    print("⚠️ HEALTH_CHECK_URLが設定されていません。Koyebのスリープ対策は機能しません。")
    # ローカル実行時のフォールバックは通常不要。本番環境では必須。

# ========= 定期実行タスクの定義 =========
@tasks.loop(minutes=10.0)
async def health_check_loop():
    """Koyebのスリープを防ぐため、10分ごとに自身の公開URLへリクエストを送信する。"""
    if not HEALTH_CHECK_URL:
        # URLが設定されていない場合は実行しない
        return

    try:
        # aiohttpを使って非同期HTTP GETリクエストを実行
        async with aiohttp.ClientSession() as session:
            async with session.get(HEALTH_CHECK_URL) as response:
                status = response.status
                
                # ログ出力 (Node.jsの例と同様)
                if response.ok:
                    print(f"✅ [Ping] ヘルスチェック成功: {status} ({HEALTH_CHECK_URL})")
                else:
                    print(f"⚠️ [Ping] ヘルスチェック失敗: {status} ({HEALTH_CHECK_URL})")

    # 接続エラーなど、リクエストが失敗した場合の処理
    except aiohttp.ClientConnectorError:
        print(f"❌ [Ping] ヘルスチェックエラー: 接続に失敗しました ({HEALTH_CHECK_URL})")
    except Exception as e:
        print(f"❌ [Ping] ヘルスチェックで予期せぬエラーが発生しました: {e}")

# ======================================================
# ✅ TrueSkill設定
# ======================================================

ts = trueskill.TrueSkill(
    mu=25.0,
    sigma=25.0 / 6,
    beta=25.0 / 12,
    tau=0.005,
    draw_probability=0.05
)

DEFAULT_MU = ts.mu
DEFAULT_SIGMA = ts.sigma

# ======================================================
# ✅ Discord Bot 設定
# ======================================================

intents = discord.Intents.default()
intents.members = True
intents.dm_messages = True
intents.messages = True

bot = commands.Bot(command_prefix="!", intents=intents)

# ======================================================
# ✅ DB初期化
# ======================================================

conn = sqlite3.connect(DB_PATH)
cur = conn.cursor()
cur.execute("PRAGMA journal_mode=WAL;")
cur.execute("PRAGMA synchronous=NORMAL;")

cur.execute("""
CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY,
    mu REAL,
    sigma REAL,
    wins INTEGER DEFAULT 0,
    games INTEGER DEFAULT 0
)
""")

cur.execute("""
CREATE TABLE IF NOT EXISTS waiting_players (
    id INTEGER PRIMARY KEY,
    guild_id INTEGER
)
""")

cur.execute("""
CREATE TABLE IF NOT EXISTS matches (
    match_id INTEGER PRIMARY KEY,
    guild_id INTEGER,
    category_id INTEGER,
    lobby_id INTEGER,
    players TEXT,
    current_game INTEGER,
    votes TEXT,
    vote_results TEXT,
    is_dummy INTEGER
)
""")


cur.execute("""
CREATE TABLE IF NOT EXISTS games (
    match_id INTEGER,
    game_num INTEGER,
    team_a TEXT,
    team_b TEXT,
    ch_a_id INTEGER,
    ch_b_id INTEGER
)
""")

conn.commit()

# ======================================================
# ✅ メモリ上の構造
# ======================================================

waiting_players: Dict[int, int] = {}      # uid -> guild_id
in_match_players: Set[int] = set()
current_matches: Dict[int, Dict[str, Any]] = {}
user_data: Dict[int, int] = {}

# ======================================================
# ✅ ユーティリティ
# ======================================================

def ensure_user_row(uid: int):
    cur.execute("SELECT mu, sigma FROM users WHERE user_id=?", (uid,))
    row = cur.fetchone()
    if row is None:
        cur.execute("INSERT INTO users (user_id, mu, sigma) VALUES (?,?,?)",
                    (uid, DEFAULT_MU, DEFAULT_SIGMA))
        conn.commit()


def get_user_trueskill(uid: int):
    ensure_user_row(uid)
    cur.execute("SELECT mu, sigma FROM users WHERE user_id=?", (uid,))
    mu, sigma = cur.fetchone()
    return ts.Rating(mu=mu, sigma=sigma)


def set_user_trueskill(uid: int, r):
    cur.execute("UPDATE users SET mu=?, sigma=? WHERE user_id=?",
                (r.mu, r.sigma, uid))
    conn.commit()


def save_waiting_players():
    cur.execute("DELETE FROM waiting_players")
    for uid, gid in waiting_players.items():
        cur.execute("INSERT INTO waiting_players(id, guild_id) VALUES (?,?)",
                    (uid, gid))
    conn.commit()


def load_waiting_players():
    cur.execute("SELECT id, guild_id FROM waiting_players")
    for uid, gid in cur.fetchall():
        waiting_players[uid] = gid


def save_match(match_id: int):
    m = current_matches.get(match_id)
    if not m:
        return

    cur.execute("""
    INSERT OR REPLACE INTO matches
    (match_id, guild_id, category_id, lobby_id, players, current_game, votes, vote_results, is_dummy)
    VALUES (?,?,?,?,?,?,?,?,?)
""", (
    match_id,
    m["guild_id"],
    m["category_id"],
    m["lobby_id"],
    json.dumps(m["players"]),
    m["current_game"],
    json.dumps(list(m["votes"])),
    json.dumps(m.get("vote_results", {})),
    int(m["is_dummy"])
))


    cur.execute("DELETE FROM games WHERE match_id=?", (match_id,))
    for g in m["games"]:
        cur.execute("""
            INSERT INTO games(match_id, game_num, team_a, team_b, ch_a_id, ch_b_id)
            VALUES (?,?,?,?,?,?)
        """, (
            match_id,
            g["game_num"],
            json.dumps(g["team_a"]),
            json.dumps(g["team_b"]),
            g["ch_a_id"],
            g["ch_b_id"]
        ))

    conn.commit()


def delete_match(match_id: int):
    cur.execute("DELETE FROM matches WHERE match_id=?", (match_id,))
    cur.execute("DELETE FROM games WHERE match_id=?", (match_id,))
    conn.commit()


def load_matches_from_db():
    cur.execute("""
        SELECT match_id, guild_id, category_id, lobby_id,
               players, current_game, votes, vote_results, is_dummy
        FROM matches
    """)
    for row in cur.fetchall():
        (
            match_id,
            gid,
            cat,
            lobby_id,
            players_json,
            current_game,
            votes_json,
            vote_results_json,
            is_dummy
        ) = row

        mi = {
            "guild_id": gid,
            "category_id": cat,
            "lobby_id": lobby_id,
            "players": json.loads(players_json),
            "games": [],
            "current_game": current_game,
            "votes": set(json.loads(votes_json)),
            "vote_results": json.loads(vote_results_json) if vote_results_json else {},
            "is_dummy": bool(is_dummy),
        }

        # games テーブルも読み込む
        cur.execute("""
            SELECT game_num, team_a, team_b, ch_a_id, ch_b_id
            FROM games WHERE match_id=?
        """, (match_id,))
        for g in cur.fetchall():
            gnum, ta, tb, ca, cb = g
            mi["games"].append({
                "game_num": gnum,
                "team_a": json.loads(ta),
                "team_b": json.loads(tb),
                "ch_a_id": ca,
                "ch_b_id": cb,
            })

        current_matches[match_id] = mi

# ======================================================
# ✅ チーム分け（固定プリセット）
# ======================================================

PRESET_TEAMS = [
    ([1,3],[2,4]),
    ([1,4],[2,3]), 
    ([1, 2, 7, 8], [3, 4, 5, 6]),
    ([1, 3, 5, 8], [2, 4, 6, 7]),
    ([1, 3, 6, 7], [2, 4, 5, 8]),
    ([1, 4, 5, 7], [2, 3, 6, 8]),
]

def get_preset_teams(players: List[int], game_num: int):
    index_map = {i+1: players[i] for i in range(len(players))}
    team_a_nums, team_b_nums = PRESET_TEAMS[game_num - 1]
    team_a = [index_map[n] for n in team_a_nums]
    team_b = [index_map[n] for n in team_b_nums]
    return {"A": team_a, "B": team_b}

# ======================================================
# ✅ マッチ開始
# ======================================================

async def start_match_core(players: List[int], is_dummy_mode=False):

    host = bot.get_guild(HOST_GUILD_ID)
    if not host:
        print("❌ Host guild not found")
        return

    category = host.get_channel(PARENT_CATEGORY_ID)
    if not isinstance(category, discord.CategoryChannel):
        print("❌ Parent category not found")
        return

    match_id = random.randint(10000, 99999)
    while match_id in current_matches:
        match_id = random.randint(10000, 99999)

    lobby = await host.create_text_channel(
        name=f"lobby-{match_id}",
        category=category
    )

    # ✅ ホストサーバーに入っていないユーザーへ招待DM送信
    invite = await lobby.create_invite(max_age=0, max_uses=0)

    for uid in players:
        member = host.get_member(uid)
        if member is None:
            # ホストサーバー未参加
            u = bot.get_user(uid)
            if u:
                try:
                    await u.send(
                        "⚠️ **あなたはホストサーバーに未参加です。**\n"
                        "試合スレッドを閲覧するためには、以下のリンクからホストサーバーへ参加してください：\n"
                        f"{invite.url}"
                    )
                except:
                    pass

    # 参加者表示
    text = "\n".join([f"<@{uid}>" for uid in players])
    await lobby.send(f"✅ **マッチング成立！**\n\n参加者:\n{text}")

    # マッチ情報
        # マッチ情報保存
    current_matches[match_id] = {
        "guild_id": HOST_GUILD_ID,
        "category_id": PARENT_CATEGORY_ID,
        "lobby_id": lobby.id,
        "players": players,
        "games": [],
        "current_game": 1,
        "votes": set(),
        "vote_results": {},
        "is_dummy": is_dummy_mode,
    }


    for uid in players:
        in_match_players.add(uid)

    save_waiting_players()
    save_match(match_id)

    await create_and_announce_game(match_id, 1)
    await send_vote_dm(match_id, 1)



# ======================================================
# ✅ ゲーム開始・スレッド作成
# ======================================================

async def create_and_announce_game(match_id: int, game_num: int):
    mi = current_matches.get(match_id)
    if not mi:
        return

    host = bot.get_guild(HOST_GUILD_ID)
    lobby = host.get_channel(mi["lobby_id"])

    players = mi["players"]
    teams = get_preset_teams(players, game_num)

    ch_a = await lobby.create_thread(
        name=f"match-{match_id}-game{game_num}-A",
        type=discord.ChannelType.private_thread
    )
    ch_b = await lobby.create_thread(
        name=f"match-{match_id}-game{game_num}-B",
        type=discord.ChannelType.private_thread
    )

    # チームメンバー追加（ホストサーバー内のみ）
    for uid in teams["A"]:
        m = host.get_member(uid)
        if m:
            try:
                await ch_a.add_user(m)
            except:
                pass

    for uid in teams["B"]:
        m = host.get_member(uid)
        if m:
            try:
                await ch_b.add_user(m)
            except:
                pass

    mi["teams"] = teams
    mi["games"].append({
        "game_num": game_num,
        "team_a": teams["A"],
        "team_b": teams["B"],
        "ch_a_id": ch_a.id,
        "ch_b_id": ch_b.id,
    })

    await lobby.send(
        f"🎮 **試合 {game_num} 開始**\n"
        f"チームA: {' '.join([f'<@{u}>' for u in teams['A']])}\n"
        f"チームB: {' '.join([f'<@{u}>' for u in teams['B']])}"
    )

    save_match(match_id)

# ======================================================
# ✅ TrueSkill 更新
# ======================================================

async def apply_trueskill_updates(team_a: List[int], team_b: List[int], winner: str):

    ratings_a = [get_user_trueskill(uid) for uid in team_a]
    ratings_b = [get_user_trueskill(uid) for uid in team_b]

    if winner == "A":
        new_a, new_b = ts.rate([ratings_a, ratings_b], ranks=[0,1])
    elif winner == "B":
        new_a, new_b = ts.rate([ratings_a, ratings_b], ranks=[1,0])
    else:
        new_a, new_b = ts.rate([ratings_a, ratings_b], ranks=[0,0])

    for uid, r in zip(team_a, new_a):
        set_user_trueskill(uid, r)

    for uid, r in zip(team_b, new_b):
        set_user_trueskill(uid, r)

# ======================================================
# ✅ 投票ビュー（DM）
# ======================================================

class VoteView(discord.ui.View):
    def __init__(self, match_id: int, game_num: int, uid: int):
        super().__init__(timeout=None)
        self.match_id = match_id
        self.game_num = game_num
        self.uid = uid

        # ✅ ボタンを手動登録（ここが重要）
        win_button = discord.ui.Button(
            label="勝ち",
            style=discord.ButtonStyle.success,
            custom_id=f"vote_win_{match_id}_{game_num}_{uid}"
        )
        lose_button = discord.ui.Button(
            label="負け",
            style=discord.ButtonStyle.danger,
            custom_id=f"vote_lose_{match_id}_{game_num}_{uid}"
        )

        # ボタンの callback を登録
        win_button.callback = self.win_button_pressed
        lose_button.callback = self.lose_button_pressed

        # View に追加
        self.add_item(win_button)
        self.add_item(lose_button)

    async def win_button_pressed(self, interaction: discord.Interaction):
        await self.handle_vote(interaction, "win")

    async def lose_button_pressed(self, interaction: discord.Interaction):
        await self.handle_vote(interaction, "lose")



    async def handle_vote(self, interaction: discord.Interaction, result: str):
        """
        Handle vote from user.

        This function is called when a user presses a vote button.
        It checks if the match exists, if the user is a participant,
        and if the user has already voted. If all checks pass, it
        records the user's vote and saves the match data. If the number
        of votes reaches the threshold, it determines the winner
        and updates the TrueSkill ratings of the participants.
        """

        await interaction.response.defer(ephemeral=True, thinking=True)

        mi = current_matches.get(self.match_id)
        if not mi:
            return await interaction.followup.send("このマッチは存在しません。", ephemeral=True)

        if self.uid not in mi["players"]:
            return await interaction.followup.send("あなたはこの試合の参加者ではありません。", ephemeral=True)

        # 投票辞書がなければ作成
        if "vote_results" not in mi:
            mi["vote_results"] = {}

        # すでに投票済みか？
        if self.uid in mi["vote_results"]:
            return await interaction.followup.send("すでに投票済みです。", ephemeral=True)

        # 投票記録
        mi["vote_results"][self.uid] = result
        save_match(self.match_id)

        await interaction.followup.send("✅ 投票を記録しました。", ephemeral=True)

        # 規定数の投票に達していなければ終わり
        if len(mi["vote_results"]) < VOTE_THRESHOLD:
            return

        # 勝敗判定
        winner = determine_winner(mi)
        index = self.game_num - 1

        mi["games"][index]["vote_results"] = dict(mi["vote_results"])

        host = bot.get_guild(HOST_GUILD_ID)
        lobby = host.get_channel(mi["lobby_id"])

        # 判定しきれない（不一致）なら再投票
        if winner == "retry":
            mi["vote_results"] = {}
            return await lobby.send(f"⚠️ 試合{self.game_num} — 投票不一致のため再投票")

        # 勝敗反映
        await lobby.send(f"✅ 試合{self.game_num} の結果：**チーム {winner} 勝利！**")

        # TrueSkill 反映
        await apply_trueskill_updates(mi["teams"]["A"], mi["teams"]["B"], winner)

        # 次の試合へ
        if mi["current_game"] < TOTAL_GAMES:
            mi["current_game"] += 1
            mi["vote_results"] = {}
            save_match(self.match_id)

            await create_and_announce_game(self.match_id, mi["current_game"])
            await send_vote_dm(self.match_id, mi["current_game"])

        else:
            # 全試合終了
            await lobby.send("🎉 **全試合終了！お疲れ様でした！**")
            await end_match(self.match_id)


# ======================================================
# ✅ 勝敗判定
# ======================================================

def determine_winner(mi):
    votes = mi["vote_results"]
    A = mi["teams"]["A"]
    B = mi["teams"]["B"]

    a_votes = [v for uid, v in votes.items() if uid in A]
    b_votes = [v for uid, v in votes.items() if uid in B]

    if not a_votes or not b_votes:
        return "retry"

    if len(set(a_votes)) > 1 or len(set(b_votes)) > 1:
        return "retry"

    a_score = sum(1 if v == "win" else -1 for v in a_votes)
    b_score = sum(1 if v == "win" else -1 for v in b_votes)

    if a_score > b_score:
        return "A"
    if b_score > a_score:
        return "B"
    return "retry"

# ======================================================
# ✅ DM 送信
# ======================================================

async def send_vote_dm(match_id, game_num):
    mi = current_matches.get(match_id)
    if not mi:
        return
    players = mi["players"]
    for uid in players:
        u = bot.get_user(uid)
        if u:
            try:
                view = VoteView(match_id, game_num, uid)
                await u.send(
                    f"✅ **試合 {game_num} の勝敗を投票してください。**\n"
                    f"Match ID: {match_id}",
                    view=view
                )
            except:
                pass

# ======================================================
# ✅ マッチ終了
# ======================================================

async def end_match(match_id: int):

    mi = current_matches.get(match_id)
    if not mi:
        return

    host = bot.get_guild(HOST_GUILD_ID)
    lobby = host.get_channel(mi["lobby_id"])

    if lobby:
        try:
            await lobby.delete()
        except:
            pass

    for uid in mi["players"]:
        in_match_players.discard(uid)

    delete_match(match_id)
    current_matches.pop(match_id, None)
    save_waiting_players()

# ======================================================
# ✅ マッチメイキング
# ======================================================

async def try_match():
    if len(waiting_players) < PLAYERS_NEEDED:
        return

    arr = []
    for uid in waiting_players.keys():
        arr.append((uid, get_user_trueskill(uid).mu))

    arr.sort(key=lambda x: x[1], reverse=True)

    while len(arr) >= PLAYERS_NEEDED:
        group = [uid for uid, _ in arr[:PLAYERS_NEEDED]]
        arr = arr[PLAYERS_NEEDED:]

        for uid in group:
            waiting_players.pop(uid, None)

        save_waiting_players()
        await start_match_core(group)

@tasks.loop(seconds=MATCHMAKING_INTERVAL)
async def matchmaking_loop():
    try:
        await try_match()
    except Exception as e:
        print("matchmaking error:", e)

# ======================================================
# ✅ スラッシュコマンド
# ======================================================

@bot.tree.command(name="c", description="マッチング待機に参加")
async def join(interaction: discord.Interaction):

    await interaction.response.defer(ephemeral=True, thinking=True)

    uid = interaction.user.id
    gid = interaction.guild.id

    if uid in in_match_players:
        return await interaction.followup.send("❌ すでに試合に参加中です。", ephemeral=True)

    if uid in waiting_players:
        return await interaction.followup.send("❌ すでに待機に入っています。", ephemeral=True)

    waiting_players[uid] = gid
    save_waiting_players()
    ensure_user_row(uid)

    return await interaction.followup.send("✅ 待機リストに入りました。", ephemeral=True)


@bot.tree.command(name="l", description="待機リストから抜ける")
async def leave(interaction: discord.Interaction):

    await interaction.response.defer(ephemeral=True, thinking=True)

    uid = interaction.user.id

    if uid not in waiting_players:
        return await interaction.followup.send("❌ 待機していません。", ephemeral=True)

    waiting_players.pop(uid)
    save_waiting_players()

    return await interaction.followup.send("✅ 待機リストから抜けました。", ephemeral=True)


@bot.tree.command(name="list", description="待機リストを見る")
async def list_wait(interaction: discord.Interaction):

    await interaction.response.defer(ephemeral=True, thinking=True)

    if not waiting_players:
        return await interaction.followup.send("現在、誰も待機していません。", ephemeral=True)

    lines = []
    for uid, gid in waiting_players.items():
        lines.append(f"- <@{uid}> （from guild {gid}）")

    return await interaction.followup.send("\n".join(lines), ephemeral=True)

@bot.tree.command(name="q", description="サーバー内のボット以外からランダム4人で即マッチを開始する（管理者のみ）")
async def quickmatch(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True, thinking=True)

    # 管理者だけが使える
    if not interaction.user.guild_permissions.administrator:
        return await interaction.followup.send("❌ 管理者のみ使用できます。", ephemeral=True)

    guild = interaction.guild
    if guild is None:
        return await interaction.followup.send("❌ サーバー内でのみ実行できます。", ephemeral=True)

    # メンバー一覧取得（Bot除外）
    members = [m for m in guild.members if not m.bot]

    if len(members) < 4:
        return await interaction.followup.send("❌ このサーバーにはプレイヤーが4人未満です。", ephemeral=True)

    # ランダムに4人選出
    players = random.sample(members, 4)
    uids = [m.id for m in players]

    # すでに対戦中のユーザーを除外
    for uid in uids:
        if uid in in_match_players:
            return await interaction.followup.send(
                f"❌ <@{uid}> はすでに別の試合に参加しています。",
                ephemeral=True,
            )

    # 即マッチ開始
    await interaction.followup.send(
        "🎯 ランダム4人による即時マッチを開始します…",
        ephemeral=True
    )

    await start_match_core(uids, is_dummy_mode=False)


# ✅ 強制終了コマンド
@bot.tree.command(name="endmatch", description="マッチを強制終了（管理者のみ）")
async def endmatch_cmd(interaction: discord.Interaction, match_id: int):

    await interaction.response.defer(ephemeral=True, thinking=False)

    # 管理者チェック
    if not interaction.user.guild_permissions.administrator:
        return await interaction.followup.send("❌ 管理者のみ使用できます。", ephemeral=True)

    # マッチ存在チェック
    if match_id not in current_matches:
        return await interaction.followup.send("❌ そのマッチは存在しません。", ephemeral=True)

    # ✅ ここで先にレスポンスを返す（重要）
    await interaction.followup.send(
        f"✅ マッチ {match_id} を終了します…",
        ephemeral=True
    )

    # ✅ レスポンス送信後にマッチ終了処理を行う
    await end_match(match_id)



# ======================================================
# ✅ 起動処理
# ======================================================

@bot.event
async def on_ready():
    print(f"✅ Bot起動: {bot.user}")

    load_waiting_players()
    load_matches_from_db()

    try:
        await bot.tree.sync()
        print("✅ Slash コマンド同期完了")
    except Exception as e:
        print("sync error:", e)

    if not matchmaking_loop.is_running():
        matchmaking_loop.start()
        
    if HEALTH_CHECK_URL:
        health_check_loop.start()
        print(f"🕐 ヘルスチェックの定期実行を開始しました (10分間隔 -> {HEALTH_CHECK_URL})")

    try:
        synced = await bot.tree.sync()
        print(f"/コマンド同期: {len(synced)} 個")
    except Exception as e:
        print(f"同期エラー: {e}")
        
    if not matchmaking_loop.is_running():
        matchmaking_loop.start()

# ======================================================
# ✅ 実行
# ======================================================

if __name__ == "__main__":
    if not BOT_TOKEN:
        raise SystemExit("❌ BOT_TOKEN を設定してください。")
    bot.run(BOT_TOKEN)
