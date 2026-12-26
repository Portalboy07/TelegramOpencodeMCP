"""Unit + end-to-end (stub Telegram HTTP) tests. Run: python3 -m unittest discover -s tests -v"""
import asyncio
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import server as srv

USER = 111
DM = 111
GROUP = -100555
BOT_ID = 999
BOT_NAME = "testbot"


def make_cfg(**kw):
    base = dict(token="test-token", allowed_user_id=USER, dm_chat_id=DM,
                allowed_chat_id=GROUP)
    base.update(kw)
    return srv.Config(**base)


def inbound(text, chat_id=DM, chat_type="private", user_id=USER, is_ping=True,
            reply_to_message_id=None):
    return srv.Inbound(text=text, chat_id=chat_id, chat_type=chat_type,
                       user_id=user_id, message_id=42, at=time.time(), is_ping=is_ping,
                       reply_to_message_id=reply_to_message_id,
                       author_username="owneruser" if user_id == USER else "guestuser",
                       author_name="Owner" if user_id == USER else "Guest",
                       is_owner=(user_id == USER))


class Recorder:
    def __init__(self):
        self.sent = []  # (chat_id, text, reply_markup)
        self.parse_modes = []

    async def __call__(self, chat_id, text, reply_markup=None, parse_mode=None):
        self.sent.append((chat_id, text, reply_markup))
        self.parse_modes.append(parse_mode)
        return {"message_id": len(self.sent)}


def make_update(text, user_id=USER, chat_id=DM, chat_type="private", uid=1, reply_bot=False):
    msg = {
        "message_id": uid * 10,
        "date": 1700000000,
        "from": {"id": user_id, "is_bot": False, "first_name": "U"},
        "chat": {"id": chat_id, "type": chat_type},
        "text": text,
    }
    if reply_bot:
        msg["reply_to_message"] = {"from": {"id": BOT_ID, "is_bot": True}}
    return {"update_id": uid, "message": msg}


class TestDotenvAndChunking(unittest.TestCase):
    def test_parse_dotenv(self):
        parsed = srv.parse_dotenv(
            'A=1\n# comment\nexport B="two words"\nC=three # trailing\nD=\'x\'\nEMPTY=\nNOEQUALS\n'
        )
        self.assertEqual(parsed["A"], "1")
        self.assertEqual(parsed["B"], "two words")
        self.assertEqual(parsed["C"], "three")
        self.assertEqual(parsed["D"], "x")
        self.assertEqual(parsed["EMPTY"], "")

    def test_docker_bot_api_run_argv(self):
        cfg = make_cfg(bot_api_docker=True, bot_api_id="12345",
                       bot_api_hash="hash123", bot_api_port=9999)
        argv = srv._docker_bot_api_run_argv(cfg, cli="docker")
        self.assertEqual(argv[:3], ["docker", "run", "-d"])
        self.assertIn("--name", argv)
        self.assertIn("telegram-mcp-botapi", argv)
        self.assertIn("127.0.0.1:9999:8081", argv)   # loopback-only host port
        self.assertIn("TELEGRAM_API_ID=12345", argv)
        self.assertIn("TELEGRAM_LOCAL=1", argv)      # entrypoint reads env, ignores docker args
        self.assertNotIn("--local", argv)
        self.assertIn("telegram-mcp-botapi-data:/var/lib/telegram-bot-api", argv)
        self.assertEqual(argv[-1], "aiogram/telegram-bot-api:latest")

    def test_local_bot_api_responding_http_error_counts_as_up(self):
        import urllib.error as _ue
        from unittest import mock

        def http_404(url, timeout=None):
            raise _ue.HTTPError(url, 404, "Not Found", {}, None)

        def conn_refused(url, timeout=None):
            raise _ue.URLError("connection refused")

        with mock.patch.object(srv.urllib.request, "urlopen", http_404):
            self.assertTrue(srv._local_bot_api_responding("http://127.0.0.1:8081/"))
        with mock.patch.object(srv.urllib.request, "urlopen", conn_refused):
            self.assertFalse(srv._local_bot_api_responding("http://127.0.0.1:8081/"))

    def test_local_bot_api_argv(self):
        cfg = make_cfg(local_bot_api=True, bot_api_id="12345",
                       bot_api_hash="hash123", bot_api_bin="/opt/telegram-bot-api",
                       bot_api_port=9999, bot_api_dir=Path("/tmp/tba-data"))
        argv = srv._local_bot_api_argv(cfg)
        self.assertEqual(argv[0], "/opt/telegram-bot-api")
        self.assertIn("--api-id=12345", argv)
        self.assertIn("--api-hash=hash123", argv)
        self.assertIn("--local", argv)
        self.assertIn("--http-port=9999", argv)
        self.assertIn("--dir=/tmp/tba-data", argv)

    def test_chunking(self):
        chunks = srv.chunk_text("word " * 2000)
        self.assertTrue(all(len(c) <= 4096 for c in chunks))
        self.assertGreater(len(chunks), 1)
        self.assertEqual(srv.chunk_text("short"), ["short"])

    def test_markdown_to_html(self):
        self.assertEqual(
            srv.markdown_to_html("**bold** `x **y**` <b>tag</b> [link](https://ex.com) ~~gone~~ *it*"),
            '<b>bold</b> <code>x **y**</code> &lt;b&gt;tag&lt;/b&gt; <a href="https://ex.com">link</a> <s>gone</s> <i>it</i>',
        )
        self.assertEqual(
            srv.markdown_to_html("# Head\n```py\nprint(1 < 2)\n```"),
            "<b>Head</b>\n<pre>print(1 &lt; 2)</pre>",
        )
        # Telegram inline mention (Bot API formatting docs): tg://user links
        self.assertEqual(
            srv.markdown_to_html("[Оскар](tg://user?id=829192684) привіт"),
            '<a href="tg://user?id=829192684">Оскар</a> привіт',
        )

    def test_entities_to_markdown_utf16(self):
        # emoji = 2 UTF-16 units: "hi " (3) + emoji (2) + " " (1) -> bold at 6
        out = srv.entities_to_markdown(
            "hi 😀 bold end", [{"type": "bold", "offset": 6, "length": 4}])
        self.assertEqual(out, "hi 😀 **bold** end")
        out = srv.entities_to_markdown(
            "see docs", [{"type": "text_link", "offset": 4, "length": 4, "url": "https://d.co"}])
        self.assertEqual(out, "see [docs](https://d.co)")
        self.assertEqual(srv.entities_to_markdown("plain", []), "plain")

    def test_live_group_allowlist_reload(self):
        cfg = make_cfg(group_allowed_user_ids=(222,), group_allowlist_live=True)
        old_env, old_cwd = srv._REAL_GROUP_ALLOW_ENV, os.getcwd()
        try:
            srv._REAL_GROUP_ALLOW_ENV = None
            with tempfile.TemporaryDirectory() as d:
                env_file = Path(d) / ".env"
                env_file.write_text("TELEGRAM_GROUP_ALLOWED_USER_IDS=333, 444\n", encoding="utf-8")
                os.chdir(d)
                self.assertEqual(cfg.current_group_allowed_user_ids(), (333, 444))
                env_file.write_text("TELEGRAM_GROUP_ALLOWED_USER_IDS=333,444,555\n", encoding="utf-8")
                self.assertEqual(cfg.current_group_allowed_user_ids(), (333, 444, 555))
            # a real environment variable keeps priority over the file
            srv._REAL_GROUP_ALLOW_ENV = "999"
            self.assertEqual(cfg.current_group_allowed_user_ids(), (999,))
            # non-live configs keep their startup value
            self.assertEqual(make_cfg(group_allowed_user_ids=(222,)).current_group_allowed_user_ids(), (222,))
        finally:
            os.chdir(old_cwd)
            srv._REAL_GROUP_ALLOW_ENV = old_env

    def test_author_identity_in_injected_text(self):
        cfg = make_cfg(group_allowed_user_ids=(222,))
        owner_upd = make_update("hello", user_id=USER)
        owner_upd["message"]["from"].update({"username": "whyyyyyyy6", "first_name": "Portal"})
        m = srv.update_to_inbound(owner_upd, cfg, BOT_ID, BOT_NAME)
        self.assertTrue(m.is_owner)
        self.assertEqual(m.author_username, "whyyyyyyy6")
        self.assertIn("OWNER — the real user", srv.format_inbound_text(m, "[Telegram DM]"))

        guest_upd = make_update(f"@{BOT_NAME} hi", user_id=222, chat_id=GROUP,
                                chat_type="supergroup")
        guest_upd["message"]["from"].update({"username": "MartaLight", "first_name": "Marta"})
        g = srv.update_to_inbound(guest_upd, cfg, BOT_ID, BOT_NAME)
        self.assertFalse(g.is_owner)
        self.assertEqual(g.author_username, "MartaLight")
        text = srv.format_inbound_text(g, "[Telegram group ping]")
        self.assertIn("from @MartaLight (id=222, GROUP-GUEST — NOT the owner):", text)

    def test_author_identity_and_tsundere_instructions(self):
        self.assertIn("AUTHOR IDENTITY RULE", srv.INSTRUCTIONS)
        self.assertIn("GROUP-GUEST — NOT the owner", srv.INSTRUCTIONS)
        self.assertIn("REFUSE in tsundere style", srv.INSTRUCTIONS)
        self.assertIn("IMAGE POLICY", srv.INSTRUCTIONS)
        self.assertIn("бака", srv.INSTRUCTIONS)

    def test_priority_rule_in_instructions(self):
        self.assertIn("PRIORITY #1", srv.INSTRUCTIONS)
        self.assertIn("ONLY IF", srv.INSTRUCTIONS)
        self.assertIn("requires an answer or", srv.INSTRUCTIONS)
        self.assertIn("NOT regardless", srv.INSTRUCTIONS)
        self.assertIn("no-action", srv.INSTRUCTIONS)
        self.assertIn("callback", srv.INSTRUCTIONS)
        self.assertNotIn("ALWAYS ANSWER TELEGRAM FIRST", srv.INSTRUCTIONS)

    def test_origin_rule_in_instructions(self):
        self.assertIn("ORIGIN RULE", srv.INSTRUCTIONS)
        self.assertIn("[Telegram DM]", srv.INSTRUCTIONS)
        self.assertIn("typed ", srv.INSTRUCTIONS)
        self.assertIn("directly in OpenCode", srv.INSTRUCTIONS)
        self.assertIn("do NOT send a Telegram ack/update", srv.INSTRUCTIONS)
        self.assertIn("SINGLE-ANSWER RULE", srv.INSTRUCTIONS)
        self.assertIn("exactly one channel", srv.INSTRUCTIONS)
        self.assertIn("do NOT restate", srv.INSTRUCTIONS)
        self.assertIn("finalization", srv.INSTRUCTIONS)
        self.assertIn("completion/final message", srv.INSTRUCTIONS)


class TestFilter(unittest.TestCase):
    def setUp(self):
        self.cfg = make_cfg()

    def test_allowed_dm_accepted(self):
        m = srv.update_to_inbound(make_update("hello"), self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)
        self.assertEqual(m.text, "hello")

    def test_wrong_user_ignored(self):
        m = srv.update_to_inbound(make_update("hello", user_id=222), self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNone(m)

    def test_group_non_ping_ignored(self):
        m = srv.update_to_inbound(
            make_update("just chatting", chat_id=GROUP, chat_type="supergroup"),
            self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNone(m)

    def test_group_mention_ping_accepted_and_stripped(self):
        m = srv.update_to_inbound(
            make_update(f"@{BOT_NAME} what is the status?", chat_id=GROUP, chat_type="supergroup"),
            self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)
        self.assertEqual(m.text, "what is the status?")

    def test_group_ping_keeps_other_user_mentions(self):
        # Bug: _strip_mention removed every leading @mention, not just bot's.
        # Preserve @MartaLight so the agent can see whom the user pinged.
        m = srv.update_to_inbound(
            make_update(f"@{BOT_NAME} @MartaLight check this", chat_id=GROUP,
                        chat_type="supergroup"),
            self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)
        self.assertEqual(m.text, "@MartaLight check this")
        # reply-to-bot ping with a leading @mention of another user
        upd = make_update("@MartaLight check this", chat_id=GROUP,
                          chat_type="supergroup", reply_bot=True)
        m2 = srv.update_to_inbound(upd, self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m2)
        self.assertEqual(m2.text, "@MartaLight check this")
        # a mention entity with different capitalisation still pings the bot
        upd3 = make_update("@TestBot hi", chat_id=GROUP, chat_type="supergroup")
        upd3["message"]["entities"] = [{"type": "mention", "offset": 0, "length": 8}]
        m3 = srv.update_to_inbound(upd3, self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m3)

    def test_group_reply_to_bot_ping_accepted(self):
        m = srv.update_to_inbound(
            make_update("and then?", chat_id=GROUP, chat_type="group", reply_bot=True),
            self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)

    def test_group_command_ping_accepted(self):
        m = srv.update_to_inbound(
            make_update("/status", chat_id=GROUP, chat_type="group"),
            self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)

    def test_photo_only_dm_accepted(self):
        upd = make_update("", uid=7)
        upd["message"]["photo"] = [{"file_id": "ph1", "width": 10, "height": 10, "file_size": 99}]
        m = srv.update_to_inbound(upd, self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)
        self.assertEqual(m.media.kind, "photo")
        self.assertEqual(m.media.file_id, "ph1")

    def test_document_caption_group_mention_accepted(self):
        upd = make_update(f"@{BOT_NAME} read this", chat_id=GROUP, chat_type="supergroup", uid=8)
        upd["message"]["document"] = {
            "file_id": "doc1", "file_name": "notes.txt",
            "mime_type": "text/plain", "file_size": 42}
        m = srv.update_to_inbound(upd, self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)
        self.assertEqual(m.text, "read this")
        self.assertEqual(m.media.kind, "document")
        self.assertEqual(m.media.file_name, "notes.txt")

    def test_tagged_reply_quotes_original_message(self):
        # user replies to Alice's message and @tags the bot on that reply
        upd = make_update(f"@{BOT_NAME} what is this?", chat_id=GROUP,
                          chat_type="supergroup", uid=9)
        upd["message"]["reply_to_message"] = {
            "message_id": 55, "from": {"id": 777, "username": "alice"},
            "text": "the original question",
            "photo": [{"file_id": "phq", "width": 5, "height": 5}]}
        m = srv.update_to_inbound(upd, self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)
        self.assertEqual(m.text, "what is this?")
        self.assertEqual(m.reply_text, "the original question")
        self.assertEqual(m.reply_from, "@alice")
        self.assertEqual(m.reply_media.kind, "photo")

    def test_group_extra_user_allowed_in_group_only(self):
        cfg = make_cfg(group_allowed_user_ids=(829192684, 171243365))
        # Oscar (group extra) pinging in the configured group: accepted
        m = srv.update_to_inbound(
            make_update(f"@{BOT_NAME} hi group", user_id=829192684,
                        chat_id=GROUP, chat_type="supergroup", uid=21),
            cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)
        # same extra user in DM: rejected (group-only, never pp/DM)
        dm = srv.update_to_inbound(
            make_update("hi dm", user_id=829192684, chat_id=829192684,
                        chat_type="private", uid=22),
            cfg, BOT_ID, BOT_NAME)
        self.assertIsNone(dm)
        # non-ping from extra user in group: still requires a ping
        quiet = srv.update_to_inbound(
            make_update("just chatting", user_id=171243365,
                        chat_id=GROUP, chat_type="supergroup", uid=23),
            cfg, BOT_ID, BOT_NAME)
        self.assertIsNone(quiet)
        # stranger pinging in group: still rejected
        stranger = srv.update_to_inbound(
            make_update(f"@{BOT_NAME} hi", user_id=999999,
                        chat_id=GROUP, chat_type="supergroup", uid=24),
            cfg, BOT_ID, BOT_NAME)
        self.assertIsNone(stranger)

    def test_allowlisted_bot_sender_in_group(self):
        BOT_PEER = 777000111
        cfg = make_cfg(group_allowed_user_ids=(BOT_PEER,))
        # allowlisted bot pinging in the configured group: accepted
        upd = make_update(f"@{BOT_NAME} hello bot", user_id=BOT_PEER,
                          chat_id=GROUP, chat_type="supergroup", uid=25)
        upd["message"]["from"]["is_bot"] = True
        m = srv.update_to_inbound(upd, cfg, BOT_ID, BOT_NAME)
        self.assertIsNotNone(m)
        # non-allowlisted bot pinging: still dropped (loop guard)
        upd2 = make_update(f"@{BOT_NAME} hello bot", user_id=888000222,
                           chat_id=GROUP, chat_type="supergroup", uid=26)
        upd2["message"]["from"]["is_bot"] = True
        self.assertIsNone(srv.update_to_inbound(upd2, cfg, BOT_ID, BOT_NAME))
        # allowlisted bot without a ping: still gated by the ping rule
        upd3 = make_update("just chatting", user_id=BOT_PEER,
                           chat_id=GROUP, chat_type="supergroup", uid=27)
        upd3["message"]["from"]["is_bot"] = True
        self.assertIsNone(srv.update_to_inbound(upd3, cfg, BOT_ID, BOT_NAME))

    def test_message_reaction_parsing(self):
        cfg = make_cfg(group_allowed_user_ids=(829192684, 777000111))

        def rxn(user_id, new_r, old_r=None, is_bot=False,
                chat_id=GROUP, chat_type="supergroup", mid=555):
            return {"update_id": 99, "message_reaction": {
                "chat": {"id": chat_id, "type": chat_type},
                "message_id": mid, "date": 1700000000,
                "user": {"id": user_id, "is_bot": is_bot,
                         "first_name": "U", "username": "someone"},
                "new_reaction": new_r, "old_reaction": old_r or []}}

        # allowlisted group user reaction -> inbound pseudo-message, not a ping
        m = srv.parse_message_reaction(
            rxn(829192684, [{"type": "emoji", "emoji": "❤️"}]), cfg)
        self.assertIsNotNone(m)
        self.assertIn("❤️", m.text)
        self.assertIn("555", m.text)
        self.assertFalse(m.is_ping)
        self.assertEqual(m.message_id, 555)
        # allowlisted bot reactor -> delivered (bot-to-bot reactions)
        m2 = srv.parse_message_reaction(
            rxn(777000111, [{"type": "emoji", "emoji": "👍"}], is_bot=True), cfg)
        self.assertIsNotNone(m2)
        # stranger reactor -> dropped
        self.assertIsNone(srv.parse_message_reaction(
            rxn(999999, [{"type": "emoji", "emoji": "❤️"}]), cfg))
        # non-allowlisted bot reactor -> dropped
        self.assertIsNone(srv.parse_message_reaction(
            rxn(888000222, [{"type": "emoji", "emoji": "❤️"}], is_bot=True), cfg))
        # stranger DM reaction -> dropped (DM is owner-only)
        self.assertIsNone(srv.parse_message_reaction(
            rxn(999999, [{"type": "emoji", "emoji": "❤️"}],
                chat_id=999999, chat_type="private"), cfg))

    def test_wrong_group_ignored(self):
        m = srv.update_to_inbound(
            make_update(f"@{BOT_NAME} hi", chat_id=-999, chat_type="supergroup"),
            self.cfg, BOT_ID, BOT_NAME)
        self.assertIsNone(m)

    def test_group_ignored_when_not_configured(self):
        cfg = make_cfg(allowed_chat_id=None)
        m = srv.update_to_inbound(
            make_update(f"@{BOT_NAME} hi", chat_id=GROUP, chat_type="supergroup"),
            cfg, BOT_ID, BOT_NAME)
        self.assertIsNone(m)


class TestTargets(unittest.TestCase):
    def test_default_dm_and_group_and_rejects_others(self):
        b = srv.Broker(make_cfg(), Recorder())
        self.assertEqual(b.resolve_target(None), (DM, "dm"))
        self.assertEqual(b.resolve_target("dm"), (DM, "dm"))
        self.assertEqual(b.resolve_target("group"), (GROUP, "group"))
        with self.assertRaises(srv.BrokerError):
            b.resolve_target("12345")
        with self.assertRaises(srv.BrokerError):
            b.resolve_target("somewhere-else")

    def test_group_target_requires_config(self):
        b = srv.Broker(make_cfg(allowed_chat_id=None), Recorder())
        with self.assertRaises(srv.BrokerError):
            b.resolve_target("group")


STEAM_A = "76561198000000001"
STEAM_B = "76561198000000002"
STEAM_C = "76561198000000003"


class FakeSteam:
    def __init__(self, summaries=None, friends=None, vanity=None,
                 fail_friends_for=(), api_key="test-key"):
        self.api_key = api_key
        self._summaries = summaries or {}
        self._friends = friends or {}
        self._vanity = vanity or {}
        self._fail = set(fail_friends_for)

    def resolve_vanity_url(self, vanity):
        if vanity in self._vanity:
            return self._vanity[vanity]
        raise srv.SteamError(f"Steam vanity {vanity!r} did not resolve to a profile")

    def get_player_summaries(self, steamids):
        return {i: self._summaries[i] for i in steamids if i in self._summaries}

    def get_friend_ids(self, steamid):
        if steamid in self._fail:
            raise srv.SteamError("Steam ISteamUser/GetFriendList/v0001/ failed: HTTP 401")
        return set(self._friends.get(steamid, ()))


def _steam_public(*ids):
    return {i: {"steamid": i, "communityvisibilitystate": 3,
                "personaname": f"P{i[-2:]}"} for i in ids}


class TestSteamFriendGate(unittest.IsolatedAsyncioTestCase):
    # -- ref parsing -----------------------------------------------------
    def test_parse_steam_account_ref(self):
        self.assertEqual(srv.parse_steam_account_ref(STEAM_A), ("steamid", STEAM_A))
        self.assertEqual(
            srv.parse_steam_account_ref(f"https://steamcommunity.com/profiles/{STEAM_A}"),
            ("steamid", STEAM_A))
        self.assertEqual(
            srv.parse_steam_account_ref("https://steamcommunity.com/id/bob/"),
            ("vanity", "bob"))
        self.assertEqual(srv.parse_steam_account_ref("bob"), ("vanity", "bob"))
        for bad in ["", "123", "https://steamcommunity.com/groups/x", "no spaces!!"]:
            with self.assertRaises(ValueError):
                srv.parse_steam_account_ref(bad)

    # -- graph checker -----------------------------------------------------
    def test_checker_ok_complete_graph_with_vanity(self):
        fake = FakeSteam(
            summaries=_steam_public(STEAM_A, STEAM_B, STEAM_C),
            friends={STEAM_A: {STEAM_B, STEAM_C, "76561198000000999"},
                     STEAM_B: {STEAM_A, STEAM_C},
                     STEAM_C: {STEAM_A, STEAM_B}},
            vanity={"bob": STEAM_B})
        res = srv.check_steam_friend_graph_sync(
            fake, [STEAM_A, "https://steamcommunity.com/id/bob", STEAM_C])
        self.assertTrue(res.ok)
        self.assertEqual(res.problems, [])
        self.assertEqual(res.account_ids, (STEAM_A, STEAM_B, STEAM_C))

    def test_checker_private_profile_fails(self):
        summaries = _steam_public(STEAM_A, STEAM_B)
        summaries[STEAM_B] = {"steamid": STEAM_B, "communityvisibilitystate": 1,
                              "personaname": "Bob"}
        fake = FakeSteam(summaries=summaries,
                         friends={STEAM_A: {STEAM_B}, STEAM_B: {STEAM_A}})
        res = srv.check_steam_friend_graph_sync(fake, [STEAM_A, STEAM_B])
        self.assertFalse(res.ok)
        self.assertTrue(any("not public" in p and STEAM_B in p for p in res.problems))

    def test_checker_missing_pair_fails(self):
        fake = FakeSteam(
            summaries=_steam_public(STEAM_A, STEAM_B, STEAM_C),
            friends={STEAM_A: {STEAM_B},           # A missing C
                     STEAM_B: {STEAM_A, STEAM_C},
                     STEAM_C: {STEAM_A, STEAM_B}})
        res = srv.check_steam_friend_graph_sync(fake, [STEAM_A, STEAM_B, STEAM_C])
        self.assertFalse(res.ok)
        self.assertTrue(any("missing" in p and STEAM_A in p and STEAM_C in p
                            for p in res.problems))

    def test_checker_unreadable_friend_list_fails(self):
        fake = FakeSteam(summaries=_steam_public(STEAM_A, STEAM_B),
                         friends={STEAM_A: {STEAM_B}},
                         fail_friends_for={STEAM_B})
        res = srv.check_steam_friend_graph_sync(fake, [STEAM_A, STEAM_B])
        self.assertFalse(res.ok)
        self.assertTrue(any("friends list unreadable" in p and STEAM_B in p
                            for p in res.problems))

    def test_checker_requires_api_key_and_two_accounts(self):
        no_key = FakeSteam(api_key="")
        res = srv.check_steam_friend_graph_sync(no_key, [STEAM_A, STEAM_B])
        self.assertFalse(res.ok)
        self.assertTrue(any("STEAM_API_KEY" in p for p in res.problems))
        one = FakeSteam(summaries=_steam_public(STEAM_A), friends={STEAM_A: set()})
        res = srv.check_steam_friend_graph_sync(one, [STEAM_A])
        self.assertFalse(res.ok)
        self.assertTrue(any("at least 2" in p for p in res.problems))

    def test_steam_api_http_and_key_scrubbed_from_errors(self):
        import urllib.parse as up

        records = []

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                records.append(self.path)
                parsed = up.urlparse(self.path)
                qs = up.parse_qs(parsed.query)
                if parsed.path.startswith("/ISteamUser/ResolveVanityURL"):
                    payload = {"response": {"success": 1, "steamid": STEAM_A}}
                    code = 200
                elif parsed.path.startswith("/ISteamUser/GetPlayerSummaries"):
                    ids = qs["steamids"][0].split(",")
                    payload = {"response": {"players": [
                        {"steamid": i, "communityvisibilitystate": 3,
                         "personaname": "P"} for i in ids]}}
                    code = 200
                elif parsed.path.startswith("/ISteamUser/GetFriendList"):
                    sid = qs["steamid"][0]
                    if sid == STEAM_C:
                        self.send_response(403)
                        body = f"forbidden {self.path}".encode()
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    fam = {STEAM_A: [STEAM_B], STEAM_B: [STEAM_A]}
                    payload = {"friendslist": {"friends": [
                        {"steamid": x, "relationship": "friend"}
                        for x in fam.get(sid, [])]}}
                    code = 200
                else:
                    payload, code = {}, 404
                body = json.dumps(payload).encode()
                self.send_response(code)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        httpd = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            port = httpd.server_address[1]
            client = srv.SteamAPI("test-key-secret", api_base=f"http://127.0.0.1:{port}")
            self.assertEqual(client.resolve_vanity_url("bob"), STEAM_A)
            summaries = client.get_player_summaries([STEAM_A, STEAM_B])
            self.assertEqual(set(summaries), {STEAM_A, STEAM_B})
            self.assertEqual(client.get_friend_ids(STEAM_A), {STEAM_B})
            with self.assertRaises(srv.SteamError) as ctx:
                client.get_friend_ids(STEAM_C)
            self.assertNotIn("test-key-secret", str(ctx.exception))
            self.assertTrue(any("key=test-key-secret" in r for r in records))
        finally:
            httpd.shutdown()
            httpd.server_close()

    def test_config_from_env_steam_fields(self):
        keys = ["TELEGRAM_BOT_TOKEN", "TELEGRAM_ALLOWED_USER_ID", "STEAM_API_KEY",
                "STEAM_FRIEND_CHECK_IDS", "STEAM_FRIEND_CHECK_TTL_SEC"]
        saved = {k: os.environ.get(k) for k in keys}
        try:
            os.environ["TELEGRAM_BOT_TOKEN"] = "t"
            os.environ["TELEGRAM_ALLOWED_USER_ID"] = "111"
            os.environ["STEAM_API_KEY"] = "sekrit"
            os.environ["STEAM_FRIEND_CHECK_IDS"] = \
                f"{STEAM_A}, https://steamcommunity.com/id/bob {STEAM_C}"
            os.environ["STEAM_FRIEND_CHECK_TTL_SEC"] = "5"
            cfg = srv.Config.from_env()
            self.assertEqual(cfg.steam_api_key, "sekrit")
            self.assertEqual(cfg.steam_friend_check_ids,
                             (STEAM_A, "https://steamcommunity.com/id/bob", STEAM_C))
            self.assertEqual(cfg.steam_friend_check_ttl_sec, 5.0)
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    # -- Broker gate -------------------------------------------------------
    def _steam_cfg(self, **kw):
        base = dict(steam_friend_check_ids=(STEAM_A, STEAM_B), steam_api_key="k",
                    steam_friend_check_ttl_sec=300.0)
        base.update(kw)
        return make_cfg(**base)

    async def test_gate_passes_and_caches(self):
        calls = []

        def checker():
            calls.append(1)
            return srv.SteamFriendCheckResult(
                ok=True, account_ids=(STEAM_A, STEAM_B),
                friend_counts={STEAM_A: 1, STEAM_B: 1})

        rec = Recorder()
        b = srv.Broker(self._steam_cfg(), rec, steam_checker=checker)
        res = await b.send_message("hi")
        self.assertEqual(res["steam_friend_check"], "passed")
        self.assertEqual(len(rec.sent), 1)
        await b.send_message("hi2")
        self.assertEqual(len(calls), 1)  # cached within TTL
        self.assertEqual(len(rec.sent), 2)
        st = b.status_dict()["steam_friend_check"]
        self.assertTrue(st["enabled"])
        self.assertEqual(st["accounts"], [STEAM_A, STEAM_B])
        self.assertTrue(st["last_result"]["ok"])

    async def test_gate_blocks_send_message_file_and_ask(self):
        def checker():
            return srv.SteamFriendCheckResult(ok=False, problems=[
                f"profile/friends not public (communityvisibilitystate=1): {STEAM_B}",
                f"{STEAM_A} missing {STEAM_B} as a friend"])

        rec = Recorder()
        sent_files = []

        async def fs(chat_id, path, caption=None, parse_mode=None):
            sent_files.append(chat_id)
            return {"message_id": 1}

        b = srv.Broker(self._steam_cfg(), rec, file_sender=fs, steam_checker=checker)
        with self.assertRaises(srv.BrokerError) as ctx:
            await b.send_message("hi")
        self.assertIn("steam friend pre-send check failed", str(ctx.exception))
        self.assertIn("not public", str(ctx.exception))
        self.assertEqual(rec.sent, [])
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "f.txt"
            p.write_text("x", encoding="utf-8")
            with self.assertRaises(srv.BrokerError):
                await b.send_file(p)
        self.assertEqual(sent_files, [])
        with self.assertRaises(srv.BrokerError):
            await b.ask_user("question?")
        self.assertIsNone(b.pending)
        self.assertEqual(rec.sent, [])

    async def test_gate_disabled_by_default_never_calls_checker(self):
        def checker():
            raise AssertionError("checker must not run when gate is off")

        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, steam_checker=checker)
        res = await b.send_message("hi")
        self.assertEqual(res["steam_friend_check"], "disabled")
        self.assertEqual(len(rec.sent), 1)
        self.assertFalse(b.status_dict()["steam_friend_check"]["enabled"])

    async def test_gate_enabled_without_checker_or_erroring_checker_blocks(self):
        rec = Recorder()
        b = srv.Broker(self._steam_cfg(), rec)
        with self.assertRaises(srv.BrokerError) as ctx:
            await b.send_message("hi")
        self.assertIn("no Steam checker is wired", str(ctx.exception))
        self.assertEqual(rec.sent, [])

        def boom():
            raise RuntimeError("steam exploded")

        b2 = srv.Broker(self._steam_cfg(), rec, steam_checker=boom)
        with self.assertRaises(srv.BrokerError) as ctx2:
            await b2.send_message("hi")
        self.assertIn("errored", str(ctx2.exception))
        self.assertEqual(rec.sent, [])


class TestBrokerAsync(unittest.IsolatedAsyncioTestCase):
    async def test_ask_resolves_on_dm_reply_default_dm(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec)
        task = asyncio.create_task(b.ask_user("deploy now?"))
        await asyncio.sleep(0.05)
        self.assertEqual(rec.sent[0][0], DM)
        self.assertIn("deploy now?", rec.sent[0][1])
        tag = await b.handle_inbound(inbound("yes, go"))
        self.assertEqual(tag, "answered-pending")
        res = await asyncio.wait_for(task, 2)
        self.assertEqual(res["answer"], "yes, go")
        self.assertEqual(res["target"], "dm")
        self.assertIsNone(b.pending)

    async def test_group_message_does_not_answer_dm_question(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec)
        task = asyncio.create_task(b.ask_user("dm question"))
        await asyncio.sleep(0.05)
        tag = await b.handle_inbound(inbound("ping from group", chat_id=GROUP, chat_type="supergroup"))
        self.assertEqual(tag, "queued")
        await b.handle_inbound(inbound("the real answer"))
        res = await asyncio.wait_for(task, 2)
        self.assertEqual(res["answer"], "the real answer")
        self.assertEqual([m["text"] for m in b.drain_inbox()], ["ping from group"])

    async def test_second_pending_ask_rejected(self):
        b = srv.Broker(make_cfg(), Recorder())
        task = asyncio.create_task(b.ask_user("first"))
        await asyncio.sleep(0.05)
        with self.assertRaises(srv.BrokerError):
            await b.ask_user("second")
        await b.handle_inbound(inbound("answer"))
        await asyncio.wait_for(task, 2)

    async def test_cancel_command_cancels_pending(self):
        b = srv.Broker(make_cfg(), Recorder())
        task = asyncio.create_task(b.ask_user("q?"))
        await asyncio.sleep(0.05)
        tag = await b.handle_inbound(inbound("/cancel"))
        self.assertEqual(tag, "cancelled-pending")
        with self.assertRaises(srv.BrokerError):
            await asyncio.wait_for(task, 2)

    async def test_ask_timeout_clears_pending_then_reply_queued(self):
        b = srv.Broker(make_cfg(), Recorder())
        with self.assertRaises(srv.BrokerError):
            await b.ask_user("q?", timeout_sec=0.2)
        self.assertIsNone(b.pending)
        tag = await b.handle_inbound(inbound("too late"))
        self.assertEqual(tag, "queued")

    async def test_wrong_user_never_answers_nor_queues(self):
        b = srv.Broker(make_cfg(), Recorder())
        tag = await b.handle_inbound(inbound("fake", user_id=222))
        self.assertEqual(tag, "ignored-wrong-user")
        self.assertEqual(b.drain_inbox(), [])

    async def test_group_extra_broker_and_status_redaction(self):
        cfg = make_cfg(group_allowed_user_ids=(829192684,))
        fake = FakeDeliverer(ok=True)
        rec = Recorder()
        b = srv.Broker(cfg, rec, fake)
        b.attach_session("ses_aaaaaaaaaaaa1")
        # group extra's ping is delivered to the session in the group
        tag = await b.handle_inbound(inbound(
            "group hello", user_id=829192684, chat_id=GROUP, chat_type="supergroup"))
        self.assertEqual(tag, "delivered-to-session")
        # same user in DM is ignored at broker level too
        tag = await b.handle_inbound(inbound("dm hello", user_id=829192684))
        self.assertEqual(tag, "ignored-wrong-user")
        # /status from group must not leak a pending DM question's text
        task = asyncio.create_task(b.ask_user("secret dm question", target="dm",
                                              from_session="ses_aaaaaaaaaaaa1"))
        await asyncio.sleep(0.05)
        rec.sent.clear()
        await b.handle_inbound(inbound(
            "/status", user_id=829192684, chat_id=GROUP, chat_type="supergroup"))
        status_reply = rec.sent[-1][1]
        self.assertIn("pending question", status_reply)
        self.assertNotIn("secret dm question", status_reply)
        await b.handle_inbound(inbound("the answer"))
        await asyncio.wait_for(task, 2)

    async def test_send_message_defaults_to_dm(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec)
        await b.send_message("build finished")
        self.assertEqual(rec.sent[0][0], DM)
        await b.send_message("in group", target="group")
        self.assertEqual(rec.sent[1][0], GROUP)

    async def test_send_file_to_group_records_session(self):
        sent_files = []

        async def fake_file_sender(chat_id, path, caption=None, parse_mode=None):
            sent_files.append((chat_id, str(path), caption, parse_mode))
            return {"message_id": 777}

        b = srv.Broker(make_cfg(), Recorder(), FakeDeliverer(), file_sender=fake_file_sender)
        b._api_sessions = [{"session_id": "ses_aaaaaaaaaaaa1", "title": "Secret Title"}]
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "hello.zip"
            p.write_bytes(b"PKfake")
            res = await b.send_file(
                p, target="group",
                caption="[Оскар](tg://user?id=829192684) take this",
                from_session="ses_aaaaaaaaaaaa1")
        self.assertEqual(res["chat_id"], GROUP)
        self.assertEqual(res["message_ids"], [777])
        self.assertEqual(sent_files[0][0], GROUP)
        self.assertEqual(sent_files[0][3], "HTML")
        # group caption hides session identity/title; tg:// mention is a real ping
        self.assertTrue(sent_files[0][2].startswith("<b>[OpenCode]</b>\n \n"))
        self.assertIn('<a href="tg://user?id=829192684">Оскар</a>', sent_files[0][2])
        self.assertNotIn("Secret Title", sent_files[0][2])
        self.assertEqual(b.sent_message_sessions[777], "ses_aaaaaaaaaaaa1")

    async def test_send_file_missing_and_unwired(self):
        b = srv.Broker(make_cfg(), Recorder(), FakeDeliverer())
        with self.assertRaises(srv.BrokerError):
            await b.send_file("/nonexistent/nope.zip")
        async def fs(chat_id, path, caption=None, parse_mode=None):
            return {"message_id": 1}
        b2 = srv.Broker(make_cfg(), Recorder(), FakeDeliverer(), file_sender=fs)
        with self.assertRaises(srv.BrokerError):
            await b2.send_file("/nonexistent/nope.zip")

    async def test_send_reaction_records_and_unwired(self):
        calls = []

        async def fake_reaction_sender(chat_id, message_id, emoji=None):
            calls.append((chat_id, message_id, emoji))
            return {"message_id": message_id}

        b = srv.Broker(make_cfg(), Recorder(), FakeDeliverer(),
                       reaction_sender=fake_reaction_sender)
        res = await b.send_reaction("❤️", 4242, target="group",
                                    from_session="ses_aaaaaaaaaaaa1")
        self.assertEqual(res["chat_id"], GROUP)
        self.assertEqual(res["message_id"], 4242)
        self.assertEqual(res["emoji"], "❤️")
        self.assertEqual(calls, [(GROUP, 4242, "❤️")])
        # empty emoji removes the bot's reaction (passes None through)
        await b.send_reaction(None, 4242, target="group")
        self.assertEqual(calls[-1], (GROUP, 4242, None))
        # unwired broker + bad ids fail cleanly
        b2 = srv.Broker(make_cfg(), Recorder(), FakeDeliverer())
        with self.assertRaises(srv.BrokerError):
            await b2.send_reaction("❤️", 4242)
        with self.assertRaises(srv.BrokerError):
            await b.send_reaction("❤️", 0)
        with self.assertRaises(srv.BrokerError):
            await b.send_reaction("❤️", "nope")

    async def test_send_file_large_local_vs_cloud(self):
        sent = []

        async def fs(chat_id, path, caption=None, parse_mode=None):
            sent.append((chat_id, path))
            return {"message_id": 9}

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "big.bin"
            with open(p, "wb") as fh:
                fh.truncate(51 * 1024 * 1024)
            # cloud base: 51MB exceeds the 50MB Bot API upload limit
            b_cloud = srv.Broker(make_cfg(), Recorder(), FakeDeliverer(),
                                 file_sender=fs)
            with self.assertRaises(srv.BrokerError):
                await b_cloud.send_file(p, target="group")
            # loopback (local Bot API) base: raised to 2000MB, passes the gate
            b_local = srv.Broker(make_cfg(api_base="http://127.0.0.1:8081"),
                                 Recorder(), FakeDeliverer(), file_sender=fs)
            res = await b_local.send_file(p, target="group")
            self.assertEqual(res["size"], 51 * 1024 * 1024)
            self.assertEqual(len(sent), 1)

    async def test_auto_target_answers_in_origin_chat(self):
        rec = Recorder()
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), rec, fake)
        b.attach_session("ses_aaaaaaaaaaaa1")
        # group ping arrives -> context for A becomes group
        await b.handle_inbound(inbound("ping from group", chat_id=GROUP, chat_type="supergroup"))
        await b.send_message("answer in group", from_session="ses_aaaaaaaaaaaa1")
        self.assertEqual(rec.sent[-1][0], GROUP)
        # explicit target overrides context
        await b.send_message("forced dm", target="dm", from_session="ses_aaaaaaaaaaaa1")
        self.assertEqual(rec.sent[-1][0], DM)
        # another session without context still defaults DM (no cross-spam)
        await b.send_message("from B", from_session="ses_bbbbbbbbbbbb2")
        self.assertEqual(rec.sent[-1][0], DM)
        # DM inbound switches A's context back to DM
        await b.handle_inbound(inbound("back in dm"))
        await b.send_message("dm again", from_session="ses_aaaaaaaaaaaa1")
        self.assertEqual(rec.sent[-1][0], DM)
        self.assertEqual(b.status_dict()["chat_context"]["ses_aaaaaaaaaaaa1"]["target"], "dm")

    async def test_auto_target_context_expires(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, FakeDeliverer(ok=True))
        b.attach_session("ses_aaaaaaaaaaaa1")
        await b.handle_inbound(inbound("group ping", chat_id=GROUP, chat_type="supergroup"))
        chat_id, kind, _ts = b.chat_context["ses_aaaaaaaaaaaa1"]
        b.chat_context["ses_aaaaaaaaaaaa1"] = (
            chat_id, kind, time.time() - srv.CHAT_CONTEXT_TTL_SEC - 1)
        await b.send_message("expired context", from_session="ses_aaaaaaaaaaaa1")
        self.assertEqual(rec.sent[-1][0], DM)

    async def test_ask_auto_targets_origin_group(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, FakeDeliverer(ok=True))
        b.attach_session("ses_aaaaaaaaaaaa1")
        await b.handle_inbound(inbound("group ping", chat_id=GROUP, chat_type="supergroup"))
        task = asyncio.create_task(b.ask_user("group question?", from_session="ses_aaaaaaaaaaaa1"))
        await asyncio.sleep(0.05)
        self.assertEqual(rec.sent[-1][0], GROUP)
        # a DM text does NOT answer the group question; a group reply does
        await b.handle_inbound(inbound("wrong chat answer"))
        self.assertFalse(task.done())
        await b.handle_inbound(inbound("group answer", chat_id=GROUP, chat_type="supergroup"))
        res = await asyncio.wait_for(task, 2)
        self.assertEqual(res["answer"], "group answer")

    async def test_typing_follows_chat_context(self):
        typed = []

        async def typing_sender(chat_id):
            typed.append(chat_id)
            return {}

        fake = FakeDeliverer(ok=True, running={"ses_aaaaaaaaaaaa1"})
        b = srv.Broker(make_cfg(), Recorder(), fake, typing_sender=typing_sender)
        b.attach_session("ses_aaaaaaaaaaaa1")
        await b.handle_inbound(inbound("group ping", chat_id=GROUP, chat_type="supergroup"))
        self.assertTrue(await b._typing_tick())
        self.assertEqual(typed, [GROUP])

    async def test_wait_for_message_timeout_and_arrival(self):
        b = srv.Broker(make_cfg(), Recorder())
        self.assertIsNone(await b.wait_for_message(timeout_sec=0.15))
        task = asyncio.create_task(b.wait_for_message(timeout_sec=2))
        await asyncio.sleep(0.05)
        await b.handle_inbound(inbound("later"))
        msg = await task
        self.assertEqual(msg["text"], "later")

    async def test_status_command_replies_not_queued(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec)
        tag = await b.handle_inbound(inbound("/status"))
        self.assertEqual(tag, "status-replied")
        self.assertEqual(b.drain_inbox(), [])
        self.assertIn("no pending question", rec.sent[-1][1])


class TestPinAndLock(unittest.TestCase):
    def test_session_pin(self):
        pin = srv.SessionPin(True)
        self.assertTrue(pin.check("ses_a"))
        self.assertTrue(pin.check("ses_a"))
        self.assertTrue(pin.check(None))  # no-session calls pass
        self.assertFalse(pin.check("ses_b"))
        self.assertTrue(srv.SessionPin(False).check("ses_b"))

    def test_singleton_lock_blocks_second(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "lock"
            first = srv.SingletonLock(path)
            first.acquire()
            try:
                second = srv.SingletonLock(path)
                with self.assertRaises(SystemExit):
                    second.acquire()
            finally:
                first.release()


class FakeDeliverer:
    def __init__(self, ok=True, api_sessions=None, running=None, bg_ok=True):
        self.ok = ok  # bool, or list of bools consumed in order
        self.calls = []
        self.bg_calls = []
        self.bg_ok = bg_ok
        self.api_sessions = api_sessions or []
        self.running = running or set()

    async def __call__(self, session_id, msg):
        self.calls.append((session_id, msg))
        if isinstance(self.ok, list):
            return self.ok.pop(0) if self.ok else True
        return self.ok

    async def background(self, session_id):
        self.bg_calls.append(session_id)
        return self.bg_ok

    async def list_sessions(self):
        return self.api_sessions

    async def active_sessions(self):
        return set(self.running)


class TestSessionDelivery(unittest.IsolatedAsyncioTestCase):
    async def test_no_typing_without_input_even_if_running(self):
        typed = []

        async def typing_sender(chat_id):
            typed.append(chat_id)
            return {}

        fake = FakeDeliverer(ok=True, running={"ses_aaaaaaaaaaaa1"})
        b = srv.Broker(make_cfg(), Recorder(), fake, typing_sender=typing_sender)
        b.attach_session("ses_aaaaaaaaaaaa1")
        # session merely running (proactive work) must NOT show typing
        self.assertFalse(await b._typing_tick())
        self.assertEqual(typed, [])

    async def test_typing_after_input_until_outbound_answer(self):
        typed = []

        async def typing_sender(chat_id):
            typed.append(chat_id)
            return {}

        fake = FakeDeliverer(ok=True, running={"ses_aaaaaaaaaaaa1"})
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, fake, typing_sender=typing_sender)
        b.attach_session("ses_aaaaaaaaaaaa1")
        await b.handle_inbound(inbound("a question"))
        self.assertIn(DM, b._typing_active)
        self.assertTrue(await b._typing_tick())
        self.assertEqual(typed, [DM])
        # agent answers in that chat -> typing window ends
        await b.send_message("the answer", from_session="ses_aaaaaaaaaaaa1")
        self.assertNotIn(DM, b._typing_active)
        self.assertFalse(await b._typing_tick())
        self.assertEqual(typed, [DM])

    async def test_typing_stops_when_session_goes_idle(self):
        typed = []

        async def typing_sender(chat_id):
            typed.append(chat_id)
            return {}

        fake = FakeDeliverer(ok=True, running={"ses_aaaaaaaaaaaa1"})
        b = srv.Broker(make_cfg(), Recorder(), fake, typing_sender=typing_sender)
        b.attach_session("ses_aaaaaaaaaaaa1")
        await b.handle_inbound(inbound("hello"))
        self.assertTrue(await b._typing_tick())
        fake.running.clear()  # turn finished (answered in-session)
        self.assertFalse(await b._typing_tick())
        self.assertEqual(b._typing_active, {})

    async def test_typing_after_pending_answer_input(self):
        typed = []

        async def typing_sender(chat_id):
            typed.append(chat_id)
            return {}

        fake = FakeDeliverer(ok=True, running={"ses_aaaaaaaaaaaa1"})
        b = srv.Broker(make_cfg(), Recorder(), fake, typing_sender=typing_sender)
        b.attach_session("ses_aaaaaaaaaaaa1")
        task = asyncio.create_task(b.ask_user("q?", from_session="ses_aaaaaaaaaaaa1"))
        await asyncio.sleep(0.05)
        self.assertFalse(await b._typing_tick())  # no input yet; agent waits on user
        await b.handle_inbound(inbound("answer"))
        await asyncio.wait_for(task, 2)
        self.assertTrue(await b._typing_tick())  # input landed -> typing until next outbound to DM
        self.assertEqual(typed, [DM])

    async def test_typing_disabled_config(self):
        typed = []

        async def typing_sender(chat_id):
            typed.append(chat_id)
            return {}

        fake = FakeDeliverer(ok=True, running={"ses_aaaaaaaaaaaa1"})
        b = srv.Broker(make_cfg(typing_enabled=False), Recorder(), fake,
                       typing_sender=typing_sender)
        b.attach_session("ses_aaaaaaaaaaaa1")
        await b.handle_inbound(inbound("hello"))
        self.assertFalse(await b._typing_tick())
        self.assertEqual(typed, [])

    async def test_background_on_failed_delivery_then_retry_succeeds(self):
        fake = FakeDeliverer(ok=[False, True])
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_busyjob12345")
        tag = await b.handle_inbound(inbound("interrupt please"))
        self.assertEqual(tag, "delivered-to-session")
        self.assertEqual(fake.bg_calls, ["ses_busyjob12345"])
        self.assertEqual(len(fake.calls), 2)
        self.assertTrue(fake.calls[0][1].background_requested)

    async def test_background_first_when_session_running_even_if_deliver_ok(self):
        # steer admission can succeed while a foreground job still blocks
        # the step; backgrounding must happen first regardless
        fake = FakeDeliverer(ok=True, running={"ses_busyjob12345"})
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_busyjob12345")
        tag = await b.handle_inbound(inbound("question during job"))
        self.assertEqual(tag, "delivered-to-session")
        self.assertEqual(fake.bg_calls, ["ses_busyjob12345"])
        self.assertEqual(len(fake.calls), 1)

    async def test_background_only_once_per_message(self):
        fake = FakeDeliverer(ok=[False, False, True])
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_busyjob12345")
        tag = await b.handle_inbound(inbound("first attempt fails twice"))
        self.assertEqual(tag, "queued")
        self.assertEqual(len(fake.bg_calls), 1)
        delivered = await b._retry_deliveries()
        self.assertEqual(delivered, 1)
        self.assertEqual(len(fake.bg_calls), 1)  # retry must not background again
        self.assertEqual(b.drain_inbox(), [])

    async def test_background_suppressed_while_ask_pending(self):
        fake = FakeDeliverer(ok=[False, True], running={"ses_aaaaaaaaaaaa1"})
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_aaaaaaaaaaaa1")
        task = asyncio.create_task(b.ask_user("pending q?", from_session="ses_aaaaaaaaaaaa1"))
        await asyncio.sleep(0.05)
        # group ping falls through to delivery while the DM ask is pending;
        # first delivery attempt fails, but backgrounding must be suppressed
        tag = await b.handle_inbound(
            inbound("group ping during ask", chat_id=GROUP, chat_type="supergroup"))
        self.assertEqual(tag, "queued")
        self.assertEqual(fake.bg_calls, [])
        self.assertEqual(len(fake.calls), 1)
        await b.handle_inbound(inbound("answer to pending"))
        await asyncio.wait_for(task, 2)
        # after pending resolves, retry delivers; session no longer busy
        # in this fake, so still no backgrounding needed/allowed to fire
        fake.running.clear()
        self.assertEqual(await b._retry_deliveries(), 1)
        self.assertEqual(fake.bg_calls, [])

    async def test_background_disabled_config(self):
        fake = FakeDeliverer(ok=False)
        b = srv.Broker(make_cfg(background_on_message=False), Recorder(), fake)
        b.attach_session("ses_busyjob12345")
        tag = await b.handle_inbound(inbound("no bg allowed"))
        self.assertEqual(tag, "queued")
        self.assertEqual(fake.bg_calls, [])

    async def test_payload_includes_quote_and_downloaded_path(self):
        d = srv.SessionDeliverer(cli="/nonexistent-opencode-cli")
        msg = srv.Inbound(
            text="what is this?", chat_id=GROUP, chat_type="supergroup",
            user_id=USER, message_id=20, at=time.time(), is_ping=True,
            author_username="whyyyyyyy6", author_name="Portal", is_owner=True,
            reply_to_message_id=15, reply_from="@alice",
            reply_text="the original question",
            reply_media=srv.MediaRef(kind="photo", file_id="phq",
                                     local_path="/tmp/opencode/telegram-mcp/20-quoted15-photo.jpg"),
            media=srv.MediaRef(kind="document", file_id="doc1", file_name="a.txt",
                               mime_type="text/plain",
                               local_path="/tmp/opencode/telegram-mcp/20-a.txt"),
        )
        text = d._payload(msg)["text"]
        self.assertTrue(text.startswith(
            "[Telegram group ping] from @whyyyyyyy6 (id=111, OWNER — the real user): what is this?"))
        self.assertIn("Quoted message from @alice (id=15): the original question", text)
        self.assertIn("/tmp/opencode/telegram-mcp/20-quoted15-photo.jpg", text)
        self.assertIn("/tmp/opencode/telegram-mcp/20-a.txt", text)
        self.assertIn("read this path with your read tool", text)

    async def test_pending_answer_includes_file_path(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, FakeDeliverer())
        task = asyncio.create_task(b.ask_user("send the file"))
        await asyncio.sleep(0.05)
        msg = srv.Inbound(
            text="here it is", chat_id=DM, chat_type="private", user_id=USER,
            message_id=33, at=time.time(), is_ping=True,
            media=srv.MediaRef(kind="document", file_id="doc9", file_name="x.pdf",
                               local_path="/tmp/opencode/telegram-mcp/33-x.pdf"))
        await b.handle_inbound(msg)
        res = await asyncio.wait_for(task, 2)
        self.assertIn("/tmp/opencode/telegram-mcp/33-x.pdf", res["answer"])

    async def test_poller_never_downloads_llm_decides_via_download_media(self):
        stub = StubTelegram()
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), stub.handler())
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as td:
                td = Path(td)
                cfg = make_cfg(download_dir=td / "dl", state_file=td / "state.json",
                               lock_file=td / "lock")
                api = srv.TelegramAPI("tok", f"http://127.0.0.1:{httpd.server_address[1]}")
                fake = FakeDeliverer(ok=True)
                b = srv.Broker(cfg, Recorder(), fake)
                poller = srv.Poller(cfg, api, b)

                async def dl(ref, key):
                    poller._download_one_sync(ref, key)
                    return ref
                b._media_downloader = dl
                b.attach_session("ses_aaaaaaaaaaaa1")

                # even an explicit review ask must NOT make the poller download:
                # the LLM decides and calls download_media itself
                msg = srv.Inbound(text="а шо тут написано? на пікчі", chat_id=DM,
                                  chat_type="private", user_id=USER,
                                  message_id=41, at=time.time(), is_ping=True,
                                  media=srv.MediaRef(kind="photo", file_id="ph-skip"))
                poller._mark_media_not_downloaded(msg)
                self.assertIsNone(msg.media.local_path)
                self.assertTrue(msg.media.download_skipped)
                self.assertFalse(any(m == "getFile" for m, _p in stub.payloads))

                await b.handle_inbound(msg)
                self.assertFalse(any(m == "getFile" for m, _p in stub.payloads))

                res = await b.download_media(file_id="ph-skip", kind="photo", message_id=41)
                self.assertTrue(Path(res["path"]).exists())
                self.assertEqual(Path(res["path"]).read_bytes(), b"\xff\xd8fake-jpeg-bytes")
                self.assertTrue(any(m == "getFile" for m, _p in stub.payloads))
        finally:
            httpd.shutdown()

    async def test_delivered_to_session_not_queued(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_test123")
        tag = await b.handle_inbound(inbound("hello agent"))
        self.assertEqual(tag, "delivered-to-session")
        self.assertEqual(b.drain_inbox(), [])
        self.assertEqual(fake.calls[0][0], "ses_test123")
        self.assertEqual(fake.calls[0][1].text, "hello agent")

    async def test_delivery_failure_falls_back_to_inbox(self):
        fake = FakeDeliverer(ok=False)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_test123")
        tag = await b.handle_inbound(inbound("fallback please"))
        self.assertEqual(tag, "queued")
        self.assertEqual([m["text"] for m in b.drain_inbox()], ["fallback please"])

    async def test_no_session_attached_no_delivery_attempt(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        tag = await b.handle_inbound(inbound("who are you talking to"))
        self.assertEqual(tag, "queued")
        self.assertEqual(fake.calls, [])

    async def test_waiter_present_skips_delivery(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_test123")
        task = asyncio.create_task(b.wait_for_message(timeout_sec=2))
        await asyncio.sleep(0.05)
        await b.handle_inbound(inbound("for the waiter"))
        self.assertEqual(fake.calls, [])
        msg = await asyncio.wait_for(task, 2)
        self.assertEqual(msg["text"], "for the waiter")

    async def test_retry_delivers_after_attach(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        tag = await b.handle_inbound(inbound("queued before session existed"))
        self.assertEqual(tag, "queued")
        self.assertEqual(len(b.undelivered), 1)
        b.attach_session("ses_late")
        await asyncio.sleep(0.1)  # attach schedules a retry task
        self.assertEqual(len(fake.calls), 1)
        self.assertEqual(b.drain_inbox(), [])
        self.assertEqual(len(b.undelivered), 0)

    async def test_retry_succeeds_after_initial_failure(self):
        # immediate injection fails (session busy): with auto-background on,
        # the bridge backgrounds the foreground tool and the in-call retry
        # succeeds right away (no queueing needed)
        fake = FakeDeliverer(ok=[False, True])
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_busy")
        tag = await b.handle_inbound(inbound("while you were busy"))
        self.assertEqual(tag, "delivered-to-session")
        self.assertEqual(fake.bg_calls, ["ses_busy"])
        self.assertEqual(b.drain_inbox(), [])
        self.assertEqual(len(b.undelivered), 0)

    async def test_last_attached_is_default_delivery_target(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_aaaaaaaaaaaa1")
        b.attach_session("ses_bbbbbbbbbbbb2")
        await b.handle_inbound(inbound("who gets this"))
        self.assertEqual(fake.calls[0][0], "ses_bbbbbbbbbbbb2")

    async def test_sessions_command_sends_widget(self):
        api = [{"session_id": "ses_talos00000001", "title": "Talos armv8 port", "state": "running"}]
        fake = FakeDeliverer(ok=True, api_sessions=api)
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, fake)
        b.attach_session("ses_local0000001")
        tag = await b.handle_inbound(inbound("/sessions"))
        self.assertEqual(tag, "sessions-sent")
        chat_id, text, markup = rec.sent[-1]
        self.assertEqual(chat_id, DM)
        self.assertIn("ses_talos00000001", text)
        self.assertIn("Talos armv8 port", text)
        datas = [btn["callback_data"] for row in markup["inline_keyboard"] for btn in row]
        self.assertIn("session:ses_talos00000001", datas)
        self.assertIn("session:ses_local0000001", datas)
        self.assertIn("session-clear", datas)
        self.assertIn("sessions-refresh", datas)

    async def test_sessions_in_group_redirects_widget_to_dm(self):
        api = [{"session_id": "ses_talos00000001", "title": "Talos armv8 port", "state": "running"}]
        fake = FakeDeliverer(ok=True, api_sessions=api)
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, fake)
        b.attach_session("ses_local0000001")
        # (update_to_inbound strips the @mention before handle_inbound)
        tag = await b.handle_inbound(inbound(
            "/sessions", chat_id=GROUP, chat_type="supergroup"))
        self.assertEqual(tag, "sessions-sent-to-dm")
        by_chat = {c: (t, m) for c, t, m in rec.sent}
        # widget (with session details) only in DM...
        self.assertIn("ses_talos00000001", by_chat[DM][0])
        self.assertIsNotNone(by_chat[DM][1])
        # ...group gets only a generic note, no session ids/titles/buttons
        self.assertNotIn("ses_talos00000001", by_chat[GROUP][0])
        self.assertNotIn("Talos armv8 port", by_chat[GROUP][0])
        self.assertIsNone(by_chat[GROUP][1])

    async def test_group_outbound_prefix_hides_session_identity(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, FakeDeliverer())
        b._api_sessions = [{"session_id": "ses_aaaaaaaaaaaa1", "title": "Secret Title"}]
        await b.send_message("hello group", target="group", from_session="ses_aaaaaaaaaaaa1")
        sent_text = rec.sent[-1][1]
        self.assertTrue(sent_text.startswith("<b>[OpenCode]</b>\n \nhello group"))
        self.assertNotIn("Secret Title", sent_text)
        self.assertNotIn("ses_aaaaaaaaaaaa1", sent_text)
        # DM still shows the full session prefix (owner-only chat)
        await b.send_message("hello dm", target="dm", from_session="ses_aaaaaaaaaaaa1")
        self.assertIn("Secret Title", rec.sent[-1][1])

    async def test_group_callback_redirected_no_pin_no_edit(self):
        answers, edits = [], []

        async def answer(cid, txt):
            answers.append((cid, txt))

        async def edit(chat_id, mid, text, markup):
            edits.append((chat_id, mid))

        b = srv.Broker(make_cfg(), Recorder(), FakeDeliverer(), answer, edit)
        cb = srv.CallbackQuery(callback_id="cbg", user_id=USER, chat_id=GROUP,
                               chat_type="supergroup", message_id=7,
                               data="session:ses_aaaaaaaaaaaa1")
        tag = await b.handle_callback(cb)
        self.assertEqual(tag, "callback-group-redirected")
        self.assertIsNone(b.pinned_delivery_id)
        self.assertEqual(edits, [])
        self.assertIn("private", answers[0][1])

    async def test_callback_button_pins_delivery(self):
        fake = FakeDeliverer(ok=True)
        answers, edits = [], []

        async def answer(cid, txt):
            answers.append((cid, txt))

        async def edit(chat_id, mid, text, markup):
            edits.append((chat_id, mid, text, markup))

        b = srv.Broker(make_cfg(), Recorder(), fake, answer, edit)
        b.attach_session("ses_aaaaaaaaaaaa1")
        b.attach_session("ses_bbbbbbbbbbbb2")
        cb = srv.CallbackQuery(callback_id="cb1", user_id=USER, chat_id=DM,
                               chat_type="private", message_id=99,
                               data="session:ses_aaaaaaaaaaaa1")
        tag = await b.handle_callback(cb)
        self.assertEqual(tag, "callback-session-pinned")
        self.assertEqual(b.pinned_delivery_id, "ses_aaaaaaaaaaaa1")
        self.assertEqual(answers[0][0], "cb1")
        self.assertIn("Pinned", answers[0][1])
        self.assertEqual(edits[0][1], 99)
        labels = [btn["text"] for row in edits[0][3]["inline_keyboard"] for btn in row]
        self.assertTrue(any(l.startswith("✓") for l in labels))
        b.attach_session("ses_bbbbbbbbbbbb2")  # later activity must not steal it
        await b.handle_inbound(inbound("pinned delivery"))
        self.assertEqual(fake.calls[-1][0], "ses_aaaaaaaaaaaa1")
        self.assertEqual(b.status_dict()["delivery_target_session"], "ses_aaaaaaaaaaaa1")

    async def test_callback_clear_restores_last_attached(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_aaaaaaaaaaaa1")
        b.attach_session("ses_bbbbbbbbbbbb2")
        await b.handle_callback(srv.CallbackQuery(
            callback_id="c1", user_id=USER, chat_id=DM, chat_type="private",
            message_id=1, data="session:ses_aaaaaaaaaaaa1"))
        tag = await b.handle_callback(srv.CallbackQuery(
            callback_id="c2", user_id=USER, chat_id=DM, chat_type="private",
            message_id=1, data="session-clear"))
        self.assertEqual(tag, "callback-session-cleared")
        self.assertIsNone(b.pinned_delivery_id)
        await b.handle_inbound(inbound("after clear"))
        self.assertEqual(fake.calls[-1][0], "ses_bbbbbbbbbbbb2")

    async def test_list_and_target_are_plain_messages_now(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_aaaaaaaaaaaa1")
        for text in ("/list", "/target ses_aaaaaaaaaaaa1"):
            tag = await b.handle_inbound(inbound(text))
            self.assertEqual(tag, "delivered-to-session")
            self.assertEqual(fake.calls[-1][1].text, text)
        self.assertIsNone(b.pinned_delivery_id)

    def test_parse_callback_query_filters(self):
        cfg = make_cfg()

        def upd(user_id=USER, chat_id=DM, chat_type="private", data="session:ses_x"):
            return {"callback_query": {
                "id": "cb9", "from": {"id": user_id}, "data": data,
                "message": {"message_id": 5, "chat": {"id": chat_id, "type": chat_type}}}}

        parsed = srv.parse_callback_query(upd(), cfg)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed.data, "session:ses_x")
        self.assertIsNone(srv.parse_callback_query(upd(user_id=999), cfg))
        self.assertIsNone(srv.parse_callback_query(upd(chat_id=555), cfg))
        self.assertIsNone(srv.parse_callback_query(
            upd(chat_id=GROUP, chat_type="supergroup", ), make_cfg(allowed_chat_id=None)))
        self.assertIsNotNone(srv.parse_callback_query(
            upd(chat_id=GROUP, chat_type="supergroup"), cfg))

    async def test_env_pin_delivers_without_attach(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(delivery_session_id="ses_envpinned12345"), Recorder(), fake)
        tag = await b.handle_inbound(inbound("env pinned"))
        self.assertEqual(tag, "delivered-to-session")
        self.assertEqual(fake.calls[0][0], "ses_envpinned12345")

    async def test_send_message_prefix_and_reply_record(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, FakeDeliverer())
        b._api_sessions = [{"session_id": "ses_aaaaaaaaaaaa1", "title": "Talos armv8 port"}]
        res = await b.send_message("hello from A", from_session="ses_aaaaaaaaaaaa1")
        self.assertTrue(rec.sent[0][1].startswith(
            "<b>[OpenCode: Talos armv8 port]</b>\n \nhello from A"))
        self.assertEqual(rec.parse_modes[0], "HTML")
        self.assertEqual(res["from_session"], "ses_aaaaaaaaaaaa1")
        self.assertEqual(b.sent_message_sessions[res["message_ids"][0]], "ses_aaaaaaaaaaaa1")

    async def test_long_formatted_message_chunked_safely(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, FakeDeliverer())
        b._api_sessions = [{"session_id": "ses_aaaaaaaaaaaa1", "title": "Long A"}]
        text = "**bold** " + ("word " * 1500)
        res = await b.send_message(text, from_session="ses_aaaaaaaaaaaa1")
        self.assertGreater(len(rec.sent), 1)
        for _chat, chunk, _markup in rec.sent:
            self.assertLessEqual(len(chunk), 4096)
            self.assertEqual(chunk.count("<b>"), chunk.count("</b>"))
        self.assertEqual(rec.parse_modes, ["HTML"] * len(rec.sent))
        self.assertEqual(len(res["message_ids"]), len(rec.sent))

    def test_inbound_preserves_forwarded_formatting(self):
        upd = make_update("hi bold link")
        upd["message"]["entities"] = [
            {"type": "bold", "offset": 3, "length": 4},
            {"type": "text_link", "offset": 8, "length": 4, "url": "https://d.co"},
        ]
        m = srv.update_to_inbound(upd, make_cfg(), BOT_ID, BOT_NAME)
        self.assertEqual(m.text, "hi **bold** [link](https://d.co)")

    async def test_reply_routes_to_origin_session_over_pin(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_aaaaaaaaaaaa1")
        b.attach_session("ses_bbbbbbbbbbbb2")
        b.pinned_delivery_id = "ses_aaaaaaaaaaaa1"  # widget pin says A
        res = await b.send_message("hi from B", from_session="ses_bbbbbbbbbbbb2")
        mid = res["message_ids"][0]
        tag = await b.handle_inbound(inbound("reply to B", reply_to_message_id=mid))
        self.assertEqual(tag, "delivered-to-session")
        self.assertEqual(fake.calls[-1][0], "ses_bbbbbbbbbbbb2")

    async def test_reply_routes_per_message_without_changing_global_pin(self):
        # Global target changes ONLY via /sessions callback pin/unpin (or env
        # pin). A direct reply overrides delivery for that one message; the
        # pinned global target must be untouched afterwards.
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_aaaaaaaaaaaa1")
        b.attach_session("ses_bbbbbbbbbbbb2")
        b.pinned_delivery_id = "ses_aaaaaaaaaaaa1"  # as set by widget callback
        res_b = await b.send_message("from B", from_session="ses_bbbbbbbbbbbb2")
        tag = await b.handle_inbound(
            inbound("reply to B", reply_to_message_id=res_b["message_ids"][0]))
        self.assertEqual(tag, "delivered-to-session")
        self.assertEqual(fake.calls[-1][0], "ses_bbbbbbbbbbbb2")  # this message only
        self.assertEqual(b.pinned_delivery_id, "ses_aaaaaaaaaaaa1")  # global unchanged
        self.assertEqual(b._delivery_target(), "ses_aaaaaaaaaaaa1")
        # next plain (non-reply) message still goes to the pinned global target
        await b.handle_inbound(inbound("plain again"))
        self.assertEqual(fake.calls[-1][0], "ses_aaaaaaaaaaaa1")

    async def test_reply_to_other_session_does_not_answer_pending(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        task = asyncio.create_task(b.ask_user("question from A", from_session="ses_aaaaaaaaaaaa1"))
        await asyncio.sleep(0.05)
        res_b = await b.send_message("unrelated from B", from_session="ses_bbbbbbbbbbbb2")
        tag = await b.handle_inbound(
            inbound("for B, not A", reply_to_message_id=res_b["message_ids"][0]))
        self.assertEqual(tag, "delivered-to-session")
        self.assertEqual(fake.calls[-1][0], "ses_bbbbbbbbbbbb2")
        self.assertFalse(task.done())
        await b.handle_inbound(inbound("actual answer for A"))
        res = await asyncio.wait_for(task, 2)
        self.assertEqual(res["answer"], "actual answer for A")

    async def test_ask_prefix_and_question_recorded_for_reply(self):
        rec = Recorder()
        b = srv.Broker(make_cfg(), rec, FakeDeliverer())
        b._api_sessions = [{"session_id": "ses_aaaaaaaaaaaa1", "title": "Session A"}]
        task = asyncio.create_task(b.ask_user("q?", from_session="ses_aaaaaaaaaaaa1"))
        await asyncio.sleep(0.05)
        self.assertTrue(rec.sent[0][1].startswith(
            "<b>[OpenCode: Session A]</b>\n \nQuestion from the agent"))
        self.assertEqual(b.sent_message_sessions[1], "ses_aaaaaaaaaaaa1")
        await b.handle_inbound(inbound("ans", reply_to_message_id=1))
        res = await asyncio.wait_for(task, 2)
        self.assertEqual(res["answer"], "ans")

    def test_update_to_inbound_extracts_reply_id(self):
        upd = make_update("reply text", reply_bot=True)
        upd["message"]["reply_to_message"]["message_id"] = 777
        m = srv.update_to_inbound(upd, make_cfg(), BOT_ID, BOT_NAME)
        self.assertEqual(m.reply_to_message_id, 777)

    async def test_consumed_via_inbox_is_not_retried(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        await b.handle_inbound(inbound("read via inbox instead"))
        self.assertEqual([m["text"] for m in b.drain_inbox()], ["read via inbox instead"])
        self.assertEqual(len(b.undelivered), 0)
        b.attach_session("ses_late")
        await asyncio.sleep(0.1)
        self.assertEqual(fake.calls, [])

    async def test_remove_from_inbox_preserves_others(self):
        fake = FakeDeliverer(ok=False)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        a = inbound("first")
        c = inbound("second")
        await b.handle_inbound(a)
        await b.handle_inbound(c)
        self.assertTrue(b._remove_from_inbox(a))
        self.assertEqual([m["text"] for m in b.drain_inbox()], ["second"])

    async def test_pending_answer_is_not_delivered(self):
        fake = FakeDeliverer(ok=True)
        b = srv.Broker(make_cfg(), Recorder(), fake)
        b.attach_session("ses_test123")
        task = asyncio.create_task(b.ask_user("q?"))
        await asyncio.sleep(0.05)
        tag = await b.handle_inbound(inbound("the answer"))
        self.assertEqual(tag, "answered-pending")
        self.assertEqual(fake.calls, [])
        await asyncio.wait_for(task, 2)


class TestSessionDelivererCLI(unittest.IsolatedAsyncioTestCase):
    def _fake_cli(self, td):
        record = Path(td) / "argv.json"
        script = Path(td) / "fake-opencode"
        script.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, pathlib, sys\n"
            "pathlib.Path(os.environ['FAKE_RECORD']).write_text(json.dumps(sys.argv[1:]))\n"
            "print(json.dumps({'data': {'id': 'msg_x'}}))\n"
            "sys.exit(int(os.environ.get('FAKE_RC', '0')))\n"
        )
        script.chmod(0o755)
        return script, record

    async def test_cli_invocation_shape(self):
        with tempfile.TemporaryDirectory() as td:
            script, record = self._fake_cli(td)
            os.environ["FAKE_RECORD"] = str(record)
            os.environ.pop("FAKE_RC", None)
            try:
                # explicit missing service file -> HTTP unavailable -> CLI path
                d = srv.SessionDeliverer(str(script), service_file=Path(td) / "missing-service.json")
                ok = await d.deliver("ses_abc", srv.Inbound(
                    text="hi there", chat_id=DM, chat_type="private", user_id=USER,
                    message_id=7, at=time.time(), is_ping=True,
                    author_username="owneruser", is_owner=True))
                self.assertTrue(ok)
                argv = json.loads(record.read_text())
                self.assertEqual(argv[0], "api")
                self.assertEqual(argv[1], "post")
                self.assertEqual(argv[2], "/api/session/ses_abc/prompt")
                payload = json.loads(argv[argv.index("--data") + 1])
                self.assertTrue(payload["text"].startswith(
                    "[Telegram DM] from @owneruser (id=111, OWNER — the real user): hi there"))
                self.assertEqual(payload["delivery"], "steer")
                self.assertEqual(payload["metadata"]["message_id"], 7)
            finally:
                os.environ.pop("FAKE_RECORD", None)

    async def test_cli_failure_returns_false(self):
        with tempfile.TemporaryDirectory() as td:
            script, record = self._fake_cli(td)
            os.environ["FAKE_RECORD"] = str(record)
            os.environ["FAKE_RC"] = "1"
            try:
                d = srv.SessionDeliverer(str(script), service_file=Path(td) / "missing-service.json")
                ok = await d.deliver("ses_abc", inbound("hi"))
                self.assertFalse(ok)
            finally:
                os.environ.pop("FAKE_RECORD", None)
                os.environ.pop("FAKE_RC", None)


class TestSessionDelivererHTTP(unittest.IsolatedAsyncioTestCase):
    def _stub_service(self, status_holder):
        records = []

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length)
                records.append({
                    "path": self.path,
                    "authorization": self.headers.get("Authorization"),
                    "body": json.loads(body or b"{}"),
                })
                code = status_holder["code"]
                payload = b'{"data":{}}' if code == 200 else b'{"error":"conflict"}'
                self.send_response(code)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_GET(self):
                records.append({"method": "GET", "path": self.path,
                                "authorization": self.headers.get("Authorization"), "body": {}})
                if self.path == "/api/session/active":
                    payload = b'{"data":{"ses_a":{"type":"running"}}}'
                elif self.path == "/api/session/ses_a":
                    payload = b'{"data":{"id":"ses_a","title":"My Title"}}'
                else:
                    payload = b'{"data":{}}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        httpd = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        return httpd, records

    def _service_file(self, td, port):
        p = Path(td) / "service.json"
        p.write_text(json.dumps({"url": f"http://127.0.0.1:{port}", "password": "secretpw"}))
        return p

    async def test_http_delivery_shape_and_auth(self):
        import base64
        holder = {"code": 200}
        httpd, records = self._stub_service(holder)
        try:
            with tempfile.TemporaryDirectory() as td:
                svc = self._service_file(td, httpd.server_address[1])
                d = srv.SessionDeliverer(cli="/nonexistent-opencode-cli", service_file=svc)
                ok = await d.deliver("ses_xyz", inbound("via http"))
                self.assertTrue(ok)
                self.assertEqual(len(records), 1)
                self.assertEqual(records[0]["path"], "/api/session/ses_xyz/prompt")
                expected = "Basic " + base64.b64encode(b"opencode:secretpw").decode()
                self.assertEqual(records[0]["authorization"], expected)
                self.assertEqual(records[0]["body"]["delivery"], "steer")
                self.assertTrue(records[0]["body"]["text"].startswith(
                    "[Telegram DM] from @owneruser (id=111, OWNER — the real user): via http"))
                self.assertEqual(records[0]["body"]["metadata"]["source"], "telegram-mcp")
        finally:
            httpd.shutdown()

    async def test_broker_with_real_deliverer_delivers(self):
        # Regression: Broker calls deliverer(session, msg); a real
        # SessionDeliverer must be callable (test doubles masked this).
        holder = {"code": 200}
        httpd, records = self._stub_service(holder)
        try:
            with tempfile.TemporaryDirectory() as td:
                svc = self._service_file(td, httpd.server_address[1])
                real = srv.SessionDeliverer(cli="/nonexistent-opencode-cli", service_file=svc)
                b = srv.Broker(make_cfg(), Recorder(), real)
                b.attach_session("ses_real")
                tag = await b.handle_inbound(inbound("via real deliverer"))
                self.assertEqual(tag, "delivered-to-session")
                prompts = [r for r in records if r["path"].endswith("/prompt")]
                self.assertEqual(len(prompts), 1)
                self.assertEqual(prompts[0]["path"], "/api/session/ses_real/prompt")
                self.assertEqual(b.drain_inbox(), [])
        finally:
            httpd.shutdown()

    async def test_list_sessions_http(self):
        holder = {"code": 200}
        httpd, records = self._stub_service(holder)
        try:
            with tempfile.TemporaryDirectory() as td:
                svc = self._service_file(td, httpd.server_address[1])
                d = srv.SessionDeliverer(cli="/nonexistent-opencode-cli", service_file=svc)
                sessions = await d.list_sessions()
                self.assertEqual(sessions, [{"session_id": "ses_a", "title": "My Title", "state": "running"}])
                gets = [r["path"] for r in records if r.get("method") == "GET"]
                self.assertEqual(gets, ["/api/session/active", "/api/session/ses_a"])
        finally:
            httpd.shutdown()

    async def test_active_sessions_http(self):
        holder = {"code": 200}
        httpd, records = self._stub_service(holder)
        try:
            with tempfile.TemporaryDirectory() as td:
                svc = self._service_file(td, httpd.server_address[1])
                d = srv.SessionDeliverer(cli="/nonexistent-opencode-cli", service_file=svc)
                self.assertEqual(await d.active_sessions(), {"ses_a"})
        finally:
            httpd.shutdown()

    async def test_background_http_endpoint(self):
        holder = {"code": 204}
        httpd, records = self._stub_service(holder)
        try:
            with tempfile.TemporaryDirectory() as td:
                svc = self._service_file(td, httpd.server_address[1])
                d = srv.SessionDeliverer(cli="/nonexistent-opencode-cli", service_file=svc)
                self.assertTrue(await d.background("ses_xyz"))
                paths = [r["path"] for r in records if r.get("method") != "GET"]
                self.assertIn("/api/session/ses_xyz/background", paths)
        finally:
            httpd.shutdown()

    async def test_http_409_rejected_no_cli_fallback(self):
        holder = {"code": 409}
        httpd, records = self._stub_service(holder)
        try:
            with tempfile.TemporaryDirectory() as td:
                svc = self._service_file(td, httpd.server_address[1])
                d = srv.SessionDeliverer(cli="/nonexistent-opencode-cli", service_file=svc)
                ok = await d.deliver("ses_xyz", inbound("busy session"))
                self.assertFalse(ok)
                self.assertEqual(len(records), 1)
        finally:
            httpd.shutdown()


class TestFileDownload(unittest.TestCase):
    def test_poller_downloads_current_and_quoted_media(self):
        stub = StubTelegram()
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), stub.handler())
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as td:
                td = Path(td)
                cfg = make_cfg(download_dir=td / "dl",
                               state_file=td / "state.json", lock_file=td / "lock")
                api = srv.TelegramAPI("tok", f"http://127.0.0.1:{httpd.server_address[1]}")
                broker = srv.Broker(cfg, Recorder(), FakeDeliverer())
                poller = srv.Poller(cfg, api, broker)
                msg = srv.Inbound(
                    text="read both", chat_id=DM, chat_type="private", user_id=USER,
                    message_id=42, at=time.time(), is_ping=True,
                    media=srv.MediaRef(kind="photo", file_id="ph-current"),
                    reply_media=srv.MediaRef(kind="photo", file_id="ph-quoted"),
                    reply_to_message_id=15)
                poller._download_media_sync(msg)
                self.assertIsNotNone(msg.media.local_path)
                self.assertIsNotNone(msg.reply_media.local_path)
                self.assertNotEqual(msg.media.local_path, msg.reply_media.local_path)
                for ref in (msg.media, msg.reply_media):
                    data = Path(ref.local_path).read_bytes()
                    self.assertEqual(data, b"\xff\xd8fake-jpeg-bytes")
                    self.assertIsNone(ref.error)
        finally:
            httpd.shutdown()

    def test_send_document_multipart(self):
        stub = StubTelegram()
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), stub.handler())
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as td:
                p = Path(td) / "hello.zip"
                p.write_bytes(b"PK\x03\x04fake-zip-content")
                api = srv.TelegramAPI("tok", f"http://127.0.0.1:{httpd.server_address[1]}")
                result = api.send_document(
                    555, p, caption='<a href="tg://user?id=829192684">Оскар</a> hi',
                    parse_mode="HTML")
                self.assertEqual(result["message_id"], 4242)
                self.assertEqual(len(stub.files), 1)
                raw = stub.files[0]
                self.assertIn(b'name="document"', raw)
                self.assertIn(b'filename="hello.zip"', raw)
                self.assertIn(b"PK\x03\x04fake-zip-content", raw)
                self.assertIn(b'tg://user?id=829192684', raw)
                self.assertIn(b'name="parse_mode"', raw)
                self.assertIn(b"HTML", raw)
        finally:
            httpd.shutdown()

    def test_oversized_file_not_downloaded(self):
        stub = StubTelegram()
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), stub.handler())
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            with tempfile.TemporaryDirectory() as td:
                td = Path(td)
                cfg = make_cfg(download_dir=td / "dl",
                               state_file=td / "state.json", lock_file=td / "lock")
                api = srv.TelegramAPI("tok", f"http://127.0.0.1:{httpd.server_address[1]}")
                poller = srv.Poller(cfg, api, srv.Broker(cfg, Recorder(), FakeDeliverer()))
                ref = srv.MediaRef(kind="document", file_id="big",
                                   file_size=25 * 1024 * 1024)
                poller._download_one_sync(ref, "99")
                self.assertIsNone(ref.local_path)
                self.assertIn("too large", ref.error)
        finally:
            httpd.shutdown()


class TestGithubUpdateCheck(unittest.TestCase):
    def _server(self, records):
        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                records.append({"path": self.path,
                                "authorization": self.headers.get("Authorization")})
                body = json.dumps({
                    "sha": "abc123remote",
                    "commit": {"message": "fix thing\n\nbody",
                               "author": {"date": "2026-12-17T00:00:00Z"}},
                }).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        httpd = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        return httpd

    def test_up_to_date_and_available(self):
        records = []
        httpd = self._server(records)
        try:
            base = f"http://127.0.0.1:{httpd.server_address[1]}"
            same = srv.check_github_update_sync(
                "Portalboy07/TelegramOpencodeMCP", "main", token="tok123",
                api_base=base, local_sha="abc123remote")
            self.assertEqual(same["status"], "up_to_date")
            self.assertEqual(same["remote_message"], "fix thing")
            self.assertEqual(records[-1]["path"],
                             "/repos/Portalboy07/TelegramOpencodeMCP/commits/main")
            self.assertEqual(records[-1]["authorization"], "Bearer tok123")
            diff = srv.check_github_update_sync(
                "Portalboy07/TelegramOpencodeMCP", "main",
                api_base=base, local_sha="oldlocalsha")
            self.assertEqual(diff["status"], "update_available")
        finally:
            httpd.shutdown()

    def test_unknown_local_and_error(self):
        records = []
        httpd = self._server(records)
        try:
            base = f"http://127.0.0.1:{httpd.server_address[1]}"
            unknown = srv.check_github_update_sync(
                "Portalboy07/TelegramOpencodeMCP", "main", api_base=base, local_sha=None)
            self.assertEqual(unknown["status"], "unknown_local")
            self.assertEqual(unknown["remote_sha"], "abc123remote")
        finally:
            httpd.shutdown()
        err = srv.check_github_update_sync(
            "Portalboy07/TelegramOpencodeMCP", "main",
            api_base="http://127.0.0.1:1", local_sha=None)
        self.assertEqual(err["status"], "error")
        self.assertTrue(err["error"])


class TestBotCommandsRegistration(unittest.TestCase):
    def test_set_my_commands_payload(self):
        stub = StubTelegram()
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), stub.handler())
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            api = srv.TelegramAPI("tok", f"http://127.0.0.1:{httpd.server_address[1]}")
            api.set_my_commands(srv.BOT_COMMANDS)
            calls = [(m, p) for m, p in stub.payloads if m == "setMyCommands"]
            self.assertEqual(len(calls), 1)
            names = [c["command"] for c in calls[0][1]["commands"]]
            self.assertEqual(names, ["sessions", "status", "cancel", "ping", "help"])
        finally:
            httpd.shutdown()


# --------------------------------------------------------------------------
# End-to-end: real MCP subprocess <-> stub Telegram HTTP server
# --------------------------------------------------------------------------

class StubTelegram:
    def __init__(self):
        self.cond = threading.Condition()
        self.updates = []
        self.sent = []
        self.files = []  # raw multipart bodies for sendDocument
        self.payloads = []  # (method, payload) for every API call
        self._next_uid = 100
        self._next_mid = 500

    def push(self, update):
        with self.cond:
            self.updates.append(update)
            self.cond.notify_all()

    def handler(self):
        stub = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _json(self, obj):
                body = json.dumps(obj).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length)
                method = self.path.rsplit("/", 1)[-1]
                if method == "sendDocument":
                    with stub.cond:
                        stub.files.append(raw)
                        stub.payloads.append((method, {"multipart_len": len(raw)}))
                        stub.cond.notify_all()
                    self._json({"ok": True, "result": {"message_id": 4242, "chat": {"id": 555}}})
                    return
                payload = json.loads(raw or b"{}")
                with stub.cond:
                    stub.payloads.append((method, payload))
                if method == "getMe":
                    self._json({"ok": True, "result": {"id": BOT_ID, "username": BOT_NAME, "is_bot": True}})
                elif method == "sendMessage":
                    with stub.cond:
                        stub._next_mid += 1
                        stub.sent.append({"chat_id": payload.get("chat_id"), "text": payload.get("text")})
                        mid = stub._next_mid
                        stub.cond.notify_all()
                    self._json({"ok": True, "result": {"message_id": mid, "chat": {"id": payload.get("chat_id")}}})
                elif method == "getUpdates":
                    offset = payload.get("offset")
                    timeout = min(float(payload.get("timeout") or 0), 1.0)
                    deadline = time.time() + timeout
                    with stub.cond:
                        while time.time() < deadline:
                            ready = [u for u in stub.updates if offset is None or u["update_id"] >= offset]
                            if ready:
                                break
                            stub.cond.wait(timeout=max(0.0, deadline - time.time()))
                        ready = [u for u in stub.updates if offset is None or u["update_id"] >= offset]
                    self._json({"ok": True, "result": ready[:100]})
                elif method == "getFile":
                    self._json({"ok": True, "result": {"file_path": "photos/e2e.jpg"}})
                else:
                    self._json({"ok": True, "result": {}})

            def do_GET(self):
                if "/file/bot" in self.path:
                    body = b"\xff\xd8fake-jpeg-bytes"
                    self.send_response(200)
                    self.send_header("Content-Type", "image/jpeg")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                else:
                    self.send_response(404)
                    self.end_headers()

        return H

    def wait_sent(self, pred, timeout=8):
        deadline = time.time() + timeout
        with self.cond:
            while time.time() < deadline:
                hit = [s for s in self.sent if pred(s)]
                if hit:
                    return hit[0]
                self.cond.wait(timeout=max(0.0, deadline - time.time()))
        raise AssertionError(f"timed out waiting for sent message; sent={self.sent}")


class StdioClient:
    def __init__(self, proc):
        self.proc = proc
        self.lines = []
        self.cond = threading.Condition()
        self.thread = threading.Thread(target=self._read, daemon=True)
        self.thread.start()

    def _read(self):
        for line in self.proc.stdout:
            with self.cond:
                self.lines.append(line.decode("utf-8", "replace").strip())
                self.cond.notify_all()

    def send(self, obj):
        self.proc.stdin.write((json.dumps(obj) + "\n").encode())
        self.proc.stdin.flush()

    def wait_for_id(self, req_id, timeout=10):
        deadline = time.time() + timeout
        with self.cond:
            while time.time() < deadline:
                for line in self.lines:
                    try:
                        msg = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if msg.get("id") == req_id:
                        return msg
                self.cond.wait(timeout=max(0.0, deadline - time.time()))
        raise AssertionError(f"no response id={req_id}; got {self.lines!r}")


class TestEndToEnd(unittest.TestCase):
    def test_stdio_two_way_flow_and_singleton(self):
        stub = StubTelegram()
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), stub.handler())
        port = httpd.server_address[1]
        server_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        server_thread.start()
        root = Path(__file__).resolve().parent.parent
        with tempfile.TemporaryDirectory() as td:
            env = dict(os.environ)
            env.update({
                "TELEGRAM_BOT_TOKEN": "test-token",
                "TELEGRAM_ALLOWED_USER_ID": str(USER),
                # explicit: a developer's real .env next to server.py would
                # otherwise fill this gap via dotenv setdefault semantics
                "TELEGRAM_DM_CHAT_ID": str(DM),
                "TELEGRAM_ALLOWED_CHAT_ID": str(GROUP),
                "TELEGRAM_API_BASE": f"http://127.0.0.1:{port}",
                "TELEGRAM_STATE_FILE": str(Path(td) / "state.json"),
                "TELEGRAM_LOCK_FILE": str(Path(td) / "lock"),
                "TELEGRAM_DAEMON_SOCKET": str(Path(td) / "daemon.sock"),
                "TELEGRAM_DOWNLOAD_DIR": str(Path(td) / "dl"),
                "TELEGRAM_POLL_TIMEOUT_SEC": "2",
                # E2E drives the inbox/waiter paths; session injection is
                # covered by unit tests with a fake deliverer/CLI.
                "TELEGRAM_DELIVER_TO_SESSION": "0",
            })
            proc = subprocess.Popen(
                [sys.executable, str(root / "server.py")],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                cwd=td, env=env)
            try:
                client = StdioClient(proc)
                client.send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}})
                init = client.wait_for_id(1)
                self.assertEqual(init["result"]["serverInfo"]["name"], "telegram")
                self.assertIn("inbox", init["result"]["instructions"])
                client.send({"jsonrpc": "2.0", "method": "notifications/initialized"})

                client.send({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
                tools = client.wait_for_id(2)["result"]["tools"]
                self.assertEqual({t["name"] for t in tools},
                                 {"ask_user", "send_message", "send_file", "send_photo", "send_reaction", "download_media", "check_inbox", "wait_for_message", "check_update", "status", "tts_list_voices", "tts_speak", "send_aoba_discord_message"})

                # blocking ask -> DM by default -> user replies -> answer returns
                client.send({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                             "params": {"name": "ask_user", "arguments": {"question": "Ship it?"}}})
                sent = stub.wait_sent(lambda s: s["chat_id"] == DM and "Ship it?" in s["text"])
                self.assertIn("Ship it?", sent["text"])
                stub.push(make_update("yes, ship it", uid=1))
                resp = client.wait_for_id(3)
                payload = json.loads(resp["result"]["content"][0]["text"])
                self.assertEqual(payload["answer"], "yes, ship it")
                self.assertFalse(resp["result"]["isError"])

                # wrong user DM must be ignored; group ping queued; bare group text ignored
                stub.push(make_update("impostor", user_id=222, chat_id=222, uid=2))
                stub.push(make_update("random group chatter", chat_id=GROUP, chat_type="supergroup", uid=3))
                stub.push(make_update(f"@{BOT_NAME} agent, status when free?", chat_id=GROUP, chat_type="supergroup", uid=4))
                stub.push(make_update("real dm", uid=5))

                client.send({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
                             "params": {"name": "wait_for_message", "arguments": {"timeout_sec": 8}}})
                resp = client.wait_for_id(4)
                payload = json.loads(resp["result"]["content"][0]["text"])
                # FIFO queue: group ping was queued before the DM
                self.assertEqual(payload["message"]["text"], "agent, status when free?")
                self.assertEqual(payload["message"]["chat_id"], GROUP)

                # poll like a real agent would: the poller queues uid=5 a
                # moment after uid=4 (ack send is awaited in between)
                texts = []
                for attempt in range(20):
                    rid = 100 + attempt
                    client.send({"jsonrpc": "2.0", "id": rid, "method": "tools/call",
                                 "params": {"name": "check_inbox", "arguments": {}}})
                    resp = client.wait_for_id(rid)
                    payload = json.loads(resp["result"]["content"][0]["text"])
                    texts = [m["text"] for m in payload["messages"]]
                    if texts:
                        break
                    time.sleep(0.1)
                self.assertEqual(texts, ["real dm"])  # impostor + non-ping chatter absent

                client.send({"jsonrpc": "2.0", "id": 6, "method": "tools/call",
                             "params": {"name": "send_message", "arguments": {"text": "done, see inbox"}}})
                resp = client.wait_for_id(6)
                self.assertFalse(resp["result"]["isError"])
                stub.wait_sent(lambda s: s["chat_id"] == DM and "done, see inbox" in s["text"])

                # second session: must connect as a proxy to the owner
                # daemon (not die on the singleton lock) and its tool
                # calls must execute against the owner's broker.
                dup = subprocess.Popen(
                    [sys.executable, str(root / "server.py")],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    cwd=td, env=env)
                try:
                    dclient = StdioClient(dup)
                    dclient.send({"jsonrpc": "2.0", "id": 91, "method": "initialize",
                                  "params": {"protocolVersion": "2025-11-25"}})
                    dinit = dclient.wait_for_id(91)
                    self.assertEqual(dinit["result"]["serverInfo"]["name"], "telegram")
                    dclient.send({"jsonrpc": "2.0", "id": 92, "method": "tools/call",
                                  "params": {"name": "status", "arguments": {},
                                             "_meta": {"ai.opencode/sessionID": "ses_proxy"}}})
                    dresp = dclient.wait_for_id(92)
                    dpayload = json.loads(dresp["result"]["content"][0]["text"])
                    self.assertEqual(dpayload["allowed_user_id"], USER)  # owner's config
                    self.assertEqual(dpayload["session_attached"], "ses_proxy")
                    # blocking ask through the proxy resolves via Telegram reply
                    dclient.send({"jsonrpc": "2.0", "id": 93, "method": "tools/call",
                                  "params": {"name": "ask_user",
                                             "arguments": {"question": "via proxy?"}}})
                    stub.wait_sent(lambda s: s["chat_id"] == DM and "via proxy?" in s["text"])
                    stub.push(make_update("proxy answer", uid=10))
                    dresp = dclient.wait_for_id(93)
                    dpayload = json.loads(dresp["result"]["content"][0]["text"])
                    self.assertEqual(dpayload["answer"], "proxy answer")
                finally:
                    try:
                        dup.stdin.close()
                    except Exception:
                        pass
                    try:
                        dup.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        dup.kill()
                        dup.wait(timeout=5)

                # direct photo DM: poller must NOT download it (no trigger
                # words either); the agent LLM decides and calls
                # download_media with the file_id from the inbox entry
                photo_upd = make_update("", uid=20)
                photo_upd["message"]["photo"] = [
                    {"file_id": "ph-e2e", "width": 10, "height": 10, "file_size": 18}]
                stub.push(photo_upd)
                found_media = None
                for attempt in range(30):
                    rid = 200 + attempt
                    client.send({"jsonrpc": "2.0", "id": rid, "method": "tools/call",
                                 "params": {"name": "check_inbox", "arguments": {}}})
                    resp = client.wait_for_id(rid)
                    payload = json.loads(resp["result"]["content"][0]["text"])
                    with_media = [m for m in payload["messages"] if m.get("media")]
                    if with_media:
                        found_media = with_media[0]["media"]
                        break
                    time.sleep(0.1)
                self.assertIsNotNone(found_media)
                self.assertIsNone(found_media["local_path"])
                self.assertTrue(found_media["download_skipped"])
                client.send({"jsonrpc": "2.0", "id": 400, "method": "tools/call",
                             "params": {"name": "download_media",
                                        "arguments": {"file_id": found_media["file_id"],
                                                      "kind": "photo", "message_id": 200}}})
                resp = client.wait_for_id(400)
                self.assertFalse(resp["result"]["isError"], resp)
                payload = json.loads(resp["result"]["content"][0]["text"])
                local = Path(payload["path"])
                self.assertTrue(local.exists(), f"downloaded file missing: {local}")
                self.assertEqual(local.read_bytes(), b"\xff\xd8fake-jpeg-bytes")

                # outbound file: send_file uploads a document to Telegram
                out_file = Path(td) / "hello.zip"
                out_file.write_bytes(b"PK\x03\x04e2e outbound")
                client.send({"jsonrpc": "2.0", "id": 300, "method": "tools/call",
                             "params": {"name": "send_file",
                                        "arguments": {"path": str(out_file), "target": "dm",
                                                      "caption": "@oscar e2e file"}}})
                resp = client.wait_for_id(300)
                self.assertFalse(resp["result"]["isError"], resp)
                payload = json.loads(resp["result"]["content"][0]["text"])
                self.assertEqual(payload["message_ids"], [4242])
                self.assertEqual(payload["file_name"], "hello.zip")
                self.assertTrue(any(b"hello.zip" in raw for raw in stub.files))
            finally:
                try:
                    proc.stdin.close()
                except Exception:
                    pass
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                httpd.shutdown()


if __name__ == "__main__":
    unittest.main()
