import asyncio
import json
import os
from datetime import datetime
from telethon import TelegramClient
from telethon.errors import (
    ChatAdminRequiredError,
    FloodWaitError,
    RPCError,
    UserAdminInvalidError,
)
from telethon.tl.functions.channels import EditBannedRequest, GetParticipantsRequest
from telethon.tl.types import ChannelParticipantsKicked, ChatBannedRights

API_ID = 28551953
API_HASH = "4569fce574aa60c216f441796cb55eeb"
CHAT = -1004293460174

DRY_RUN = False
MAX_PER_RUN = 1000
DELAY_BETWEEN = 1.5
BATCH_SIZE = 200
UNBAN_RIGHTS = ChatBannedRights(until_date=None)


def log(msg):
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    print(line)
    with open("unban_log.txt", "a", encoding="utf-8") as f:
        f.write(line + "\n")


def load_progress():
    if os.path.exists("unban_progress.json"):
        with open("unban_progress.json", "r", encoding="utf-8") as f:
            return json.load(f)
    return {"unbanned_ids": [], "skipped_ids": []}


def save_progress(data):
    with open("unban_progress.json", "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)


async def main():
    client = TelegramClient("unban_session", API_ID, API_HASH)
    await client.start()
    progress = load_progress()
    unbanned_set = set(progress["unbanned_ids"])
    skipped_set = set(progress["skipped_ids"])
    try:
        entity = await client.get_entity(CHAT)
        log(f"Чат: {getattr(entity, 'title', CHAT)} | DRY_RUN={DRY_RUN}")
        done = 0
        offset = 0
        while MAX_PER_RUN == 0 or done < MAX_PER_RUN:
            try:
                res = await client(
                    GetParticipantsRequest(
                        channel=entity,
                        filter=ChannelParticipantsKicked(q=""),
                        offset=offset,
                        limit=BATCH_SIZE,
                        hash=0,
                    )
                )
            except FloodWaitError as e:
                log(f"FloodWait read: {e.seconds}s")
                await asyncio.sleep(e.seconds + 5)
                continue
            except ChatAdminRequiredError:
                log("Нет прав админа")
                break
            if not res.users:
                break
            moved = 0
            for u in res.users:
                if MAX_PER_RUN and done >= MAX_PER_RUN:
                    break
                if u.id in unbanned_set or u.id in skipped_set:
                    continue
                if DRY_RUN:
                    skipped_set.add(u.id)
                    done += 1
                    moved += 1
                    continue
                while True:
                    try:
                        await client(
                            EditBannedRequest(
                                channel=entity,
                                participant=u,
                                banned_rights=UNBAN_RIGHTS,
                            )
                        )
                        unbanned_set.add(u.id)
                        done += 1
                        moved += 1
                        if done % 25 == 0:
                            log(f"Разбанено за всё время: {len(unbanned_set)}")
                            save_progress(
                                {
                                    "unbanned_ids": list(unbanned_set),
                                    "skipped_ids": list(skipped_set),
                                }
                            )
                        await asyncio.sleep(DELAY_BETWEEN)
                        break
                    except FloodWaitError as e:
                        log(f"FloodWait: {e.seconds}s")
                        save_progress(
                            {
                                "unbanned_ids": list(unbanned_set),
                                "skipped_ids": list(skipped_set),
                            }
                        )
                        await asyncio.sleep(e.seconds + 5)
                    except (UserAdminInvalidError, RPCError):
                        skipped_set.add(u.id)
                        moved += 1
                        break
            offset = offset + len(res.users) if (DRY_RUN or moved == 0) else 0
            save_progress(
                {
                    "unbanned_ids": list(unbanned_set),
                    "skipped_ids": list(skipped_set),
                }
            )
        log(f"Готово за запуск: {done}, всего разбанено: {len(unbanned_set)}")
    finally:
        save_progress(
            {
                "unbanned_ids": list(unbanned_set),
                "skipped_ids": list(skipped_set),
            }
        )
        await client.disconnect()


asyncio.run(main())
