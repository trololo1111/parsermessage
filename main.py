import asyncio
import json
import socks
from datetime import datetime, timedelta, timezone
from tempfile import NamedTemporaryFile
from telethon.errors import UsernameInvalidError, UsernameNotOccupiedError
from telethon.tl.types import UserStatusOffline, UserStatusOnline, UserStatusRecently
from getpass import getpass
from pathlib import Path
from telethon import TelegramClient
from telethon.tl.types import User, Channel, Chat
from telethon.errors import FloodWaitError
from telethon.errors import RPCError
from telethon.tl.types import ChannelParticipantsAdmins, ChatParticipantAdmin, ChatParticipantCreator
from telethon.tl.functions.messages import GetFullChatRequest

# ==================== CONFIG ====================
ACCOUNTS_FILE = 'parser_accounts.json'
EXCLUDED_FILE = 'excluded_users.txt'


BASE = Path(__file__).resolve().parent


def parse_proxy(value):
    if not value:
        return None
    parts = value.split(':', 3)
    if len(parts) not in (2, 4) or not parts[0] or not parts[1].isdigit() or not 1 <= int(parts[1]) <= 65535:
        raise ValueError("Формат прокси: ip:port или ip:port:user:pass")
    return (socks.SOCKS5, parts[0], int(parts[1]), True, *parts[2:])


def choose(items, prompt):
    if not items:
        raise ValueError("Список пуст.")
    for index, label in enumerate(items, 1):
        print(f"{index}. {label}")
    answer = input(prompt).strip()
    if not answer.isdigit() or not 1 <= int(answer) <= len(items):
        raise ValueError("Введите номер из списка.")
    return int(answer) - 1


async def get_admin_ids(client, entity):
    if isinstance(entity, Channel):
        return {u.id async for u in client.iter_participants(entity, filter=ChannelParticipantsAdmins())}
    if isinstance(entity, Chat):
        full = await client(GetFullChatRequest(entity.id))
        members = getattr(full.full_chat.participants, "participants", None)
        if members is not None:
            return {p.user_id for p in members if isinstance(p, (ChatParticipantAdmin, ChatParticipantCreator))}
    raise ValueError("Список администраторов недоступен.")


def read_names(path):
    if not path.exists():
        return set()
    return {line.strip().lstrip('@').casefold() for line in path.read_text(encoding='utf-8').splitlines()}


async def telegram_reply(request, stage):
    loop = asyncio.get_running_loop()
    notice = loop.call_later(10, lambda: print(f"{stage}: жду ответ Telegram…", flush=True))
    try:
        return await asyncio.wait_for(request, timeout=90)
    except asyncio.TimeoutError as error:
        raise RuntimeError(f"{stage}: Telegram не ответил за 90 секунд. Можно повторить из меню.") from error
    finally:
        notice.cancel()


async def parse_users(client, dialog):
    entity = dialog.entity
    print(f"Чат «{dialog.title}» выбран. Получаю список администраторов…", flush=True)
    admins = await telegram_reply(get_admin_ids(client, entity), "Список администраторов")
    if not admins:
        raise ValueError("Telegram вернул пустой список администраторов. Сбор остановлен.")
    output = BASE / 'parsed_users.txt'
    seen = read_names(output) | read_names(BASE / EXCLUDED_FILE)
    count = scanned = 0
    print("Читаю историю сообщений…", flush=True)
    messages = client.iter_messages(entity).__aiter__()
    loop = asyncio.get_running_loop()
    next_report = loop.time() + 5
    with output.open('a', encoding='utf-8', buffering=1) as stream:
        while True:
            try:
                message = await telegram_reply(messages.__anext__(), "Чтение истории")
            except StopAsyncIteration:
                break
            scanned += 1
            if message.sender_id and message.sender_id > 0 and message.sender_id not in admins:
                user = message.sender or await telegram_reply(message.get_sender(), "Загрузка автора")
                if isinstance(user, User) and user.id not in admins and user.username:
                    key = user.username.casefold()
                    if key not in seen:
                        stream.write(f"@{user.username}\n")
                        seen.add(key)
                        count += 1
            if scanned == 1 or scanned % 500 == 0 or loop.time() >= next_report:
                print(f"Прочитано сообщений: {scanned}. Добавлено авторов: {count}.", flush=True)
                next_report = loop.time() + 5
    print(f"Готово. Прочитано сообщений: {scanned}. Добавлено авторов: {count}. Файл: {output}")


def active_within_three_days(user, cutoff):
    if not isinstance(user, User) or user.deleted or user.bot:
        return False
    if isinstance(user.status, UserStatusOffline):
        return user.status.was_online >= cutoff
    return isinstance(user.status, (UserStatusOnline, UserStatusRecently))


async def resolve_activity_name(client, key):
    try:
        user = await client.get_entity('@' + key)
    except (ValueError, UsernameInvalidError, UsernameNotOccupiedError):
        return []
    return [(key, user)]


async def fetch_activity_batch(client, peers):
    users = await client.get_entity(peers)
    return [(user.username.casefold(), user) for user in users
            if isinstance(user, User) and user.username]


async def activity_results(requests):
    # Limit concurrent requests and stop outstanding work on a Telegram error.
    for start in range(0, len(requests), 4):
        tasks = [asyncio.create_task(func(*args)) for func, args in requests[start:start + 4]]
        try:
            yield await telegram_reply(asyncio.gather(*tasks), "Проверка активности")
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


async def filter_activity(client):
    path = BASE / 'parsed_users.txt'
    if not path.exists() or not path.stat().st_size:
        print("parsed_users.txt пуст или ещё не создан.")
        return
    original = path.read_bytes()
    names = [s.strip() for s in original.decode('utf-8').splitlines() if s.strip()]
    cutoff = datetime.now(timezone.utc) - timedelta(days=3)
    keys = [name.lstrip('@').casefold() for name in names]
    unique = dict.fromkeys(keys)
    print(f"Проверяю активность: {len(unique)} уникальных имён…", flush=True)
    peers = []
    for key in unique:
        try:
            peers.append(client.session.get_input_entity('@' + key))
        except ValueError:
            continue
    batches = [(fetch_activity_batch, (client, peers[i:i + 200])) for i in range(0, len(peers), 200)]
    checked = {}
    async for group in activity_results(batches):
        for batch in group:
            checked.update((key, active_within_three_days(user, cutoff)) for key, user in batch if key in unique)
        print(f"Проверено {len(checked)} из {len(unique)}.", flush=True)

    # Resolve cache misses and renamed accounts using their current username.
    missing = [key for key in unique if key not in checked]
    requests = [(resolve_activity_name, (client, key)) for key in missing]
    processed = len(checked)
    async for group in activity_results(requests):
        for matches in group:
            checked.update((key, active_within_three_days(user, cutoff)) for key, user in matches)
        processed += len(group)
        if processed == len(unique) or processed // 40 != (processed - len(group)) // 40:
            print(f"Проверено {processed} из {len(unique)}.", flush=True)
    keep = [name for name, key in zip(names, keys) if checked.get(key)]
    if len(keep) != len(names):
        if path.read_bytes() != original:
            raise RuntimeError("Список изменился во время проверки. Запустите фильтр ещё раз.")
        backup = path.with_suffix('.txt.bak')
        backup.write_bytes(original)
        with NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
            staging = Path(tmp.name)
            try:
                tmp.write(''.join(name + '\n' for name in keep).encode('utf-8'))
                tmp.close()
                staging.replace(path)
            finally:
                staging.unlink(missing_ok=True)
        print(f"Предыдущий список: {backup.name}")
    print(f"Готово. Осталось: {len(keep)}. Отсеяно: {len(names) - len(keep)}.")


async def main():
    try:
        config = json.loads((BASE / 'telegram_config.json').read_text(encoding='utf-8'))
        api_id = int(config['api_id'])
        api_hash = config['api_hash']
        if api_id <= 0 or not isinstance(api_hash, str) or not api_hash.strip():
            raise ValueError
    except (OSError, ValueError, KeyError, TypeError):
        print("Заполните telegram_config.json по образцу telegram_config.example.json.")
        return
    path = BASE / ACCOUNTS_FILE
    while True:
        action = input("\n[1] Добавить аккаунт\n[2] Начать парсинг\n[3] Оставить активных за 3 дня в parsed_users.txt\n[0] Выход\nВыбор: ").strip()
        if action == '0':
            return
        try:
            accounts = json.loads(path.read_text()) if path.exists() else []
            if action == '1':
                name = input("Имя сессии: ").strip()
                if not name or Path(name).name != name or name in ('.', '..'):
                    raise ValueError("Введите имя файла сессии.")
                account = dict(name=name, proxy=input("SOCKS5 ip:port[:user:pass] или Enter: ").strip())
            elif action in ('2', '3'):
                if not accounts:
                    print("Сначала добавьте аккаунт.")
                    continue
                index = choose([a['name'] for a in accounts], "Номер аккаунта: ") if len(accounts) > 1 else 0
                account = accounts[index]
            else:
                continue
            client = TelegramClient(str(BASE / account['name']), api_id, api_hash, proxy=parse_proxy(account.get('proxy')))
            try:
                await client.start(phone=lambda: input("Телефон с кодом страны: ").strip(),
                                   code_callback=lambda: getpass("Код входа Telegram: ").strip(),
                                   password=lambda: getpass("Облачный пароль Telegram (2FA): "))
                if action == '1':
                    updated = [a for a in accounts if a['name'] != account['name']] + [account]
                    tmp = path.with_suffix('.json.tmp')
                    tmp.write_text(json.dumps(updated, ensure_ascii=False, indent=4), encoding='utf-8')
                    tmp.replace(path)
                    print("Аккаунт подключён и сохранён.")
                elif action == '3':
                    await filter_activity(client)
                else:
                    dialogs = [d async for d in client.iter_dialogs() if d.is_group or d.is_channel]
                    index = choose([d.title for d in dialogs], "Номер чата: ")
                    await parse_users(client, dialogs[index])
            finally:
                await client.disconnect()
        except FloodWaitError as error:
            print(f"Telegram ограничил запросы. Повторите через {error.seconds} с.")
        except (RPCError, OSError, RuntimeError, ValueError) as error:
            print(f"Операция прервана: {error}")


if __name__ == '__main__':
    asyncio.run(main())
