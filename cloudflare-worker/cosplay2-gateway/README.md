# Cosplay2 Gateway

Бесплатный закрытый Cloudflare Worker для запросов Cosplay Planner к Cosplay2.

## Развёртывание через Cloudflare Dashboard

1. Откройте **Workers & Pages → Create → Worker → Hello World**.
2. Назовите Worker `cosplay2-gateway`.
3. Замените код содержимым `src/index.js` и нажмите **Deploy**.
4. В **Settings → Variables and Secrets** добавьте зашифрованный secret `GATEWAY_TOKEN`.
5. Скопируйте адрес Worker, ожидаемый формат: `https://cosplay2-gateway.angenzel.workers.dev`.

Сгенерировать токен локально:

```bash
python3 -c 'import secrets; print(secrets.token_urlsafe(48))'
```

В Amvera задайте два секрета с тем же адресом и токеном:

```env
COSPLAY2_GATEWAY_URL=https://cosplay2-gateway.angenzel.workers.dev
COSPLAY2_GATEWAY_TOKEN=значение_GATEWAY_TOKEN
```

После изменения переменных перезапустите приложение. Worker не хранит логины, пароли или cookies; они существуют только во время одного запроса.

## Развёртывание из подключённого GitHub-репозитория

Создавайте именно **Worker**, не статический Pages-сайт. В настройках **Settings → Build** укажите:

- Production branch: `main`
- Root directory: `cloudflare-worker/cosplay2-gateway`
- Build command: оставить пустым
- Deploy command: `npx wrangler deploy`

Имя Worker в Cloudflare должно быть `cosplay2-gateway`, как поле `name` в `wrangler.jsonc`. После сохранения настроек запустите новый deploy последнего коммита, а не retry старой сборки с прежней конфигурацией.

Если мастер подключения позволяет выбрать только весь репозиторий `cosplayplanner`, оставьте Root directory пустым. Корневой `wrangler.jsonc` уже указывает entry point `cloudflare-worker/cosplay2-gateway/src/index.js`, поэтому стандартная команда `npx wrangler deploy` найдёт Worker автоматически.
