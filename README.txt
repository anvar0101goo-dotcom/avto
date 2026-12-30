RENDER DEPLOY - TELEGRAM AUTO POST

1. Upload this folder to a NEW private GitHub repository.
2. In Render choose New + -> Blueprint and connect that repository.
3. Render reads render.yaml. Add BOT_TOKEN, API_ID, API_HASH and ADMIN_ID when prompted.
4. Deploy the Background Worker.
5. IMPORTANT: Telethon user session must be created on the persistent disk. In Render Shell run:
   python main.py --login
   Complete the phone/code/2FA prompts. The session will be stored under /var/data.
6. Restart/redeploy the worker. Open your Telegram bot and send /start.

Required environment variables:
- BOT_TOKEN: a NEW token from @BotFather
- API_ID and API_HASH: from https://my.telegram.org
- ADMIN_ID: your Telegram numeric user ID

SECURITY:
The original uploaded script contained credentials as fallback defaults. This deployment copy removes those defaults.
Rotate/revoke the previously exposed bot token in @BotFather before deployment. Regenerate the Telegram API hash if you believe it was exposed. Never commit .env or session files to GitHub.

PERSISTENCE:
SQLite database and Telethon session are configured on /var/data. The Render persistent disk is required so they survive restarts. Persistent disks and always-on workers may require a paid Render plan.
