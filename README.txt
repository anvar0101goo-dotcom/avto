RENDER DEPLOYMENT

Build Command:
pip install -r requirements.txt

Start Command:
python main.py

Render service type: Background Worker.
Add a Persistent Disk mounted at /var/data (important: Telethon session and SQLite DB must persist).

Environment Variables (Render -> Environment):
BOT_TOKEN = BotFather token
API_ID = numeric API ID from my.telegram.org
API_HASH = API hash from my.telegram.org
ADMIN_ID = your numeric Telegram user ID
DATA_DIR = /var/data
SESSION_NAME = /var/data/userbot_session
DB_PATH = /var/data/autopost.db

Telethon first-time login:
Open Render Shell and run:
python main.py --login
Enter phone number, Telegram login code and 2FA password if asked. After successful login, restart the worker.

Do not put real tokens or API secrets in GitHub. The code reads them from Render Environment Variables.
The old credentials were present in the uploaded source file. Rotate/revoke the old bot token with BotFather and regenerate API credentials if they may have been exposed, then enter the NEW values in Render.
