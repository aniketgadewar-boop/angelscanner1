import os
import pyotp
from dotenv import load_dotenv
from SmartApi import SmartConnect

load_dotenv()


def get_angel_session():
    api_key = os.getenv("ANGEL_API_KEY", "").strip()
    client_id = os.getenv("ANGEL_CLIENT_ID", "").strip()
    pin = os.getenv("ANGEL_PIN", "").strip()
    totp_secret = os.getenv("ANGEL_TOTP_SECRET", "").strip()

    if not all([api_key, client_id, pin, totp_secret]):
        raise ValueError("Missing Angel One credentials in .env")

    smart_api = SmartConnect(api_key=api_key)
    totp = pyotp.TOTP(totp_secret).now()
    data = smart_api.generateSession(client_id, pin, totp)

    if not data.get("status"):
        raise RuntimeError(f"Angel One login failed: {data.get('message')}")

    auth_token = data["data"]["jwtToken"]
    feed_token = smart_api.getfeedToken()

    return {
        "smart_api": smart_api,
        "api_key": api_key,
        "client_id": client_id,
        "auth_token": auth_token,
        "feed_token": feed_token,
    }


if __name__ == "__main__":
    session = get_angel_session()
    print(f"Login successful for {session['client_id']}")
    print(f"Feed Token ready: {bool(session['feed_token'])}")