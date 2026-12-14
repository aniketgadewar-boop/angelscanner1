import os
from dotenv import load_dotenv
from fyers_apiv3 import fyersModel

load_dotenv()


class FyersTradeManager:
    def __init__(self):
        self.live = os.getenv("ENABLE_FYERS_LIVE", "false").strip().lower() == "true"
        self.client_id = os.getenv("FYERS_CLIENT_ID", "").strip()
        self.access_token = os.getenv("FYERS_ACCESS_TOKEN", "").strip()
        self.fyers = None

        if self.live:
            if not self.client_id or not self.access_token:
                raise ValueError("Missing FYERS_CLIENT_ID or FYERS_ACCESS_TOKEN in .env")
            self.fyers = fyersModel.FyersModel(
                client_id=self.client_id,
                is_async=False,
                token=self.access_token,
                log_path="",
            )
            profile = self.fyers.get_profile()
            print(f"[FYERS] Live mode ON | Profile: {profile.get('data', {}).get('name', 'Connected')}")
        else:
            print("[FYERS] Dry-run mode (ENABLE_FYERS_LIVE=false). No live orders will be sent.")

    @staticmethod
    def to_fyers_symbol(angel_symbol: str) -> str:
        clean = angel_symbol.replace("-EQ", "").strip().upper()
        return f"NSE:{clean}-EQ"

    def place_short_entry(self, angel_symbol: str, qty: int) -> dict:
        fyers_sym = self.to_fyers_symbol(angel_symbol)
        if not self.live:
            print(f"[FYERS DRY-RUN] SHORT {fyers_sym} | Qty: {qty}")
            return {"s": "ok", "dry_run": True}

        data = {
            "symbol": fyers_sym,
            "qty": qty,
            "type": 2,                # Market (auto-converted to MPP by Fyers)
            "side": -1,               # -1 = Sell (Short)
            "productType": "INTRADAY",
            "limitPrice": 0,
            "stopPrice": 0,
            "validity": "DAY",
            "disclosedQty": 0,
            "offlineOrder": False,
            "orderTag": "COND1ENTRY",
        }
        resp = self.fyers.place_order(data=data)
        print(f"[FYERS ENTRY] {fyers_sym} Qty:{qty} -> {resp}")
        return resp

    def place_buy_exit(self, angel_symbol: str, qty: int, reason: str) -> dict:
        fyers_sym = self.to_fyers_symbol(angel_symbol)
        if not self.live:
            print(f"[FYERS DRY-RUN] EXIT BUY {fyers_sym} | Qty: {qty} | Reason: {reason}")
            return {"s": "ok", "dry_run": True}

        data = {
            "symbol": fyers_sym,
            "qty": qty,
            "type": 2,                # Market (MPP) exit
            "side": 1,                # 1 = Buy (Cover Short)
            "productType": "INTRADAY",
            "limitPrice": 0,
            "stopPrice": 0,
            "validity": "DAY",
            "disclosedQty": 0,
            "offlineOrder": False,
            "orderTag": f"COND1{reason}"[:30],
        }
        resp = self.fyers.place_order(data=data)
        print(f"[FYERS EXIT {reason}] {fyers_sym} Qty:{qty} -> {resp}")
        return resp

    def square_off_all(self) -> dict:
        if not self.live:
            print("[FYERS DRY-RUN] EOD Square-off all open positions.")
            return {"s": "ok", "dry_run": True}

        resp = self.fyers.exit_positions(data={"pending_orders_cancel": 1})
        print(f"[FYERS EOD SQUARE-OFF] -> {resp}")
        return resp