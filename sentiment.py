from dataclasses import dataclass
import os
from pathlib import Path
import re


TRANSFER = re.compile(
    r"\b(?:transferred|moved|sent)\s+from\s+(?P<sender>.+?)\s+to\s+(?P<receiver>.+)",
    re.I,
)
EXCHANGE_NAMES = {
    "binance": "Binance", "coinbase": "Coinbase", "kraken": "Kraken",
    "bitfinex": "Bitfinex", "okx": "OKX", "okex": "OKX", "bybit": "Bybit",
    "kucoin": "KuCoin", "bitstamp": "Bitstamp", "gemini": "Gemini",
    "upbit": "Upbit", "bithumb": "Bithumb", "htx": "HTX", "huobi": "HTX",
}
EXCHANGE = re.compile(rf"(?<!\w)(?:{'|'.join(EXCHANGE_NAMES)})(?!\w)", re.I)


@dataclass(frozen=True)
class WalletTransfer:
    sender: str
    receiver: str
    direction: str


def whale_transfer(text: str) -> WalletTransfer | None:
    for line in text.splitlines():
        match = TRANSFER.search(line)
        if match:
            break
    else:
        return None

    sender = match["sender"].strip(" #.")
    receiver = match["receiver"].strip(" #.")
    source = EXCHANGE.search(sender)
    target = EXCHANGE.search(receiver)
    if source and target:
        same = EXCHANGE_NAMES[source[0].lower()] == EXCHANGE_NAMES[target[0].lower()]
        direction = "Cùng sàn theo nhãn ví" if same else "Chuyển giữa hai sàn"
    elif target:
        direction = "Vào ví gắn nhãn sàn"
    elif source:
        direction = "Ra khỏi ví gắn nhãn sàn"
    else:
        direction = "Chưa rõ liên hệ với sàn"
    return WalletTransfer(sender, receiver, direction)


class CryptoBert:
    def __init__(self):
        import torch
        from transformers import AutoModelForSequenceClassification, AutoTokenizer

        model_path = os.getenv("CRYPTOBERT_MODEL", "ElKulako/cryptobert")
        local_only = Path(model_path).is_dir()
        self.torch = torch
        self.tokenizer = AutoTokenizer.from_pretrained(model_path, local_files_only=local_only)
        self.model = AutoModelForSequenceClassification.from_pretrained(
            model_path, local_files_only=local_only, use_safetensors=True
        ).eval()

    def predict(self, passages: list[str]) -> list[dict[str, float]]:
        tokens = self.tokenizer(passages, padding=True, truncation=True, max_length=128,
                                return_tensors="pt")
        with self.torch.inference_mode():
            probabilities = self.model(**tokens).logits.softmax(dim=-1)
        return [{self.model.config.id2label[i]: p for i, p in enumerate(row)}
                for row in probabilities.tolist()]
