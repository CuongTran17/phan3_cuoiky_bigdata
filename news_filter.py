import re

ASSET_NAMES = {
    "BTC": "bitcoin",
    "ETH": r"ethereum|ether",
    "SOL": "solana",
    "XRP": r"ripple(?!\s+usd\b)",
    "ADA": "cardano",
}
QUOTE_CURRENCY = r"(?:usdt|usdc|usd)"
ASSETS = {
    ticker: re.compile(rf"(?<!\w)(?:{name}|{ticker}(?:[/-]?{QUOTE_CURRENCY})?)(?!\w)", re.I)
    for ticker, name in ASSET_NAMES.items()
}
TOPICS = {
    "ALTCOIN": re.compile(r"(?<!\w)alt(?:[-\s]?coins?|[-\s]?seasons?)(?!\w)", re.I),
    "DEFI": re.compile(r"(?<!\w)defi(?!\w)", re.I),
    "STABLECOIN": re.compile(r"(?<!\w)(?:stable[-\s]?coins?|usdc|usdt)(?!\w)", re.I),
    "BULLISH_WORDS": re.compile(r"(?<!\w)(?:bullish|bull[-\s]+(?:run|market)|risk[-\s]+on)(?!\w)", re.I),
    "BEARISH_WORDS": re.compile(
        r"(?<!\w)(?:bearish|bear[-\s]?risk|bear[-\s]+market|downside[-\s]+risk|sell[-\s]?off|risk[-\s]+off)(?!\w)",
        re.I,
    ),
}
URL = re.compile(r"(?:https?://|www\.)\S+", re.I)
WHALE_USERNAME = "whale_alert_io"
LIQUIDATION_USERNAME = "BinanceLiquidations"
NEWS_CHANNELS = (
    "cointelegraph", "watcherguru", "wublockchainenglish", "CryptoPotato",
    "utoday_en", "cryptoslatenews", "CoindeskGlobal",
)
LIQUIDATION_USD = re.compile(r"(?:long|short)\s*:\s*\$([\d,]+(?:\.\d+)?)\s*([KMB]?)\b", re.I)
LIQUIDATION_EVENT = re.compile(r"[#$]([A-Z0-9]+)\s+Liquidated\s+(Long|Short)\b", re.I)
CLAUSE_BREAK = re.compile(r"[;!?\n]+|\.\s+|,\s+(?!\d)")
NEWS_PREFIX = re.compile(r"^[\W_]*(?:just in|breaking|today|alert|new|update)\s*:\s*", re.I)
MARKET_LEAD = re.compile(r"\b(?:crypto|market|major tokens)\b.{0,45}\b(?:dump\w*|rall\w*|fall\w*|drop\w*|surge\w*|ris\w*)\b", re.I)
CHAIN_CONTEXT = re.compile(
    r"\b(?:to|on|via)\s+(?:the\s+)?(?:new\s+)?ethereum\s+(?:\(\s*erc[- ]?20\s*\)\s*)?network\b",
    re.I,
)
PERSONAL_CHAT = re.compile(
    r"\b(?:i (?:need|want|would like) to borrow|he wanted to borrow|can (?:you|anyone) lend|"
    r"congratulations.{0,20}\bwon|(?:should|please) give me)\b", re.I
)


def asset_mentions(text: str) -> list[str]:
    return [ticker for ticker, pattern in ASSETS.items() if pattern.search(text)]


def primary_news_assets(text: str) -> list[str]:
    if PERSONAL_CHAT.search(text):
        return []
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines:
        return []
    headline = NEWS_PREFIX.sub("", lines[0])
    if len(lines) == 1:
        # Some publishers use a single line for both headline and opening sentence.
        headline = re.split(r"(?<=[.!?])\s+|\s+(?:According to|Eligible users)\b", headline, maxsplit=1)[0]
    assets = asset_mentions(CHAIN_CONTEXT.sub(" ", headline))
    if not assets and (len(headline.split()) < 4 or MARKET_LEAD.search(headline)):
        return asset_mentions(text)
    return assets


def news_passages(text: str, assets: list[str]) -> list[tuple[str, str]]:
    if len(assets) == 1:
        return [(assets[0], text)]
    by_asset = {}
    # Use a separate passage only when each coin has its own clause.
    for clause in CLAUSE_BREAK.split(text):
        mentions = [asset for asset in asset_mentions(clause) if asset in assets]
        if len(mentions) > 1:
            return [("chung " + "/".join(assets), text)]
        if mentions:
            by_asset.setdefault(mentions[0], []).append(clause.strip())
    if all(asset in by_asset for asset in assets):
        return [(asset, ". ".join(by_asset[asset])) for asset in assets]
    return [("chung " + "/".join(assets), text)]
