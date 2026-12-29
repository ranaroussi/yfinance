import yfinance as yf

# applies to all requests made by yfinance
yf.config.network.proxy = "PROXY_SERVER"

msft = yf.Ticker("MSFT")
msft.history(period="1mo")
