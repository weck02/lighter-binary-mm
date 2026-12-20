# lighter-binary-mm

Live data logger for Lighter binary options (BTC/ETH Up/Down) to calibrate a paper-trading market making bot.

- `logger.py`: polls the public Lighter events API and Coinbase spot every 2 seconds and writes a CSV.
- Not yet run or tested: verify field names and tags on first run.
- Run with `pip install requests` then `python logger.py` (use tmux or systemd).
- Settlement uses Chainlink Data Streams; Coinbase spot is only an approximation.

Not financial advice.
