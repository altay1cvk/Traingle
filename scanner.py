import ccxt.async_support as ccxt
import asyncio
import time
import logging
import requests

# --- CONFIGURATION ---
PROFIT_THRESHOLD = 0.2
MIN_EUR_VOLUME = 100.0
BINANCE_FEE = 0.1
BYBIT_FEE = 0.1
TOTAL_FEES_PERCENTAGE = BINANCE_FEE + BYBIT_FEE
ORDER_BOOK_DEPTH = 20 # Augmenté pour plus de précision

# NOUVEAU: Limite le nombre de requêtes simultanées pour protéger les API
MAX_CONCURRENT_REQUESTS = 10

# --- CONFIGURATION TELEGRAM ---
TELEGRAM_BOT_TOKEN = '8317338475:AAH4_etAd7VsUWHk_4M-HNWZtWp69pAEEpo'
TELEGRAM_CHAT_ID = '1719073848'

# --- CONFIGURATION LOGGING ---
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s',
                    handlers=[logging.FileHandler("arbitrage_final.log"),
                              logging.StreamHandler()])

# --- FONCTIONS AUXILIAIRES ---

def send_telegram_message(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logging.warning("Token ou Chat ID Telegram non configuré.")
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {'chat_id': TELEGRAM_CHAT_ID, 'text': message, 'parse_mode': 'Markdown'}
    try:
        response = requests.post(url, json=payload, timeout=10)
        if response.status_code != 200:
            logging.error(f"Erreur Telegram: {response.text}")
    except Exception as e:
        logging.error(f"Exception lors de l'envoi Telegram: {e}")

def calculate_real_arbitrage(buy_orders_orig, sell_orders_orig, fee_percentage):
    # MODIFIÉ: Copie des listes pour éviter la mutation des données originales
    buy_orders = [list(o) for o in buy_orders_orig]
    sell_orders = [list(o) for o in sell_orders_orig]

    profitable_volume, total_cost, total_revenue = 0.0, 0.0, 0.0
    buy_idx, sell_idx = 0, 0

    while buy_idx < len(buy_orders) and sell_idx < len(sell_orders):
        buy_price, buy_volume = buy_orders[buy_idx]
        sell_price, sell_volume = sell_orders[sell_idx]

        if ((sell_price - buy_price) / buy_price) * 100 > fee_percentage:
            trade_volume = min(buy_volume, sell_volume)
            profitable_volume += trade_volume
            total_cost += trade_volume * buy_price
            total_revenue += trade_volume * sell_price

            buy_orders[buy_idx][1] -= trade_volume
            sell_orders[sell_idx][1] -= trade_volume

            if buy_orders[buy_idx][1] < 1e-9: buy_idx += 1
            if sell_orders[sell_idx][1] < 1e-9: sell_idx += 1
        else:
            break

    if profitable_volume > 0:
        avg_buy_price = total_cost / profitable_volume
        avg_sell_price = total_revenue / profitable_volume
        net_profit_pct = ((avg_sell_price - avg_buy_price) / avg_buy_price) * 100 - fee_percentage
        return profitable_volume, total_cost, net_profit_pct

    return 0, 0, 0

# --- LOGIQUE PRINCIPALE ASYNCHRONE ---

async def scan_pair(pair, binance, bybit, semaphore):
    """Scanne une paire et retourne un message formaté si une opportunité est trouvée."""
    # NOUVEAU: Utilise le sémaphore pour limiter la concurrence
    async with semaphore:
        try:
            binance_ob_task = binance.fetch_order_book(pair, limit=ORDER_BOOK_DEPTH)
            bybit_ob_task = bybit.fetch_order_book(pair, limit=ORDER_BOOK_DEPTH)
            binance_ob, bybit_ob = await asyncio.gather(binance_ob_task, bybit_ob_task)

            if not all([binance_ob.get('asks'), binance_ob.get('bids'), bybit_ob.get('asks'), bybit_ob.get('bids')]):
                return None

            messages = []
            # Scénario 1: Buy Bybit -> Sell Binance
            volume1, value1, profit1 = calculate_real_arbitrage(bybit_ob['asks'], binance_ob['bids'], TOTAL_FEES_PERCENTAGE)
            if profit1 > PROFIT_THRESHOLD and value1 > MIN_EUR_VOLUME:
                messages.append(
                    f"*{pair}* | `Bybit -> Binance`\n"
                    f"  Profit: `+{profit1:.3f}%` | Vol: `{value1:.2f} EUR`"
                )

            # Scénario 2: Buy Binance -> Sell Bybit
            volume2, value2, profit2 = calculate_real_arbitrage(binance_ob['asks'], bybit_ob['bids'], TOTAL_FEES_PERCENTAGE)
            if profit2 > PROFIT_THRESHOLD and value2 > MIN_EUR_VOLUME:
                messages.append(
                    f"*{pair}* | `Binance -> Bybit`\n"
                    f"  Profit: `+{profit2:.3f}%` | Vol: `{value2:.2f} EUR`"
                )

            return "\n".join(messages) if messages else None

        except Exception:
            # On ignore les erreurs individuelles pour ne pas bloquer le scan complet
            return None

async def main():
    binance = ccxt.binance()
    bybit = ccxt.bybit()
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)

    try:
        logging.info("Chargement des marchés...")
        markets = await binance.load_markets()
        common_symbols = set(markets.keys()).intersection(set((await bybit.load_markets()).keys()))
        eur_pairs_to_watch = [s for s in common_symbols if s.endswith('/EUR') and markets[s].get('active')]

        if not eur_pairs_to_watch:
            logging.error("❌ Aucune paire /EUR commune trouvée.")
            return

        logging.info(f"✅ {len(eur_pairs_to_watch)} paires /EUR prêtes à être scannées.")

        while True:
            logging.info(f"--- Lancement du scan parallèle (concurrence max: {MAX_CONCURRENT_REQUESTS}) ---")

            scan_tasks = [scan_pair(pair, binance, bybit, semaphore) for pair in eur_pairs_to_watch]
            results = await asyncio.gather(*scan_tasks)

            # MODIFIÉ: Grouper les notifications
            found_opportunities = [res for res in results if res is not None]

            if found_opportunities:
                # Créer un seul message Telegram
                header = f"🚨 *{len(found_opportunities)} opportunités d'arbitrage trouvées* 🚨\n"
                full_message = header + ("-"*25) + "\n" + "\n".join(found_opportunities)

                logging.info(f"Opportunités détectées:\n{full_message.replace('*', '').replace('`', '')}")
                send_telegram_message(full_message)

            sleep_duration = 60
            logging.info(f"Scan complet terminé. Attente de {sleep_duration} secondes...")
            await asyncio.sleep(sleep_duration)

    except Exception as e:
        logging.critical(f"Erreur critique: {e}", exc_info=True)
    finally:
        logging.info("Fermeture des connexions...")
        await binance.close()
        await bybit.close()

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Script interrompu.")
