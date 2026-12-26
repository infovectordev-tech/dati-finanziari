import os
import time
import traceback
import json
from math import isfinite
from datetime import datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import requests
import boto3
from botocore.config import Config

# --- CONFIGURAZIONE CLOUDFLARE R2 ---
R2_ACCOUNT_ID = os.environ.get("R2_ACCOUNT_ID")
R2_ACCESS_KEY_ID = os.environ.get("R2_ACCESS_KEY_ID")
R2_SECRET_ACCESS_KEY = os.environ.get("R2_SECRET_ACCESS_KEY")
BUCKET_NAME = "trading-data"  # Assicurati che sia esattamente il nome che hai dato al secchio su R2

if not R2_ACCOUNT_ID or not R2_ACCESS_KEY_ID or not R2_SECRET_ACCESS_KEY:
    print("ERRORE: Chiavi Cloudflare R2 mancanti nei Secrets di GitHub!")
    exit(1)

# Inizializzazione del Client R2 tramite Boto3
s3_client = boto3.client(
    's3',
    endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
    aws_access_key_id=R2_ACCESS_KEY_ID,
    aws_secret_access_key=R2_SECRET_ACCESS_KEY,
    config=Config(signature_version='s3v4'),
    region_name='auto'  # R2 richiede 'auto' o 'weur' come standard
)

# --- LA TUA LISTA COMPLETA ---
TICKER_MAP = {
    "AAPL": "AAPL", "MSFT": "MSFT", "GOOGL": "GOOGL", "AMZN": "AMZN", "META": "META",
    "TSLA": "TSLA", "V": "V", "JPM": "JPM", "JNJ": "JNJ", "WMT": "WMT",
    "NVDA": "NVDA", "PYPL": "PYPL", "SPCX": "SPCX", "ANT": "ANT", "DIS": "DIS", "NFLX": "NFLX", "NIO": "NIO",
    "NRG": "NRG", "ADBE": "ADBE", "INTC": "INTC", "CSCO": "CSCO", "PFE": "PFE",
    "KO": "KO", "PEP": "PEP", "MRK": "MRK", "ABT": "ABT", "XOM": "XOM",
    "MA": "MA", "BRK-B": "BRK-B", "AVGO": "AVGO", "UNH": "UNH",
    "CVX": "CVX", "T": "T", "MCD": "MCD", "NKE": "NKE", "HD": "HD",
    "IBM": "IBM", "CRM": "CRM", "BMY": "BMY", "ORCL": "ORCL", "ACN": "ACN",
    "LLY": "LLY", "QCOM": "QCOM", "HON": "HON", "COST": "COST", "SBUX": "SBUX",
    "CAT": "CAT", "LOW": "LOW", "MS": "MS", "GS": "GS", "AXP": "AXP",
    "INTU": "INTU", "AMGN": "AMGN", "GE": "GE", "FIS": "FIS", "CVS": "CVS",
    "DE": "DE", "BDX": "BDX", "NOW": "NOW", "SCHW": "SCHW", "LMT": "LMT",
    "ADP": "ADP", "C": "C", "PLD": "PLD", "NSC": "NSC", "TMUS": "TMUS",
    "ITW": "ITW", "FDX": "FDX", "PNC": "PNC", "SO": "SO", "APD": "APD",
    "ADI": "ADI", "ICE": "ICE", "ZTS": "ZTS", "TJX": "TJX", "CL": "CL",
    "MMC": "MRSH", "EL": "EL", "GM": "GM", "CME": "CME", "EW": "EW",
    "AON": "AON", "D": "D", "PSA": "PSA", "AEP": "AEP", "TROW": "TROW",
    "LNTH": "LNTH", "HE": "HE", "BTDR": "BTDR", "NAAS": "NAAS", "SCHL": "SCHL",
    "TGT": "TGT", "SYK": "SYK", "BKNG": "BKNG", "DUK": "DUK", "USB": "USB",
    "ARM": "ARM", "BABA": "BABA", "BIDU": "BIDU", "COIN": "COIN",
    "DDOG": "DDOG", "HTZ": "HTZ", "JD": "JD", "LCID": "LCID", "LYFT": "LYFT", "NET": "NET",
    "PDD": "PDD", "PLTR": "PLTR", "RIVN": "RIVN", "ROKU": "ROKU", "SHOP": "SHOP",
    "SNOW": "SNOW", "TWLO": "TWLO", "UBER": "UBER",
    "ZM": "ZM", "DUOL": "DUOL", "PBR": "PBR", "VALE": "VALE", "AMX": "AMX", "MELI": "MELI", "RY": "RY",
    "ISP.MI": "ISP.MI", "ENEL.MI": "ENEL.MI", "STLAM.MI": "STLAM.MI",
    "LDO.MI": "LDO.MI", "PST.MI": "PST.MI", "UCG.MI": "UCG.MI",
    "ENI.MI": "ENI.MI", "G.MI": "G.MI", "UNI.MI": "UNI.MI", 
    "MONC.MI": "MONC.MI", "STM.MI": "STMMI.MI", "RACE.MI": "RACE.MI",
    "BA": "BA", "AIR.PA": "AIR.PA", "SAP.DE": "SAP.DE", "SIE.DE": "SIE.DE", "P911.DE": "P911.DE",
    "ALV.DE": "ALV.DE", "VOW3.DE": "VOW3.DE", "MBG.DE": "MBG.DE", "DTE.DE": "DTE.DE",
    "ASML.AS": "ASML.AS", "NVO": "NVO",
    "SHEL.L": "SHEL.L", "BP.L": "BP.L", "HSBA.L": "HSBA.L", "AZN.L": "AZN.L",
    "ULVR.L": "ULVR.L", "RIO.L": "RIO.L", "MC.PA": "MC.PA", "TTE.PA": "TTE.PA",
    "OR.PA": "OR.PA", "SAN.PA": "SAN.PA", "BNP.PA": "BNP.PA", "SAN.MC": "SAN.MC",
    "IBE.MC": "IBE.MC", "ITX.MC": "ITX.MC", "BBVA.MC": "BBVA.MC", "TEF.MC": "TEF.MC",
    "ITUB": "ITUB", "NU": "NU", "ABEV": "ABEV", "EMAAR.AE": "EMAAR.AE", "DIB.AE": "DIB.AE", "EMIRATESNBD.AE": "EMIRATESNBD.AE",
    "TSM": "TSM", "TM": "TM", "SONY": "SONY", "HDB": "HDB",
    "SPY": "SPY", "VOO": "VOO", "QQQ": "QQQ", "DIA": "DIA", "ONEQ": "ONEQ",
    "VT": "VT", "BNDW": "BNDW", "IWM": "IWM", "VIXY": "VIXY", "EFA": "EFA", 
    "EEM": "EEM", "FEZ": "FEZ", "EWI": "EWI", "EWG": "EWG", "EWU": "EWU", 
    "EWQ": "EWQ", "EWL": "EWL", "EWP": "EWP", "EWN": "EWN", "EWJ": "EWJ", 
    "DXJ": "DXJ", "EWH": "EWH", "ASHR": "ASHR", "INDY": "INDY", "EPI": "EPI", 
    "EWY": "EWY", "TLT": "TLT", "GLD": "GLD", "XLF": "XLF", "XLK": "XLK", "XLE": "XLE",
    "XEON.MI": "XEON.MI",
    "VWCE.MI": "VWCE.MI", "AGGH.MI": "AGGH.MI", "XNAS.MI": "XNAS.MI", "EIMI.MI": "EIMI.MI",
    "EURUSD": "EURUSD=X", "USDJPY": "USDJPY=X", "GBPUSD": "GBPUSD=X",
    "AUDUSD": "AUDUSD=X", "USDCAD": "USDCAD=X", "USDCHF": "USDCHF=X",
    "NZDUSD": "NZDUSD=X", "EURGBP": "EURGBP=X", "EURJPY": "EURJPY=X",
    "GBPJPY": "GBPJPY=X", "AUDJPY": "AUDJPY=X", "CADJPY": "CADJPY=X",
    "CHFJPY": "CHFJPY=X", "EURAUD": "EURAUD=X", "EURNZD": "EURNZD=X",
    "EURCAD": "EURCAD=X", "EURCHF": "EURCHF=X", "GBPCHF": "GBPCHF=X",
    "AUDCAD": "AUDCAD=X",
    "USDSEK": "USDSEK=X", "USDNOK": "USDNOK=X",
    "USDDKK": "USDDKK=X", "USDPLN": "USDPLN=X",
    "USDCZK": "USDCZK=X", "USDHUF": "USDHUF=X",
    "USDCNY": "USDCNY=X", "USDHKD": "USDHKD=X",
    "USDSGD": "USDSGD=X", "USDINR": "USDINR=X",
    "USDKRW": "USDKRW=X", "USDBRL": "USDBRL=X",
    "USDMXN": "USDMXN=X", "USDZAR": "USDZAR=X",
    # Indici (SPX500, VIX, GER40, ...) rimossi: sostituiti dai rispettivi ETF (SPY, VIXY, EWG, ...),
    # allineato a predict_hybrid.py. Non reinserirli: finirebbero nei top movers dell'app.
    "BTCUSD": "BTC-USD", "ETHUSD": "ETH-USD", "LTCUSD": "LTC-USD",
    "XRPUSD": "XRP-USD", "BCHUSD": "BCH-USD", "EOSUSD": "EOS-USD",
    "XLMUSD": "XLM-USD", "ADAUSD": "ADA-USD", "TRXUSD": "TRX-USD",
    "NEOUSD": "NEO-USD", "DASHUSD": "DASH-USD", "XMRUSD": "XMR-USD",
    "ETCUSD": "ETC-USD", "ZECUSD": "ZEC-USD", "BNBUSD": "BNB-USD",
    "DOGEUSD": "DOGE-USD", "USDTUSD": "USDT-USD", "LINKUSD": "LINK-USD",
    "ATOMUSD": "ATOM-USD", "XTZUSD": "XTZ-USD",
    "USDCUSD": "USDC-USD", "SOLUSD": "SOL-USD", "TONUSD": "GRAM-USD",
    "AVAXUSD": "AVAX-USD", "DOTUSD": "DOT-USD", "NEARUSD": "NEAR-USD",
    "APTUSD": "APT21794-USD", "SUIUSD": "SUI20947-USD", "ICPUSD": "ICP-USD",
    "KASUSD": "KAS-USD", "STXUSD": "STX4847-USD", "SEIUSD": "SEI-USD",
    "HYPEUSD": "HYPE32196-USD", "POLUSD": "POL28321-USD", "OPUSD": "OP-USD",
    "ARBUSD": "ARB11841-USD", "RENDERUSD": "RENDER-USD", "IMXUSD": "IMX10603-USD",
    "SKYUSD": "SKY33038-USD", "UNIUSD": "UNI7083-USD", "AAVEUSD": "AAVE-USD",
    "ORCAUSD": "ORCA-USD", "DAIUSD": "DAI-USD", "SHIBUSD": "SHIB-USD",
    "COCOA": "CC=F", "GOLD": "GC=F", "SILVER": "SI=F", "OIL": "CL=F", "NATGAS": "NG=F",
    "COPPER": "HG=F", "WHEAT": "ZW=F", "CORN": "ZC=F", "SOYBEANS": "ZS=F", "SUGAR": "SB=F"
}

# Mappa inversa per trovare il nome dell'app partendo dal simbolo Yahoo
REVERSE_MAP = {}
for app_sym, yf_sym in TICKER_MAP.items():
    if yf_sym not in REVERSE_MAP:
        REVERSE_MAP[yf_sym] = []
    REVERSE_MAP[yf_sym].append(app_sym)

unique_yf_symbols = list(set(TICKER_MAP.values()))

# --- FUNZIONE PER GENERARE COOKIE E CRUMB ---
def get_yahoo_session_and_crumb():
    session = requests.Session()
    session.headers.update({
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
        'Accept': '*/*',
        'Accept-Encoding': 'gzip, deflate, br',
        'Connection': 'keep-alive'
    })
    
    try:
        session.get("https://fc.yahoo.com", timeout=5)
    except: pass
    
    try:
        session.get("https://finance.yahoo.com", timeout=5)
    except: pass

    crumb = ""
    try:
        res = session.get("https://query1.finance.yahoo.com/v1/test/getcrumb", timeout=5)
        if res.status_code == 200:
            crumb = res.text.strip()
            print(f"[OK] Yahoo Crumb ottenuto: {crumb}")
    except:
        print("[WARNING] Errore di rete durante la richiesta del Crumb.")
        
    return session, crumb

# Inizializziamo sessione e crumb
yahoo_session, yahoo_crumb = get_yahoo_session_and_crumb()

def is_us_equity(quote):
    return (
        quote.get('quoteType') in ('EQUITY', 'ETF')
        and (quote.get('market') == 'us_market'
             or quote.get('exchangeTimezoneName') == 'America/New_York')
    )


def is_overnight_time(timestamp):
    try:
        eastern = datetime.fromtimestamp(timestamp, ZoneInfo('America/New_York'))
    except (OSError, OverflowError, TypeError, ValueError, ZoneInfoNotFoundError):
        return False
    weekday = eastern.weekday()
    return (
        (eastern.hour >= 20 and weekday not in (4, 5))
        or (eastern.hour < 4 and weekday < 5)
    )


def extended_hours(quote):
    sessions = {}
    for session in ('pre', 'post', 'overnight'):
        prefix = f'{session}Market'
        fields = {}
        for key in ('Price', 'Change', 'ChangePercent', 'Time'):
            value = quote.get(f'{prefix}{key}')
            convert = int if key == 'Time' else float
            try:
                number = convert(value) if value is not None else None
                fields[key] = number if number is not None and isfinite(number) else None
            except (TypeError, ValueError, OverflowError):
                fields[key] = None
        sessions[session] = fields

    # Yahoo can publish the overnight trade through its post-market fields.
    # Compare the trade time in New York, since PREPRE can still carry a post-market print.
    post = sessions['post']
    post_time = post['Time']
    post_is_overnight = (
        post['Price'] is not None and is_us_equity(quote) and is_overnight_time(post_time)
    )
    if post_is_overnight:
        overnight = sessions['overnight']
        if overnight['Price'] is None or (overnight['Time'] and post_time > overnight['Time']):
            sessions['overnight'] = post

    field_names = {'Price': 'Price', 'Change': 'Change', 'ChangePercent': 'ChangePct', 'Time': 'Time'}
    fields = {
        f'{session}Market{field_names[key]}': value
        for session, session_fields in sessions.items()
        for key, value in session_fields.items()
    }
    # Legacy clients still receive the original post-market fields.
    fields['postMarketIsOvernight'] = post_is_overnight
    return fields


def enrich_overnight(snapshot, symbols, chunk_size):
    fields = ('overnightMarketPrice', 'overnightMarketChange',
              'overnightMarketChangePct', 'overnightMarketTime')
    for i in range(0, len(symbols), chunk_size):
        batch = symbols[i:i + chunk_size]
        params = dict(symbols=','.join(batch), overnightPrice='true', _t=int(time.time()))
        if yahoo_crumb:
            params['crumb'] = yahoo_crumb
        try:
            # Keep the optional request out of the session used for the legacy feed.
            response = requests.get(
                'https://query1.finance.yahoo.com/v7/finance/quote',
                params=params, headers=yahoo_session.headers,
                cookies=yahoo_session.cookies.copy(), timeout=3,
            )
            response.raise_for_status()
            for quote in response.json().get('quoteResponse', {}).get('result', []):
                symbol = quote.get('symbol')
                if symbol not in batch:
                    continue
                data = extended_hours(quote)
                price = data['overnightMarketPrice']
                timestamp = data['overnightMarketTime']
                if price is None or price <= 0 or not timestamp:
                    continue
                for alias in REVERSE_MAP[symbol]:
                    existing = snapshot[alias]
                    if timestamp > existing['timestamp'] and (
                        existing['overnightMarketPrice'] is None
                        or timestamp > (existing['overnightMarketTime'] or 0)
                    ):
                        existing.update({key: data[key] for key in fields})
        except (requests.RequestException, AttributeError, TypeError, ValueError):
            print('Yahoo overnight quote unavailable; publishing the primary snapshot.')
            break


def previous_close_fields(quote, price):
    """Keep missing closes distinct from a genuinely flat session."""
    def number(key):
        try:
            value = float(quote.get(key))
        except (TypeError, ValueError, OverflowError):
            return None
        return value if isfinite(value) else None

    previous = number("regularMarketPreviousClose")
    if previous is not None and previous > 0 and previous != price:
        return {"prevClose": previous}

    change = number("regularMarketChange")
    if change and price - change > 0:
        return {"prevClose": price - change}
    percent = number("regularMarketChangePercent")
    if percent and percent > -100:
        return {"prevClose": price / (1 + percent / 100)}

    if previous == price and change == 0:
        return {"prevClose": price, "prevCloseConfirmed": True}
    if previous == price:
        return {"prevClose": previous}
    return {}


def fetch_and_upload():
    global yahoo_session, yahoo_crumb
    
    try:
        print(f"[{datetime.utcnow().strftime('%H:%M:%S')}] Download snapshot via Quote API...")
        
        # Dizionario temporaneo per raccogliere i dati disordinati
        temp_snapshot = {}
        fair_value_currencies = {}
        overnight_symbols = set()
        overnight_session = is_overnight_time(time.time())
        
        chunk_size = 80
        for i in range(0, len(unique_yf_symbols), chunk_size):
            chunk = unique_yf_symbols[i:i + chunk_size]
            symbols_string = ",".join(chunk)
            
            url = f"https://query1.finance.yahoo.com/v7/finance/quote?symbols={symbols_string}"
            if yahoo_crumb:
                url += f"&crumb={yahoo_crumb}"
            url += f"&_t={int(time.time())}" # <--- QUESTA RIGA FREGA LA CACHE DI YAHOO
            
            response = yahoo_session.get(url, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                results = data.get("quoteResponse", {}).get("result", [])
                
                for quote in results:
                    yf_sym = quote.get("symbol")
                    
                    # Estrazione sicura del Prezzo base
                    price = quote.get("regularMarketPrice")
                    
                    if price is not None:
                        # Funzioni inline per estrazioni sicure
                        def get_safe(key, fallback):
                            val = quote.get(key)
                            return float(val) if val is not None else float(fallback)

                        # Estrazione OCHLV + Timestamp blindata
                        previous = previous_close_fields(quote, float(price))
                        open_price = get_safe("regularMarketOpen", previous.get("prevClose", price))
                        high_price = get_safe("regularMarketDayHigh", price)
                        low_price = get_safe("regularMarketDayLow", price)
                        volume = get_safe("regularMarketVolume", 0)
                        
                        # Il timestamp è un intero
                        ts_val = quote.get("regularMarketTime")
                        timestamp = int(ts_val) if ts_val is not None else 0
                        
                        # --- NUOVI DATI: MARKET STATE E PRE/POST MARKET ---
                        market_state = quote.get("marketState", "UNKNOWN")
                        is_open = market_state == "REGULAR"

                        # 🚀 FIX: CONTROLLO DI VECCHIAIA OTTIMIZZATO (4 ORE)
                        # Se Yahoo dice che è aperto ma l'ultimo scambio risale a più di 4 ore fa (14400s),
                        # forziamo la chiusura. Questo corregge i weekend falsati e i mercati chiusi, 
                        # senza rischiare falsi positivi per asset momentaneamente poco scambiati.
                        current_time = int(time.time())
                        if is_open and (current_time - timestamp) > 14400:
                            is_open = False
                            market_state = "CLOSED"

                        extended = extended_hours(quote)
                        
                        if yf_sym in REVERSE_MAP:
                            if overnight_session and not is_open and is_us_equity(quote):
                                overnight_symbols.add(yf_sym)
                            for app_sym in REVERSE_MAP[yf_sym]:
                                temp_snapshot[app_sym] = {
                                    "price": float(price),
                                    "open": open_price,
                                    **previous,
                                    "high": high_price,
                                    "low": low_price,
                                    "volume": volume,
                                    "timestamp": timestamp,
                                    
                                    # Nuovi campi aggiunti al JSON finale
                                    "marketState": market_state,
                                    "isOpen": is_open,
                                    **extended,
                                }
                                currency = quote.get("currency")
                                if isinstance(currency, str) and currency:
                                    fair_value_currencies[app_sym] = currency
            elif response.status_code == 401:
                print(f"Errore 401 sul blocco {i}. Rigenero il Crumb...")
                yahoo_session, yahoo_crumb = get_yahoo_session_and_crumb()
            else:
                print(f"Errore API Yahoo sul blocco {i}: HTTP {response.status_code}")

        if not temp_snapshot:
            print("Avviso: Nessun dato valido recuperato.")
            return

        enrich_overnight(temp_snapshot, sorted(overnight_symbols), chunk_size)
            
        # RIORDINO DEI DATI SECONDO LA TICKER_MAP ORIGINALE
        ordered_snapshot = {}
        for app_sym in TICKER_MAP.keys():
            if app_sym in temp_snapshot:
                ordered_snapshot[app_sym] = temp_snapshot[app_sym]
        
        # Preparazione del payload JSON in formato testo
        payload = {
            "data": ordered_snapshot, 
            "updated_at": datetime.utcnow().isoformat()
        }
        json_data = json.dumps(payload)
        
        # Upload diretto del file JSON su Cloudflare R2
        s3_client.put_object(
            Bucket=BUCKET_NAME,
            Key='prezzi.json',
            Body=json_data,
            ContentType='application/json',
            CacheControl='max-age=45' 
        )
        
        print(f"[{datetime.utcnow().strftime('%H:%M:%S')}] Cloudflare R2 aggiornato ({len(ordered_snapshot)} asset).")

        # Publish independently after the legacy payload, so clients of
        # prezzi.json keep the exact same schema and serialization.
        try:
            fair_value_quotes = {
                symbol: {
                    "price": quote["price"],
                    "timestamp": quote["timestamp"],
                    "currency": fair_value_currencies[symbol],
                }
                for symbol, quote in ordered_snapshot.items()
                if symbol in fair_value_currencies
            }
            if fair_value_quotes:
                s3_client.put_object(
                    Bucket=BUCKET_NAME,
                    Key='hybrid_results/fair_value_quotes.json',
                    Body=json.dumps(fair_value_quotes),
                    ContentType='application/json',
                    CacheControl='max-age=45',
                )
        except Exception as e:
            print(f"Snapshot prezzi Fair Value non pubblicato: {e}")
        
    except Exception as e:
        print(f"Errore critico durante l'aggiornamento: {e}")
        traceback.print_exc()

def run_loop():
    # Timeout di 4 ore e 45 minuti per coincidere con il cron di GitHub
    timeout_minutes = 285 
    timeout = time.time() + (timeout_minutes * 60)
    
    print(f"Avvio Fast Updater (R2 API). Durata massima: {timeout_minutes} minuti.")
    print("Aggiornamento ogni 50 secondi...")
    
    while time.time() < timeout:
        start_time = time.time()
        fetch_and_upload()
        
        elapsed = time.time() - start_time
        sleep_time = max(5, 50 - elapsed)
        
        if time.time() + sleep_time < timeout:
            time.sleep(sleep_time)
        else:
            print("Tempo limite raggiunto. Il job termina.")
            break

if __name__ == "__main__":
    run_loop()
