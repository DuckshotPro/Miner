#!/usr/bin/env python3
"""Scheduled data collector - runs once per execution, perfect for cron/scheduled deployments"""
import sys
import os
sys.path.append('.')

import ccxt
import psycopg2
from datetime import datetime
import feedparser
from utils.logging_config import get_logger

logger = get_logger(__name__)

def collect_crypto_data():
    """Collect cryptocurrency price data - single run"""
    try:
        print(f"[{datetime.now()}] Starting crypto data collection...")
        
        # Connect to Coinbase
        exchange = ccxt.coinbase({'enableRateLimit': True})
        
        # Connect to database
        conn = psycopg2.connect(os.environ['DATABASE_URL'])
        cursor = conn.cursor()
        
        # Expanded symbol list for better coverage
        symbols = ['BTC/USD', 'ETH/USD', 'LTC/USD', 'XRP/USD', 'SOL/USD', 
                   'ADA/USD', 'AVAX/USD', 'DOT/USD', 'MATIC/USD', 'LINK/USD']
        
        success_count = 0
        for symbol in symbols:
            try:
                # Fetch OHLCV data for better historical tracking
                ohlcv = exchange.fetch_ohlcv(symbol, '1h', limit=1)  # Get latest hourly candle
                
                if ohlcv:
                    candle = ohlcv[0]
                    timestamp = datetime.fromtimestamp(candle[0] / 1000)
                    
                    insert_query = """
                    INSERT INTO ohlcv_data (symbol, exchange, timestamp, open, high, low, close, volume)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol, exchange, timestamp) DO UPDATE
                    SET close = EXCLUDED.close, high = EXCLUDED.high, low = EXCLUDED.low, volume = EXCLUDED.volume
                    """
                    
                    cursor.execute(insert_query, (
                        symbol, 'coinbase', timestamp,
                        candle[1], candle[2], candle[3], candle[4], candle[5] or 0
                    ))
                    
                    success_count += 1
                    print(f"✓ {symbol}: ${candle[4]:,.2f}")
                
            except Exception as e:
                print(f"✗ Error collecting {symbol}: {e}")
                continue
        
        conn.commit()
        cursor.close()
        conn.close()
        
        print(f"✓ Collected {success_count}/{len(symbols)} cryptocurrency prices")
        return True
        
    except Exception as e:
        print(f"✗ Crypto collection error: {e}")
        return False

def collect_news_data():
    """Collect cryptocurrency news - single run"""
    try:
        print(f"[{datetime.now()}] Starting news collection...")
        
        conn = psycopg2.connect(os.environ['DATABASE_URL'])
        cursor = conn.cursor()
        
        feeds = [
            ('https://cointelegraph.com/rss', 'CoinTelegraph'),
            ('https://cryptonews.com/news/feed/', 'CryptoNews'),
            ('https://decrypt.co/feed', 'Decrypt'),
            ('https://bitcoinmagazine.com/feed', 'Bitcoin Magazine'),
        ]
        
        total_articles = 0
        for feed_url, source in feeds:
            try:
                feed = feedparser.parse(feed_url)
                
                for entry in feed.entries[:3]:  # Latest 3 articles per feed
                    insert_query = """
                    INSERT INTO news_data (title, link, published_date, source, collected_at)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (link) DO NOTHING
                    """
                    
                    pub_date = datetime.now()
                    if hasattr(entry, 'published_parsed'):
                        pub_date = datetime(*entry.published_parsed[:6])
                    
                    cursor.execute(insert_query, (
                        entry.title, entry.link, pub_date, source, datetime.now()
                    ))
                    
                    if cursor.rowcount > 0:
                        total_articles += 1
                
            except Exception as e:
                print(f"✗ Error with {source}: {e}")
                continue
        
        conn.commit()
        cursor.close()
        conn.close()
        
        print(f"✓ Collected {total_articles} new articles")
        return True
        
    except Exception as e:
        print(f"✗ News collection error: {e}")
        return False

def main():
    """Main function for scheduled execution"""
    print("=" * 60)
    print("CRYPTOCURRENCY DATA COLLECTOR - SCHEDULED RUN")
    print("=" * 60)
    
    # Collect crypto data
    crypto_success = collect_crypto_data()
    
    # Collect news data
    news_success = collect_news_data()
    
    # Summary
    print("=" * 60)
    if crypto_success and news_success:
        print("✓ All data collection completed successfully")
    else:
        print("⚠ Some data collection tasks failed")
    print("=" * 60)

if __name__ == "__main__":
    main()