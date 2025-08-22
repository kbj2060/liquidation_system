#!/usr/bin/env python3
"""
Binance API 클라이언트
Binance API와 상호작용하기 위한 클라이언트 클래스입니다.
"""

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import logging
from typing import Dict, Any, Optional, List
import json
import time
from datetime import datetime

# 로깅 설정
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BinanceClient:
    """Binance API 클라이언트"""
    
    def __init__(self, api_key: str = None, api_secret: str = None):
        """초기화"""
        self.base_url = "https://api.binance.com"
        self.api_key = api_key
        self.api_secret = api_secret
        
        # 세션 설정 (재시도 로직 포함)
        self.session = requests.Session()
        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
        # 헤더 설정
        if self.api_key:
            self.session.headers.update({
                'X-MBX-APIKEY': self.api_key
            })
    
    def _make_request(self, method: str, endpoint: str, params: Dict = None) -> Optional[Dict[str, Any]]:
        """API 요청 공통 메서드"""
        try:
            url = f"{self.base_url}{endpoint}"
            response = self.session.request(method, url, params=params)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            logger.error(f"API 요청 오류: {e}")
            return None
        except json.JSONDecodeError as e:
            logger.error(f"JSON 파싱 오류: {e}")
            return None
    
    def get_server_time(self) -> Optional[Dict[str, Any]]:
        """서버 시간 조회"""
        return self._make_request("GET", "/api/v3/time")
    
    def get_exchange_info(self) -> Optional[Dict[str, Any]]:
        """거래소 정보 조회"""
        return self._make_request("GET", "/api/v3/exchangeInfo")
    
    def get_24hr_ticker(self, symbol: str = None) -> Optional[Dict[str, Any]]:
        """24시간 티커 정보 조회"""
        params = {}
        if symbol:
            params['symbol'] = symbol
        return self._make_request("GET", "/api/v3/ticker/24hr", params)
    
    def get_klines(self, symbol: str, interval: str = "1m", 
                   limit: int = 500, start_time: int = None, 
                   end_time: int = None) -> Optional[List[List]]:
        """K라인 데이터 조회"""
        params = {
            'symbol': symbol,
            'interval': interval,
            'limit': limit
        }
        
        if start_time:
            params['startTime'] = start_time
        if end_time:
            params['endTime'] = end_time
        
        return self._make_request("GET", "/api/v3/klines", params)
    
    def get_symbol_price(self, symbol: str) -> Optional[float]:
        """심볼 현재 가격 조회"""
        params = {'symbol': symbol}
        response = self._make_request("GET", "/api/v3/ticker/price", params)
        
        if response and 'price' in response:
            return float(response['price'])
        return None
    
    def get_all_prices(self) -> Optional[List[Dict[str, Any]]]:
        """모든 심볼 가격 조회"""
        return self._make_request("GET", "/api/v3/ticker/price")
    
    def get_order_book(self, symbol: str, limit: int = 100) -> Optional[Dict[str, Any]]:
        """오더북 조회"""
        params = {
            'symbol': symbol,
            'limit': limit
        }
        return self._make_request("GET", "/api/v3/depth", params)
    
    def get_recent_trades(self, symbol: str, limit: int = 100) -> Optional[List[Dict[str, Any]]]:
        """최근 거래 내역 조회"""
        params = {
            'symbol': symbol,
            'limit': limit
        }
        return self._make_request("GET", "/api/v3/trades", params)
    
    def get_aggregate_trades(self, symbol: str, limit: int = 100, 
                           start_time: int = None, end_time: int = None) -> Optional[List[Dict[str, Any]]]:
        """집계 거래 내역 조회"""
        params = {
            'symbol': symbol,
            'limit': limit
        }
        
        if start_time:
            params['startTime'] = start_time
        if end_time:
            params['endTime'] = end_time
        
        return self._make_request("GET", "/api/v3/aggTrades", params)
    
    def get_funding_rate(self, symbol: str = None) -> Optional[List[Dict[str, Any]]]:
        """펀딩 레이트 조회 (선물)"""
        params = {}
        if symbol:
            params['symbol'] = symbol
        return self._make_request("GET", "/fapi/v1/fundingRate", params)
    
    def get_open_interest(self, symbol: str) -> Optional[Dict[str, Any]]:
        """미결제약정 조회 (선물)"""
        params = {'symbol': symbol}
        return self._make_request("GET", "/fapi/v1/openInterest", params)
    
    def get_long_short_ratio(self, symbol: str, period: str = "5m", 
                           limit: int = 30) -> Optional[List[Dict[str, Any]]]:
        """롱숏 비율 조회 (선물)"""
        params = {
            'symbol': symbol,
            'period': period,
            'limit': limit
        }
        return self._make_request("GET", "/futures/data/globalLongShortAccountRatio", params)
    
    def test_connection(self) -> bool:
        """연결 테스트"""
        try:
            server_time = self.get_server_time()
            if server_time and 'serverTime' in server_time:
                logger.info(f"Binance API 연결 성공: {datetime.fromtimestamp(server_time['serverTime']/1000)}")
                return True
            else:
                logger.error("Binance API 연결 실패")
                return False
        except Exception as e:
            logger.error(f"연결 테스트 오류: {e}")
            return False
    
    def get_symbol_info(self, symbol: str) -> Optional[Dict[str, Any]]:
        """심볼 정보 조회"""
        try:
            exchange_info = self.get_exchange_info()
            if exchange_info and 'symbols' in exchange_info:
                for symbol_info in exchange_info['symbols']:
                    if symbol_info['symbol'] == symbol:
                        return symbol_info
            return None
        except Exception as e:
            logger.error(f"심볼 정보 조회 오류: {e}")
            return None
    
    def is_symbol_valid(self, symbol: str) -> bool:
        """심볼 유효성 검사"""
        symbol_info = self.get_symbol_info(symbol)
        return symbol_info is not None and symbol_info.get('status') == 'TRADING'
    
    def get_trading_pairs(self) -> List[str]:
        """거래 가능한 심볼 목록 조회"""
        try:
            exchange_info = self.get_exchange_info()
            if exchange_info and 'symbols' in exchange_info:
                return [
                    symbol_info['symbol'] 
                    for symbol_info in exchange_info['symbols']
                    if symbol_info.get('status') == 'TRADING'
                ]
            return []
        except Exception as e:
            logger.error(f"거래 심볼 목록 조회 오류: {e}")
            return []
    
    def get_market_status(self) -> Dict[str, Any]:
        """시장 상태 조회"""
        try:
            server_time = self.get_server_time()
            exchange_info = self.get_exchange_info()
            
            status = {
                'server_time': server_time.get('serverTime') if server_time else None,
                'timezone': exchange_info.get('timezone') if exchange_info else None,
                'server_time_readable': None,
                'trading_pairs_count': 0
            }
            
            if status['server_time']:
                status['server_time_readable'] = datetime.fromtimestamp(status['server_time']/1000)
            
            if exchange_info and 'symbols' in exchange_info:
                status['trading_pairs_count'] = len([
                    s for s in exchange_info['symbols'] 
                    if s.get('status') == 'TRADING'
                ])
            
            return status
            
        except Exception as e:
            logger.error(f"시장 상태 조회 오류: {e}")
            return {}
    
    def close(self):
        """세션 종료"""
        if self.session:
            self.session.close()


# 사용 예시
if __name__ == "__main__":
    client = BinanceClient()
    
    # 연결 테스트
    if client.test_connection():
        print("✅ Binance API 연결 성공")
        
        # ETHUSDT 가격 조회
        price = client.get_symbol_price("ETHUSDT")
        if price:
            print(f"ETHUSDT 현재 가격: ${price:,.2f}")
        
        # 시장 상태 조회
        status = client.get_market_status()
        print(f"거래 심볼 수: {status.get('trading_pairs_count', 0)}")
        
    else:
        print("❌ Binance API 연결 실패")
    
    client.close()

