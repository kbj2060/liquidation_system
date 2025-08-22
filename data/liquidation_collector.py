#!/usr/bin/env python3
"""
실시간 청산 데이터 수집기
Binance WebSocket을 통해 실시간 청산 데이터를 수집하고 데이터베이스에 저장합니다.
"""

import asyncio
import json
import logging
from datetime import datetime
from typing import Dict, List, Any, Optional
import websockets
import time
import signal
import sys
from pathlib import Path

from .liquidation_database import LiquidationDatabase
from .binance_client import BinanceClient

logger = logging.getLogger(__name__)


class LiquidationCollector:
    """실시간 청산 데이터 수집기"""
    
    def __init__(self, symbols: List[str] = None, db_path: str = "data/liquidations.db", realtime: bool = False):
        """초기화"""
        self.symbols = symbols or ['ETHUSDT']
        self.db = LiquidationDatabase(db_path)
        self.binance_client = BinanceClient()
        self.running = False
        self.websocket = None
        self.reconnect_delay = 5
        self.max_reconnect_attempts = 10
        self.reconnect_attempts = 0
        self.realtime = realtime  # 실시간 출력 모드
        
        # 통계
        self.total_events = 0
        self.last_event_time = None
        
        # 시그널 핸들러 설정
        self._setup_signal_handlers()
    
    def _setup_signal_handlers(self):
        """시그널 핸들러 설정"""
        def signal_handler(signum, frame):
            logger.info(f"시그널 {signum} 수신, 프로그램 종료")
            self.running = False
            # 이벤트 루프가 실행 중이면 중단
            try:
                loop = asyncio.get_running_loop()
                loop.stop()
            except RuntimeError:
                pass  # 이벤트 루프가 실행되지 않는 경우
        
        # Windows와 Unix 모두 지원
        if hasattr(signal, 'SIGINT'):
            signal.signal(signal.SIGINT, signal_handler)
        if hasattr(signal, 'SIGTERM'):
            signal.signal(signal.SIGTERM, signal_handler)
        if hasattr(signal, 'SIGBREAK'):  # Windows
            signal.signal(signal.SIGBREAK, signal_handler)
    
    async def connect_websocket(self) -> bool:
        """WebSocket 연결"""
        try:
            # Binance Futures 청산 스트림 URL
            if len(self.symbols) == 1:
                stream_url = f"wss://fstream.binance.com/ws/{self.symbols[0].lower()}@forceOrder"
            else:
                stream_names = [f"{symbol.lower()}@forceOrder" for symbol in self.symbols]
                stream_url = f"wss://fstream.binance.com/ws/{'/'.join(stream_names)}"
            
            logger.info(f"WebSocket 연결 시도: {stream_url}")
            
            self.websocket = await websockets.connect(stream_url)
            logger.info("WebSocket 연결 성공")
            self.reconnect_attempts = 0
            return True
            
        except Exception as e:
            logger.error(f"WebSocket 연결 실패: {e}")
            return False
    
    async def process_liquidation_event(self, event_data: Dict[str, Any]) -> bool:
        """청산 이벤트 처리"""
        try:
            # 이벤트 구조 확인
            if 'o' not in event_data:
                return False
            
            liquidation_data = event_data['o']
            
            # 필수 필드 확인
            required_fields = ['s', 'S', 'q', 'p', 'T']
            if not all(field in liquidation_data for field in required_fields):
                logger.warning(f"필수 필드 누락: {liquidation_data}")
                return False
            
            # 이벤트 데이터 구성
            event = {
                'symbol': liquidation_data['s'],
                'side': liquidation_data['S'],  # 'BUY' (숏 청산) 또는 'SELL' (롱 청산)
                'size': float(liquidation_data['q']),
                'price': float(liquidation_data['p']),
                'timestamp': datetime.fromtimestamp(liquidation_data['T'] / 1000),
                'lpi': float(liquidation_data.get('ap', 0))  # 평균 가격
            }
            
            # 실시간 모드일 때는 출력만, 저장하지 않음
            if self.realtime:
                side_name = "SHORT" if event['side'] == 'BUY' else "LONG"
                timestamp_str = event['timestamp'].strftime("%H:%M:%S")
                print(f"[{timestamp_str}] 🔥 {event['symbol']} {side_name} 청산: {event['size']:,.1f} ETH @ ${event['price']:.2f} USDT @ {event['lpi']*event['size']:.2f} USDT")
                
                self.total_events += 1
                self.last_event_time = datetime.now()
                return True
            else:
                # 일반 모드일 때는 데이터베이스에 저장
                if self.db.insert_liquidation_event(event):
                    self.total_events += 1
                    self.last_event_time = datetime.now()
                    return True
                else:
                    logger.error("이벤트 저장 실패")
                    return False
                
        except Exception as e:
            logger.error(f"이벤트 처리 오류: {e}")
            return False
    
    async def handle_websocket_message(self, message: str):
        """WebSocket 메시지 처리"""
        try:
            data = json.loads(message)
            
            # 청산 이벤트 처리
            if await self.process_liquidation_event(data):
                # 주기적으로 통계 출력 (100개마다, realtime 모드가 아닐 때만)
                if not self.realtime and self.total_events % 100 == 0:
                    self.print_statistics()
                    
        except json.JSONDecodeError as e:
            logger.error(f"JSON 파싱 오류: {e}")
        except Exception as e:
            logger.error(f"메시지 처리 오류: {e}")
    
    def print_statistics(self):
        """통계 출력"""
        try:
            db_info = self.db.get_database_info()
            
            print(f"\n📊 청산 데이터 통계:")
            print(f"   총 이벤트: {self.total_events:,}")
            print(f"   DB 총 이벤트: {db_info.get('total_events', 0):,}")
            print(f"   최근 1시간: {db_info.get('recent_1h', 0):,}")
            print(f"   DB 크기: {db_info.get('db_size_mb', 0):.2f} MB")
            
            if self.last_event_time:
                time_diff = (datetime.now() - self.last_event_time).total_seconds()
                print(f"   마지막 이벤트: {time_diff:.1f}초 전")
            
            print("-" * 40)
            
        except Exception as e:
            logger.error(f"통계 출력 오류: {e}")
    
    async def listen_websocket(self):
        """WebSocket 메시지 수신"""
        try:
            async for message in self.websocket:
                if not self.running:
                    break
                    
                await self.handle_websocket_message(message)
                    
        except websockets.exceptions.ConnectionClosed:
            logger.warning("WebSocket 연결이 종료되었습니다.")
        except Exception as e:
            logger.error(f"WebSocket 수신 오류: {e}")
    
    async def reconnect(self) -> bool:
        """재연결 시도"""
        if self.reconnect_attempts >= self.max_reconnect_attempts:
            logger.error(f"최대 재연결 시도 횟수 초과: {self.max_reconnect_attempts}")
            return False
        
        self.reconnect_attempts += 1
        logger.info(f"재연결 시도 {self.reconnect_attempts}/{self.max_reconnect_attempts}")
        
        # 기존 연결 정리
        if self.websocket:
            await self.websocket.close()
        
        # 지연 후 재연결
        await asyncio.sleep(self.reconnect_delay)
        return await self.connect_websocket()
    
    async def start(self):
        """수집기 시작"""
        logger.info("청산 데이터 수집기 시작")
        logger.info(f"수집 심볼: {', '.join(self.symbols)}")
        logger.info(f"실시간 모드: {'활성화' if self.realtime else '비활성화'}")
        
        self.running = True
        
        # 초기 연결
        if not await self.connect_websocket():
            logger.error("초기 WebSocket 연결 실패")
            return
        
        # 시작 통계 출력 (realtime 모드가 아닐 때만)
        if not self.realtime:
            self.print_statistics()
        
        try:
            while self.running:
                try:
                    await self.listen_websocket()
                    
                    # 연결이 끊어진 경우 재연결 시도
                    if self.running and not await self.reconnect():
                        logger.error("재연결 실패, 종료합니다.")
                        break
                        
                except Exception as e:
                    logger.error(f"수신 루프 오류: {e}")
                    if not await self.reconnect():
                        break
                        
        except KeyboardInterrupt:
            logger.info("사용자에 의해 중단됨")
        except asyncio.CancelledError:
            logger.info("작업이 취소됨")
        except RuntimeError as e:
            if "Event loop stopped" in str(e):
                logger.info("이벤트 루프가 중단됨")
            else:
                logger.error(f"런타임 오류: {e}")
        except Exception as e:
            logger.error(f"예상치 못한 오류: {e}")
        finally:
            await self.stop()
    
    async def stop(self):
        """수집기 중지"""
        logger.info("청산 데이터 수집기 중지 중...")
        self.running = False
        
        # WebSocket 연결 정리
        if self.websocket:
            try:
                await self.websocket.close()
                logger.info("WebSocket 연결 종료 완료")
            except Exception as e:
                logger.error(f"WebSocket 종료 오류: {e}")
            finally:
                self.websocket = None
        
        # 데이터베이스 연결 정리
        try:
            if hasattr(self.db, 'close'):
                self.db.close()
                logger.info("데이터베이스 연결 종료 완료")
        except Exception as e:
            logger.error(f"데이터베이스 종료 오류: {e}")
        
        logger.info("청산 데이터 수집기 종료 완료")
    
    def get_status(self) -> Dict[str, Any]:
        """수집기 상태 조회"""
        return {
            'running': self.running,
            'symbols': self.symbols,
            'realtime': self.realtime,
            'total_events': self.total_events,
            'last_event_time': self.last_event_time.isoformat() if self.last_event_time else None,
            'reconnect_attempts': self.reconnect_attempts,
            'database_info': self.db.get_database_info()
        }


# 비동기 실행을 위한 헬퍼 함수
async def run_collector(symbols: List[str] = None, db_path: str = "data/liquidations.db", realtime: bool = False):
    """수집기 실행 헬퍼 함수"""
    collector = LiquidationCollector(symbols, db_path, realtime)
    try:
        await collector.start()
    except KeyboardInterrupt:
        logger.info("키보드 인터럽트 감지, 종료 중...")
    except Exception as e:
        logger.error(f"예상치 못한 오류: {e}")
    finally:
        await collector.stop()


# 동기 실행을 위한 헬퍼 함수
def run_collector_sync(symbols: List[str] = None, db_path: str = "data/liquidations.db", realtime: bool = False):
    """동기 실행 헬퍼 함수"""
    try:
        asyncio.run(run_collector(symbols, db_path, realtime))
    except KeyboardInterrupt:
        print("\n프로그램이 사용자에 의해 중단되었습니다.")
    except Exception as e:
        print(f"프로그램 실행 오류: {e}")
    finally:
        print("프로그램이 종료되었습니다.")


if __name__ == "__main__":
    # 테스트 실행
    symbols = ['ETHUSDT']
    run_collector_sync(symbols)
