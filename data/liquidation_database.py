#!/usr/bin/env python3
"""
실시간 청산 데이터 데이터베이스 관리자
SQLite를 사용하여 청산 이벤트를 효율적으로 저장하고 조회합니다.
"""

import sqlite3
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
import pandas as pd
import logging
from pathlib import Path
import asyncio
from contextlib import asynccontextmanager

logger = logging.getLogger(__name__)


class LiquidationDatabase:
    """청산 데이터 데이터베이스 관리자"""
    
    def __init__(self, db_path: str = "data/liquidations.db"):
        """데이터베이스 초기화"""
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.init_database()
    
    def init_database(self):
        """데이터베이스 테이블 초기화"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                
                # 청산 이벤트 테이블
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS liquidation_events (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL,  -- 'BUY' (숏 청산) 또는 'SELL' (롱 청산)
                        size REAL NOT NULL,
                        price REAL NOT NULL,
                        lpi REAL,  -- Liquidation Price Index
                        timestamp DATETIME NOT NULL,
                        created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                    )
                """)
                
                # 인덱스 생성
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_symbol_timestamp ON liquidation_events (symbol, timestamp)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_side_timestamp ON liquidation_events (side, timestamp)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_timestamp ON liquidation_events (timestamp)")
                
                # 청산 집계 테이블 (1분 단위)
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS liquidation_aggregates (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL,
                        total_size REAL NOT NULL,
                        avg_price REAL NOT NULL,
                        avg_lpi REAL,
                        event_count INTEGER NOT NULL,
                        period_start DATETIME NOT NULL,
                        period_end DATETIME NOT NULL,
                        created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                        UNIQUE(symbol, side, period_start)
                    )
                """)
                
                # 집계 테이블 인덱스
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_symbol_period ON liquidation_aggregates (symbol, period_start)")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_side_period ON liquidation_aggregates (side, period_start)")
                
                conn.commit()
                logger.info(f"데이터베이스 초기화 완료: {self.db_path}")
                
        except Exception as e:
            logger.error(f"데이터베이스 초기화 오류: {e}")
            raise
    
    def insert_liquidation_event(self, event: Dict[str, Any]) -> bool:
        """청산 이벤트 삽입"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                
                cursor.execute("""
                    INSERT INTO liquidation_events (symbol, side, size, price, lpi, timestamp)
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (
                    event['symbol'],
                    event['side'],
                    event['size'],
                    event['price'],
                    event.get('lpi'),
                    event['timestamp']
                ))
                
                conn.commit()
                return True
                
        except Exception as e:
            logger.error(f"이벤트 삽입 오류: {e}")
            return False
    
    def get_recent_events(self, hours: int = 1, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        """최근 N시간 동안의 청산 이벤트 조회"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.row_factory = sqlite3.Row
                cursor = conn.cursor()
                
                since = datetime.now() - timedelta(hours=hours)
                
                if symbol:
                    cursor.execute("""
                        SELECT * FROM liquidation_events 
                        WHERE timestamp >= ? AND symbol = ?
                        ORDER BY timestamp DESC
                    """, (since, symbol))
                else:
                    cursor.execute("""
                        SELECT * FROM liquidation_events 
                        WHERE timestamp >= ?
                        ORDER BY timestamp DESC
                    """, (since,))
                
                return [dict(row) for row in cursor.fetchall()]
                
        except Exception as e:
            logger.error(f"최근 이벤트 조회 오류: {e}")
            return []
    
    def get_total_events(self, symbol: Optional[str] = None) -> int:
        """총 이벤트 수 조회"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                
                if symbol:
                    cursor.execute("SELECT COUNT(*) FROM liquidation_events WHERE symbol = ?", (symbol,))
                else:
                    cursor.execute("SELECT COUNT(*) FROM liquidation_events")
                
                return cursor.fetchone()[0]
                
        except Exception as e:
            logger.error(f"총 이벤트 수 조회 오류: {e}")
            return 0
    
    def get_symbol_statistics(self) -> Dict[str, int]:
        """심볼별 통계"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                
                cursor.execute("""
                    SELECT symbol, COUNT(*) as count 
                    FROM liquidation_events 
                    GROUP BY symbol
                """)
                
                return {row[0]: row[1] for row in cursor.fetchall()}
                
        except Exception as e:
            logger.error(f"심볼 통계 조회 오류: {e}")
            return {}
    
    def get_side_statistics(self) -> Dict[str, int]:
        """사이드별 통계"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                
                cursor.execute("""
                    SELECT side, COUNT(*) as count 
                    FROM liquidation_events 
                    GROUP BY side
                """)
                
                return {row[0]: row[1] for row in cursor.fetchall()}
                
        except Exception as e:
            logger.error(f"사이드 통계 조회 오류: {e}")
            return {}
    
    def get_database_size(self) -> float:
        """데이터베이스 크기 (MB)"""
        try:
            size_bytes = self.db_path.stat().st_size
            return size_bytes / (1024 * 1024)
        except Exception as e:
            logger.error(f"데이터베이스 크기 조회 오류: {e}")
            return 0.0
    
    def cleanup_old_data(self, days: int = 7) -> int:
        """오래된 데이터 정리"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                
                cutoff_date = datetime.now() - timedelta(days=days)
                
                cursor.execute("DELETE FROM liquidation_events WHERE timestamp < ?", (cutoff_date,))
                deleted_count = cursor.rowcount
                
                conn.commit()
                logger.info(f"오래된 데이터 정리 완료: {deleted_count}개 삭제")
                return deleted_count
                
        except Exception as e:
            logger.error(f"데이터 정리 오류: {e}")
            return 0
    
    def get_liquidation_stats(self, hours: int = 1, symbol: Optional[str] = None) -> Dict[str, Any]:
        """청산 통계 조회"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                
                since = datetime.now() - timedelta(hours=hours)
                
                if symbol:
                    cursor.execute("""
                        SELECT 
                            side,
                            COUNT(*) as event_count,
                            SUM(size) as total_size,
                            AVG(price) as avg_price,
                            AVG(lpi) as avg_lpi
                        FROM liquidation_events 
                        WHERE timestamp >= ? AND symbol = ?
                        GROUP BY side
                    """, (since, symbol))
                else:
                    cursor.execute("""
                        SELECT 
                            side,
                            COUNT(*) as event_count,
                            SUM(size) as total_size,
                            AVG(price) as avg_price,
                            AVG(lpi) as avg_lpi
                        FROM liquidation_events 
                        WHERE timestamp >= ?
                        GROUP BY side
                    """, (since,))
                
                stats = {}
                for row in cursor.fetchall():
                    side, event_count, total_size, avg_price, avg_lpi = row
                    stats[side] = {
                        'event_count': event_count,
                        'total_size': total_size or 0,
                        'avg_price': avg_price or 0,
                        'avg_lpi': avg_lpi or 0
                    }
                
                return stats
                
        except Exception as e:
            logger.error(f"청산 통계 조회 오류: {e}")
            return {}
    
    def export_to_csv(self, filepath: str, hours: int = 24) -> bool:
        """데이터를 CSV로 내보내기"""
        try:
            events = self.get_recent_events(hours)
            if not events:
                logger.warning("내보낼 데이터가 없습니다.")
                return False
            
            df = pd.DataFrame(events)
            df.to_csv(filepath, index=False)
            logger.info(f"CSV 내보내기 완료: {filepath}")
            return True
            
        except Exception as e:
            logger.error(f"CSV 내보내기 오류: {e}")
            return False
    
    def get_database_info(self) -> Dict[str, Any]:
        """데이터베이스 정보 조회"""
        try:
            total_events = self.get_total_events()
            recent_24h = len(self.get_recent_events(24))
            recent_1h = len(self.get_recent_events(1))
            db_size = self.get_database_size()
            symbol_stats = self.get_symbol_statistics()
            side_stats = self.get_side_statistics()
            
            return {
                'total_events': total_events,
                'recent_24h': recent_24h,
                'recent_1h': recent_1h,
                'db_size_mb': db_size,
                'symbol_stats': symbol_stats,
                'side_stats': side_stats
            }
            
        except Exception as e:
            logger.error(f"데이터베이스 정보 조회 오류: {e}")
            return {}


if __name__ == "__main__":
    # 테스트 코드
    db = LiquidationDatabase()
    
    # 샘플 데이터 삽입
    sample_events = [
        {
            'symbol': 'ETHUSDT',
            'side': 'SELL',  # 롱 청산
            'size': 100.5,
            'price': 2500.0,
            'lpi': 0.8,
            'timestamp': datetime.now()
        },
        {
            'symbol': 'BTCUSDT',
            'side': 'BUY',   # 숏 청산
            'size': 2.5,
            'price': 45000.0,
            'lpi': 0.9,
            'timestamp': datetime.now()
        }
    ]
    
    # 이벤트 삽입
    db.insert_liquidation_event(sample_events[0])
    db.insert_liquidation_event(sample_events[1])
    
    # 통계 조회
    stats = db.get_database_info()
    print("데이터베이스 통계:")
    print(json.dumps(stats, indent=2, default=str))
    
    # 최근 데이터 조회
    recent_data = db.get_recent_events(hours=1)
    print(f"\n최근 1시간 데이터: {len(recent_data)}개")
    if recent_data:
        print(pd.DataFrame(recent_data).head())
