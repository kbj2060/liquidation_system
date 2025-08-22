#!/usr/bin/env python3
"""
실시간 청산 데이터 수집기 실행 스크립트
"""

import asyncio
import argparse
import logging
import sys
from pathlib import Path

from data.liquidation_collector import LiquidationCollector
from data.liquidation_database import LiquidationDatabase
from data.binance_client import BinanceClient

# 로깅 설정
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('liquidation_collector.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)


async def run_collector(symbols: list, db_path: str = "data/liquidations.db", realtime: bool = False):
    """실제 청산 데이터 수집기 실행"""
    collector = None
    try:
        logger.info("실제 청산 데이터 수집기 시작")
        collector = LiquidationCollector(symbols, db_path, realtime)
        await collector.start()
        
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
        logger.error(f"수집기 실행 오류: {e}")
    finally:
        if collector:
            try:
                await collector.stop()
            except Exception as e:
                logger.error(f"수집기 종료 오류: {e}")


def show_status():
    """데이터베이스 상태 표시"""
    try:
        db_path = "data/liquidations.db"
        db = LiquidationDatabase(db_path)
        
        # 데이터베이스 정보 조회
        info = db.get_database_info()
        
        print("=" * 60)
        print("청산 데이터베이스 상태")
        print("=" * 60)
        print(f"총 이벤트 수: {info.get('total_events', 0):,}")
        print(f"최근 24시간: {info.get('recent_24h', 0):,}")
        print(f"최근 1시간: {info.get('recent_1h', 0):,}")
        print(f"데이터베이스 크기: {info.get('db_size_mb', 0):.2f} MB")
        
        symbol_stats = info.get('symbol_stats', {})
        if symbol_stats:
            print("🔸 심볼별 이벤트 수:")
            for symbol, count in symbol_stats.items():
                print(f"  {symbol}: {count:,}")
        
        side_stats = info.get('side_stats', {})
        if side_stats:
            print("🔸 사이드별 이벤트 수:")
            for side, count in side_stats.items():
                side_name = "BUY (숏 청산)" if side == "BUY" else "SELL (롱 청산)"
                print(f"  {side_name}: {count:,}")
        
        print("=" * 60)
        
    except Exception as e:
        print(f"상태 조회 오류: {e}")


def test_connection():
    """Binance API 연결 테스트"""
    try:
        client = BinanceClient()
        if client.test_connection():
            print("✅ Binance API 연결 성공")
            
            # 시장 상태 조회
            status = client.get_market_status()
            print(f"📊 거래 심볼 수: {status.get('trading_pairs_count', 0)}")
            
            # ETHUSDT 가격 조회
            price = client.get_symbol_price("ETHUSDT")
            if price:
                print(f"💰 ETHUSDT 현재 가격: ${price:,.2f}")
            
        else:
            print("❌ Binance API 연결 실패")
            
        client.close()
        
    except Exception as e:
        print(f"연결 테스트 오류: {e}")


def export_data(filepath: str, hours: int = 24):
    """데이터 내보내기"""
    try:
        db_path = "data/liquidations.db"
        db = LiquidationDatabase(db_path)
        
        if db.export_to_csv(filepath, hours):
            print(f"✅ 데이터 내보내기 완료: {filepath}")
        else:
            print("❌ 데이터 내보내기 실패")
            
    except Exception as e:
        print(f"데이터 내보내기 오류: {e}")


def cleanup_data(days: int = 7):
    """오래된 데이터 정리"""
    try:
        db_path = "data/liquidations.db"
        db = LiquidationDatabase(db_path)
        
        deleted_count = db.cleanup_old_data(days)
        print(f"✅ 오래된 데이터 정리 완료: {deleted_count}개 삭제")
        
    except Exception as e:
        print(f"데이터 정리 오류: {e}")


def main():
    """메인 함수"""
    parser = argparse.ArgumentParser(
        description="실시간 청산 데이터 수집기",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
사용 예시:
    python run_liquidation_collector.py --collect                    # 기본 수집
    python run_liquidation_collector.py --realtime                   # 실시간 모드로 수집
    python run_liquidation_collector.py --collect --symbols ETHUSDT  # 특정 심볼
    python run_liquidation_collector.py --status                     # 상태 확인
    python run_liquidation_collector.py --test                       # 연결 테스트
    python run_liquidation_collector.py --export data.csv            # 데이터 내보내기
    python run_liquidation_collector.py --cleanup 7                  # 7일 전 데이터 정리
        """
    )
    
    parser.add_argument('--collect', action='store_true', 
                        help='실시간 청산 데이터 수집 시작')
    parser.add_argument('--symbols', nargs='+', default=['ETHUSDT'],
                        help='수집할 심볼 목록 (기본값: ETHUSDT)')
    parser.add_argument('--db-path', default='data/liquidations.db',
                        help='데이터베이스 파일 경로')
    parser.add_argument('--realtime', action='store_true',
                        help='실시간 모드: 청산 이벤트를 즉시 출력 (데이터베이스 저장 안함, 통계 출력 비활성화)')
    parser.add_argument('--status', action='store_true',
                        help='데이터베이스 상태 확인')
    parser.add_argument('--test', action='store_true',
                        help='Binance API 연결 테스트')
    parser.add_argument('--export', metavar='FILE',
                        help='데이터를 CSV 파일로 내보내기')
    parser.add_argument('--hours', type=int, default=24,
                        help='내보낼 데이터 시간 범위 (기본값: 24)')
    parser.add_argument('--cleanup', type=int, metavar='DAYS',
                        help='오래된 데이터 정리 (일 단위)')
    
    args = parser.parse_args()
    
    # realtime 옵션이 있으면 collect 모드로 실행
    if args.realtime and not args.collect:
        args.collect = True
    
    # 명령어가 없으면 도움말 출력
    if not any([args.collect, args.status, args.test, args.export, args.cleanup]):
        parser.print_help()
        return
    
    try:
        # 상태 확인
        if args.status:
            show_status()
            return
        
        # 연결 테스트
        if args.test:
            test_connection()
            return
        
        # 데이터 내보내기
        if args.export:
            export_data(args.export, args.hours)
            return
        
        # 데이터 정리
        if args.cleanup:
            cleanup_data(args.cleanup)
            return
        
        # 데이터 수집
        if args.collect:
            print(f"🚀 청산 데이터 수집 시작")
            print(f"📊 수집 심볼: {', '.join(args.symbols)}")
            print(f"🗄️  데이터베이스: {args.db_path}")
            print(f"⚡ 실시간 모드: {'활성화' if args.realtime else '비활성화'}")
            print("=" * 60)
            
            # 데이터베이스 디렉토리 생성
            db_path = Path(args.db_path)
            db_path.parent.mkdir(parents=True, exist_ok=True)
            
            # 수집기 실행
            try:
                asyncio.run(run_collector(args.symbols, args.db_path, args.realtime))
            except KeyboardInterrupt:
                print("\n⏹️ 사용자에 의해 중단됨")
            except RuntimeError as e:
                if "Event loop stopped" in str(e):
                    print("\n⏹️ 프로그램이 안전하게 종료되었습니다.")
                else:
                    logger.error(f"런타임 오류: {e}")
                    print(f"❌ 런타임 오류: {e}")
            except Exception as e:
                logger.error(f"실행 오류: {e}")
                print(f"❌ 실행 오류: {e}")
            return
            
    except KeyboardInterrupt:
        print("\n⏹️ 사용자에 의해 중단됨")
    except Exception as e:
        logger.error(f"실행 오류: {e}")
        print(f"❌ 실행 오류: {e}")


if __name__ == "__main__":
    main()
