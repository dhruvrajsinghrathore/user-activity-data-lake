#!/usr/bin/env python3
"""
Generate synthetic user-activity events for local testing.
Creates realistic event distributions and timestamps.
"""
import argparse
import json
import logging
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

EVENT_TYPES = ["page_view", "click", "add_to_cart", "checkout", "search", "login", "logout"]
PAGES = [
    "/",
    "/home",
    "/products",
    "/products/sku-1001",
    "/products/sku-2001",
    "/products/sku-3001",
    "/cart",
    "/checkout",
    "/search",
    "/profile",
]
COUNTRIES = ["US", "IN", "DE", "BR", "UK", "CA", "AU", "SG", "JP", "FR"]


def build_event(day_start: datetime, user_pool: int) -> dict:
    """
    Build a single synthetic event.
    
    Args:
        day_start: Start time of the day
        user_pool: Total number of unique users
        
    Returns:
        Dictionary representing a single event
    """
    uid = f"user_{random.randint(1, user_pool):05d}"
    event_time = day_start + timedelta(seconds=random.randint(0, 86399))
    
    return {
        "event_id": str(uuid4()),
        "user_id": uid,
        "event_type": random.choices(
            EVENT_TYPES,
            weights=[50, 20, 10, 5, 10, 3, 2]  # Weighted distribution
        )[0],
        "page": random.choice(PAGES),
        "timestamp": event_time.replace(tzinfo=timezone.utc).isoformat(),
        "country": random.choice(COUNTRIES),
        "session_id": str(uuid4()),
    }


def validate_args(args) -> None:
    """Validate command-line arguments."""
    if args.days < 1:
        raise ValueError("--days must be >= 1")
    if args.events_per_day < 1:
        raise ValueError("--events-per-day must be >= 1")
    if args.user_pool < 1:
        raise ValueError("--user-pool must be >= 1")


def main() -> None:
    """Main event generation function."""
    parser = argparse.ArgumentParser(
        description="Generate synthetic user activity events"
    )
    parser.add_argument(
        "--days",
        type=int,
        default=7,
        help="Number of days to generate (default: 7)"
    )
    parser.add_argument(
        "--events-per-day",
        type=int,
        default=1000,
        help="Events per day (default: 1000)"
    )
    parser.add_argument(
        "--user-pool",
        type=int,
        default=2500,
        help="Number of unique users (default: 2500)"
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/raw"),
        help="Output directory (default: data/raw)"
    )
    
    args = parser.parse_args()
    
    try:
        validate_args(args)
        
        args.output_dir.mkdir(parents=True, exist_ok=True)
        logger.info(f"Generating events to {args.output_dir}")
        
        start_date = datetime.now(timezone.utc).date() - timedelta(days=args.days - 1)
        total_events = 0
        
        for i in range(args.days):
            day = start_date + timedelta(days=i)
            day_start = datetime(
                day.year, day.month, day.day, 0, 0, 0,
                tzinfo=timezone.utc
            )
            
            file_path = args.output_dir / f"events_{day.isoformat()}.json"
            
            with file_path.open("w", encoding="utf-8") as f:
                for _ in range(args.events_per_day):
                    event = build_event(day_start, args.user_pool)
                    f.write(json.dumps(event) + "\n")
                    total_events += 1
            
            logger.info(f"✓ Generated {args.events_per_day} events for {day.isoformat()}")
        
        logger.info(
            f"✓ Successfully generated {total_events} total events "
            f"({args.days} days × {args.events_per_day} events/day)"
        )
        
    except ValueError as e:
        logger.error(f"Validation error: {e}")
        exit(1)
    except Exception as e:
        logger.error(f"Failed to generate events: {e}", exc_info=True)
        exit(1)


if __name__ == "__main__":
    main()